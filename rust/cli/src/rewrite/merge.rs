//! The multi-input `merge` pipeline: k-way merge the messages of several MCAP inputs into one
//! output, ordered by log time. Shares the writer setup, summary/index inspection, and metadata /
//! attachment traversals with the single-input [`super::single`] via [`super::common`]; the parts
//! unique to merging live here (cross-input schema/channel remapping and coalescing, metadata
//! deduplication, and the k-way merge heap).
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::io::{Seek, Write};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use mcap::records::MessageHeader;

use super::common;
use crate::byte_source::{self, ByteSource};
use crate::cli::CoalesceChannels;
use crate::source::{self, SourceOptions};

/// Engine-facing options for a merge. The command adapter builds this from `MergeCommand`.
#[derive(Debug, Clone)]
pub(crate) struct MergeOptions {
    pub(crate) files: Vec<PathBuf>,
    pub(crate) output: Option<PathBuf>,
    pub(crate) compression: Option<mcap::Compression>,
    pub(crate) chunk_size: u64,
    pub(crate) include_crc: bool,
    pub(crate) chunked: bool,
    pub(crate) allow_duplicate_metadata: bool,
    pub(crate) coalesce_channels: CoalesceChannels,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SchemaKey {
    name: String,
    encoding: String,
    data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ChannelKey {
    schema_id: u16,
    topic: String,
    message_encoding: String,
    metadata: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct MetadataKey {
    name: String,
    entries: Vec<(String, String)>,
}

struct InputRef {
    name: String,
}

struct IndexedInputMessageReader {
    input_idx: usize,
    input_order: usize,
    name: String,
    summary: Box<mcap::Summary>,
    reader: mcap::sans_io::IndexedReader,
}

struct MaterializedInputMessages {
    messages: Vec<PendingMessage>,
    next: usize,
    /// Whether the scan that filled `messages` met an attachment record, so the attachment pass
    /// over this input can be skipped when it did not.
    saw_attachment: bool,
}

enum MergeMessageStream {
    // Boxed because IndexedReader's inline state (chunk slots, message indexes, filter) makes
    // this variant far larger than the other, which clippy's large_enum_variant lint rejects.
    Indexed(Box<IndexedInputMessageReader>),
    Materialized(MaterializedInputMessages),
}

#[derive(Debug, Clone)]
struct PendingMessage {
    input_idx: usize,
    input_order: usize,
    input_channel_id: u16,
    channel: Arc<mcap::Channel<'static>>,
    sequence: u32,
    log_time: u64,
    publish_time: u64,
    data: Vec<u8>,
}

impl PendingMessage {
    fn new(
        input_idx: usize,
        input_order: usize,
        channel: Arc<mcap::Channel<'static>>,
        header: MessageHeader,
        data: Vec<u8>,
    ) -> Self {
        Self {
            input_idx,
            input_order,
            input_channel_id: header.channel_id,
            channel,
            sequence: header.sequence,
            log_time: header.log_time,
            publish_time: header.publish_time,
            data,
        }
    }
}

impl PartialEq for PendingMessage {
    fn eq(&self, other: &Self) -> bool {
        self.log_time == other.log_time
            && self.input_idx == other.input_idx
            && self.input_order == other.input_order
    }
}

impl Eq for PendingMessage {}

impl PartialOrd for PendingMessage {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PendingMessage {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed so the `BinaryHeap` (a max-heap) yields the smallest log time first. Ties break
        // by input index, then per-input read order, so a stable log-time order is produced with
        // earlier inputs (and earlier records within an input) winning.
        other
            .log_time
            .cmp(&self.log_time)
            .then_with(|| other.input_idx.cmp(&self.input_idx))
            .then_with(|| other.input_order.cmp(&self.input_order))
    }
}

#[derive(Default)]
struct MetadataState {
    seen_metadata: HashSet<MetadataKey>,
    metadata_names: HashSet<String>,
}

#[derive(Default)]
struct IdMaps {
    schema_ids: HashMap<(usize, u16), u16>,
    schema_ids_by_content: HashMap<SchemaKey, u16>,
    channel_ids: HashMap<(usize, u16), u16>,
    channel_ids_by_content: HashMap<ChannelKey, u16>,
    next_output_channel_id: u16,
}

/// The `merge` entrypoint: k-way merges the input files into one output ordered by log time.
/// Re-exported as `rewrite::run_merge`.
pub(crate) fn run(opts: MergeOptions, source_options: SourceOptions) -> Result<()> {
    if let Some(output_path) = &opts.output {
        for input_path in &opts.files {
            source::ensure_distinct_local_input_output(input_path, output_path)?;
        }
    }

    // A merge reads message data from every input, so remote inputs need the scan opt-in. Refuse
    // from the paths before opening any source, so no request is sent.
    for path in opts.files.iter().filter(|path| source::is_remote_url(path)) {
        source::require_remote_scan_allowed(path, source_options)?;
    }

    let mut sources = Vec::with_capacity(opts.files.len());
    let mut inputs = Vec::with_capacity(opts.files.len());
    for path in &opts.files {
        let source = byte_source::open_materialized_byte_source(path, source_options)
            .map_err(|err| explain_open_file_limit(err, sources.len(), opts.files.len()))?;
        inputs.push(InputRef {
            name: source::redacted_display(path),
        });
        sources.push(source);
    }

    common::write_output(opts.output.as_deref(), |sink, disable_seeking| {
        merge_inputs(&inputs, &mut sources, sink, &opts, disable_seeking)
    })
}

/// Every input stays open for the whole merge, so a merge of more inputs than the process's
/// open-file limit fails on the open that crosses it. Name the cause and the remedy instead of
/// reporting a bare "too many open files" against one input.
fn explain_open_file_limit(err: anyhow::Error, opened: usize, total: usize) -> anyhow::Error {
    /// `EMFILE` on Linux and macOS; the limit is a POSIX notion, so other targets never match.
    const EMFILE: i32 = 24;
    let is_file_limit = cfg!(unix)
        && err.chain().any(|cause| {
            cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.raw_os_error() == Some(EMFILE))
        });
    if !is_file_limit {
        return err;
    }
    // Headroom for the descriptors the process holds besides its inputs (the standard streams and
    // the output file), so following the advice at the boundary does not fail again.
    let suggested = total.saturating_add(16);
    err.context(format!(
        "merge keeps every input open and the open-file limit was reached after {opened} of \
         {total} inputs; raise the limit (`ulimit -n`) to at least {suggested} or merge in batches"
    ))
}

fn merge_inputs<W: Write + Seek>(
    inputs: &[InputRef],
    sources: &mut [Box<dyn ByteSource>],
    sink: W,
    opts: &MergeOptions,
    disable_seeking: bool,
) -> Result<()> {
    let profiles = sources
        .iter_mut()
        .zip(inputs.iter())
        .map(|(source, input)| read_profile(source.as_mut(), &input.name))
        .collect::<Result<Vec<_>>>()?;
    let output_profile = output_profile(&profiles);

    let mut writer = common::create_writer(
        sink,
        &common::WriterConfig {
            profile: output_profile,
            use_chunks: opts.chunked,
            chunk_size: opts.chunk_size,
            compression: opts.compression,
            include_crc: opts.include_crc,
        },
        disable_seeking,
    )?;

    // Summary lookup is best effort; an input without a readable summary is scanned linearly.
    let summaries = sources
        .iter_mut()
        .map(|source| byte_source::read_summary(source.as_mut()).unwrap_or(None))
        .collect::<Vec<_>>();

    let has_attachments = merge_messages(
        inputs,
        sources,
        &summaries,
        &mut writer,
        opts.coalesce_channels,
        opts.allow_duplicate_metadata,
    )?;

    for (idx, input) in inputs.iter().enumerate() {
        if !has_attachments[idx] {
            continue;
        }
        write_attachments(
            &mut writer,
            sources[idx].as_mut(),
            input,
            summaries[idx].as_ref(),
        )?;
    }

    writer.finish().context("failed to finish mcap writer")?;
    Ok(())
}

fn read_profile(source: &mut dyn ByteSource, name: &str) -> Result<String> {
    Ok(common::read_header(source)
        .with_context(|| format!("failed to read header from '{name}'"))?
        .map(|header| header.profile)
        .unwrap_or_default())
}

fn output_profile(profiles: &[String]) -> String {
    let Some(first) = profiles.first() else {
        return String::new();
    };
    if profiles.iter().all(|profile| profile == first) {
        first.clone()
    } else {
        String::new()
    }
}

fn write_merged_metadata<W: Write + Seek>(
    writer: &mut mcap::Writer<W>,
    state: &mut MetadataState,
    metadata_record: mcap::records::Metadata,
    allow_duplicate_metadata: bool,
) -> Result<()> {
    if state.metadata_names.contains(&metadata_record.name) && !allow_duplicate_metadata {
        bail!(
            "metadata name '{}' was previously encountered. Supply --allow-duplicate-metadata to override.",
            metadata_record.name
        );
    }

    let key = metadata_key(&metadata_record);
    if state.seen_metadata.insert(key) {
        writer.write_metadata(&metadata_record)?;
        state.metadata_names.insert(metadata_record.name.clone());
    }
    Ok(())
}

fn metadata_key(metadata_record: &mcap::records::Metadata) -> MetadataKey {
    MetadataKey {
        name: metadata_record.name.clone(),
        entries: metadata_record
            .metadata
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    }
}

fn write_attachments<W: Write + Seek>(
    writer: &mut mcap::Writer<W>,
    source: &mut dyn ByteSource,
    input: &InputRef,
    summary: Option<&mcap::Summary>,
) -> Result<()> {
    common::for_each_attachment(source, summary, |attachment| {
        writer.attach(attachment).with_context(|| {
            format!(
                "failed to write attachment '{}' from '{}'",
                attachment.name, input.name
            )
        })?;
        Ok(())
    })
    .with_context(|| format!("failed to read attachments from '{}'", input.name))
}

fn write_metadata_records<W: Write + Seek>(
    writer: &mut mcap::Writer<W>,
    state: &mut MetadataState,
    source: &mut dyn ByteSource,
    input: &InputRef,
    summary: Option<&mcap::Summary>,
    allow_duplicate_metadata: bool,
) -> Result<()> {
    common::for_each_metadata(source, summary, |metadata| {
        write_merged_metadata(writer, state, metadata, allow_duplicate_metadata)
    })
    .with_context(|| format!("failed to read metadata from '{}'", input.name))
}

impl IndexedInputMessageReader {
    fn new(input_idx: usize, input: &InputRef, summary: mcap::Summary) -> Result<Self> {
        let reader = mcap::sans_io::IndexedReader::new_with_options(
            &summary,
            // Reject a damaged chunk instead of copying it out with a fresh, valid CRC.
            mcap::sans_io::IndexedReaderOptions::new()
                .with_validate_chunk_crcs(true)
                .with_order(mcap::sans_io::indexed_reader::ReadOrder::LogTime),
        )
        .with_context(|| format!("failed to create indexed reader for '{}'", input.name))?;

        Ok(Self {
            input_idx,
            input_order: 0,
            name: input.name.clone(),
            summary: Box::new(summary),
            reader,
        })
    }

    fn next_message(&mut self, source: &mut dyn ByteSource) -> Result<Option<PendingMessage>> {
        while let Some(event) = self.reader.next_event() {
            match event.with_context(|| format!("failed to read indexed '{}'", self.name))? {
                mcap::sans_io::IndexedReadEvent::ReadChunkRequest { offset, length } => {
                    byte_source::service_indexed_chunk(&mut self.reader, source, offset, length)
                        .with_context(|| format!("failed to read indexed '{}'", self.name))?;
                }
                mcap::sans_io::IndexedReadEvent::Message { header, data } => {
                    let channel = self
                        .summary
                        .channels
                        .get(&header.channel_id)
                        .cloned()
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "message references unknown channel {} in '{}'",
                                header.channel_id,
                                self.name
                            )
                        })?;
                    let input_order = self.input_order;
                    self.input_order += 1;
                    return Ok(Some(PendingMessage::new(
                        self.input_idx,
                        input_order,
                        channel,
                        header,
                        data.to_vec(),
                    )));
                }
            }
        }

        Ok(None)
    }
}

impl MaterializedInputMessages {
    fn new(input_idx: usize, source: &mut dyn ByteSource, name: &str) -> Result<Self> {
        // A summaryless or incompletely-indexed input can't be read in log-time order on the fly,
        // so read every message (in stored order) and sort. Match `mcap::MessageStream`: resolve
        // each message's channel and apply the same schema/channel conflict checks.

        let mut channels = mcap::read::ChannelAccumulator::default();
        let mut messages = Vec::new();
        let mut input_order = 0usize;
        let mut saw_attachment = false;

        byte_source::for_each_linear_record(
            source,
            mcap::sans_io::LinearReaderOptions::default().with_validate_chunk_crcs(true),
            |opcode, data| {
                // Noted here and read by the attachment pass, so its payload is not parsed twice.
                if opcode == mcap::records::op::ATTACHMENT {
                    saw_attachment = true;
                    return Ok(());
                }
                match mcap::parse_record(opcode, data)
                    .with_context(|| format!("failed reading messages from '{name}'"))?
                {
                    mcap::records::Record::Schema { header, data } => {
                        channels.add_schema(header, std::borrow::Cow::Owned(data.into_owned()))?;
                    }
                    mcap::records::Record::Channel(channel) => {
                        channels.add_channel(channel)?;
                    }
                    mcap::records::Record::Message { header, data } => {
                        let channel = crate::parse::message_channel(
                            channels.get(header.channel_id),
                            header.channel_id,
                            header.sequence,
                        )?;
                        messages.push(PendingMessage::new(
                            input_idx,
                            input_order,
                            channel,
                            header,
                            data.into_owned(),
                        ));
                        input_order += 1;
                    }
                    _ => {}
                }
                Ok(())
            },
        )
        .with_context(|| format!("failed to stream records from '{name}'"))?;

        messages.sort_by_key(|message| (message.log_time, message.input_order));

        Ok(Self {
            messages,
            next: 0,
            saw_attachment,
        })
    }

    fn next_message(&mut self) -> Option<PendingMessage> {
        let message = self.messages.get(self.next).cloned()?;
        self.next += 1;
        Some(message)
    }
}

impl MergeMessageStream {
    fn next_message(&mut self, source: &mut dyn ByteSource) -> Result<Option<PendingMessage>> {
        match self {
            MergeMessageStream::Indexed(reader) => reader.next_message(source),
            MergeMessageStream::Materialized(messages) => Ok(messages.next_message()),
        }
    }
}

fn merge_messages<W: Write + Seek>(
    inputs: &[InputRef],
    sources: &mut [Box<dyn ByteSource>],
    summaries: &[Option<mcap::Summary>],
    writer: &mut mcap::Writer<W>,
    coalesce_channels: CoalesceChannels,
    allow_duplicate_metadata: bool,
) -> Result<Vec<bool>> {
    let mut id_maps = IdMaps {
        next_output_channel_id: 1,
        ..IdMaps::default()
    };
    let mut metadata_state = MetadataState::default();

    for (input_idx, input) in inputs.iter().enumerate() {
        write_metadata_records(
            writer,
            &mut metadata_state,
            sources[input_idx].as_mut(),
            input,
            summaries[input_idx].as_ref(),
            allow_duplicate_metadata,
        )?;
    }

    let mut streams = Vec::<MergeMessageStream>::with_capacity(inputs.len());
    for (input_idx, input) in inputs.iter().enumerate() {
        if let Some(summary) = summaries[input_idx].as_ref() {
            if !summary.chunk_indexes.is_empty()
                && common::summary_supports_indexed_read(summary)
                && common::summary_indexes_all_messages(sources[input_idx].as_mut(), summary)?
            {
                streams.push(MergeMessageStream::Indexed(Box::new(
                    IndexedInputMessageReader::new(input_idx, input, summary.clone())?,
                )));
                continue;
            }
        }
        // Without usable message indexes, guaranteeing log-time order requires sorting this input.
        streams.push(MergeMessageStream::Materialized(
            MaterializedInputMessages::new(input_idx, sources[input_idx].as_mut(), &input.name)?,
        ));
    }

    // Inputs the attachment pass must visit: an indexed input's summary makes that lookup cheap
    // or shows there is nothing to find, while a scanned input is re-read in full, so it is only
    // visited when its scan met an attachment record.
    let has_attachments = streams
        .iter()
        .map(|stream| match stream {
            MergeMessageStream::Indexed(_) => true,
            MergeMessageStream::Materialized(messages) => messages.saw_attachment,
        })
        .collect::<Vec<_>>();

    let mut heap = BinaryHeap::<PendingMessage>::new();
    for (input_idx, stream) in streams.iter_mut().enumerate() {
        if let Some(message) = stream.next_message(sources[input_idx].as_mut())? {
            heap.push(message);
        }
    }

    while let Some(message) = heap.pop() {
        let input_idx = message.input_idx;
        let output_channel_id = ensure_output_channel_id(
            &mut id_maps,
            writer,
            input_idx,
            message.input_channel_id,
            &message.channel,
            coalesce_channels,
        )?;

        writer.write_to_known_channel(
            &MessageHeader {
                channel_id: output_channel_id,
                sequence: message.sequence,
                log_time: message.log_time,
                publish_time: message.publish_time,
            },
            &message.data,
        )?;

        if let Some(next) = streams[input_idx].next_message(sources[input_idx].as_mut())? {
            heap.push(next);
        }
    }

    Ok(has_attachments)
}

fn ensure_output_channel_id<W: Write + Seek>(
    id_maps: &mut IdMaps,
    writer: &mut mcap::Writer<W>,
    input_idx: usize,
    input_channel_id: u16,
    channel: &Arc<mcap::Channel<'_>>,
    coalesce_channels: CoalesceChannels,
) -> Result<u16> {
    if let Some(output_channel_id) = id_maps.channel_ids.get(&(input_idx, input_channel_id)) {
        return Ok(*output_channel_id);
    }

    let output_schema_id = if let Some(schema) = channel.schema.as_ref() {
        ensure_output_schema_id(id_maps, writer, input_idx, schema)?
    } else {
        0
    };

    if coalesce_channels != CoalesceChannels::None {
        let channel_key = make_channel_key(
            output_schema_id,
            &channel.topic,
            &channel.message_encoding,
            &channel.metadata,
            coalesce_channels,
        );
        if let Some(output_channel_id) = id_maps.channel_ids_by_content.get(&channel_key).copied() {
            id_maps
                .channel_ids
                .insert((input_idx, input_channel_id), output_channel_id);
            return Ok(output_channel_id);
        }

        let output_channel_id = reserve_next_channel_id(id_maps)?;
        writer.add_channel_with_id(
            output_channel_id,
            output_schema_id,
            &channel.topic,
            &channel.message_encoding,
            &channel.metadata,
        )?;
        id_maps
            .channel_ids
            .insert((input_idx, input_channel_id), output_channel_id);
        id_maps
            .channel_ids_by_content
            .insert(channel_key, output_channel_id);
        return Ok(output_channel_id);
    }

    let output_channel_id = reserve_next_channel_id(id_maps)?;
    writer.add_channel_with_id(
        output_channel_id,
        output_schema_id,
        &channel.topic,
        &channel.message_encoding,
        &channel.metadata,
    )?;
    id_maps
        .channel_ids
        .insert((input_idx, input_channel_id), output_channel_id);
    Ok(output_channel_id)
}

fn ensure_output_schema_id<W: Write + Seek>(
    id_maps: &mut IdMaps,
    writer: &mut mcap::Writer<W>,
    input_idx: usize,
    schema: &Arc<mcap::Schema<'_>>,
) -> Result<u16> {
    if let Some(output_schema_id) = id_maps.schema_ids.get(&(input_idx, schema.id)) {
        return Ok(*output_schema_id);
    }

    let key = SchemaKey {
        name: schema.name.clone(),
        encoding: schema.encoding.clone(),
        data: schema.data.clone().into_owned(),
    };

    let output_schema_id = if let Some(existing_schema_id) = id_maps.schema_ids_by_content.get(&key)
    {
        *existing_schema_id
    } else {
        let id = writer.add_schema(&schema.name, &schema.encoding, schema.data.as_ref())?;
        id_maps.schema_ids_by_content.insert(key, id);
        id
    };

    id_maps
        .schema_ids
        .insert((input_idx, schema.id), output_schema_id);
    Ok(output_schema_id)
}

fn reserve_next_channel_id(id_maps: &mut IdMaps) -> Result<u16> {
    if id_maps.next_output_channel_id == 0 {
        bail!("cannot merge more than 65535 channels");
    }
    let id = id_maps.next_output_channel_id;
    id_maps.next_output_channel_id = id_maps.next_output_channel_id.wrapping_add(1);
    Ok(id)
}

fn make_channel_key(
    schema_id: u16,
    topic: &str,
    message_encoding: &str,
    metadata: &BTreeMap<String, String>,
    coalesce_channels: CoalesceChannels,
) -> ChannelKey {
    let metadata_entries = if coalesce_channels == CoalesceChannels::Force {
        Vec::new()
    } else {
        metadata
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    };

    ChannelKey {
        schema_id,
        topic: topic.to_string(),
        message_encoding: message_encoding.to_string(),
        metadata: metadata_entries,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Cursor;

    use super::*;
    use crate::byte_source::MemorySource;

    #[derive(Debug, Clone)]
    struct TestMessage {
        channel_id: u16,
        topic: String,
        metadata: BTreeMap<String, String>,
        log_time: u64,
        payload: Vec<u8>,
    }

    fn build_mcap(
        profile: &str,
        messages: &[TestMessage],
        metadata_records: &[mcap::records::Metadata],
        attachments: &[mcap::Attachment<'_>],
        emit_attachment_indexes: bool,
        emit_metadata_indexes: bool,
    ) -> Vec<u8> {
        build_mcap_with_options(
            profile,
            messages,
            metadata_records,
            attachments,
            emit_attachment_indexes,
            emit_metadata_indexes,
            true,
        )
    }

    fn build_mcap_with_options(
        profile: &str,
        messages: &[TestMessage],
        metadata_records: &[mcap::records::Metadata],
        attachments: &[mcap::Attachment<'_>],
        emit_attachment_indexes: bool,
        emit_metadata_indexes: bool,
        emit_statistics: bool,
    ) -> Vec<u8> {
        let mut output = Cursor::new(Vec::<u8>::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .profile(profile)
                .library("test-recorder/0.0")
                .emit_attachment_indexes(emit_attachment_indexes)
                .emit_metadata_indexes(emit_metadata_indexes)
                .emit_statistics(emit_statistics)
                .create(&mut output)
                .expect("writer");

            let mut channels = BTreeMap::<u16, std::sync::Arc<mcap::Channel<'static>>>::new();
            let schema = std::sync::Arc::new(mcap::Schema {
                id: 1,
                name: "example".to_string(),
                encoding: "jsonschema".to_string(),
                data: std::borrow::Cow::Borrowed(br#"{"type":"object"}"#),
            });

            for message in messages {
                let channel = channels
                    .entry(message.channel_id)
                    .or_insert_with(|| {
                        std::sync::Arc::new(mcap::Channel {
                            id: message.channel_id,
                            topic: message.topic.clone(),
                            schema: Some(schema.clone()),
                            message_encoding: "json".to_string(),
                            metadata: message.metadata.clone(),
                        })
                    })
                    .clone();
                writer
                    .write(&mcap::Message {
                        channel,
                        sequence: message.log_time as u32,
                        log_time: message.log_time,
                        publish_time: message.log_time,
                        data: std::borrow::Cow::Borrowed(message.payload.as_slice()),
                    })
                    .expect("write message");
            }

            for metadata in metadata_records {
                writer.write_metadata(metadata).expect("write metadata");
            }
            for attachment in attachments {
                writer.attach(attachment).expect("write attachment");
            }

            writer.finish().expect("finish");
        }
        output.into_inner()
    }

    fn build_non_indexed_mcap(profile: &str, messages: &[TestMessage]) -> Vec<u8> {
        build_non_indexed_mcap_with_options(profile, messages, false)
    }

    /// Chunks, when requested, are left uncompressed so a test can corrupt their bytes.
    fn build_non_indexed_mcap_with_options(
        profile: &str,
        messages: &[TestMessage],
        chunked: bool,
    ) -> Vec<u8> {
        let mut output = Cursor::new(Vec::<u8>::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .profile(profile)
                .library("test-recorder/0.0")
                .use_chunks(chunked)
                .compression(None)
                .emit_summary_records(false)
                .emit_summary_offsets(false)
                .create(&mut output)
                .expect("writer");
            let schema_id = writer
                .add_schema("example", "jsonschema", br#"{"type":"object"}"#)
                .expect("schema");
            let mut channels = BTreeMap::new();

            for message in messages {
                let channel_id = *channels.entry(message.channel_id).or_insert_with(|| {
                    writer
                        .add_channel(schema_id, &message.topic, "json", &message.metadata)
                        .expect("channel")
                });
                writer
                    .write_to_known_channel(
                        &MessageHeader {
                            channel_id,
                            sequence: message.log_time as u32,
                            log_time: message.log_time,
                            publish_time: message.log_time,
                        },
                        message.payload.as_slice(),
                    )
                    .expect("write message");
            }

            writer.finish().expect("finish");
        }
        output.into_inner()
    }

    fn build_indexed_mcap_with_loose_message() -> Vec<u8> {
        let mut output = Cursor::new(Vec::<u8>::new());
        let channel_id;
        {
            let mut writer = mcap::WriteOptions::new()
                .emit_summary_offsets(false)
                .calculate_data_section_crc(false)
                .calculate_summary_section_crc(false)
                .calculate_chunk_crcs(false)
                .library("test-recorder/0.0")
                .create(&mut output)
                .expect("writer");
            let schema_id = writer
                .add_schema("example", "jsonschema", br#"{"type":"object"}"#)
                .expect("schema");
            channel_id = writer
                .add_channel(schema_id, "/mixed", "json", &BTreeMap::new())
                .expect("channel");
            writer
                .write_to_known_channel(
                    &MessageHeader {
                        channel_id,
                        sequence: 1,
                        log_time: 10,
                        publish_time: 10,
                    },
                    &[10],
                )
                .expect("chunked message");
            writer.finish().expect("finish");
        }

        let mut bytes = output.into_inner();
        let loose_message = message_record(channel_id, 2, 1, &[1]);
        let data_end_offset = record_offset(&bytes, mcap::records::op::DATA_END);
        bytes.splice(
            data_end_offset..data_end_offset,
            loose_message.iter().copied(),
        );
        patch_footer_summary_start(&mut bytes, loose_message.len() as u64);
        patch_statistics_message_count(&mut bytes, 2);
        bytes
    }

    fn message_record(channel_id: u16, sequence: u32, log_time: u64, payload: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&channel_id.to_le_bytes());
        body.extend_from_slice(&sequence.to_le_bytes());
        body.extend_from_slice(&log_time.to_le_bytes());
        body.extend_from_slice(&log_time.to_le_bytes());
        body.extend_from_slice(payload);
        wrap_record(mcap::records::op::MESSAGE, &body)
    }

    fn wrap_record(opcode: u8, body: &[u8]) -> Vec<u8> {
        let mut record = Vec::with_capacity(9 + body.len());
        record.push(opcode);
        record.extend_from_slice(&(body.len() as u64).to_le_bytes());
        record.extend_from_slice(body);
        record
    }

    fn schema_record(id: u16, name: &str, encoding: &str, data: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&id.to_le_bytes());
        body.extend_from_slice(&(name.len() as u32).to_le_bytes());
        body.extend_from_slice(name.as_bytes());
        body.extend_from_slice(&(encoding.len() as u32).to_le_bytes());
        body.extend_from_slice(encoding.as_bytes());
        body.extend_from_slice(&(data.len() as u32).to_le_bytes());
        body.extend_from_slice(data);
        wrap_record(mcap::records::op::SCHEMA, &body)
    }

    fn channel_record(id: u16, schema_id: u16, topic: &str, message_encoding: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&id.to_le_bytes());
        body.extend_from_slice(&schema_id.to_le_bytes());
        body.extend_from_slice(&(topic.len() as u32).to_le_bytes());
        body.extend_from_slice(topic.as_bytes());
        body.extend_from_slice(&(message_encoding.len() as u32).to_le_bytes());
        body.extend_from_slice(message_encoding.as_bytes());
        // Empty metadata map: u32 byte length = 0.
        body.extend_from_slice(&0u32.to_le_bytes());
        wrap_record(mcap::records::op::CHANNEL, &body)
    }

    fn record_offset(bytes: &[u8], target_opcode: u8) -> usize {
        let mut offset = mcap::MAGIC.len();
        let records_end = bytes.len() - mcap::MAGIC.len();
        while offset < records_end {
            let opcode = bytes[offset];
            let length =
                u64::from_le_bytes(bytes[offset + 1..offset + 9].try_into().unwrap()) as usize;
            if opcode == target_opcode {
                return offset;
            }
            offset += 9 + length;
        }
        panic!("record opcode 0x{target_opcode:02x} not found");
    }

    fn patch_footer_summary_start(bytes: &mut [u8], delta: u64) {
        let offset = record_offset(bytes, mcap::records::op::FOOTER) + 9;
        let current = u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap());
        bytes[offset..offset + 8].copy_from_slice(&(current + delta).to_le_bytes());
    }

    fn patch_statistics_message_count(bytes: &mut [u8], message_count: u64) {
        let offset = record_offset(bytes, mcap::records::op::STATISTICS) + 9;
        bytes[offset..offset + 8].copy_from_slice(&message_count.to_le_bytes());
    }

    fn merge_bytes(
        inputs: &[(&str, &[u8])],
        coalesce_channels: CoalesceChannels,
        allow_duplicate_metadata: bool,
    ) -> Result<Vec<u8>> {
        let options = MergeOptions {
            files: Vec::new(),
            output: None,
            compression: None,
            chunk_size: 1024,
            include_crc: true,
            chunked: true,
            allow_duplicate_metadata,
            coalesce_channels,
        };
        let input_refs = inputs
            .iter()
            .map(|(name, _)| InputRef {
                name: (*name).to_string(),
            })
            .collect::<Vec<_>>();
        let mut sources: Vec<Box<dyn ByteSource>> = inputs
            .iter()
            .map(|(_, data)| Box::new(MemorySource::new(data.to_vec())) as Box<dyn ByteSource>)
            .collect();

        let mut output = Cursor::new(Vec::<u8>::new());
        merge_inputs(&input_refs, &mut sources, &mut output, &options, false)?;
        Ok(output.into_inner())
    }

    fn merge_options(files: Vec<PathBuf>, output: Option<PathBuf>) -> MergeOptions {
        MergeOptions {
            files,
            output,
            compression: None,
            chunk_size: 1024,
            include_crc: true,
            chunked: true,
            allow_duplicate_metadata: false,
            coalesce_channels: CoalesceChannels::Auto,
        }
    }

    #[test]
    #[cfg(unix)]
    fn open_file_limit_is_explained_through_the_context_chain() {
        let io = std::io::Error::from_raw_os_error(24);
        let err = anyhow::Error::from(io).context("couldn't open 'x.mcap'");
        let explained = explain_open_file_limit(err, 61, 100).to_string();
        assert!(explained.contains("after 61 of 100 inputs"), "{explained}");

        let other = anyhow::anyhow!("couldn't open 'x.mcap'");
        assert_eq!(
            explain_open_file_limit(other, 0, 2).to_string(),
            "couldn't open 'x.mcap'"
        );
    }

    #[test]
    fn run_rejects_remote_input_without_scan_opt_in() {
        // Refused from the path alone: no host is contacted, so even an unroutable address yields
        // the opt-in error, not a connection error.
        let err = run(
            merge_options(
                vec!["http://127.0.0.1:1/a.mcap".into()],
                Some("out.mcap".into()),
            ),
            SourceOptions::default(),
        )
        .expect_err("remote merge input should require opt-in");

        let message = err.to_string();
        assert!(
            message.contains("--allow-remote-scan"),
            "unexpected error: {message}"
        );
    }

    #[test]
    fn run_rejects_same_input_and_output_without_truncating() {
        let input = build_mcap("profile", &[], &[], &[], true, true);
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("same-path.mcap");
        std::fs::write(&path, &input).expect("write input");

        let err = run(
            merge_options(vec![path.clone()], Some(path.clone())),
            SourceOptions::default(),
        )
        .expect_err("same input/output should fail");

        assert!(err.to_string().contains("input and output paths"));
        assert_eq!(std::fs::read(&path).expect("read input"), input);
    }

    #[test]
    fn merge_orders_messages_by_log_time_then_input_index() {
        let left = build_mcap(
            "profile",
            &[
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 5,
                    payload: vec![1],
                },
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 10,
                    payload: vec![3],
                },
            ],
            &[],
            &[],
            true,
            true,
        );
        let right = build_mcap(
            "profile",
            &[
                TestMessage {
                    channel_id: 1,
                    topic: "/right".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 3,
                    payload: vec![2],
                },
                TestMessage {
                    channel_id: 1,
                    topic: "/right".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 10,
                    payload: vec![4],
                },
            ],
            &[],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("left", left.as_slice()), ("right", right.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");
        let mut ordered_messages = Vec::<(u64, String, Vec<u8>)>::new();
        for message in mcap::MessageStream::new(&merged).expect("stream") {
            let message = message.expect("message");
            ordered_messages.push((
                message.log_time,
                message.channel.topic.clone(),
                message.data.to_vec(),
            ));
        }
        assert_eq!(
            ordered_messages,
            vec![
                (3, "/right".to_string(), vec![2]),
                (5, "/left".to_string(), vec![1]),
                // Tie at log_time=10 resolves by input index: left before right.
                (10, "/left".to_string(), vec![3]),
                (10, "/right".to_string(), vec![4]),
            ]
        );
    }

    #[test]
    fn merge_sorts_unsorted_inputs_and_preserves_tie_order() {
        let left = build_mcap(
            "profile",
            &[
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 20,
                    payload: vec![5],
                },
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 5,
                    payload: vec![1],
                },
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 10,
                    payload: vec![2],
                },
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 10,
                    payload: vec![3],
                },
            ],
            &[],
            &[],
            true,
            true,
        );
        let right = build_mcap(
            "profile",
            &[
                TestMessage {
                    channel_id: 1,
                    topic: "/right".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 7,
                    payload: vec![6],
                },
                TestMessage {
                    channel_id: 1,
                    topic: "/right".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 10,
                    payload: vec![4],
                },
            ],
            &[],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("left", left.as_slice()), ("right", right.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");
        let ordered_messages = mcap::MessageStream::new(&merged)
            .expect("stream")
            .map(|message| {
                let message = message.expect("message");
                (
                    message.log_time,
                    message.channel.topic.clone(),
                    message.data.to_vec(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            ordered_messages,
            vec![
                (5, "/left".to_string(), vec![1]),
                (7, "/right".to_string(), vec![6]),
                (10, "/left".to_string(), vec![2]),
                (10, "/left".to_string(), vec![3]),
                (10, "/right".to_string(), vec![4]),
                (20, "/left".to_string(), vec![5]),
            ]
        );
    }

    #[test]
    fn merge_sorts_non_indexed_unsorted_inputs() {
        let left = build_non_indexed_mcap(
            "profile",
            &[
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 10,
                    payload: vec![2],
                },
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 1,
                    payload: vec![1],
                },
            ],
        );
        let right = build_non_indexed_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/right".to_string(),
                metadata: BTreeMap::new(),
                log_time: 5,
                payload: vec![3],
            }],
        );

        let merged = merge_bytes(
            &[("left", left.as_slice()), ("right", right.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");
        let ordered_log_times = mcap::MessageStream::new(&merged)
            .expect("stream")
            .map(|message| message.expect("message").log_time)
            .collect::<Vec<_>>();

        assert_eq!(ordered_log_times, vec![1, 5, 10]);
    }

    #[test]
    fn merge_rejects_a_corrupt_chunk_in_a_non_indexed_input() {
        // The unsorted-input path must fail on a chunk whose CRC does not match, rather than
        // decode it and write it back out with a fresh, valid CRC.
        let mut input = build_non_indexed_mcap_with_options(
            "profile",
            &[
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 10,
                    payload: vec![2],
                },
                TestMessage {
                    channel_id: 1,
                    topic: "/left".to_string(),
                    metadata: BTreeMap::new(),
                    log_time: 1,
                    payload: vec![1],
                },
            ],
            true,
        );
        common::corrupt_first_chunk_message(&mut input);

        let err = merge_bytes(&[("left", input.as_slice())], CoalesceChannels::Auto, false)
            .expect_err("a corrupt chunk must fail the merge");
        assert!(
            err.chain().any(|cause| matches!(
                cause.downcast_ref::<mcap::McapError>(),
                Some(mcap::McapError::BadChunkCrc { .. })
            )),
            "{err:?}"
        );
    }

    #[test]
    fn merge_rejects_a_corrupt_chunk_in_an_indexed_input() {
        let mut writer = mcap::WriteOptions::new()
            .compression(None)
            .create(Cursor::new(Vec::new()))
            .expect("writer");
        let channel_id = writer
            .add_channel(0, "/left", "json", &BTreeMap::new())
            .expect("channel");
        let header = MessageHeader {
            channel_id,
            sequence: 0,
            log_time: 1,
            publish_time: 1,
        };
        writer
            .write_to_known_channel(&header, &[1])
            .expect("message");
        writer.finish().expect("finish");
        let mut input = writer.into_inner().into_inner();
        common::corrupt_first_chunk_message(&mut input);

        let err = merge_bytes(&[("left", input.as_slice())], CoalesceChannels::Auto, false)
            .expect_err("a corrupt chunk must fail the merge");
        assert!(format!("{err:#}").contains("'left'"), "{err:?}");
        assert!(format!("{err:#}").contains("mcap recover"), "{err:?}");
        assert!(
            err.chain().any(|cause| matches!(
                cause.downcast_ref::<mcap::McapError>(),
                Some(mcap::McapError::BadChunkCrc { .. })
            )),
            "{err:?}"
        );
    }

    #[test]
    fn merge_rejects_conflicting_schema_redefinition_on_summaryless_input() {
        let base = build_non_indexed_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/left".to_string(),
                metadata: BTreeMap::new(),
                log_time: 1,
                payload: vec![1],
            }],
        );
        // Reuse the first schema id with different content — MessageStream would error.
        let schema_id = {
            let offset = record_offset(&base, mcap::records::op::SCHEMA) + 9;
            u16::from_le_bytes(base[offset..offset + 2].try_into().unwrap())
        };
        let conflict = schema_record(schema_id, "example", "jsonschema", br#"{"type":"string"}"#);
        let mut bytes = base;
        let data_end_offset = record_offset(&bytes, mcap::records::op::DATA_END);
        bytes.splice(data_end_offset..data_end_offset, conflict.iter().copied());
        patch_footer_summary_start(&mut bytes, conflict.len() as u64);

        let err = merge_bytes(&[("bad", bytes.as_slice())], CoalesceChannels::Auto, false)
            .expect_err("conflicting schema redefinition should fail");
        assert!(
            err.chain().any(|cause| cause
                .downcast_ref::<mcap::McapError>()
                .is_some_and(|e| matches!(e, mcap::McapError::ConflictingSchemas(_)))),
            "expected ConflictingSchemas, got {err:#}"
        );
    }

    #[test]
    fn merge_rejects_conflicting_channel_redefinition_on_summaryless_input() {
        let base = build_non_indexed_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/left".to_string(),
                metadata: BTreeMap::new(),
                log_time: 1,
                payload: vec![1],
            }],
        );
        let schema_id = {
            let offset = record_offset(&base, mcap::records::op::SCHEMA) + 9;
            u16::from_le_bytes(base[offset..offset + 2].try_into().unwrap())
        };
        let channel_id = {
            let offset = record_offset(&base, mcap::records::op::CHANNEL) + 9;
            u16::from_le_bytes(base[offset..offset + 2].try_into().unwrap())
        };
        let conflict = channel_record(channel_id, schema_id, "/other", "json");
        let mut bytes = base;
        let data_end_offset = record_offset(&bytes, mcap::records::op::DATA_END);
        bytes.splice(data_end_offset..data_end_offset, conflict.iter().copied());
        patch_footer_summary_start(&mut bytes, conflict.len() as u64);

        let err = merge_bytes(&[("bad", bytes.as_slice())], CoalesceChannels::Auto, false)
            .expect_err("conflicting channel redefinition should fail");
        assert!(
            err.chain().any(|cause| cause
                .downcast_ref::<mcap::McapError>()
                .is_some_and(|e| matches!(e, mcap::McapError::ConflictingChannels(_)))),
            "expected ConflictingChannels, got {err:#}"
        );
    }

    #[test]
    fn merge_rejects_schema_id_zero_on_summaryless_input() {
        let base = build_non_indexed_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/left".to_string(),
                metadata: BTreeMap::new(),
                log_time: 1,
                payload: vec![1],
            }],
        );
        let invalid = schema_record(0, "bad", "jsonschema", br#"{"type":"object"}"#);
        let mut bytes = base;
        let data_end_offset = record_offset(&bytes, mcap::records::op::DATA_END);
        bytes.splice(data_end_offset..data_end_offset, invalid.iter().copied());
        patch_footer_summary_start(&mut bytes, invalid.len() as u64);

        let err = merge_bytes(&[("bad", bytes.as_slice())], CoalesceChannels::Auto, false)
            .expect_err("schema id 0 should fail");
        assert!(
            err.chain().any(|cause| cause
                .downcast_ref::<mcap::McapError>()
                .is_some_and(|e| matches!(e, mcap::McapError::InvalidSchemaId))),
            "expected InvalidSchemaId, got {err:#}"
        );
    }

    #[test]
    fn indexed_fast_path_requires_all_messages_in_indexes() {
        let input = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/demo".to_string(),
                metadata: BTreeMap::new(),
                log_time: 1,
                payload: vec![1],
            }],
            &[],
            &[],
            true,
            true,
        );
        let mut summary = mcap::Summary::read(&input)
            .expect("summary")
            .expect("summary present");
        assert!(common::summary_indexes_all_messages(
            &mut MemorySource::new(input.clone()),
            &summary
        )
        .expect("count"));

        summary.stats.as_mut().expect("stats present").message_count += 1;
        assert!(
            !common::summary_indexes_all_messages(&mut MemorySource::new(input), &summary)
                .expect("count")
        );
    }

    #[test]
    fn merge_keeps_loose_messages_when_indexed_summary_is_incomplete() {
        let input = build_indexed_mcap_with_loose_message();

        let merged = merge_bytes(
            &[("mixed", input.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");
        let messages = mcap::MessageStream::new(&merged)
            .expect("stream")
            .map(|message| {
                let message = message.expect("message");
                (message.log_time, message.data.to_vec())
            })
            .collect::<Vec<_>>();

        assert_eq!(messages, vec![(1, vec![1]), (10, vec![10])]);
    }

    #[test]
    fn merge_sets_empty_profile_when_inputs_disagree() {
        let a = build_mcap("a", &[], &[], &[], true, true);
        let b = build_mcap("b", &[], &[], &[], true, true);

        let merged = merge_bytes(
            &[("a", a.as_slice()), ("b", b.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");

        let header = match mcap::read::LinearReader::new(&merged)
            .expect("reader")
            .next()
            .expect("header")
            .expect("record")
        {
            mcap::records::Record::Header(header) => header,
            _ => panic!("expected header"),
        };
        assert!(header.profile.is_empty());
    }

    #[test]
    fn merge_stamps_cli_writer_library() {
        let a = build_mcap("p", &[], &[], &[], true, true);
        let b = build_mcap("p", &[], &[], &[], true, true);

        let merged = merge_bytes(
            &[("a", a.as_slice()), ("b", b.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");

        // The inputs' `test-recorder/0.0` library is overwritten with the CLI's own identity.
        let library = crate::parse::read_header(&merged)
            .expect("read header")
            .expect("header present")
            .library;
        assert_eq!(library, *crate::cli::LIBRARY_IDENTIFIER);
    }

    #[test]
    fn merge_rejects_duplicate_metadata_name_by_default() {
        let first = build_mcap(
            "p",
            &[],
            &[mcap::records::Metadata {
                name: "robot".to_string(),
                metadata: BTreeMap::from([(String::from("a"), String::from("1"))]),
            }],
            &[],
            true,
            true,
        );
        let second = build_mcap(
            "p",
            &[],
            &[mcap::records::Metadata {
                name: "robot".to_string(),
                metadata: BTreeMap::from([(String::from("a"), String::from("2"))]),
            }],
            &[],
            true,
            true,
        );

        let err = merge_bytes(
            &[("a", first.as_slice()), ("b", second.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect_err("merge should fail");
        assert!(
            format!("{err:#}").contains("metadata name 'robot' was previously encountered"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn merge_allow_duplicate_metadata_deduplicates_identical_records() {
        let first = build_mcap(
            "p",
            &[],
            &[mcap::records::Metadata {
                name: "robot".to_string(),
                metadata: BTreeMap::from([(String::from("a"), String::from("1"))]),
            }],
            &[],
            true,
            true,
        );
        let second = build_mcap(
            "p",
            &[],
            &[mcap::records::Metadata {
                name: "robot".to_string(),
                metadata: BTreeMap::from([(String::from("a"), String::from("1"))]),
            }],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("a", first.as_slice()), ("b", second.as_slice())],
            CoalesceChannels::Auto,
            true,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.stats.as_ref().expect("stats").metadata_count, 1);
        assert_eq!(summary.metadata_indexes.len(), 1);
    }

    #[test]
    fn merge_allow_duplicate_metadata_keeps_same_name_with_different_content() {
        let first = build_mcap(
            "p",
            &[],
            &[mcap::records::Metadata {
                name: "robot".to_string(),
                metadata: BTreeMap::from([(String::from("a"), String::from("1"))]),
            }],
            &[],
            true,
            true,
        );
        let second = build_mcap(
            "p",
            &[],
            &[mcap::records::Metadata {
                name: "robot".to_string(),
                metadata: BTreeMap::from([(String::from("a"), String::from("2"))]),
            }],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("a", first.as_slice()), ("b", second.as_slice())],
            CoalesceChannels::Auto,
            true,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.stats.as_ref().expect("stats").metadata_count, 2);
        assert_eq!(summary.metadata_indexes.len(), 2);
    }

    #[test]
    fn merge_force_coalesces_channels_ignoring_metadata() {
        let left = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/topic".to_string(),
                metadata: BTreeMap::from([(String::from("host"), String::from("left"))]),
                log_time: 0,
                payload: vec![1],
            }],
            &[],
            &[],
            true,
            true,
        );
        let right = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/topic".to_string(),
                metadata: BTreeMap::from([(String::from("host"), String::from("right"))]),
                log_time: 1,
                payload: vec![2],
            }],
            &[],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("left", left.as_slice()), ("right", right.as_slice())],
            CoalesceChannels::Force,
            false,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.channels.len(), 1);
    }

    #[test]
    fn merge_single_input_force_coalesces_intra_file_channels() {
        // One file with two channels sharing topic/schema/encoding but differing only in
        // metadata. `--coalesce-channels force` collapses them into a single renumbered
        // output channel. This only happens because merge-of-one uses the merge path;
        // routing it through the single-input rewrite path would make the flag a no-op.
        let input = build_mcap(
            "profile",
            &[
                TestMessage {
                    channel_id: 1,
                    topic: "/topic".to_string(),
                    metadata: BTreeMap::from([(String::from("host"), String::from("a"))]),
                    log_time: 0,
                    payload: vec![1],
                },
                TestMessage {
                    channel_id: 2,
                    topic: "/topic".to_string(),
                    metadata: BTreeMap::from([(String::from("host"), String::from("b"))]),
                    log_time: 1,
                    payload: vec![2],
                },
            ],
            &[],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("only", input.as_slice())],
            CoalesceChannels::Force,
            false,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.channels.len(), 1);
        let output_channel_id = *summary.channels.keys().next().expect("channel");
        assert_eq!(output_channel_id, 1);

        let messages = mcap::MessageStream::new(&merged)
            .expect("stream")
            .map(|message| {
                let message = message.expect("message");
                (message.channel.id, message.log_time)
            })
            .collect::<Vec<_>>();
        assert_eq!(messages, vec![(1, 0), (1, 1)]);
    }

    #[test]
    fn merge_auto_keeps_channels_distinct_when_metadata_differs() {
        let left = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/topic".to_string(),
                metadata: BTreeMap::from([(String::from("host"), String::from("left"))]),
                log_time: 0,
                payload: vec![1],
            }],
            &[],
            &[],
            true,
            true,
        );
        let right = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/topic".to_string(),
                metadata: BTreeMap::from([(String::from("host"), String::from("right"))]),
                log_time: 1,
                payload: vec![2],
            }],
            &[],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("left", left.as_slice()), ("right", right.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.channels.len(), 2);
    }

    #[test]
    fn merge_auto_coalesces_channels_when_metadata_matches() {
        let metadata = BTreeMap::from([(String::from("host"), String::from("same"))]);
        let left = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/topic".to_string(),
                metadata: metadata.clone(),
                log_time: 0,
                payload: vec![1],
            }],
            &[],
            &[],
            true,
            true,
        );
        let right = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/topic".to_string(),
                metadata,
                log_time: 1,
                payload: vec![2],
            }],
            &[],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("left", left.as_slice()), ("right", right.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.channels.len(), 1);
    }

    #[test]
    fn merge_none_does_not_coalesce_channels() {
        let left = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/topic".to_string(),
                metadata: BTreeMap::new(),
                log_time: 0,
                payload: vec![1],
            }],
            &[],
            &[],
            true,
            true,
        );
        let right = build_mcap(
            "profile",
            &[TestMessage {
                channel_id: 1,
                topic: "/topic".to_string(),
                metadata: BTreeMap::new(),
                log_time: 1,
                payload: vec![2],
            }],
            &[],
            &[],
            true,
            true,
        );

        let merged = merge_bytes(
            &[("left", left.as_slice()), ("right", right.as_slice())],
            CoalesceChannels::None,
            false,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.channels.len(), 2);
    }

    #[test]
    fn merge_copies_attachments_with_and_without_indexes() {
        let indexed = build_mcap(
            "profile",
            &[],
            &[],
            &[mcap::Attachment {
                log_time: 1,
                create_time: 1,
                name: "indexed.bin".to_string(),
                media_type: "application/octet-stream".to_string(),
                data: std::borrow::Cow::Borrowed(&[1, 2, 3]),
            }],
            true,
            true,
        );

        let unindexed = build_mcap(
            "profile",
            &[],
            &[],
            &[mcap::Attachment {
                log_time: 2,
                create_time: 2,
                name: "unindexed.bin".to_string(),
                media_type: "application/octet-stream".to_string(),
                data: std::borrow::Cow::Borrowed(&[4, 5, 6]),
            }],
            false,
            true,
        );

        let merged = merge_bytes(
            &[
                ("indexed", indexed.as_slice()),
                ("unindexed", unindexed.as_slice()),
            ],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.stats.as_ref().expect("stats").attachment_count, 2);
        assert_eq!(summary.attachment_indexes.len(), 2);
    }

    #[test]
    fn merge_copies_attachments_without_statistics_record() {
        let no_stats = build_mcap_with_options(
            "profile",
            &[],
            &[],
            &[mcap::Attachment {
                log_time: 3,
                create_time: 3,
                name: "nostats.bin".to_string(),
                media_type: "application/octet-stream".to_string(),
                data: std::borrow::Cow::Borrowed(&[7, 8, 9]),
            }],
            true,
            true,
            false,
        );

        let merged = merge_bytes(
            &[("no-stats", no_stats.as_slice())],
            CoalesceChannels::Auto,
            false,
        )
        .expect("merge");

        let summary = mcap::Summary::read(&merged)
            .expect("summary")
            .expect("present");
        assert_eq!(summary.stats.as_ref().expect("stats").attachment_count, 1);
        assert_eq!(summary.attachment_indexes.len(), 1);
    }
}

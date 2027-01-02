use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{self, IsTerminal as _, Write as _};

use anyhow::{bail, Context as _, Result};
use log::warn;
use mcap::sans_io::indexed_reader::ReadOrder;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, SerializeOptions};

use crate::cli::{CatCommand, CatFormat, TimeFormat};
use crate::context::CommandContext;
use crate::{parse, render, source};

use super::CommandOutcome;

const MESSAGE_PREVIEW_LEN: usize = 10;
const TOPIC_MIGRATION_HINT: &str = ". --topic treats commas literally. To select multiple topics, use --topic A --topic B or --topics A,B";
const CSV_TOPIC_MIGRATION_HINT: &str = ". --topic treats commas literally. Export one CSV per topic, using --topic A and --topic B in separate commands";

/// The fixed leading CSV columns holding message metadata. A payload field that flattens to one of
/// these names would produce a duplicate header, so it is treated as a colliding column instead.
const CSV_PREFIX_COLUMNS: [&str; 3] = ["log_time", "publish_time", "sequence"];

// prost-reflect's default JSON serialization follows the canonical proto3 mapping, which omits
// fields at their default value. Emit them instead so default-valued fields stay visible (#1642).
const PROTOBUF_SERIALIZE_OPTIONS: SerializeOptions =
    SerializeOptions::new().skip_default_fields(false);

pub fn run(ctx: &CommandContext, args: CatCommand) -> Result<CommandOutcome> {
    args.warn_deprecations();
    let opts = CatOptions::from_args(&args, ctx.time_format())?;
    let source_options = source::SourceOptions::new(ctx.allow_remote_scan());
    let stdout = std::io::stdout();
    let stdout = stdout.lock();
    // CSV uses csv::Writer's own buffer; text/ndjson wrap stdout in a BufWriter.
    let mut sink = match opts.mode {
        OutputMode::Csv => OutputSink::Csv(Box::new(csv::Writer::from_writer(stdout))),
        _ => OutputSink::Plain(std::io::BufWriter::new(stdout)),
    };
    let mut output_state = OutputState {
        missing_comma_topics: args
            .exact_topics
            .iter()
            .filter(|name| name.contains(','))
            .cloned()
            .collect(),
        ..OutputState::default()
    };

    if args.files.is_empty() {
        let stdin = std::io::stdin();
        if stdin.is_terminal() {
            bail!("supply a file");
        }
        if cat_streaming(&mut sink, stdin.lock(), &opts, &mut output_state)? {
            return Ok(CommandOutcome::Success);
        }
    } else {
        for file in args.files {
            if cat_file(&mut sink, &file, &opts, source_options, &mut output_state)? {
                return Ok(CommandOutcome::Success);
            }
        }
    }

    flush_or_ignore_broken_pipe(&mut sink)?;
    // In CSV mode a run that wrote no rows either targeted a topic that doesn't exist (typically a
    // typo — an error) or one that exists but had no messages in range (just a warning).
    if matches!(opts.mode, OutputMode::Csv) && output_state.header.is_none() {
        let topic = opts.topics.first().map(String::as_str).unwrap_or_default();
        if output_state.csv_topic_seen {
            warn!("topic '{topic}' has no messages to export");
        } else {
            let hint = if !output_state.incomplete_topic_discovery
                && output_state.missing_comma_topics.contains(topic)
            {
                CSV_TOPIC_MIGRATION_HINT
            } else {
                ""
            };
            bail!("topic '{topic}' not found; --format=csv requires an existing topic{hint}");
        }
    }
    if !output_state.incomplete_topic_discovery {
        for topic in &output_state.missing_comma_topics {
            warn!("topic {topic:?} not found{TOPIC_MIGRATION_HINT}");
        }
    }
    Ok(output_state.outcome())
}

fn cat_file(
    sink: &mut OutputSink<impl std::io::Write>,
    file: &std::path::Path,
    opts: &CatOptions,
    source_options: source::SourceOptions,
    output_state: &mut OutputState,
) -> Result<bool> {
    if let Some(remote) = source::try_open_remote_mcap(file, source_options)? {
        let mut json_transcoders = JsonTranscoders::default();
        let mut out = MessageWriter {
            state: output_state,
            json: &mut json_transcoders,
        };
        match cat_remote_indexed(sink, file, &remote, opts, source_options, &mut out)? {
            RemoteCatResult::BrokenPipe => return Ok(true),
            RemoteCatResult::Done => return Ok(false),
            RemoteCatResult::NeedsFullScan => {}
        }
    }
    let mcap = source::load_path(file, source_options)?;
    cat_mcap(sink, &mcap, opts, output_state)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum OutputMode {
    #[default]
    Fields,
    Json,
    Csv,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct CatOptions {
    topics: Vec<String>,
    start: u64,
    end: Option<u64>,
    mode: OutputMode,
    times: render::TimeRenderer,
}

impl CatOptions {
    fn from_args(args: &CatCommand, time_format: TimeFormat) -> Result<Self> {
        let mode = if matches!(args.format, CatFormat::Csv) {
            OutputMode::Csv
        } else if args.json_output() {
            OutputMode::Json
        } else {
            OutputMode::Fields
        };

        let topics = if args.exact_topics.is_empty() {
            args.topics
                .split(',')
                .filter(|topic| !topic.is_empty())
                .map(str::to_string)
                .collect()
        } else {
            args.exact_topics.clone()
        };

        // CSV columns are derived from a single topic's fields.
        if mode == OutputMode::Csv {
            match topics.len() {
                1 => {}
                0 => bail!("--format=csv requires exactly one topic (--topic <NAME>)"),
                n => bail!("--format=csv supports only one topic, but {n} were supplied"),
            }
        }
        let (start, end) = args.time_range.resolve()?;
        Ok(Self {
            topics,
            start,
            end,
            mode,
            times: render::TimeRenderer::new(time_format),
        })
    }

    fn include_topic(&self, topic: &str) -> bool {
        self.topics.is_empty() || self.topics.iter().any(|included| included == topic)
    }

    fn include_time(&self, log_time: u64) -> bool {
        log_time >= self.start && self.end.is_none_or(|end| log_time < end)
    }
}

fn cat_mcap(
    sink: &mut OutputSink<impl std::io::Write>,
    mcap: &[u8],
    opts: &CatOptions,
    output_state: &mut OutputState,
) -> Result<bool> {
    let mut json_transcoders = JsonTranscoders::default();
    let mut out = MessageWriter {
        state: output_state,
        json: &mut json_transcoders,
    };
    if let Some(broken_pipe) = cat_indexed(sink, mcap, opts, &mut out)? {
        return Ok(broken_pipe);
    }
    cat_linear(sink, mcap, opts, &mut out)
}

fn cat_indexed(
    sink: &mut OutputSink<impl std::io::Write>,
    mcap: &[u8],
    opts: &CatOptions,
    out: &mut MessageWriter<'_, '_>,
) -> Result<Option<bool>> {
    let summary = match mcap::Summary::read(mcap) {
        Ok(Some(summary)) => summary,
        Ok(None) => return Ok(None),
        // A spec-valid file may repeat a channel in the summary without repeating its schema,
        // leaving the schema defined only inside a chunk. That can't be resolved from the summary
        // alone, so fall back to a linear scan, which registers in-chunk definitions as it reads.
        Err(mcap::McapError::UnknownSchema(..)) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    out.state.observe_topics(
        opts,
        summary
            .channels
            .values()
            .map(|channel| channel.topic.as_str()),
    );
    if summary.chunk_indexes.is_empty() {
        return Ok(None);
    }

    let needs_in_chunk_definitions = needs_in_chunk_definitions(&summary);
    let mut channels = mcap::read::ChannelAccumulator::from_summary(&summary);
    let mut known_channel_count = summary.channels.len();
    // When channels/schemas are defined only inside chunks (not repeated in the summary), collect
    // their definitions from every chunk up front. Collecting lazily per requested chunk would miss
    // a definition that lives in a chunk skipped by a topic or time filter (e.g. a channel defined
    // in an early chunk but referenced by messages in a later one).
    if needs_in_chunk_definitions {
        let mut definitions = parse::ChunkDefinitions::new(&mut channels);
        for chunk_index in &summary.chunk_indexes {
            definitions.collect_from_mcap(mcap, chunk_index)?;
        }
        out.state.observe_topics(
            opts,
            definitions.channels().map(|channel| channel.topic.as_str()),
        );
        known_channel_count += definitions
            .channels()
            .filter(|channel| !summary.channels.contains_key(&channel.id))
            .count();
        definitions.finish()?;
    }
    out.state
        .check_indexed_topic_discovery(&summary, known_channel_count);

    let included_topics: BTreeSet<String> = summary
        .channels
        .values()
        .filter(|channel| opts.include_topic(&channel.topic))
        .map(|channel| channel.topic.clone())
        .collect();
    if !opts.topics.is_empty() && included_topics.is_empty() && !needs_in_chunk_definitions {
        return Ok(Some(false));
    }

    let mut indexed_opts =
        mcap::sans_io::IndexedReaderOptions::new().with_order(ReadOrder::LogTime);
    if opts.start != 0 {
        indexed_opts = indexed_opts.starting_at(opts.start);
    }
    if let Some(end) = opts.end {
        indexed_opts = indexed_opts.ending_before(end);
    }
    // Reader-level topic filtering keys on `summary.channels`, so skip it when chunk-local channels
    // may exist (see `needs_in_chunk_definitions`) and let the per-message `include_topic` check
    // below filter instead, to avoid silently dropping matching chunk-local messages.
    if !opts.topics.is_empty() && !included_topics.is_empty() && !needs_in_chunk_definitions {
        indexed_opts = indexed_opts.include_topics(included_topics.iter().cloned());
    }

    let mut reader = mcap::sans_io::IndexedReader::new_with_options(&summary, indexed_opts)?;

    while let Some(event) = reader.next_event() {
        match event? {
            mcap::sans_io::IndexedReadEvent::ReadChunkRequest { offset, length } => {
                let start = offset as usize;
                let end = start
                    .checked_add(length)
                    .ok_or_else(|| anyhow::anyhow!("chunk read overflow at offset {offset}"))?;
                if end > mcap.len() {
                    anyhow::bail!("chunk read out of bounds at offset {offset} length {length}");
                }
                reader.insert_chunk_record_data(offset, &mcap[start..end])?;
            }
            mcap::sans_io::IndexedReadEvent::Message { header, data } => {
                let channel = parse::message_channel(
                    channels.get(header.channel_id),
                    header.channel_id,
                    header.sequence,
                )?;
                if !opts.include_topic(&channel.topic) {
                    continue;
                }
                let message = CatMessage {
                    channel: &channel,
                    sequence: header.sequence,
                    log_time: header.log_time,
                    publish_time: header.publish_time,
                    data,
                };
                if write_message(sink, message, opts, out)? {
                    return Ok(Some(true));
                }
            }
        }
    }

    Ok(Some(false))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemoteCatResult {
    BrokenPipe,
    Done,
    NeedsFullScan,
}

fn cat_remote_indexed(
    sink: &mut OutputSink<impl std::io::Write>,
    file: &std::path::Path,
    remote: &source::RemoteMcap,
    opts: &CatOptions,
    source_options: source::SourceOptions,
    out: &mut MessageWriter<'_, '_>,
) -> Result<RemoteCatResult> {
    let summary = remote.summary();
    let omitted_channels = remote.omitted_channels();
    out.state.observe_topics(
        opts,
        summary
            .channels
            .values()
            .map(|channel| channel.topic.as_str())
            .chain(omitted_channels.values().map(String::as_str)),
    );
    if summary.chunk_indexes.is_empty() {
        if !source_options.allow_remote_scan {
            bail!(
                "{}: remote file has no chunk index; reading messages requires opt-in; {}",
                source::redacted_display(file),
                source::remote_scan_opt_in_suffix()
            );
        }
        return Ok(RemoteCatResult::NeedsFullScan);
    }
    let has_chunks_without_message_indexes = summary
        .chunk_indexes
        .iter()
        .any(|chunk| chunk.message_index_offsets.is_empty());
    if has_chunks_without_message_indexes && !source_options.allow_remote_scan {
        bail!(
            "{}: remote file has chunk indexes without message indexes; reading messages requires opt-in; {}",
            source::redacted_display(file),
            source::remote_scan_opt_in_suffix()
        );
    }
    // The summary parser omits channels whose schema it lacks (e.g. `repeat_schemas(false)`); the
    // chunks define those, and `omitted_channels` flags them even without message indexes. Read the
    // chunk definitions only when an omitted channel's messages could be output; otherwise
    // reader-level topic filtering keeps them out, so treat them as defined.
    let needs_in_chunk_definitions = omitted_channels
        .values()
        .any(|topic| opts.include_topic(topic))
        || needs_in_chunk_definitions_beyond(summary, omitted_channels);
    let mut channels = mcap::read::ChannelAccumulator::from_summary(summary);
    let mut known_channel_count = summary.channels.len() + omitted_channels.len();

    let included_topics: BTreeSet<String> = summary
        .channels
        .values()
        .filter(|channel| opts.include_topic(&channel.topic))
        .map(|channel| channel.topic.clone())
        .collect();
    if !opts.topics.is_empty() && included_topics.is_empty() && !needs_in_chunk_definitions {
        out.state
            .check_indexed_topic_discovery(summary, known_channel_count);
        return Ok(RemoteCatResult::Done);
    }
    let planned_chunks =
        planned_chunk_reads(summary, opts, &included_topics, needs_in_chunk_definitions);
    if !planned_chunks.is_empty() && !source_options.allow_remote_scan {
        // When chunk-local definitions must be collected, every chunk is read up front (a
        // definition can live in a chunk the filter would otherwise skip), so size the warning from
        // the full set rather than the filtered plan to avoid under-quoting the bytes fetched.
        let (chunk_count, compressed_bytes) = if needs_in_chunk_definitions {
            (
                summary.chunk_indexes.len(),
                summary
                    .chunk_indexes
                    .iter()
                    .map(|chunk| chunk.compressed_size)
                    .sum::<u64>(),
            )
        } else {
            (
                planned_chunks.len(),
                planned_chunks
                    .iter()
                    .map(|chunk| chunk.compressed_size)
                    .sum::<u64>(),
            )
        };
        bail!(
            "{}: remote cat would read {} message chunks ({} compressed); {}",
            source::redacted_display(file),
            chunk_count,
            render::human_bytes(compressed_bytes),
            source::remote_scan_opt_in_suffix()
        );
    }

    // When channels/schemas are defined only inside chunks, fetch every chunk once up front to
    // collect their definitions, caching the compressed data so the indexed read below doesn't
    // re-fetch. Lazy per-chunk collection would miss a definition in a chunk skipped by a topic or
    // time filter. The remote-scan gate above already required opt-in to reach here.
    let mut chunk_data_cache: HashMap<u64, Vec<u8>> = HashMap::new();
    if needs_in_chunk_definitions && !planned_chunks.is_empty() {
        let mut definitions = parse::ChunkDefinitions::new(&mut channels);
        for chunk_index in &summary.chunk_indexes {
            let chunk_len = usize::try_from(chunk_index.chunk_length).with_context(|| {
                format!(
                    "chunk length out of range for this platform: {}",
                    chunk_index.chunk_length
                )
            })?;
            let chunk = remote.read_range(chunk_index.chunk_start_offset, chunk_len)?;
            definitions.collect_from_record_bytes(&chunk)?;
            let data_offset = chunk_index.compressed_data_offset()?;
            let compressed_start = usize::try_from(data_offset - chunk_index.chunk_start_offset)
                .with_context(|| {
                    format!("chunk data offset out of range for this platform: {data_offset}")
                })?;
            let compressed = chunk
                .get(compressed_start..)
                .ok_or_else(|| anyhow::anyhow!("chunk data out of bounds at offset {data_offset}"))?
                .to_vec();
            chunk_data_cache.insert(data_offset, compressed);
        }
        out.state.observe_topics(
            opts,
            definitions.channels().map(|channel| channel.topic.as_str()),
        );
        known_channel_count += definitions
            .channels()
            .filter(|channel| {
                !summary.channels.contains_key(&channel.id)
                    && !omitted_channels.contains_key(&channel.id)
            })
            .count();
        definitions.finish()?;
    }
    out.state
        .check_indexed_topic_discovery(summary, known_channel_count);

    let mut indexed_opts =
        mcap::sans_io::IndexedReaderOptions::new().with_order(ReadOrder::LogTime);
    if opts.start != 0 {
        indexed_opts = indexed_opts.starting_at(opts.start);
    }
    if let Some(end) = opts.end {
        indexed_opts = indexed_opts.ending_before(end);
    }
    // Reader-level topic filtering keys on `summary.channels`, so skip it when chunk-local channels
    // may exist (see `needs_in_chunk_definitions`) and let the per-message `include_topic` check
    // below filter instead, to avoid silently dropping matching chunk-local messages.
    if !opts.topics.is_empty() && !included_topics.is_empty() && !needs_in_chunk_definitions {
        indexed_opts = indexed_opts.include_topics(included_topics.iter().cloned());
    }

    let mut reader = mcap::sans_io::IndexedReader::new_with_options(summary, indexed_opts)?;
    while let Some(event) = reader.next_event() {
        match event? {
            mcap::sans_io::IndexedReadEvent::ReadChunkRequest { offset, length } => {
                if let Some(cached) = chunk_data_cache.get(&offset) {
                    let compressed = cached.get(..length).ok_or_else(|| {
                        anyhow::anyhow!(
                            "chunk read out of bounds at offset {offset} length {length}"
                        )
                    })?;
                    reader.insert_chunk_record_data(offset, compressed)?;
                } else {
                    let chunk = remote.read_range(offset, length)?;
                    reader.insert_chunk_record_data(offset, &chunk)?;
                }
            }
            mcap::sans_io::IndexedReadEvent::Message { header, data } => {
                let channel = parse::message_channel(
                    channels.get(header.channel_id),
                    header.channel_id,
                    header.sequence,
                )?;
                if !opts.include_topic(&channel.topic) {
                    continue;
                }
                let message = CatMessage {
                    channel: &channel,
                    sequence: header.sequence,
                    log_time: header.log_time,
                    publish_time: header.publish_time,
                    data,
                };
                if write_message(sink, message, opts, out)? {
                    return Ok(RemoteCatResult::BrokenPipe);
                }
            }
        }
    }

    Ok(RemoteCatResult::Done)
}

/// Returns whether chunk definitions must be read before indexed iteration.
///
/// When true, callers must (a) collect in-chunk definitions before resolving messages, and (b) skip
/// reader-level topic filtering -- which keys on `summary.channels` only -- and filter per message
/// instead, otherwise a chunk-local channel matching a topic filter would be silently dropped.
///
/// The standard writer repeats all channels or none, but `repeat_schemas(false)` repeats channels
/// without their schemas, and files from other tools may repeat definitions partially, so the mixed
/// case is a real layout rather than a corrupt file.
fn needs_in_chunk_definitions(summary: &mcap::Summary) -> bool {
    needs_in_chunk_definitions_beyond(summary, &BTreeMap::new())
}

/// [`needs_in_chunk_definitions`] with the channels in `defined_elsewhere` (by id) counted as
/// defined: channels the caller knows about but has kept out of `summary.channels`, and whose
/// messages cannot reach the output, so only other chunk-local channels force the definition pass.
fn needs_in_chunk_definitions_beyond(
    summary: &mcap::Summary,
    defined_elsewhere: &BTreeMap<u16, String>,
) -> bool {
    if !summary.chunk_indexes.is_empty()
        && summary.channels.is_empty()
        && defined_elsewhere.is_empty()
    {
        return true;
    }
    summary.chunk_indexes.iter().any(|chunk| {
        chunk.message_index_offsets.keys().any(|channel_id| {
            !summary.channels.contains_key(channel_id)
                && !defined_elsewhere.contains_key(channel_id)
        })
    })
}

// Keep this planner conservative: it intentionally mirrors IndexedReader chunk filtering as an
// upper bound so the remote-scan gate fires before any possible chunk payload fetch.
fn planned_chunk_reads<'a>(
    summary: &'a mcap::Summary,
    opts: &CatOptions,
    included_topics: &BTreeSet<String>,
    needs_in_chunk_definitions: bool,
) -> Vec<&'a mcap::records::ChunkIndex> {
    let channel_ids: BTreeSet<u16> = if opts.topics.is_empty() || needs_in_chunk_definitions {
        BTreeSet::new()
    } else {
        summary
            .channels
            .iter()
            .filter(|(_, channel)| included_topics.contains(&channel.topic))
            .map(|(id, _)| *id)
            .collect()
    };

    summary
        .chunk_indexes
        .iter()
        .filter(|chunk| {
            if opts.start != 0 && chunk.message_end_time < opts.start {
                return false;
            }
            if let Some(end) = opts.end {
                if chunk.message_start_time >= end {
                    return false;
                }
            }
            if channel_ids.is_empty() {
                return true;
            }
            if chunk.message_index_offsets.is_empty() {
                return true;
            }
            chunk
                .message_index_offsets
                .keys()
                .any(|channel_id| channel_ids.contains(channel_id))
        })
        .collect()
}

fn cat_linear(
    sink: &mut OutputSink<impl std::io::Write>,
    mcap: &[u8],
    opts: &CatOptions,
    out: &mut MessageWriter<'_, '_>,
) -> Result<bool> {
    // Scan records (including those inside chunks) so we see channel definitions even for topics
    // with no messages in the requested time range.
    let mut reader = mcap::sans_io::LinearReader::new();
    let mut remaining = mcap;
    let mut channels = mcap::read::ChannelAccumulator::default();

    while let Some(event) = reader.next_event() {
        match event? {
            mcap::sans_io::LinearReadEvent::ReadRequest(need) => {
                let take = need.min(remaining.len());
                reader.insert(take).copy_from_slice(&remaining[..take]);
                reader.notify_read(take);
                remaining = &remaining[take..];
            }
            mcap::sans_io::LinearReadEvent::Record { data, opcode } => {
                let record = mcap::parse_record(opcode, data)?;
                if handle_linear_record(sink, record, opts, &mut channels, out)? {
                    return Ok(true);
                }
            }
        }
    }

    Ok(false)
}

fn cat_streaming(
    sink: &mut OutputSink<impl std::io::Write>,
    mut source: impl std::io::Read,
    opts: &CatOptions,
    output_state: &mut OutputState,
) -> Result<bool> {
    let mut reader = mcap::sans_io::LinearReader::new();
    let mut channels = mcap::read::ChannelAccumulator::default();
    let mut json_transcoders = JsonTranscoders::default();
    let mut out = MessageWriter {
        state: output_state,
        json: &mut json_transcoders,
    };

    while let Some(event) = reader.next_event() {
        match event? {
            mcap::sans_io::LinearReadEvent::ReadRequest(need) => {
                let read = source
                    .read(reader.insert(need))
                    .context("failed to read input from stdin")?;
                reader.notify_read(read);
            }
            mcap::sans_io::LinearReadEvent::Record { data, opcode } => {
                let record = mcap::parse_record(opcode, data)?;
                if handle_linear_record(sink, record, opts, &mut channels, &mut out)? {
                    return Ok(true);
                }
            }
        }
    }

    Ok(false)
}

fn handle_linear_record(
    sink: &mut OutputSink<impl std::io::Write>,
    record: mcap::records::Record<'_>,
    opts: &CatOptions,
    channels: &mut mcap::read::ChannelAccumulator<'static>,
    out: &mut MessageWriter<'_, '_>,
) -> Result<bool> {
    match record {
        mcap::records::Record::Schema { header, data } => {
            channels
                .add_schema_from_slice(header, &data)
                .context(parse::INVALID_DEFINITION_HINT)?;
        }
        mcap::records::Record::Channel(channel) => {
            out.state.observe_topics(opts, [channel.topic.as_str()]);
            channels
                .add_channel(channel)
                .context(parse::INVALID_DEFINITION_HINT)?;
        }
        mcap::records::Record::Message { header, data } => {
            if !opts.include_time(header.log_time) {
                return Ok(false);
            }

            let channel = parse::message_channel(
                channels.get(header.channel_id),
                header.channel_id,
                header.sequence,
            )?;

            if !opts.include_topic(&channel.topic) {
                return Ok(false);
            }

            let message = CatMessage {
                channel: &channel,
                sequence: header.sequence,
                log_time: header.log_time,
                publish_time: header.publish_time,
                data: data.as_ref(),
            };
            return write_message(sink, message, opts, out);
        }
        _ => {}
    }

    Ok(false)
}

struct CatMessage<'a, 'schema, 'data> {
    channel: &'a mcap::Channel<'schema>,
    sequence: u32,
    log_time: u64,
    publish_time: u64,
    data: &'data [u8],
}

/// Destination for `cat` output. Text and ndjson wrap the underlying sink in a `BufWriter`; CSV
/// uses `csv::Writer`, which is already buffered.
enum OutputSink<W: std::io::Write> {
    Plain(std::io::BufWriter<W>),
    /// Boxed so the enum stays compact: `csv::Writer` is much larger than `BufWriter`.
    Csv(Box<csv::Writer<W>>),
}

impl<W: std::io::Write> OutputSink<W> {
    fn plain(&mut self) -> &mut std::io::BufWriter<W> {
        match self {
            Self::Plain(writer) => writer,
            Self::Csv(_) => unreachable!("plain output requested with CSV sink"),
        }
    }

    fn csv(&mut self) -> &mut csv::Writer<W> {
        match self {
            Self::Csv(writer) => writer,
            Self::Plain(_) => unreachable!("CSV output requested with plain sink"),
        }
    }
}

/// Shares the invocation's output state and the per-file JSON transcoders across read paths.
struct MessageWriter<'output, 'json> {
    state: &'output mut OutputState,
    json: &'json mut JsonTranscoders,
}

fn write_message(
    sink: &mut OutputSink<impl std::io::Write>,
    message: CatMessage<'_, '_, '_>,
    opts: &CatOptions,
    out: &mut MessageWriter<'_, '_>,
) -> Result<bool> {
    match opts.mode {
        OutputMode::Json => write_json_message(sink.plain(), &opts.times, message, out.json),
        OutputMode::Csv => write_csv_message(sink.csv(), &opts.times, message, out),
        OutputMode::Fields => {
            let schema_name = message
                .channel
                .schema
                .as_ref()
                .map(|schema| schema.name.as_str())
                .unwrap_or("no schema");
            write_message_fields(
                sink.plain(),
                &opts.times,
                message.log_time,
                &message.channel.topic,
                schema_name,
                message.data,
                MESSAGE_PREVIEW_LEN,
            )
        }
    }
}

/// Per-invocation output state. The CSV header is derived from the first message, so column memory
/// is O(1) in the number of messages; fields present only in later messages are dropped and
/// reported (see `dropped_extra_columns`) rather than requiring a full pre-scan.
///
/// Which message is "first" depends on read order (log-time order for indexed reads vs. file order
/// for streaming/non-indexed reads), so for variable-shape data the derived column set can differ
/// across input sources.
#[derive(Debug, Default)]
struct OutputState {
    header: Option<Vec<String>>,
    /// Payload column names in the header, cached when the header is first built so
    /// the per-row extra-column check does not rebuild the set on every message.
    known_columns: HashSet<String>,
    dropped_extra_columns: bool,
    /// Set when a message flattens to duplicate column names (e.g. `{"a.b":1,"a":{"b":2}}`, or a
    /// payload field named like a metadata column), which drops one value. Drives the same exit-3
    /// warning path as dropped columns.
    colliding_columns: bool,
    /// Distinguishes an absent CSV topic from a known topic with no messages in the time range.
    csv_topic_seen: bool,
    /// Only literal comma-bearing arguments are candidates for the alias migration hint.
    missing_comma_topics: BTreeSet<String>,
    /// An indexed input might contain channels outside the definitions we read.
    incomplete_topic_discovery: bool,
}

impl OutputState {
    fn observe_topics<'a>(&mut self, opts: &CatOptions, topics: impl IntoIterator<Item = &'a str>) {
        let csv_topic = opts
            .topics
            .first()
            .filter(|_| opts.mode == OutputMode::Csv && !self.csv_topic_seen)
            .map(String::as_str);
        if csv_topic.is_none() && self.missing_comma_topics.is_empty() {
            return;
        }
        for name in topics {
            self.csv_topic_seen |= csv_topic == Some(name);
            self.missing_comma_topics.remove(name);
        }
    }

    fn check_indexed_topic_discovery(
        &mut self,
        summary: &mcap::Summary,
        known_channel_count: usize,
    ) {
        // A summary may repeat only some channel definitions. Use the existing statistics to
        // prove completeness, since unread chunks may define channels with no indexed messages.
        if !self.missing_comma_topics.is_empty()
            && !summary
                .stats
                .as_ref()
                .is_some_and(|stats| stats.channel_count as usize == known_channel_count)
        {
            self.incomplete_topic_discovery = true;
        }
    }

    /// Whether any columns were dropped (missing from the first-message header, or lost to a
    /// name collision), which the CLI reports as an exit-3 warning.
    fn outcome(&self) -> CommandOutcome {
        if self.dropped_extra_columns || self.colliding_columns {
            CommandOutcome::Warnings
        } else {
            CommandOutcome::Success
        }
    }
}

fn write_csv_message(
    csv_writer: &mut csv::Writer<impl std::io::Write>,
    times: &render::TimeRenderer,
    message: CatMessage<'_, '_, '_>,
    out: &mut MessageWriter<'_, '_>,
) -> Result<bool> {
    let value = out.json.decode_value(message.channel, message.data)?;
    // Objects flatten to their bare field names, but a top-level scalar or array has
    // no field name, which would yield an empty or bare-numeric column. Name the
    // payload `data` in that case, mirroring how `--format=ndjson` labels it.
    let root_prefix = if value.is_object() { "" } else { "data" };
    let mut fields: Vec<(String, String)> = Vec::new();
    flatten_value(root_prefix, &value, &mut fields);

    // Build a lookup for filling row cells and detecting extra columns. Keys keep
    // their first occurrence's value, matching the deduplicated header order below.
    // A key seen more than once means two payload fields flattened to the same
    // column, which drops a value (data loss reported below).
    let mut field_values: HashMap<&str, &str> = HashMap::with_capacity(fields.len());
    let mut colliding_columns = false;
    for (key, value) in &fields {
        // A payload field named like a metadata column can't get a distinct header, so it is
        // dropped rather than emitted as a duplicate column (reported as data loss below).
        if CSV_PREFIX_COLUMNS.contains(&key.as_str()) {
            colliding_columns = true;
            continue;
        }
        match field_values.entry(key.as_str()) {
            std::collections::hash_map::Entry::Occupied(_) => colliding_columns = true,
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(value.as_str());
            }
        }
    }

    let output_state = &mut *out.state;
    let write_header = output_state.header.is_none();
    if write_header {
        let mut header: Vec<String> = CSV_PREFIX_COLUMNS.iter().map(|s| s.to_string()).collect();
        // Seed with the metadata columns so payload fields sharing their names are skipped, then
        // dedupe in first-occurrence order with a HashSet to stay O(n): arrays can contribute
        // thousands of columns, so a linear scan per key would be O(n^2).
        let mut seen: HashSet<&str> = CSV_PREFIX_COLUMNS.into_iter().collect();
        for (key, _) in &fields {
            if seen.insert(key.as_str()) {
                header.push(key.clone());
            }
        }
        output_state.known_columns = header[3..].iter().cloned().collect();
        output_state.header = Some(header);
    }
    let header = output_state.header.as_ref().expect("header set above");
    // Follow the ndjson pattern: render log_time/publish_time with the shared time formatter so
    // CSV honors --time-format (auto -> RFC3339, like the machine-facing JSON output). The CSV
    // writer applies its own quoting, so use the unquoted machine string.
    let log_time = times.format_machine(message.log_time);
    let publish_time = times.format_machine(message.publish_time);
    let sequence = message.sequence.to_string();
    let mut record: Vec<&str> = Vec::with_capacity(header.len());
    record.push(&log_time);
    record.push(&publish_time);
    record.push(&sequence);
    for column in &header[3..] {
        record.push(field_values.get(column.as_str()).copied().unwrap_or(""));
    }

    if write_header && csv_result_to_broken_pipe(csv_writer.write_record(header))? {
        return Ok(true);
    }
    if csv_result_to_broken_pipe(csv_writer.write_record(&record))? {
        return Ok(true);
    }

    if !output_state.dropped_extra_columns
        && field_values
            .keys()
            .any(|key| !output_state.known_columns.contains(*key))
    {
        warn!(
            "CSV rows for topic {} have fields absent from the header derived from the first message; extra columns are dropped",
            message.channel.topic
        );
        output_state.dropped_extra_columns = true;
    }

    if !output_state.colliding_columns && colliding_columns {
        warn!(
            "CSV rows for topic {} flatten to colliding column names; duplicate columns are dropped",
            message.channel.topic
        );
        output_state.colliding_columns = true;
    }

    Ok(false)
}

/// Flattens a decoded message into dot-notated scalar columns, appending
/// `(column, value)` pairs in traversal order. Objects recurse with
/// `parent.child` (serde_json's default alphabetical key order), arrays with
/// `parent.0`, `parent.1`, … in ascending index order, and scalars become
/// strings (null -> empty). Preserving traversal order keeps array columns
/// sorted numerically (`foo.9`, `foo.10`, `foo.11`) instead of
/// lexicographically.
fn flatten_value(prefix: &str, value: &serde_json::Value, out: &mut Vec<(String, String)>) {
    use serde_json::Value;
    let child_key = |segment: &str| {
        if prefix.is_empty() {
            segment.to_string()
        } else {
            format!("{prefix}.{segment}")
        }
    };
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                flatten_value(&child_key(key), child, out);
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                flatten_value(&child_key(&index.to_string()), child, out);
            }
        }
        Value::Null => {
            out.push((prefix.to_string(), String::new()));
        }
        Value::Bool(value) => {
            out.push((prefix.to_string(), value.to_string()));
        }
        Value::Number(value) => {
            out.push((prefix.to_string(), value.to_string()));
        }
        Value::String(value) => {
            out.push((prefix.to_string(), value.clone()));
        }
    }
}

fn write_message_fields(
    writer: &mut impl std::io::Write,
    times: &render::TimeRenderer,
    log_time: u64,
    topic: &str,
    schema_name: &str,
    data: &[u8],
    max_preview_bytes: usize,
) -> Result<bool> {
    let result: io::Result<()> = (|| {
        times.write(writer, log_time)?;
        write!(writer, " {} [{}] ", topic, schema_name)?;
        write_payload_preview(writer, data, max_preview_bytes)?;
        writeln!(writer)
    })();
    io_result_to_broken_pipe(result)
}

fn write_json_message(
    writer: &mut impl std::io::Write,
    times: &render::TimeRenderer,
    message: CatMessage<'_, '_, '_>,
    json_transcoders: &mut JsonTranscoders,
) -> Result<bool> {
    let encoded_data = json_transcoders.encode(message.channel, message.data)?;
    // Escaping keeps JSON valid for topics containing quotes or backslashes.
    let topic = serde_json::to_string(&message.channel.topic).context("failed to encode topic")?;
    let sequence = message.sequence;
    // Timestamps are always JSON strings (never bare numbers) to avoid float/int precision loss;
    // `write_json` emits them straight into the writer (see `TimeRenderer::write_json`).
    let result: io::Result<()> = (|| {
        write!(
            writer,
            "{{\"topic\":{topic},\"sequence\":{sequence},\"log_time\":"
        )?;
        times.write_json(writer, message.log_time)?;
        writer.write_all(b",\"publish_time\":")?;
        times.write_json(writer, message.publish_time)?;
        writer.write_all(b",\"data\":")?;
        writer.write_all(encoded_data.as_ref())?;
        writer.write_all(b"}\n")
    })();
    io_result_to_broken_pipe(result)
}

fn io_result_to_broken_pipe(result: io::Result<()>) -> Result<bool> {
    match result {
        Ok(()) => Ok(false),
        Err(err) if err.kind() == io::ErrorKind::BrokenPipe => Ok(true),
        Err(err) => Err(err.into()),
    }
}

fn csv_result_to_broken_pipe(result: csv::Result<()>) -> Result<bool> {
    match result {
        Ok(()) => Ok(false),
        Err(err) => {
            if let csv::ErrorKind::Io(io_err) = err.kind() {
                if io_err.kind() == io::ErrorKind::BrokenPipe {
                    return Ok(true);
                }
            }
            Err(err.into())
        }
    }
}

fn flush_or_ignore_broken_pipe(sink: &mut OutputSink<impl std::io::Write>) -> Result<()> {
    let result = match sink {
        OutputSink::Plain(writer) => writer.flush(),
        OutputSink::Csv(writer) => writer.flush(),
    };
    if let Err(err) = result {
        if err.kind() == io::ErrorKind::BrokenPipe {
            return Ok(());
        }
        return Err(err.into());
    }
    Ok(())
}

#[derive(Default)]
struct JsonTranscoders {
    protobuf_descriptors: HashMap<u16, MessageDescriptor>,
    ros1_transcoders: HashMap<u16, Ros1MessageDef>,
}

impl JsonTranscoders {
    fn encode<'a>(&mut self, channel: &mcap::Channel<'_>, data: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        // Dispatch on message encoding: for ros1/protobuf it implies the schema encoding needed to
        // decode; json messages are already JSON, with or without a jsonschema.
        match channel.message_encoding.as_str() {
            "json" => Ok(Cow::Borrowed(data)),
            "protobuf" => {
                let schema = channel.schema.as_ref().with_context(|| {
                    format!("protobuf message on {} has no schema to decode", channel.topic)
                })?;
                let descriptor = match self.protobuf_descriptors.get(&schema.id) {
                    Some(descriptor) => descriptor.clone(),
                    None => {
                        let pool = DescriptorPool::decode(schema.data.as_ref())
                            .context("failed to build file descriptor set")?;
                        let descriptor = pool.get_message_by_name(&schema.name).ok_or_else(|| {
                            anyhow::anyhow!("failed to find descriptor: {}", schema.name)
                        })?;
                        self.protobuf_descriptors
                            .insert(schema.id, descriptor.clone());
                        descriptor
                    }
                };
                let message = DynamicMessage::decode(descriptor, data)
                    .context("failed to parse message")?;
                let mut serializer = serde_json::Serializer::new(Vec::new());
                message
                    .serialize_with_options(&mut serializer, &PROTOBUF_SERIALIZE_OPTIONS)
                    .context("failed to marshal message")?;
                Ok(Cow::Owned(serializer.into_inner()))
            }
            "ros1" => {
                let schema = channel.schema.as_ref().with_context(|| {
                    format!("ros1 message on {} has no schema to decode", channel.topic)
                })?;
                let transcoder = match self.ros1_transcoders.get(&schema.id) {
                    Some(transcoder) => transcoder,
                    None => {
                        let transcoder = Ros1MessageDef::parse(&schema.name, schema.data.as_ref())
                            .with_context(|| {
                                format!("failed to build transcoder for {}", channel.topic)
                            })?;
                        self.ros1_transcoders.insert(schema.id, transcoder);
                        self.ros1_transcoders
                            .get(&schema.id)
                            .expect("transcoder was just inserted")
                    }
                };
                let json = transcoder
                    .transcode(data)
                    .with_context(|| format!("failed to transcode {} record on {}", schema.name, channel.topic))?;
                Ok(Cow::Owned(json))
            }
            encoding => bail!(
                "decoded output only supported for ros1, protobuf, and json message encodings; found: {encoding}"
            ),
        }
    }

    /// Decodes a message into a `serde_json::Value` by reusing the JSON encoder,
    /// so CSV output supports the same encodings as `--format=ndjson`.
    fn decode_value(
        &mut self,
        channel: &mcap::Channel<'_>,
        data: &[u8],
    ) -> Result<serde_json::Value> {
        let encoded = self.encode(channel, data)?;
        serde_json::from_slice(encoded.as_ref())
            .context("failed to parse decoded message as JSON for CSV output")
    }
}

#[derive(Debug, Clone)]
struct Ros1MessageDef {
    root_type: String,
    definitions: HashMap<String, Ros1Definition>,
}

#[derive(Debug, Clone)]
struct Ros1Definition {
    package: String,
    fields: Vec<Ros1Field>,
}

#[derive(Debug, Clone)]
struct Ros1Field {
    field_type: Ros1FieldType,
    name: String,
}

#[derive(Debug, Clone)]
struct Ros1FieldType {
    base: String,
    array: Option<Option<usize>>,
}

impl Ros1MessageDef {
    fn parse(root_type: &str, data: &[u8]) -> Result<Self> {
        let schema = std::str::from_utf8(data).context("schema data is not utf8")?;
        let mut definitions = HashMap::<String, Ros1Definition>::new();
        let mut current_type = root_type.to_string();
        definitions.insert(current_type.clone(), Ros1Definition::new(&current_type));

        for line in schema.lines() {
            let line = line.trim();
            if line.starts_with("MSG:") {
                current_type =
                    normalize_ros1_type(line.trim_start_matches("MSG:").trim(), root_type);
                definitions
                    .entry(current_type.clone())
                    .or_insert_with(|| Ros1Definition::new(&current_type));
                continue;
            }
            if line.starts_with('=') {
                continue;
            }
            let Some(field) = parse_ros1_field(line) else {
                continue;
            };
            definitions
                .entry(current_type.clone())
                .or_insert_with(|| Ros1Definition::new(&current_type))
                .fields
                .push(field);
        }

        Ok(Self {
            root_type: root_type.to_string(),
            definitions,
        })
    }

    fn transcode(&self, data: &[u8]) -> Result<Vec<u8>> {
        let mut cursor = 0usize;
        let mut out = Vec::new();
        self.write_message(&mut out, &self.root_type, data, &mut cursor)?;
        Ok(out)
    }

    fn write_message(
        &self,
        out: &mut Vec<u8>,
        type_name: &str,
        data: &[u8],
        cursor: &mut usize,
    ) -> Result<()> {
        let definition = self
            .definitions
            .get(type_name)
            .ok_or_else(|| anyhow::anyhow!("unknown ROS1 message type {type_name}"))?;
        out.push(b'{');
        for (index, field) in definition.fields.iter().enumerate() {
            if index > 0 {
                out.push(b',');
            }
            serde_json::to_writer(&mut *out, &field.name)?;
            out.push(b':');
            self.write_value(out, &definition.package, &field.field_type, data, cursor)?;
        }
        out.push(b'}');
        Ok(())
    }

    fn write_value(
        &self,
        out: &mut Vec<u8>,
        package: &str,
        field_type: &Ros1FieldType,
        data: &[u8],
        cursor: &mut usize,
    ) -> Result<()> {
        if let Some(array_len) = field_type.array {
            let len = match array_len {
                Some(len) => len,
                None => read_u32(data, cursor)? as usize,
            };
            out.push(b'[');
            for index in 0..len {
                if index > 0 {
                    out.push(b',');
                }
                self.write_single_value(out, package, &field_type.base, data, cursor)?;
            }
            out.push(b']');
            return Ok(());
        }

        self.write_single_value(out, package, &field_type.base, data, cursor)
    }

    fn write_single_value(
        &self,
        out: &mut Vec<u8>,
        package: &str,
        base_type: &str,
        data: &[u8],
        cursor: &mut usize,
    ) -> Result<()> {
        match base_type {
            "bool" => out.extend_from_slice(if read_u8(data, cursor)? == 0 {
                b"false"
            } else {
                b"true"
            }),
            "int8" | "byte" => write!(out, "{}", read_i8(data, cursor)?)?,
            "uint8" | "char" => write!(out, "{}", read_u8(data, cursor)?)?,
            "int16" => write!(out, "{}", read_i16(data, cursor)?)?,
            "uint16" => write!(out, "{}", read_u16(data, cursor)?)?,
            "int32" => write!(out, "{}", read_i32(data, cursor)?)?,
            "uint32" => write!(out, "{}", read_u32(data, cursor)?)?,
            "int64" => write!(out, "{}", read_i64(data, cursor)?)?,
            "uint64" => write!(out, "{}", read_u64(data, cursor)?)?,
            "float32" => write_ros1_float(out, read_f32(data, cursor)? as f64)?,
            "float64" => write_ros1_float(out, read_f64(data, cursor)?)?,
            "string" => {
                let len = read_u32(data, cursor)? as usize;
                let bytes = read_exact(data, cursor, len)?;
                let value = String::from_utf8_lossy(bytes);
                serde_json::to_writer(&mut *out, value.as_ref())?;
            }
            "time" => {
                let sec = read_u32(data, cursor)? as u64;
                let nsec = read_u32(data, cursor)? as u64;
                write!(out, "{sec}.{nsec:09}")?;
            }
            "duration" => {
                let sec = read_i32(data, cursor)?;
                let nsec = read_i32(data, cursor)?;
                write_signed_decimal_time(out, sec, nsec)?;
            }
            nested_type => {
                let resolved = resolve_ros1_type(package, nested_type);
                self.write_message(out, &resolved, data, cursor)?;
            }
        }
        Ok(())
    }
}

impl Ros1Definition {
    fn new(type_name: &str) -> Self {
        let package = type_name
            .split_once('/')
            .map(|(package, _)| package.to_string())
            .unwrap_or_default();
        Self {
            package,
            fields: Vec::new(),
        }
    }
}

fn normalize_ros1_type(type_name: &str, root_type: &str) -> String {
    if type_name.contains('/') {
        type_name.to_string()
    } else {
        resolve_ros1_type(
            root_type
                .split_once('/')
                .map(|(package, _)| package)
                .unwrap_or(""),
            type_name,
        )
    }
}

fn resolve_ros1_type(package: &str, type_name: &str) -> String {
    if type_name.contains('/') {
        type_name.to_string()
    } else if type_name == "Header" {
        "std_msgs/Header".to_string()
    } else {
        format!("{package}/{type_name}")
    }
}

fn parse_ros1_field(line: &str) -> Option<Ros1Field> {
    let line = line
        .split_once('#')
        .map(|(prefix, _)| prefix)
        .unwrap_or(line)
        .trim();
    if line.is_empty() || line.contains('=') {
        return None;
    }
    let mut parts = line.split_whitespace();
    let type_token = parts.next()?;
    let name = parts.next()?.to_string();
    Some(Ros1Field {
        field_type: parse_ros1_field_type(type_token),
        name,
    })
}

fn parse_ros1_field_type(type_token: &str) -> Ros1FieldType {
    if let Some(array_start) = type_token.find('[') {
        let base = strip_bound(&type_token[..array_start]).to_string();
        let Some(array_end) = type_token[array_start + 1..]
            .find(']')
            .map(|relative| array_start + 1 + relative)
        else {
            return Ros1FieldType { base, array: None };
        };
        let array_suffix = &type_token[array_start + 1..array_end];
        let array = if array_suffix.is_empty() || array_suffix.starts_with("<=") {
            Some(None)
        } else {
            Some(array_suffix.parse::<usize>().ok())
        };
        Ros1FieldType { base, array }
    } else {
        Ros1FieldType {
            base: strip_bound(type_token).to_string(),
            array: None,
        }
    }
}

fn strip_bound(type_token: &str) -> &str {
    type_token
        .split_once("<=")
        .map(|(base, _)| base)
        .unwrap_or(type_token)
}

fn write_ros1_float(writer: &mut impl std::io::Write, value: f64) -> std::io::Result<()> {
    if value.is_nan() {
        writer.write_all(br#""NaN""#)
    } else if value == f64::INFINITY {
        writer.write_all(br#""Infinity""#)
    } else if value == f64::NEG_INFINITY {
        writer.write_all(br#""-Infinity""#)
    } else {
        serde_json::to_writer(writer, &value)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        Ok(())
    }
}

fn write_signed_decimal_time(
    writer: &mut impl std::io::Write,
    seconds: i32,
    nanos: i32,
) -> std::io::Result<()> {
    let total_nanos = seconds as i128 * 1_000_000_000i128 + nanos as i128;
    let sign = if total_nanos < 0 { "-" } else { "" };
    let abs = total_nanos.abs();
    write!(
        writer,
        "{sign}{}.{:09}",
        abs / 1_000_000_000,
        abs % 1_000_000_000
    )
}

fn read_exact<'a>(data: &'a [u8], cursor: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| anyhow::anyhow!("ROS1 cursor overflow"))?;
    let slice = data
        .get(*cursor..end)
        .ok_or_else(|| anyhow::anyhow!("ROS1 message ended unexpectedly"))?;
    *cursor = end;
    Ok(slice)
}

fn read_u8(data: &[u8], cursor: &mut usize) -> Result<u8> {
    Ok(read_exact(data, cursor, 1)?[0])
}

fn read_i8(data: &[u8], cursor: &mut usize) -> Result<i8> {
    Ok(read_u8(data, cursor)? as i8)
}

fn read_u16(data: &[u8], cursor: &mut usize) -> Result<u16> {
    Ok(u16::from_le_bytes(read_exact(data, cursor, 2)?.try_into()?))
}

fn read_i16(data: &[u8], cursor: &mut usize) -> Result<i16> {
    Ok(i16::from_le_bytes(read_exact(data, cursor, 2)?.try_into()?))
}

fn read_u32(data: &[u8], cursor: &mut usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read_exact(data, cursor, 4)?.try_into()?))
}

fn read_i32(data: &[u8], cursor: &mut usize) -> Result<i32> {
    Ok(i32::from_le_bytes(read_exact(data, cursor, 4)?.try_into()?))
}

fn read_u64(data: &[u8], cursor: &mut usize) -> Result<u64> {
    Ok(u64::from_le_bytes(read_exact(data, cursor, 8)?.try_into()?))
}

fn read_i64(data: &[u8], cursor: &mut usize) -> Result<i64> {
    Ok(i64::from_le_bytes(read_exact(data, cursor, 8)?.try_into()?))
}

fn read_f32(data: &[u8], cursor: &mut usize) -> Result<f32> {
    Ok(f32::from_le_bytes(read_exact(data, cursor, 4)?.try_into()?))
}

fn read_f64(data: &[u8], cursor: &mut usize) -> Result<f64> {
    Ok(f64::from_le_bytes(read_exact(data, cursor, 8)?.try_into()?))
}

fn write_payload_preview(
    writer: &mut impl std::io::Write,
    data: &[u8],
    max_bytes: usize,
) -> std::io::Result<()> {
    let preview = if data.len() > max_bytes {
        &data[..max_bytes]
    } else {
        data
    };

    write!(writer, "[")?;
    for (idx, byte) in preview.iter().enumerate() {
        if idx > 0 {
            write!(writer, " ")?;
        }
        write!(writer, "{byte}")?;
    }
    write!(writer, "]")?;

    if data.len() > max_bytes {
        write!(writer, "...")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        borrow::Cow,
        collections::{BTreeMap, BTreeSet},
        io::{Cursor, Read, Write},
        net::TcpListener,
        path::Path,
        sync::{Arc, Mutex},
        thread,
    };

    use super::{
        cat_indexed, cat_mcap, cat_streaming, flush_or_ignore_broken_pipe,
        needs_in_chunk_definitions, parse_ros1_field_type, planned_chunk_reads,
        write_message_fields, write_payload_preview, write_ros1_float, write_signed_decimal_time,
        CatOptions, JsonTranscoders, MessageWriter, OutputMode, OutputSink, OutputState,
        Ros1MessageDef, MESSAGE_PREVIEW_LEN,
    };
    use crate::cli::{CatCommand, CatFormat, TimeFormat};
    use crate::render;
    use std::io::BufWriter;

    /// Runs `f` with a buffered plain sink and returns flushed stdout bytes.
    fn capture_plain<T>(
        f: impl FnOnce(&mut OutputSink<&mut Vec<u8>>) -> anyhow::Result<T>,
    ) -> anyhow::Result<(T, Vec<u8>)> {
        let mut out = Vec::new();
        let value = {
            let mut sink = OutputSink::Plain(BufWriter::new(&mut out));
            let value = f(&mut sink)?;
            flush_or_ignore_broken_pipe(&mut sink)?;
            value
        };
        Ok((value, out))
    }

    /// Runs `f` with a `csv::Writer` sink and returns flushed stdout bytes.
    fn capture_csv<T>(
        f: impl FnOnce(&mut OutputSink<&mut Vec<u8>>) -> anyhow::Result<T>,
    ) -> anyhow::Result<(T, Vec<u8>)> {
        let mut out = Vec::new();
        let value = {
            let mut sink = OutputSink::Csv(Box::new(csv::Writer::from_writer(&mut out)));
            let value = f(&mut sink)?;
            flush_or_ignore_broken_pipe(&mut sink)?;
            value
        };
        Ok((value, out))
    }

    /// Builds a `CatCommand` with default (empty) selectors for exercising `CatOptions::from_args`.
    fn cat_command(format: CatFormat, topics: &str) -> CatCommand {
        CatCommand {
            files: Vec::new(),
            exact_topics: Vec::new(),
            topics: topics.to_string(),
            time_range: Default::default(),
            format,
            json: false,
        }
    }

    const NO_MESSAGE_INDEX_LOG_TIME_LINES: &[&str] = &[
        "0.000000000 /demo [Example] [1]",
        "0.000000001 /demo [Example] [3]",
        "0.000000002 /demo [Example] [2]",
    ];

    fn sample_message(schema_name: Option<&str>, data: Vec<u8>) -> mcap::Message<'static> {
        let schema = schema_name.map(|name| {
            Arc::new(mcap::Schema {
                id: 1,
                name: name.to_string(),
                encoding: "jsonschema".to_string(),
                data: Cow::Owned(Vec::new()),
            })
        });
        mcap::Message {
            channel: Arc::new(mcap::Channel {
                id: 1,
                topic: "/demo".to_string(),
                schema,
                message_encoding: "json".to_string(),
                metadata: BTreeMap::new(),
            }),
            sequence: 1,
            log_time: 42,
            publish_time: 43,
            data: Cow::Owned(data),
        }
    }

    fn payload_preview_string(data: &[u8], max_bytes: usize) -> String {
        let mut out = Vec::new();
        write_payload_preview(&mut out, data, max_bytes).expect("payload preview should serialize");
        String::from_utf8(out).expect("payload preview should be utf8")
    }

    fn message_line_string(message: &mcap::Message<'_>, max_preview_bytes: usize) -> String {
        let mut out = Vec::new();
        let times = render::TimeRenderer::default();
        let schema_name = message
            .channel
            .schema
            .as_ref()
            .map(|schema| schema.name.as_str())
            .unwrap_or("no schema");
        let broken_pipe = super::write_message_fields(
            &mut out,
            &times,
            message.log_time,
            &message.channel.topic,
            schema_name,
            message.data.as_ref(),
            max_preview_bytes,
        )
        .expect("message line should write");
        assert!(!broken_pipe);
        String::from_utf8(out)
            .expect("message line should be utf8")
            .trim_end_matches('\n')
            .to_string()
    }

    fn message_lines_from_stream(mcap: &[u8]) -> Vec<String> {
        mcap::MessageStream::new(mcap)
            .expect("message stream should open")
            .map(|message| {
                message_line_string(
                    &message.expect("message stream should read"),
                    MESSAGE_PREVIEW_LEN,
                )
            })
            .collect()
    }

    fn summary_with_channels(
        summary_channel_ids: &[u16],
        indexed_channel_ids: &[u16],
    ) -> mcap::Summary {
        let mut summary = mcap::Summary::default();
        for channel_id in summary_channel_ids {
            summary.channels.insert(
                *channel_id,
                Arc::new(mcap::Channel {
                    id: *channel_id,
                    topic: format!("/topic_{channel_id}"),
                    schema: None,
                    message_encoding: "json".to_string(),
                    metadata: BTreeMap::new(),
                }),
            );
        }
        summary.chunk_indexes.push(mcap::records::ChunkIndex {
            message_start_time: 0,
            message_end_time: 10,
            chunk_start_offset: 0,
            chunk_length: 0,
            message_index_offsets: indexed_channel_ids
                .iter()
                .map(|channel_id| (*channel_id, 0))
                .collect(),
            message_index_length: 0,
            compression: String::new(),
            compressed_size: 0,
            uncompressed_size: 0,
        });
        summary
    }

    fn build_out_of_order_chunked_mcap() -> Vec<u8> {
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(Some(1024))
                .create(&mut cursor)
                .expect("writer");

            let schema_id = writer
                .add_schema("Example", "jsonschema", br#"{"type":"object"}"#)
                .expect("schema");
            let channel_id = writer
                .add_channel(schema_id, "/demo", "json", &BTreeMap::new())
                .expect("channel");

            writer
                .write_to_known_channel(
                    &mcap::records::MessageHeader {
                        channel_id,
                        sequence: 1,
                        log_time: 30,
                        publish_time: 30,
                    },
                    &[1],
                )
                .expect("write message 1");
            writer.flush().expect("flush chunk 1");

            writer
                .write_to_known_channel(
                    &mcap::records::MessageHeader {
                        channel_id,
                        sequence: 2,
                        log_time: 10,
                        publish_time: 10,
                    },
                    &[2],
                )
                .expect("write message 2");
            writer.flush().expect("flush chunk 2");

            writer.finish().expect("finish");
        }
        cursor.into_inner()
    }

    fn build_out_of_order_chunked_mcap_without_message_indexes() -> Vec<u8> {
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(None)
                .emit_message_indexes(false)
                .create(&mut cursor)
                .expect("writer");

            let schema_id = writer
                .add_schema("Example", "jsonschema", br#"{"type":"object"}"#)
                .expect("schema");
            let channel_id = writer
                .add_channel(schema_id, "/demo", "json", &BTreeMap::new())
                .expect("channel");

            for (sequence, log_time, data) in [(1, 0, 1), (2, 2, 2), (3, 1, 3)] {
                writer
                    .write_to_known_channel(
                        &mcap::records::MessageHeader {
                            channel_id,
                            sequence,
                            log_time,
                            publish_time: log_time,
                        },
                        &[data],
                    )
                    .expect("write message");
            }

            writer.finish().expect("finish");
        }
        cursor.into_inner()
    }

    fn build_out_of_order_linear_mcap_without_summary() -> Vec<u8> {
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(None)
                .emit_summary_records(false)
                .emit_summary_offsets(false)
                .create(&mut cursor)
                .expect("writer");

            let schema_id = writer
                .add_schema("Example", "jsonschema", br#"{"type":"object"}"#)
                .expect("schema");
            let channel_id = writer
                .add_channel(schema_id, "/demo", "json", &BTreeMap::new())
                .expect("channel");

            writer
                .write_to_known_channel(
                    &mcap::records::MessageHeader {
                        channel_id,
                        sequence: 1,
                        log_time: 30,
                        publish_time: 30,
                    },
                    &[1],
                )
                .expect("write message 1");

            writer
                .write_to_known_channel(
                    &mcap::records::MessageHeader {
                        channel_id,
                        sequence: 2,
                        log_time: 10,
                        publish_time: 10,
                    },
                    &[2],
                )
                .expect("write message 2");

            writer.finish().expect("finish");
        }
        cursor.into_inner()
    }

    fn serve_http(body: &'static [u8]) -> String {
        serve_http_recording(body).0
    }

    /// Inclusive byte ranges a test server has served, in request order.
    type ServedRanges = Arc<Mutex<Vec<(usize, usize)>>>;

    /// Serves `body` over HTTP with range support, recording every served range.
    fn serve_http_recording(body: &'static [u8]) -> (String, ServedRanges) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let addr = listener.local_addr().expect("test server addr");
        let served_ranges = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&served_ranges);
        thread::spawn(move || {
            for stream in listener.incoming().take(64) {
                let mut stream = stream.expect("accept test connection");
                let mut request = [0u8; 4096];
                let read = stream.read(&mut request).expect("read request");
                let request = String::from_utf8_lossy(&request[..read]);
                let requested_range = request
                    .lines()
                    .find_map(|line| line.strip_prefix("Range: bytes="))
                    .or_else(|| {
                        request
                            .lines()
                            .find_map(|line| line.strip_prefix("range: bytes="))
                    })
                    .and_then(|range| range.split_once('-'))
                    .and_then(|(start, end)| {
                        // Supports `S-E` (bounded), `-N` (suffix), and `S-` (open ended)
                        // forms, resolving each to an inclusive (start, end) over the body.
                        let len = body.len();
                        match (start.trim(), end.trim()) {
                            ("", suffix) => {
                                let n = suffix.parse::<usize>().ok()?;
                                Some((len.saturating_sub(n), len.saturating_sub(1)))
                            }
                            (start, "") => {
                                Some((start.parse::<usize>().ok()?, len.saturating_sub(1)))
                            }
                            (start, end) => {
                                Some((start.parse::<usize>().ok()?, end.parse::<usize>().ok()?))
                            }
                        }
                    });
                if let Some((start, end)) = requested_range {
                    let end = end.min(body.len().saturating_sub(1));
                    let start = start.min(end);
                    recorder.lock().expect("ranges lock").push((start, end));
                    let content = &body[start..=end];
                    let response = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        content.len(),
                        body.len(),
                    );
                    stream
                        .write_all(response.as_bytes())
                        .expect("write headers");
                    stream.write_all(content).expect("write range body");
                } else {
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    stream
                        .write_all(response.as_bytes())
                        .expect("write headers");
                    stream.write_all(body).expect("write body");
                }
            }
        });
        (format!("http://{addr}/demo.mcap"), served_ranges)
    }

    fn build_single_topic_json_mcap(topic: &str, messages: &[(u32, u64, &[u8])]) -> Vec<u8> {
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(Some(1024))
                .create(&mut cursor)
                .expect("writer");
            let schema_id = writer
                .add_schema("Example", "jsonschema", br#"{"type":"object"}"#)
                .expect("schema");
            let channel_id = writer
                .add_channel(schema_id, topic, "json", &BTreeMap::new())
                .expect("channel");
            for (sequence, log_time, data) in messages {
                writer
                    .write_to_known_channel(
                        &mcap::records::MessageHeader {
                            channel_id,
                            sequence: *sequence,
                            log_time: *log_time,
                            publish_time: *log_time,
                        },
                        data,
                    )
                    .expect("write message");
            }
            writer.finish().expect("finish");
        }
        cursor.into_inner()
    }

    fn build_multi_topic_mcap() -> Vec<u8> {
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(Some(1024))
                .create(&mut cursor)
                .expect("writer");
            let schema_id = writer
                .add_schema("Example", "jsonschema", br#"{"type":"object"}"#)
                .expect("schema");
            let camera_id = writer
                .add_channel(schema_id, "/camera", "json", &BTreeMap::new())
                .expect("camera channel");
            let radar_id = writer
                .add_channel(schema_id, "/radar", "json", &BTreeMap::new())
                .expect("radar channel");
            for (sequence, channel_id, log_time, data) in [
                (1, camera_id, 10, br#"{"camera":1}"#.as_slice()),
                (2, radar_id, 20, br#"{"radar":1}"#.as_slice()),
                (3, camera_id, 30, br#"{"camera":2}"#.as_slice()),
            ] {
                writer
                    .write_to_known_channel(
                        &mcap::records::MessageHeader {
                            channel_id,
                            sequence,
                            log_time,
                            publish_time: log_time,
                        },
                        data,
                    )
                    .expect("write message");
            }
            writer.finish().expect("finish");
        }
        cursor.into_inner()
    }

    #[test]
    fn payload_preview_includes_full_message_when_short() {
        assert_eq!(payload_preview_string(&[1, 2, 3], 10), "[1 2 3]");
    }

    #[test]
    fn payload_preview_truncates_with_ellipsis() {
        let data: Vec<u8> = (0..12).collect();
        assert_eq!(
            payload_preview_string(&data, 10),
            "[0 1 2 3 4 5 6 7 8 9]..."
        );
    }

    #[test]
    fn message_line_includes_schema_name_when_present() {
        let message = sample_message(Some("Example"), vec![1, 2, 3]);
        assert_eq!(
            message_line_string(&message, 10),
            "0.000000042 /demo [Example] [1 2 3]"
        );
    }

    #[test]
    fn message_line_uses_no_schema_for_schemaless_channel() {
        let message = sample_message(None, vec![1, 2, 3]);
        assert_eq!(
            message_line_string(&message, 10),
            "0.000000042 /demo [no schema] [1 2 3]"
        );
    }

    #[test]
    fn remote_cat_with_scan_opt_in_falls_back_for_unchunked_messages() {
        let body: &'static [u8] =
            Box::leak(build_out_of_order_linear_mcap_without_summary().into_boxed_slice());
        let url = serve_http(body);
        let (broken_pipe, out) = capture_plain(|sink| {
            super::cat_file(
                sink,
                Path::new(&url),
                &CatOptions::default(),
                crate::source::SourceOptions::new(true),
                &mut OutputState::default(),
            )
        })
        .expect("remote cat should scan unchunked messages with opt-in");
        assert!(!broken_pipe);
        let output = String::from_utf8(out).expect("cat output should be utf8");
        assert!(output.contains("0.000000030 /demo [Example] [1]"));
        assert!(output.contains("0.000000010 /demo [Example] [2]"));
    }

    #[test]
    fn remote_cat_with_scan_opt_in_uses_chunk_index_without_message_indexes() {
        let body: &'static [u8] =
            Box::leak(build_out_of_order_chunked_mcap_without_message_indexes().into_boxed_slice());
        let url = serve_http(body);
        let (broken_pipe, out) = capture_plain(|sink| {
            super::cat_file(
                sink,
                Path::new(&url),
                &CatOptions::default(),
                crate::source::SourceOptions::new(true),
                &mut OutputState::default(),
            )
        })
        .expect("remote cat should use chunk indexes with opt-in");
        assert!(!broken_pipe);

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.as_slice(), NO_MESSAGE_INDEX_LOG_TIME_LINES);
    }

    /// A summary that repeats the channel but not its schema; the schema is defined only inside
    /// the chunk.
    fn build_chunked_mcap_without_repeated_schema() -> Vec<u8> {
        let mut buffer = Vec::new();
        {
            let mut writer = mcap::WriteOptions::new()
                .repeat_schemas(false)
                .repeat_channels(true)
                .create(Cursor::new(&mut buffer))
                .expect("writer");
            let schema_id = writer.add_schema("Example", "json", b"x").expect("schema");
            let channel_id = writer
                .add_channel(schema_id, "/demo", "json", &BTreeMap::new())
                .expect("channel");
            writer
                .write_to_known_channel(
                    &mcap::records::MessageHeader {
                        channel_id,
                        sequence: 1,
                        log_time: 10,
                        publish_time: 10,
                    },
                    &[1],
                )
                .expect("write message");
            writer.finish().expect("finish writer");
        }
        buffer
    }

    /// Like [`build_chunked_mcap_without_repeated_schema`], plus a schemaless channel so the
    /// summary is non-empty, and without message indexes (and optionally statistics) so nothing
    /// in the summary's indexes reveals the omitted channel.
    fn build_chunked_mcap_without_repeated_schema_or_message_indexes(
        emit_statistics: bool,
    ) -> Vec<u8> {
        let mut buffer = Vec::new();
        {
            let mut writer = mcap::WriteOptions::new()
                .repeat_schemas(false)
                .repeat_channels(true)
                .emit_message_indexes(false)
                .emit_statistics(emit_statistics)
                .create(Cursor::new(&mut buffer))
                .expect("writer");
            let plain_id = writer
                .add_channel(0, "/plain", "json", &BTreeMap::new())
                .expect("schemaless channel");
            let schema_id = writer.add_schema("Example", "json", b"x").expect("schema");
            let demo_id = writer
                .add_channel(schema_id, "/demo", "json", &BTreeMap::new())
                .expect("channel");
            for (channel_id, log_time, payload) in [(plain_id, 10u64, 1u8), (demo_id, 20, 2)] {
                writer
                    .write_to_known_channel(
                        &mcap::records::MessageHeader {
                            channel_id,
                            sequence: 1,
                            log_time,
                            publish_time: log_time,
                        },
                        &[payload],
                    )
                    .expect("write message");
            }
            writer.finish().expect("finish writer");
        }
        buffer
    }

    /// Two chunks: the first holds the definitions and a message on a schemaless channel, the
    /// second a message on a channel whose schema the summary does not repeat.
    fn build_two_chunk_mcap_without_repeated_schema() -> Vec<u8> {
        let mut buffer = Vec::new();
        {
            // Definitions plus the first 200-byte message exceed the chunk target, so the second
            // message lands in its own chunk (see `build_multi_chunk_chunk_local_mcap`).
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(Some(150))
                .repeat_schemas(false)
                .repeat_channels(true)
                .create(Cursor::new(&mut buffer))
                .expect("writer");
            let plain_id = writer
                .add_channel(0, "/plain", "json", &BTreeMap::new())
                .expect("schemaless channel");
            let schema_id = writer.add_schema("Example", "json", b"x").expect("schema");
            let demo_id = writer
                .add_channel(schema_id, "/demo", "json", &BTreeMap::new())
                .expect("channel");
            for (channel_id, log_time, fill) in [(plain_id, 10u64, 1u8), (demo_id, 20, 2)] {
                writer
                    .write_to_known_channel(
                        &mcap::records::MessageHeader {
                            channel_id,
                            sequence: 1,
                            log_time,
                            publish_time: log_time,
                        },
                        &[fill; 200],
                    )
                    .expect("write message");
            }
            writer.finish().expect("finish writer");
        }
        buffer
    }

    /// Chunk start offsets of a file whose summary the crate reader rejects (omitted schema).
    fn chunk_start_offsets(body: &[u8]) -> Vec<usize> {
        let footer = mcap::read::footer(body).expect("footer");
        let footer_start = body.len() - crate::parse::FOOTER_RECORD_AND_END_MAGIC_LEN;
        crate::parse::parse_summary_section(&body[footer.summary_start as usize..footer_start])
            .expect("summary")
            .summary
            .chunk_indexes
            .iter()
            .map(|chunk| chunk.chunk_start_offset as usize)
            .collect()
    }

    #[test]
    fn remote_cat_topic_filter_excluding_omitted_channel_reads_only_planned_chunks() {
        let body: &'static [u8] =
            Box::leak(build_two_chunk_mcap_without_repeated_schema().into_boxed_slice());
        let chunk_starts = chunk_start_offsets(body);
        assert_eq!(chunk_starts.len(), 2, "expected two chunks");
        let demo_chunk_start = chunk_starts[1];

        let run = |topics: &[&str]| {
            let (url, served_ranges) = serve_http_recording(body);
            let opts = CatOptions {
                topics: topics.iter().map(|topic| topic.to_string()).collect(),
                ..CatOptions::default()
            };
            let (broken_pipe, out) = capture_plain(|sink| {
                super::cat_file(
                    sink,
                    Path::new(&url),
                    &opts,
                    crate::source::SourceOptions::new(true),
                    &mut OutputState::default(),
                )
            })
            .expect("remote cat should succeed");
            assert!(!broken_pipe);
            let lines: Vec<String> = String::from_utf8(out)
                .expect("utf8 output")
                .lines()
                .map(str::to_string)
                .collect();
            let served = served_ranges.lock().expect("ranges lock").clone();
            (lines, served)
        };
        // The definition pass reads a chunk record from its start; the indexed read starts at
        // the compressed data instead, so a range starting at the chunk start identifies the pass.
        let fetched_demo_chunk_for_definitions =
            |served: &[(usize, usize)]| served.iter().any(|(start, _)| *start == demo_chunk_start);

        // A filter that misses the omitted channel reads only the planned chunk.
        let (lines, served) = run(&["/plain"]);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("0.000000010 /plain [no schema]"),
            "{lines:?}"
        );
        assert!(!fetched_demo_chunk_for_definitions(&served), "{served:?}");

        // A filter that selects it runs the pass and resolves the schema (positive control for
        // the range assertion above).
        let (lines, served) = run(&["/demo"]);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("0.000000020 /demo [Example]"),
            "{lines:?}"
        );
        assert!(fetched_demo_chunk_for_definitions(&served), "{served:?}");
    }

    #[test]
    fn remote_cat_topic_filter_excluding_omitted_channel_without_message_indexes() {
        // Without message indexes the reader decodes whole chunks, so the filter must drop the
        // omitted channel's messages after decoding rather than failing to resolve them.
        let body: &'static [u8] = Box::leak(
            build_chunked_mcap_without_repeated_schema_or_message_indexes(true).into_boxed_slice(),
        );
        let url = serve_http(body);
        let opts = CatOptions {
            topics: vec!["/plain".to_string()],
            ..CatOptions::default()
        };
        let (broken_pipe, out) = capture_plain(|sink| {
            super::cat_file(
                sink,
                Path::new(&url),
                &opts,
                crate::source::SourceOptions::new(true),
                &mut OutputState::default(),
            )
        })
        .expect("remote cat should filter out the omitted channel");
        assert!(!broken_pipe);
        let output = String::from_utf8(out).expect("cat output should be utf8");
        assert_eq!(
            output.lines().collect::<Vec<_>>(),
            ["0.000000010 /plain [no schema] [1]"]
        );
    }

    #[test]
    fn remote_cat_resolves_schema_omitted_from_summary_without_message_indexes() {
        remote_cat_resolves_schema_omitted_from_summary_without_indexes(true);
    }

    #[test]
    fn remote_cat_resolves_schema_omitted_from_summary_without_message_indexes_or_statistics() {
        remote_cat_resolves_schema_omitted_from_summary_without_indexes(false);
    }

    fn remote_cat_resolves_schema_omitted_from_summary_without_indexes(emit_statistics: bool) {
        // With no message indexes, nothing in the summary's indexes shows that the parsed summary
        // is missing a channel; the omitted-topics signal must still run the definition pass.
        let body: &'static [u8] = Box::leak(
            build_chunked_mcap_without_repeated_schema_or_message_indexes(emit_statistics)
                .into_boxed_slice(),
        );
        let url = serve_http(body);
        let (broken_pipe, out) = capture_plain(|sink| {
            super::cat_file(
                sink,
                Path::new(&url),
                &CatOptions::default(),
                crate::source::SourceOptions::new(true),
                &mut OutputState::default(),
            )
        })
        .expect("remote cat should resolve the schema from the chunk");
        assert!(!broken_pipe);
        let output = String::from_utf8(out).expect("cat output should be utf8");
        assert_eq!(
            output.lines().collect::<Vec<_>>(),
            [
                "0.000000010 /plain [no schema] [1]",
                "0.000000020 /demo [Example] [2]",
            ]
        );
    }

    #[test]
    fn remote_cat_csv_sees_topic_of_channel_omitted_from_summary() {
        // A time filter that excludes every message must still leave the topic "seen", so the
        // run ends with the no-messages warning rather than the topic-not-found error.
        let body: &'static [u8] =
            Box::leak(build_chunked_mcap_without_repeated_schema().into_boxed_slice());
        let url = serve_http(body);
        let opts = CatOptions {
            topics: vec!["/demo".to_string()],
            start: 30,
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let (broken_pipe, out) = capture_csv(|sink| {
            super::cat_file(
                sink,
                Path::new(&url),
                &opts,
                crate::source::SourceOptions::new(true),
                &mut output_state,
            )
        })
        .expect("remote csv cat should succeed with no rows");
        assert!(!broken_pipe);
        assert!(out.is_empty(), "no message is in range");
        assert!(output_state.header.is_none());
        assert!(output_state.csv_topic_seen);
    }

    #[test]
    fn remote_cat_detects_missing_comma_topic_without_extra_reads() {
        let body: &'static [u8] =
            Box::leak(build_two_chunk_mcap_without_repeated_schema().into_boxed_slice());
        let opts = CatOptions {
            topics: vec!["A,B".to_string()],
            ..CatOptions::default()
        };
        let run = |state: &mut OutputState| {
            let (url, served_ranges) = serve_http_recording(body);
            let (broken_pipe, output) = capture_plain(|sink| {
                super::cat_file(
                    sink,
                    Path::new(&url),
                    &opts,
                    crate::source::SourceOptions::new(false),
                    state,
                )
            })
            .expect("only the summary is needed");
            assert!(!broken_pipe);
            assert!(output.is_empty());
            let ranges = served_ranges.lock().unwrap();
            ranges.clone()
        };

        let baseline_ranges = run(&mut OutputState::default());
        let mut state = OutputState {
            missing_comma_topics: opts.topics.iter().cloned().collect(),
            ..OutputState::default()
        };
        assert_eq!(run(&mut state), baseline_ranges);
        assert!(!state.incomplete_topic_discovery);
        assert!(state.missing_comma_topics.contains("A,B"));
    }

    #[test]
    fn remote_cat_resolves_schema_omitted_from_summary() {
        // The remote summary parser leaves the channel out, so the indexed path must collect the
        // in-chunk definitions and print the message with its schema rather than failing on a
        // conflicting or schemaless channel.
        let body: &'static [u8] =
            Box::leak(build_chunked_mcap_without_repeated_schema().into_boxed_slice());
        let url = serve_http(body);
        let (broken_pipe, out) = capture_plain(|sink| {
            super::cat_file(
                sink,
                Path::new(&url),
                &CatOptions::default(),
                crate::source::SourceOptions::new(true),
                &mut OutputState::default(),
            )
        })
        .expect("remote cat should resolve the schema from the chunk");
        assert!(!broken_pipe);
        let output = String::from_utf8(out).expect("cat output should be utf8");
        assert_eq!(output.trim_end(), "0.000000010 /demo [Example] [1]");
    }

    #[test]
    fn remote_cat_no_chunk_index_error_includes_redacted_url() {
        let mut buffer = Vec::new();
        {
            let mut writer = mcap::Writer::new(Cursor::new(&mut buffer)).expect("writer");
            writer.finish().expect("finish writer");
        }
        let body: &'static [u8] = Box::leak(buffer.into_boxed_slice());
        let url = serve_http(body) + "?token=secret";
        let err = capture_plain(|sink| {
            super::cat_file(
                sink,
                Path::new(&url),
                &CatOptions::default(),
                crate::source::SourceOptions::default(),
                &mut OutputState::default(),
            )
        })
        .expect_err("remote cat without chunk indexes should require opt-in");
        let message = err.to_string();
        assert!(message.contains("--allow-remote-scan"));
        assert!(message.contains("/demo.mcap"));
        assert!(!message.contains("secret"));
    }

    #[test]
    fn remote_cat_requires_allow_remote_scan_before_chunk_reads() {
        let body: &'static [u8] = Box::leak(build_multi_topic_mcap().into_boxed_slice());
        let url = serve_http(body);
        let err = capture_plain(|sink| {
            super::cat_file(
                sink,
                Path::new(&url),
                &CatOptions::default(),
                crate::source::SourceOptions::default(),
                &mut OutputState::default(),
            )
        })
        .expect_err("remote cat should require opt-in before reading chunks");
        assert!(err.to_string().contains("remote cat would read"));
        assert!(err.to_string().contains("--allow-remote-scan"));
    }

    fn planned_chunks_for_opts<'a>(
        summary: &'a mcap::Summary,
        opts: &CatOptions,
    ) -> Vec<&'a mcap::records::ChunkIndex> {
        let needs_in_chunk_definitions = needs_in_chunk_definitions(summary);
        let included_topics: BTreeSet<String> = summary
            .channels
            .values()
            .filter(|channel| opts.include_topic(&channel.topic))
            .map(|channel| channel.topic.clone())
            .collect();
        if !opts.topics.is_empty() && included_topics.is_empty() && !needs_in_chunk_definitions {
            return Vec::new();
        }
        planned_chunk_reads(summary, opts, &included_topics, needs_in_chunk_definitions)
    }

    #[test]
    fn remote_chunk_plan_is_conservative_for_representative_filters() {
        let mcap = build_multi_topic_mcap();
        let summary = mcap::Summary::read(&mcap)
            .expect("summary read")
            .expect("summary should exist");
        assert!(!needs_in_chunk_definitions(&summary));

        assert!(
            !planned_chunks_for_opts(&summary, &CatOptions::default()).is_empty(),
            "unfiltered cat would need remote chunk payload reads"
        );

        assert!(
            !planned_chunks_for_opts(
                &summary,
                &CatOptions {
                    topics: vec!["/camera".to_string()],
                    ..CatOptions::default()
                },
            )
            .is_empty(),
            "matching topic filter would still need remote chunk payload reads"
        );

        assert!(
            planned_chunks_for_opts(
                &summary,
                &CatOptions {
                    topics: vec!["/missing".to_string()],
                    ..CatOptions::default()
                },
            )
            .is_empty(),
            "non-matching topic filter should not plan remote chunk reads"
        );

        assert!(
            !planned_chunks_for_opts(
                &summary,
                &CatOptions {
                    start: 20,
                    ..CatOptions::default()
                },
            )
            .is_empty(),
            "overlapping time filter would need remote chunk payload reads"
        );

        assert!(
            planned_chunks_for_opts(
                &summary,
                &CatOptions {
                    start: 100,
                    ..CatOptions::default()
                },
            )
            .is_empty(),
            "non-overlapping time filter should not plan remote chunk reads"
        );
    }

    #[test]
    fn mixed_chunk_local_channels_disable_summary_topic_pruning() {
        let summary = summary_with_channels(&[1], &[1, 2]);
        assert!(needs_in_chunk_definitions(&summary));

        assert!(
            !planned_chunks_for_opts(
                &summary,
                &CatOptions {
                    topics: vec!["/topic_1".to_string()],
                    ..CatOptions::default()
                },
            )
            .is_empty(),
            "mixed summaries still need chunk reads because chunk-local topics are unknown"
        );

        let complete_summary = summary_with_channels(&[1, 2], &[1, 2]);
        assert!(!needs_in_chunk_definitions(&complete_summary));
    }

    #[test]
    fn chunk_local_channels_keep_remote_topic_plan_conservative() {
        let mcap = include_bytes!(
            "../../../../tests/conformance/data/OneMessage/OneMessage-ch-chx-mx.mcap"
        );
        let summary = mcap::Summary::read(mcap)
            .expect("summary read")
            .expect("summary should exist");
        assert!(needs_in_chunk_definitions(&summary));

        assert!(
            !planned_chunks_for_opts(
                &summary,
                &CatOptions {
                    topics: vec!["example".to_string()],
                    ..CatOptions::default()
                },
            )
            .is_empty(),
            "topic filters cannot safely prune chunks before reading chunk-local channels"
        );
    }

    #[test]
    fn cat_prefers_log_time_order_when_index_available() {
        let mcap = build_out_of_order_chunked_mcap();
        let (broken_pipe, out) = capture_plain(|sink| {
            cat_mcap(
                sink,
                &mcap,
                &CatOptions::default(),
                &mut OutputState::default(),
            )
        })
        .expect("cat should succeed");
        assert!(!broken_pipe);

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(
            lines,
            vec![
                "0.000000010 /demo [Example] [2]",
                "0.000000030 /demo [Example] [1]"
            ]
        );
    }

    #[test]
    fn cat_prefers_log_time_order_with_chunk_indexes_without_message_indexes() {
        let mcap = build_out_of_order_chunked_mcap_without_message_indexes();
        let summary = mcap::Summary::read(&mcap)
            .expect("summary read")
            .expect("summary should exist");
        assert!(!summary.chunk_indexes.is_empty());
        assert!(summary
            .chunk_indexes
            .iter()
            .all(|chunk| chunk.message_index_offsets.is_empty()));
        assert!(
            !needs_in_chunk_definitions(&summary),
            "complete summaries do not need an up-front chunk definition scan"
        );

        let mut json_transcoders = JsonTranscoders::default();
        let (indexed_result, indexed_out) = capture_plain(|sink| {
            cat_indexed(
                sink,
                &mcap,
                &CatOptions::default(),
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut json_transcoders,
                },
            )
        })
        .expect("indexed cat should succeed");
        assert_eq!(indexed_result, Some(false));

        let output = String::from_utf8(indexed_out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.as_slice(), NO_MESSAGE_INDEX_LOG_TIME_LINES);
    }

    #[test]
    fn cat_falls_back_to_linear_order_without_index() {
        let mcap = build_out_of_order_linear_mcap_without_summary();
        let (broken_pipe, out) = capture_plain(|sink| {
            cat_mcap(
                sink,
                &mcap,
                &CatOptions::default(),
                &mut OutputState::default(),
            )
        })
        .expect("cat should succeed");
        assert!(!broken_pipe);

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(
            lines,
            vec![
                "0.000000030 /demo [Example] [1]",
                "0.000000010 /demo [Example] [2]"
            ]
        );
    }

    #[test]
    fn cat_indexed_reads_chunk_index_without_message_indexes_and_in_chunk_channels() {
        let mcap =
            include_bytes!("../../../../tests/conformance/data/OneMessage/OneMessage-ch-chx.mcap");
        let expected = message_lines_from_stream(mcap);
        assert_eq!(expected.len(), 1);

        let mut json_transcoders = JsonTranscoders::default();
        let (indexed_result, indexed_out) = capture_plain(|sink| {
            cat_indexed(
                sink,
                mcap,
                &CatOptions::default(),
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut json_transcoders,
                },
            )
        })
        .expect("indexed cat should succeed");
        assert_eq!(indexed_result, Some(false));
        let indexed_output = String::from_utf8(indexed_out).expect("valid utf8 output");
        let indexed_lines: Vec<&str> = indexed_output.lines().collect();
        assert_eq!(indexed_lines, expected);

        let (broken_pipe, out) = capture_plain(|sink| {
            cat_mcap(
                sink,
                mcap,
                &CatOptions::default(),
                &mut OutputState::default(),
            )
        })
        .expect("cat should succeed through indexed chunk scan");
        assert!(!broken_pipe);

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines, expected);
    }

    #[test]
    fn cat_indexed_reads_message_index_with_in_chunk_channels() {
        let mcap = include_bytes!(
            "../../../../tests/conformance/data/OneMessage/OneMessage-ch-chx-mx.mcap"
        );
        let expected = message_lines_from_stream(mcap);
        assert_eq!(expected.len(), 1);
        let summary = mcap::Summary::read(mcap)
            .expect("summary read")
            .expect("summary should exist");
        assert!(summary.channels.is_empty());
        assert!(summary
            .chunk_indexes
            .iter()
            .all(|chunk| !chunk.message_index_offsets.is_empty()));

        let mut json_transcoders = JsonTranscoders::default();
        let (indexed_result, out) = capture_plain(|sink| {
            cat_indexed(
                sink,
                mcap,
                &CatOptions::default(),
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut json_transcoders,
                },
            )
        })
        .expect("indexed cat should succeed");
        assert_eq!(indexed_result, Some(false));

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines, expected);
    }

    #[test]
    fn cat_falls_back_for_summary_channel_with_in_chunk_schema() {
        // Spec-valid file: the channel is repeated in the summary, but its schema is defined only
        // inside the chunk. The indexed planner can't resolve the schema from the summary, so it
        // defers to the linear scan, which registers the in-chunk schema and resolves the message.
        let mcap = include_bytes!(
            "../../../../tests/conformance/data/OneMessage/OneMessage-ch-chx-mx-rch-st-sum.mcap"
        );
        let expected = message_lines_from_stream(mcap);
        assert_eq!(expected.len(), 1);

        let mut json_transcoders = JsonTranscoders::default();
        let (indexed_result, indexed_out) = capture_plain(|sink| {
            cat_indexed(
                sink,
                mcap,
                &CatOptions::default(),
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut json_transcoders,
                },
            )
        })
        .expect("indexed planner should fall back");
        assert_eq!(indexed_result, None);
        assert!(indexed_out.is_empty());

        let (broken_pipe, out) = capture_plain(|sink| {
            cat_mcap(
                sink,
                mcap,
                &CatOptions::default(),
                &mut OutputState::default(),
            )
        })
        .expect("cat should succeed through linear fallback");
        assert!(!broken_pipe);

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines, expected);
    }

    fn build_multi_chunk_chunk_local_mcap() -> Vec<u8> {
        let mut buffer = Vec::new();
        {
            // A small schema/channel plus large messages and a mid-size chunk target keeps the
            // schema+channel+first message together in chunk 0, then forces the second message into
            // chunk 1. The chunk-flush check runs before each message, so the threshold must exceed
            // the schema+channel size (to avoid a message-less chunk) but be smaller than chunk 0
            // once the first message is added.
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(Some(150))
                .repeat_channels(false)
                .repeat_schemas(false)
                .create(Cursor::new(&mut buffer))
                .expect("writer");
            let schema_id = writer.add_schema("Example", "json", b"x").expect("schema");
            let channel_id = writer
                .add_channel(schema_id, "/topic", "json", &BTreeMap::new())
                .expect("channel");
            let payload = vec![0u8; 200];
            for (sequence, log_time) in [(1u32, 10u64), (2, 20)] {
                writer
                    .write_to_known_channel(
                        &mcap::records::MessageHeader {
                            channel_id,
                            sequence,
                            log_time,
                            publish_time: log_time,
                        },
                        &payload,
                    )
                    .expect("write message");
            }
            writer.finish().expect("finish writer");
        }
        buffer
    }

    #[test]
    fn cat_indexed_resolves_chunk_local_channel_defined_in_filtered_out_chunk() {
        // Multiple chunks, channels defined only inside chunks. The channel is defined in the first
        // chunk, but a start-time filter excludes that chunk while keeping a later chunk's message.
        // The channel must still resolve from the up-front in-chunk definition collection.
        let mcap = build_multi_chunk_chunk_local_mcap();
        let summary = mcap::Summary::read(&mcap)
            .expect("summary read")
            .expect("summary should exist");
        assert!(summary.channels.is_empty());
        assert!(
            summary.chunk_indexes.len() >= 2,
            "expected multiple chunks, got {}",
            summary.chunk_indexes.len()
        );
        assert!(summary
            .chunk_indexes
            .iter()
            .all(|chunk| !chunk.message_index_offsets.is_empty()));
        assert!(needs_in_chunk_definitions(&summary));
        // The first chunk (which defines the channel) is fully before the start filter.
        assert!(summary.chunk_indexes[0].message_end_time < 15);

        let opts = CatOptions {
            start: 15,
            ..CatOptions::default()
        };
        let mut json_transcoders = JsonTranscoders::default();
        let (indexed_result, out) = capture_plain(|sink| {
            cat_indexed(
                sink,
                &mcap,
                &opts,
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut json_transcoders,
                },
            )
        })
        .expect("indexed cat should resolve chunk-local channel");
        assert_eq!(indexed_result, Some(false));

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(
            lines.len(),
            1,
            "only the second message is within the window"
        );
        assert!(lines[0].contains("/topic"), "unexpected line: {}", lines[0]);
        assert!(
            lines[0].contains("Example"),
            "schema should resolve from the defining chunk: {}",
            lines[0]
        );
    }

    #[test]
    fn cat_indexed_applies_topic_filter_to_chunk_local_channels() {
        // The channel is defined only inside the chunk, so reader-level topic filtering is disabled
        // and the per-message `include_topic` check is the sole filter. Exercise both a matching and
        // a non-matching topic end-to-end through `cat_indexed` (not the linear fallback).
        let mcap = include_bytes!(
            "../../../../tests/conformance/data/OneMessage/OneMessage-ch-chx-mx.mcap"
        );
        let summary = mcap::Summary::read(mcap)
            .expect("summary read")
            .expect("summary should exist");
        assert!(summary.channels.is_empty());
        assert!(needs_in_chunk_definitions(&summary));

        // Matching topic keeps the chunk-local channel's message.
        let mut json_transcoders = JsonTranscoders::default();
        let (result, matched) = capture_plain(|sink| {
            cat_indexed(
                sink,
                mcap,
                &CatOptions {
                    topics: vec!["example".to_string()],
                    ..CatOptions::default()
                },
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut json_transcoders,
                },
            )
        })
        .expect("indexed cat should succeed");
        assert_eq!(result, Some(false));
        let matched = String::from_utf8(matched).expect("valid utf8 output");
        assert_eq!(matched.lines().count(), 1);

        // Non-matching topic drops the message via the per-message check (not silently via
        // reader-level filtering), and the indexed path still completes without a linear fallback.
        let mut json_transcoders = JsonTranscoders::default();
        let (result, filtered) = capture_plain(|sink| {
            cat_indexed(
                sink,
                mcap,
                &CatOptions {
                    topics: vec!["nope".to_string()],
                    ..CatOptions::default()
                },
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut json_transcoders,
                },
            )
        })
        .expect("indexed cat should succeed");
        assert_eq!(result, Some(false));
        assert!(filtered.is_empty());
    }

    #[test]
    fn cat_applies_topic_and_time_filters() {
        let mcap = build_multi_topic_mcap();
        let opts = CatOptions {
            topics: vec!["/camera".to_string()],
            start: 20,
            end: None,
            mode: OutputMode::Fields,
            ..CatOptions::default()
        };
        let (broken_pipe, out) =
            capture_plain(|sink| cat_mcap(sink, &mcap, &opts, &mut OutputState::default()))
                .expect("cat should succeed");
        assert!(!broken_pipe);

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(
            lines,
            vec![r#"0.000000030 /camera [Example] [123 34 99 97 109 101 114 97 34 58]..."#]
        );
    }

    #[test]
    fn cat_indexed_hints_only_when_channel_discovery_is_complete() {
        for emit_statistics in [false, true] {
            let mut mcap = Vec::new();
            let mut writer = mcap::WriteOptions::new()
                .repeat_channels(false)
                .emit_statistics(emit_statistics)
                .create(Cursor::new(&mut mcap))
                .unwrap();
            let channel_id = writer
                .add_channel(0, "A", "json", &BTreeMap::new())
                .unwrap();
            writer
                .write_to_known_channel(
                    &mcap::records::MessageHeader {
                        channel_id,
                        sequence: 0,
                        log_time: 10,
                        publish_time: 10,
                    },
                    b"{}",
                )
                .unwrap();
            writer.finish().unwrap();
            drop(writer);

            let opts = CatOptions {
                topics: vec!["A,B".to_string()],
                ..CatOptions::default()
            };
            let mut state = OutputState {
                missing_comma_topics: opts.topics.iter().cloned().collect(),
                ..OutputState::default()
            };
            let (broken_pipe, output) = capture_plain(|sink| {
                cat_indexed(
                    sink,
                    &mcap,
                    &opts,
                    &mut MessageWriter {
                        state: &mut state,
                        json: &mut JsonTranscoders::default(),
                    },
                )
            })
            .expect("indexed cat succeeds");
            assert_eq!(broken_pipe, Some(false));
            assert!(output.is_empty());
            assert!(state.missing_comma_topics.contains("A,B"));
            assert_eq!(state.incomplete_topic_discovery, !emit_statistics);
        }
    }

    #[test]
    fn cat_streaming_reads_without_buffering_full_input() {
        let mcap = build_multi_topic_mcap();
        let opts = CatOptions {
            topics: vec!["/radar".to_string()],
            ..CatOptions::default()
        };
        let (broken_pipe, out) = capture_plain(|sink| {
            cat_streaming(sink, Cursor::new(mcap), &opts, &mut OutputState::default())
        })
        .expect("streaming cat should succeed");
        assert!(!broken_pipe);

        let output = String::from_utf8(out).expect("valid utf8 output");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(
            lines,
            vec![r#"0.000000020 /radar [Example] [123 34 114 97 100 97 114 34 58 49]..."#]
        );
    }

    #[test]
    fn cat_csv_applies_topic_and_time_filters() {
        let mcap = build_multi_topic_mcap();
        let opts = CatOptions {
            topics: vec!["/camera".to_string()],
            start: 20,
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let (broken_pipe, out) =
            capture_csv(|sink| cat_mcap(sink, &mcap, &opts, &mut output_state))
                .expect("csv cat should succeed");
        assert!(!broken_pipe);
        assert!(!output_state.dropped_extra_columns);
        assert_eq!(
            String::from_utf8(out).expect("valid csv output"),
            "log_time,publish_time,sequence,camera\n1970-01-01T00:00:00.000000030Z,1970-01-01T00:00:00.000000030Z,3,2\n"
        );
    }

    #[test]
    fn cat_streaming_csv_matches_indexed_output() {
        let mcap = build_multi_topic_mcap();
        let opts = CatOptions {
            topics: vec!["/radar".to_string()],
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let (indexed_broken_pipe, indexed_out) =
            capture_csv(|sink| cat_mcap(sink, &mcap, &opts, &mut OutputState::default()))
                .expect("indexed csv cat should succeed");
        assert!(!indexed_broken_pipe);

        let (streaming_broken_pipe, streaming_out) = capture_csv(|sink| {
            cat_streaming(sink, Cursor::new(mcap), &opts, &mut OutputState::default())
        })
        .expect("streaming csv cat should succeed");
        assert!(!streaming_broken_pipe);

        assert_eq!(indexed_out, streaming_out);
        assert_eq!(
            String::from_utf8(indexed_out).expect("valid csv output"),
            "log_time,publish_time,sequence,radar\n1970-01-01T00:00:00.000000020Z,1970-01-01T00:00:00.000000020Z,2,1\n"
        );
    }

    #[test]
    fn cat_csv_marks_extra_columns_as_dropped() {
        let mcap = build_single_topic_json_mcap(
            "/demo",
            &[(1, 10, br#"{"a":1}"#), (2, 20, br#"{"a":2,"b":3}"#)],
        );
        let opts = CatOptions {
            topics: vec!["/demo".to_string()],
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let (broken_pipe, out) =
            capture_csv(|sink| cat_mcap(sink, &mcap, &opts, &mut output_state))
                .expect("csv cat should succeed");
        assert!(!broken_pipe);
        assert!(output_state.dropped_extra_columns);
        assert_eq!(
            String::from_utf8(out).expect("valid csv output"),
            "log_time,publish_time,sequence,a\n1970-01-01T00:00:00.000000010Z,1970-01-01T00:00:00.000000010Z,1,1\n1970-01-01T00:00:00.000000020Z,1970-01-01T00:00:00.000000020Z,2,2\n"
        );
    }

    #[test]
    fn cat_csv_orders_array_columns_numerically() {
        // An array of >=11 elements exposes lexicographic vs numeric ordering:
        // "arr.10" sorts before "arr.2" lexicographically.
        let payload = br#"{"arr":[0,1,2,3,4,5,6,7,8,9,10,11]}"#;
        let mcap = build_single_topic_json_mcap("/example", &[(1, 10, payload)]);
        let opts = CatOptions {
            topics: vec!["/example".to_string()],
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let (broken_pipe, out) =
            capture_csv(|sink| cat_mcap(sink, &mcap, &opts, &mut output_state))
                .expect("csv cat should succeed");
        assert!(!broken_pipe);
        let output = String::from_utf8(out).expect("valid csv output");
        let header = output.lines().next().expect("csv header line");
        assert_eq!(
            header,
            "log_time,publish_time,sequence,arr.0,arr.1,arr.2,arr.3,arr.4,arr.5,arr.6,arr.7,arr.8,arr.9,arr.10,arr.11"
        );
    }

    #[test]
    fn cat_csv_marks_colliding_columns_as_dropped() {
        // Both `a.b` and `a` -> `b` flatten to the column `a.b`, so one value is dropped.
        let mcap = build_single_topic_json_mcap("/demo", &[(1, 10, br#"{"a.b":1,"a":{"b":2}}"#)]);
        let opts = CatOptions {
            topics: vec!["/demo".to_string()],
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let (broken_pipe, out) =
            capture_csv(|sink| cat_mcap(sink, &mcap, &opts, &mut output_state))
                .expect("csv cat should succeed");
        assert!(!broken_pipe);
        assert!(output_state.colliding_columns);
        let output = String::from_utf8(out).expect("valid csv output");
        assert_eq!(
            output,
            "log_time,publish_time,sequence,a.b\n1970-01-01T00:00:00.000000010Z,1970-01-01T00:00:00.000000010Z,1,2\n"
        );
    }

    #[test]
    fn cat_csv_drops_payload_fields_named_like_metadata_columns() {
        // A payload field named `sequence` would duplicate the metadata header; it is dropped
        // (keeping headers unique) and flagged as a collision so the run exits with a warning.
        let mcap = build_single_topic_json_mcap("/demo", &[(1, 10, br#"{"sequence":99,"x":1}"#)]);
        let opts = CatOptions {
            topics: vec!["/demo".to_string()],
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let (broken_pipe, out) =
            capture_csv(|sink| cat_mcap(sink, &mcap, &opts, &mut output_state))
                .expect("csv cat should succeed");
        assert!(!broken_pipe);
        assert!(output_state.colliding_columns);
        assert_eq!(
            String::from_utf8(out).expect("valid csv output"),
            "log_time,publish_time,sequence,x\n1970-01-01T00:00:00.000000010Z,1970-01-01T00:00:00.000000010Z,1,1\n"
        );
    }

    #[test]
    fn cat_csv_names_top_level_scalar_column_data() {
        let mcap = build_single_topic_json_mcap("/demo", &[(1, 10, b"42")]);
        let opts = CatOptions {
            topics: vec!["/demo".to_string()],
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let (broken_pipe, out) =
            capture_csv(|sink| cat_mcap(sink, &mcap, &opts, &mut output_state))
                .expect("csv cat should succeed");
        assert!(!broken_pipe);
        let output = String::from_utf8(out).expect("valid csv output");
        assert_eq!(
            output,
            "log_time,publish_time,sequence,data\n1970-01-01T00:00:00.000000010Z,1970-01-01T00:00:00.000000010Z,1,42\n"
        );
    }

    #[test]
    fn cat_csv_names_top_level_array_columns_data() {
        let mcap = build_single_topic_json_mcap("/demo", &[(1, 10, b"[10,20]")]);
        let opts = CatOptions {
            topics: vec!["/demo".to_string()],
            mode: OutputMode::Csv,
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let (broken_pipe, out) =
            capture_csv(|sink| cat_mcap(sink, &mcap, &opts, &mut output_state))
                .expect("csv cat should succeed");
        assert!(!broken_pipe);
        let output = String::from_utf8(out).expect("valid csv output");
        assert_eq!(
            output,
            "log_time,publish_time,sequence,data.0,data.1\n1970-01-01T00:00:00.000000010Z,1970-01-01T00:00:00.000000010Z,1,10,20\n"
        );
    }

    #[test]
    fn cat_csv_flattens_ros1_message() {
        // CSV reuses the ndjson transcoding path, so a ros1msg-encoded message decodes and
        // flattens into columns just like a json message.
        let channel = mcap::Channel {
            id: 1,
            topic: "/demo".to_string(),
            schema: Some(Arc::new(mcap::Schema {
                id: 1,
                name: "demo/Example".to_string(),
                encoding: "ros1msg".to_string(),
                data: Cow::Owned(b"int32 value\nint32 count\n".to_vec()),
            })),
            message_encoding: "ros1".to_string(),
            metadata: BTreeMap::new(),
        };
        let mut data = Vec::new();
        data.extend_from_slice(&42i32.to_le_bytes());
        data.extend_from_slice(&7i32.to_le_bytes());
        let mut transcoders = JsonTranscoders::default();
        let (broken_pipe, out) = capture_csv(|sink| {
            super::write_message(
                sink,
                super::CatMessage {
                    channel: &channel,
                    sequence: 1,
                    log_time: 10,
                    publish_time: 10,
                    data: &data,
                },
                &CatOptions {
                    mode: OutputMode::Csv,
                    ..CatOptions::default()
                },
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut transcoders,
                },
            )
        })
        .expect("ros1 csv message should write");
        assert!(!broken_pipe);
        assert_eq!(
            String::from_utf8(out).expect("valid csv output"),
            "log_time,publish_time,sequence,count,value\n1970-01-01T00:00:00.000000010Z,1970-01-01T00:00:00.000000010Z,1,7,42\n"
        );
    }

    #[test]
    fn cat_csv_keeps_ros1_number_precision() {
        let channel = mcap::Channel {
            id: 1,
            topic: "/demo".to_string(),
            schema: Some(Arc::new(mcap::Schema {
                id: 1,
                name: "demo/Example".to_string(),
                encoding: "ros1msg".to_string(),
                data: Cow::Owned(b"time stamp\nduration elapsed\nfloat64 value\n".to_vec()),
            })),
            message_encoding: "ros1".to_string(),
            metadata: BTreeMap::new(),
        };
        let mut data = Vec::new();
        data.extend_from_slice(&1_490_149_580u32.to_le_bytes());
        data.extend_from_slice(&117_017_840u32.to_le_bytes());
        data.extend_from_slice(&(-1_490_149_580i32).to_le_bytes());
        data.extend_from_slice(&(-117_017_841i32).to_le_bytes());
        data.extend_from_slice(&96.55709520753061f64.to_le_bytes());
        let mut transcoders = JsonTranscoders::default();
        let (broken_pipe, out) = capture_csv(|sink| {
            super::write_message(
                sink,
                super::CatMessage {
                    channel: &channel,
                    sequence: 1,
                    log_time: 10,
                    publish_time: 10,
                    data: &data,
                },
                &CatOptions {
                    mode: OutputMode::Csv,
                    times: render::TimeRenderer::new(TimeFormat::Nanoseconds),
                    ..CatOptions::default()
                },
                &mut MessageWriter {
                    csv: &mut CsvState::default(),
                    json: &mut transcoders,
                },
            )
        })
        .expect("ros1 csv message should write");
        assert!(!broken_pipe);
        assert_eq!(
            String::from_utf8(out).expect("valid csv output"),
            "log_time,publish_time,sequence,elapsed,stamp,value\n10,10,1,-1490149580.117017841,1490149580.117017840,96.55709520753061\n"
        );
    }

    #[test]
    fn csv_keeps_json_number_text() {
        let output = write_csv(&[(
            10,
            br#"{"stamp":1490149580.117017840,"x":96.55709520753061}"#,
        )]);
        assert_eq!(
            output,
            "log_time,publish_time,sequence,stamp,x\n10,43,1,1490149580.117017840,96.55709520753061\n"
        );
    }

    #[test]
    fn from_args_csv_uses_single_topic_column_selector() {
        let opts = CatOptions::from_args(&cat_command(CatFormat::Csv, "/tf"), TimeFormat::Auto)
            .expect("--format=csv with one topic should build options");
        assert_eq!(opts.mode, OutputMode::Csv);
        assert_eq!(opts.topics, vec!["/tf".to_string()]);
    }

    #[test]
    fn from_args_rejects_csv_without_topic() {
        let err = CatOptions::from_args(&cat_command(CatFormat::Csv, ""), TimeFormat::Auto)
            .expect_err("--format=csv without a topic should error");
        assert!(
            err.to_string().contains("requires exactly one topic"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn from_args_rejects_csv_with_multiple_topics() {
        let err =
            CatOptions::from_args(&cat_command(CatFormat::Csv, "/tf,/odom"), TimeFormat::Auto)
                .expect_err("--format=csv with multiple topics should error");
        assert!(
            err.to_string().contains("supports only one topic"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn from_args_csv_counts_exact_names_instead_of_comma_segments() {
        let mut args = cat_command(CatFormat::Csv, "");
        for name in ["/tf,/odom", ""] {
            args.exact_topics = vec![name.to_string()];
            let opts = CatOptions::from_args(&args, TimeFormat::Auto).expect("one CSV topic");
            assert_eq!(opts.topics, [name]);
        }

        args.exact_topics = vec!["/tf".to_string(), "/odom".to_string()];
        let err = CatOptions::from_args(&args, TimeFormat::Auto).expect_err("multiple CSV topics");
        assert!(err.to_string().contains("supports only one topic"));
    }

    #[test]
    fn from_args_non_csv_allows_multiple_topics() {
        let opts = CatOptions::from_args(
            &cat_command(CatFormat::Text, ",/tf,,/odom,"),
            TimeFormat::Auto,
        )
        .expect("multiple topics should be allowed for text output");
        assert_eq!(opts.topics, vec!["/tf".to_string(), "/odom".to_string()]);
    }

    #[test]
    fn from_args_rejects_end_before_start() {
        let mut args = cat_command(CatFormat::Text, "");
        args.time_range.start = Some("10ns".to_string());
        args.time_range.end = Some("5ns".to_string());
        let err = CatOptions::from_args(&args, TimeFormat::Auto)
            .expect_err("an end before the start should error");
        assert!(
            err.to_string().contains("end-time is before start-time"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn from_args_rejects_crossed_bounds_in_different_units() {
        let mut args = cat_command(CatFormat::Text, "");
        args.time_range.start = Some("2000ms".to_string());
        args.time_range.end = Some("1".to_string());
        let err = CatOptions::from_args(&args, TimeFormat::Auto)
            .expect_err("an end before the start should error across units");
        assert!(
            err.to_string().contains("end-time is before start-time"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn from_args_allows_end_equal_to_start() {
        // Equal bounds are an empty range, not a crossed one.
        let mut args = cat_command(CatFormat::Text, "");
        args.time_range.start = Some("10ns".to_string());
        args.time_range.end = Some("10ns".to_string());
        let opts = CatOptions::from_args(&args, TimeFormat::Auto)
            .expect("equal start and end should build options");
        assert_eq!(opts.start, 10);
        assert_eq!(opts.end, Some(10));
    }

    #[test]
    fn from_args_treats_zero_end_as_unbounded() {
        let mut args = cat_command(CatFormat::Text, "");
        args.time_range.start = Some("10ns".to_string());
        for end in [None, Some("0".to_string()), Some("0ns".to_string())] {
            args.time_range.end = end;
            let opts = CatOptions::from_args(&args, TimeFormat::Auto)
                .expect("a start with no end should build options");
            assert_eq!(opts.start, 10);
            assert_eq!(opts.end, None);
        }
    }

    #[test]
    fn flatten_value_flattens_objects_arrays_and_scalars() {
        let value = serde_json::json!({
            "pose": {"position": {"x": 1.5, "y": -2}},
            "ranges": [10, 20],
            "ok": true,
            "name": "a",
            "missing": null,
        });
        let mut fields = Vec::new();
        super::flatten_value("", &value, &mut fields);
        let lookup: std::collections::HashMap<&str, &str> = fields
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();

        assert_eq!(lookup.get("pose.position.x").copied(), Some("1.5"));
        assert_eq!(lookup.get("pose.position.y").copied(), Some("-2"));
        assert_eq!(lookup.get("ranges.0").copied(), Some("10"));
        assert_eq!(lookup.get("ranges.1").copied(), Some("20"));
        assert_eq!(lookup.get("ok").copied(), Some("true"));
        assert_eq!(lookup.get("name").copied(), Some("a"));
        assert_eq!(lookup.get("missing").copied(), Some(""));
    }

    fn json_cat_message<'a>(
        message: &'a mcap::Message<'a>,
        log_time: u64,
    ) -> super::CatMessage<'a, 'a, 'a> {
        super::CatMessage {
            channel: &message.channel,
            sequence: message.sequence,
            log_time,
            publish_time: message.publish_time,
            data: message.data.as_ref(),
        }
    }

    fn write_csv(messages: &[(u64, &[u8])]) -> String {
        // These tests exercise CSV structure (escaping, flattening, missing cells), not timestamp
        // rendering, so pin nanoseconds to keep the expected rows compact.
        let opts = CatOptions {
            mode: OutputMode::Csv,
            times: render::TimeRenderer::new(TimeFormat::Nanoseconds),
            ..CatOptions::default()
        };
        let mut output_state = OutputState::default();
        let mut transcoders = JsonTranscoders::default();
        let (_, buf) = capture_csv(|sink| {
            let mut out = MessageWriter {
                state: &mut output_state,
                json: &mut transcoders,
            };
            for (log_time, data) in messages {
                let message = sample_message(None, data.to_vec());
                let broken_pipe = super::write_message(
                    sink,
                    json_cat_message(&message, *log_time),
                    &opts,
                    &mut out,
                )
                .expect("csv message should write");
                assert!(!broken_pipe);
            }
            Ok(())
        })
        .expect("csv write should succeed");
        String::from_utf8(buf).expect("csv output should be utf8")
    }

    #[test]
    fn csv_writes_header_from_first_message_then_rows() {
        let output = write_csv(&[(10, br#"{"a":1,"b":2}"#), (20, br#"{"a":3,"b":4}"#)]);
        assert_eq!(
            output,
            "log_time,publish_time,sequence,a,b\n10,43,1,1,2\n20,43,1,3,4\n"
        );
    }

    #[test]
    fn csv_fills_missing_fields_with_empty_cells() {
        let output = write_csv(&[(10, br#"{"a":1,"b":2}"#), (20, br#"{"a":3}"#)]);
        assert_eq!(
            output,
            "log_time,publish_time,sequence,a,b\n10,43,1,1,2\n20,43,1,3,\n"
        );
    }

    #[test]
    fn csv_escapes_fields_with_commas_and_quotes() {
        let output = write_csv(&[(10, br#"{"text":"a,\"b\""}"#)]);
        assert_eq!(
            output,
            "log_time,publish_time,sequence,text\n10,43,1,\"a,\"\"b\"\"\"\n"
        );
    }

    #[test]
    fn csv_flattens_nested_objects_into_dotted_columns() {
        let output = write_csv(&[(10, br#"{"pose":{"x":1,"y":2}}"#)]);
        assert_eq!(
            output,
            "log_time,publish_time,sequence,pose.x,pose.y\n10,43,1,1,2\n"
        );
    }

    fn write_json_line(message: &mcap::Message<'_>, time_format: TimeFormat) -> String {
        let mut transcoders = JsonTranscoders::default();
        let opts = CatOptions {
            mode: OutputMode::Json,
            times: render::TimeRenderer::new(time_format),
            ..CatOptions::default()
        };
        let cat_message = super::CatMessage {
            channel: &message.channel,
            sequence: message.sequence,
            log_time: message.log_time,
            publish_time: message.publish_time,
            data: message.data.as_ref(),
        };
        let (broken_pipe, out) = capture_plain(|sink| {
            super::write_message(
                sink,
                cat_message,
                &opts,
                &mut MessageWriter {
                    state: &mut OutputState::default(),
                    json: &mut transcoders,
                },
            )
        })
        .expect("json message should write");
        assert!(!broken_pipe);
        String::from_utf8(out).expect("valid utf8 output")
    }

    #[test]
    fn cat_json_passes_json_message_with_schema() {
        let message = sample_message(Some("Example"), br#"{"value":1}"#.to_vec());
        assert_eq!(
            write_json_line(&message, TimeFormat::Auto),
            r#"{"topic":"/demo","sequence":1,"log_time":"1970-01-01T00:00:00.000000042Z","publish_time":"1970-01-01T00:00:00.000000043Z","data":{"value":1}}"#
                .to_string()
                + "\n"
        );
    }

    #[test]
    fn cat_json_passes_schemaless_json_messages() {
        let message = sample_message(None, br#"{"value":1}"#.to_vec());
        assert_eq!(
            write_json_line(&message, TimeFormat::Auto),
            r#"{"topic":"/demo","sequence":1,"log_time":"1970-01-01T00:00:00.000000042Z","publish_time":"1970-01-01T00:00:00.000000043Z","data":{"value":1}}"#
                .to_string()
                + "\n"
        );
    }

    #[test]
    fn cat_json_emits_quoted_timestamps_for_each_time_format() {
        let mut message = sample_message(Some("Example"), br#"{"value":1}"#.to_vec());
        message.log_time = 1_490_149_580_103_843_113;
        message.publish_time = 1_490_149_580_103_843_113;

        assert!(write_json_line(&message, TimeFormat::Auto).contains(
            r#""log_time":"2017-03-22T02:26:20.103843113Z","publish_time":"2017-03-22T02:26:20.103843113Z""#
        ));
        assert!(write_json_line(&message, TimeFormat::Rfc3339).contains(
            r#""log_time":"2017-03-22T02:26:20.103843113Z","publish_time":"2017-03-22T02:26:20.103843113Z""#
        ));
        assert!(write_json_line(&message, TimeFormat::Seconds).contains(
            r#""log_time":"1490149580.103843113","publish_time":"1490149580.103843113""#
        ));
        assert!(write_json_line(&message, TimeFormat::Nanoseconds)
            .contains(r#""log_time":"1490149580103843113","publish_time":"1490149580103843113""#));
    }

    #[test]
    fn cat_json_auto_uses_rfc3339_below_cutoff() {
        // Machine output: `auto` is always RFC3339, even for pre-y2k times (which the human-facing
        // text path would render as decimal seconds). Shape must be predictable for parsers.
        let mut message = sample_message(Some("Example"), br#"{"value":1}"#.to_vec());
        message.log_time = 1_000_000_000;
        message.publish_time = 1_000_000_000;
        assert!(write_json_line(&message, TimeFormat::Auto).contains(
            r#""log_time":"1970-01-01T00:00:01.000000000Z","publish_time":"1970-01-01T00:00:01.000000000Z""#
        ));
    }

    #[test]
    fn cat_text_auto_latches_on_first_message_log_time() {
        let times = render::TimeRenderer::new(TimeFormat::Auto);
        // First rendered timestamp is pre-cutoff → decimal for the whole run.
        let mut out = Vec::new();
        write_message_fields(&mut out, &times, 1_000_000_000, "/a", "S", b"x", 10).expect("write");
        write_message_fields(
            &mut out,
            &times,
            1_490_149_580_103_843_113,
            "/b",
            "S",
            b"y",
            10,
        )
        .expect("write");
        let output = String::from_utf8(out).expect("utf8");
        let lines: Vec<&str> = output.lines().collect();
        assert!(lines[0].starts_with("1.000000000 "));
        assert!(lines[1].starts_with("1490149580.103843113 "));
    }

    #[test]
    fn cat_json_transcodes_ros1_message() {
        // Dispatch keys on the "ros1" message encoding; the ros1msg schema builds the transcoder.
        let channel = mcap::Channel {
            id: 1,
            topic: "/demo".to_string(),
            schema: Some(Arc::new(mcap::Schema {
                id: 1,
                name: "demo/Example".to_string(),
                encoding: "ros1msg".to_string(),
                data: Cow::Owned(b"int32 value\n".to_vec()),
            })),
            message_encoding: "ros1".to_string(),
            metadata: BTreeMap::new(),
        };
        let mut transcoders = JsonTranscoders::default();
        let data = 42i32.to_le_bytes();
        let encoded = transcoders
            .encode(&channel, &data)
            .expect("ros1 message should transcode");
        assert_eq!(
            String::from_utf8(encoded.into_owned()).expect("valid utf8"),
            r#"{"value":42}"#
        );
    }

    #[test]
    fn cat_json_rejects_unsupported_message_encoding() {
        let channel = mcap::Channel {
            id: 1,
            topic: "/imu".to_string(),
            schema: None,
            message_encoding: "cdr".to_string(),
            metadata: BTreeMap::new(),
        };
        let mut transcoders = JsonTranscoders::default();
        let err = transcoders
            .encode(&channel, b"\x00")
            .expect_err("cdr message encoding should not be supported");
        assert!(
            err.to_string()
                .contains("ros1, protobuf, and json message encodings"),
            "error should name the supported message encodings: {err}"
        );
    }

    #[test]
    fn protobuf_json_uses_lower_camel_case_and_emits_default_values() {
        let descriptor = vec![
            10, 122, 10, 12, 115, 97, 109, 112, 108, 101, 46, 112, 114, 111, 116, 111, 18, 4, 116,
            101, 115, 116, 34, 92, 10, 6, 83, 97, 109, 112, 108, 101, 18, 29, 10, 10, 115, 110, 97,
            107, 101, 95, 99, 97, 115, 101, 24, 1, 32, 1, 40, 9, 82, 9, 115, 110, 97, 107, 101, 67,
            97, 115, 101, 18, 29, 10, 10, 122, 101, 114, 111, 95, 118, 97, 108, 117, 101, 24, 2,
            32, 1, 40, 13, 82, 9, 122, 101, 114, 111, 86, 97, 108, 117, 101, 18, 20, 10, 5, 99,
            111, 117, 110, 116, 24, 3, 32, 1, 40, 13, 82, 5, 99, 111, 117, 110, 116, 98, 6, 112,
            114, 111, 116, 111, 51,
        ];
        let schema = Arc::new(mcap::Schema {
            id: 1,
            name: "test.Sample".to_string(),
            encoding: "protobuf".to_string(),
            data: Cow::Owned(descriptor),
        });
        let channel = Arc::new(mcap::Channel {
            id: 1,
            topic: "proto".to_string(),
            schema: Some(schema),
            message_encoding: "protobuf".to_string(),
            metadata: BTreeMap::new(),
        });
        let mut transcoders = JsonTranscoders::default();
        // Payload sets `snake_case` = "hello" and `count` = 7, leaving `zero_value` at its proto3
        // default (0). The default-valued field must still be emitted. See issue #1642.
        let encoded = transcoders
            .encode(&channel, &[10, 5, b'h', b'e', b'l', b'l', b'o', 24, 7])
            .expect("protobuf should encode");
        assert_eq!(
            String::from_utf8(encoded.into_owned()).expect("valid utf8"),
            r#"{"snakeCase":"hello","zeroValue":0,"count":7}"#
        );
    }

    // Builds a `FileDescriptorSet` for a proto3 `test.Presence` message exercising the full range
    // of presence rules: an implicit-presence scalar and enum, an explicit `optional` scalar, a
    // message field, a repeated field, and a map field.
    fn presence_schema_descriptor() -> Vec<u8> {
        use prost_reflect::prost::Message as _;
        use prost_reflect::prost_types::{
            field_descriptor_proto::{Label, Type},
            DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
            FileDescriptorProto, FileDescriptorSet, MessageOptions, OneofDescriptorProto,
        };

        fn field(name: &str, number: i32, label: Label, ty: Type) -> FieldDescriptorProto {
            FieldDescriptorProto {
                name: Some(name.to_string()),
                number: Some(number),
                label: Some(label as i32),
                r#type: Some(ty as i32),
                ..Default::default()
            }
        }

        let color_enum = EnumDescriptorProto {
            name: Some("Color".to_string()),
            value: vec![
                EnumValueDescriptorProto {
                    name: Some("COLOR_UNSPECIFIED".to_string()),
                    number: Some(0),
                    ..Default::default()
                },
                EnumValueDescriptorProto {
                    name: Some("COLOR_RED".to_string()),
                    number: Some(1),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let child = DescriptorProto {
            name: Some("Child".to_string()),
            ..Default::default()
        };

        let attrs_entry = DescriptorProto {
            name: Some("AttrsEntry".to_string()),
            field: vec![
                field("key", 1, Label::Optional, Type::String),
                field("value", 2, Label::Optional, Type::Int32),
            ],
            options: Some(MessageOptions {
                map_entry: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        };

        let mut color_field = field("color", 2, Label::Optional, Type::Enum);
        color_field.type_name = Some(".test.Color".to_string());

        // `optional` scalar: proto3 explicit presence is encoded as a synthetic single-field oneof.
        let mut explicit_scalar = field("explicit_scalar", 3, Label::Optional, Type::Int32);
        explicit_scalar.proto3_optional = Some(true);
        explicit_scalar.oneof_index = Some(0);

        let mut child_field = field("child", 4, Label::Optional, Type::Message);
        child_field.type_name = Some(".test.Child".to_string());

        let mut attrs_field = field("attrs", 6, Label::Repeated, Type::Message);
        attrs_field.type_name = Some(".test.Presence.AttrsEntry".to_string());

        let presence = DescriptorProto {
            name: Some("Presence".to_string()),
            field: vec![
                field("implicit_scalar", 1, Label::Optional, Type::Int32),
                color_field,
                explicit_scalar,
                child_field,
                field("items", 5, Label::Repeated, Type::Int32),
                attrs_field,
            ],
            nested_type: vec![attrs_entry],
            oneof_decl: vec![OneofDescriptorProto {
                name: Some("_explicit_scalar".to_string()),
                ..Default::default()
            }],
            ..Default::default()
        };

        let file = FileDescriptorProto {
            name: Some("sample.proto".to_string()),
            package: Some("test".to_string()),
            syntax: Some("proto3".to_string()),
            message_type: vec![presence, child],
            enum_type: vec![color_enum],
            ..Default::default()
        };

        FileDescriptorSet { file: vec![file] }.encode_to_vec()
    }

    #[test]
    fn protobuf_json_emits_scalar_enum_and_collection_defaults_but_omits_absent_presence_fields() {
        let schema = Arc::new(mcap::Schema {
            id: 2,
            name: "test.Presence".to_string(),
            encoding: "protobuf".to_string(),
            data: Cow::Owned(presence_schema_descriptor()),
        });
        let channel = Arc::new(mcap::Channel {
            id: 1,
            topic: "proto".to_string(),
            schema: Some(schema),
            message_encoding: "protobuf".to_string(),
            metadata: BTreeMap::new(),
        });
        let mut transcoders = JsonTranscoders::default();

        // Empty payload: every field sits at its proto3 default. Implicit-presence scalars/enums
        // and repeated/map fields must be emitted with their defaults (0, the enum's zero-variant
        // name, [], {}), while unset explicit-presence fields (`optional` scalar and message
        // field) must stay absent. See issue #1642.
        let encoded = transcoders
            .encode(&channel, &[])
            .expect("empty protobuf message should encode");
        assert_eq!(
            String::from_utf8(encoded.into_owned()).expect("valid utf8"),
            r#"{"implicitScalar":0,"color":"COLOR_UNSPECIFIED","items":[],"attrs":{}}"#
        );

        // Explicitly setting the presence-tracked fields (even to their default value) makes them
        // present, so they are emitted: `explicit_scalar` = 0 (tag 24) and an empty `child`
        // message (tag 34).
        let encoded = transcoders
            .encode(&channel, &[24, 0, 34, 0])
            .expect("protobuf message should encode");
        assert_eq!(
            String::from_utf8(encoded.into_owned()).expect("valid utf8"),
            r#"{"implicitScalar":0,"color":"COLOR_UNSPECIFIED","explicitScalar":0,"child":{},"items":[],"attrs":{}}"#
        );
    }

    #[test]
    fn ros1_transcoder_handles_nested_messages_and_arrays() {
        let schema = b"Header header\nint32[] values\nstring label\n================================================================================\nMSG: std_msgs/Header\nuint32 seq\ntime stamp\nstring frame_id\n";
        let transcoder =
            Ros1MessageDef::parse("demo/Example", schema).expect("schema should parse");
        let mut data = Vec::new();
        data.extend_from_slice(&7u32.to_le_bytes());
        data.extend_from_slice(&1u32.to_le_bytes());
        data.extend_from_slice(&2u32.to_le_bytes());
        data.extend_from_slice(&3u32.to_le_bytes());
        data.extend_from_slice(b"map");
        data.extend_from_slice(&2u32.to_le_bytes());
        data.extend_from_slice(&10i32.to_le_bytes());
        data.extend_from_slice(&20i32.to_le_bytes());
        data.extend_from_slice(&5u32.to_le_bytes());
        data.extend_from_slice(b"hello");

        let json = transcoder
            .transcode(&data)
            .expect("message should transcode");
        assert_eq!(
            String::from_utf8(json).expect("valid utf8"),
            r#"{"header":{"seq":7,"stamp":1.000000002,"frame_id":"map"},"values":[10,20],"label":"hello"}"#
        );
    }

    #[test]
    fn ros1_duration_formats_signed_total_nanoseconds() {
        let mut out = Vec::new();
        write_signed_decimal_time(&mut out, 5, -100).expect("duration should format");
        assert_eq!(String::from_utf8(out).expect("valid utf8"), "4.999999900");

        let mut out = Vec::new();
        write_signed_decimal_time(&mut out, -5, 100).expect("duration should format");
        assert_eq!(String::from_utf8(out).expect("valid utf8"), "-4.999999900");
    }

    #[test]
    fn malformed_ros1_array_type_does_not_panic() {
        let field_type = parse_ros1_field_type("int32[");
        assert_eq!(field_type.base, "int32");
        assert!(field_type.array.is_none());
    }

    #[test]
    fn bounded_ros1_array_type_is_variable_length_array() {
        let field_type = parse_ros1_field_type("int32[<=10]");
        assert_eq!(field_type.base, "int32");
        assert_eq!(field_type.array, Some(None));
    }

    #[test]
    fn bounded_ros1_scalar_type_strips_bound() {
        let field_type = parse_ros1_field_type("string<=10");
        assert_eq!(field_type.base, "string");
        assert!(field_type.array.is_none());
    }

    #[test]
    fn ros1_float_special_values_match_protojson_strings() {
        let mut out = Vec::new();
        write_ros1_float(&mut out, f64::NAN).expect("nan should write");
        assert_eq!(String::from_utf8(out).expect("valid utf8"), r#""NaN""#);

        let mut out = Vec::new();
        write_ros1_float(&mut out, f64::INFINITY).expect("infinity should write");
        assert_eq!(String::from_utf8(out).expect("valid utf8"), r#""Infinity""#);

        let mut out = Vec::new();
        write_ros1_float(&mut out, f64::NEG_INFINITY).expect("negative infinity should write");
        assert_eq!(
            String::from_utf8(out).expect("valid utf8"),
            r#""-Infinity""#
        );
    }
}

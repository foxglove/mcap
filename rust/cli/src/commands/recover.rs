use std::collections::{BTreeMap, BTreeSet};
use std::io::{IsTerminal as _, Seek, Write};

use anyhow::{anyhow, bail, Context, Result};
use log::{info, warn};

use mcap::records::{op, Channel, Record};
use mcap::sans_io::{LinearReadEvent, LinearReader as SansIoReader, LinearReaderOptions};
use mcap::{Compression, WriteOptions};

use crate::byte_source::{self, ByteSource};
use crate::cli::RecoverCommand;
use crate::commands::CommandOutcome;
use crate::context::CommandContext;
use crate::source;

// 1 GB upper limit on top-level record lengths while scanning the stream. This only bounds
// records read by the linear reader (including a compressed chunk record's own length); it does
// not bound chunk decompression, so a chunk's decoded `uncompressed_size` can still exceed this.
const RECOVER_RECORD_LENGTH_LIMIT: usize = 1_000_000_000;

#[derive(Debug, Clone, Copy)]
enum CompressionSelection {
    /// Match the input: reuse the first chunk's compression, or stay uncompressed if a
    /// message/attachment/other record is reached before any chunk.
    Preserve,
    Explicit(Option<Compression>),
}

// Recovery status model:
// - info!: non-lossy recovery decisions or metadata fallback. These may explain output differences
//   (for example, a corrupt leading header means the output gets a default profile) but do not
//   imply message/attachment/metadata loss by themselves.
// - warn!: corrupt or malformed input records and chunks that are skipped, messages dropped because
//   their channel could not be recovered (reported once per channel), channels restored from the
//   summary because the data section has no usable definition, or an early stop caused by
//   truncation/corrupt top-level framing. Every warning corresponds to data loss and therefore to
//   exit code 3.
// - Err: output/write/setup failures, invalid CLI options, or inputs too broken to recover at all.
//   These are handled by `main` as hard failures and exit 1.
//
// Human-readable summaries, warnings, and errors go to stderr. Stdout is reserved exclusively for
// MCAP bytes when the user writes recovered output to stdout.

/// Statistics for one MCAP record kind.
///
/// `discarded` records are the concrete source for warning-level reporting and lossy exit status.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct RecordRecoveryStats {
    recovered: u64,
    discarded: u64,
}

/// Statistics describing what `recover` salvaged and what it had to discard.
///
/// Discarded counts, `used_summary` and `truncated` cover real input data loss. Rebuilt
/// indexes/CRCs and missing records are not counted as loss.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct RecoverStats {
    headers: RecordRecoveryStats,
    schemas: RecordRecoveryStats,
    channels: RecordRecoveryStats,
    chunks: RecordRecoveryStats,
    messages: RecordRecoveryStats,
    attachments: RecordRecoveryStats,
    metadata: RecordRecoveryStats,
    other_records: RecordRecoveryStats,
    /// A channel with messages had no usable definition before them in the data section, so its
    /// definition or schema came from the summary. This counts as loss: whatever held the original
    /// may have held messages too.
    used_summary: bool,
    /// Recovery stopped before a clean end (truncated mid-record, or corrupt top-level framing
    /// halted the scan), so trailing data was lost.
    truncated: bool,
}

impl RecoverStats {
    /// True if any real data was lost (a complete record/message was discarded, or the scan
    /// stopped before a clean end so a partial trailing message was dropped).
    fn is_lossy(&self) -> bool {
        self.truncated
            || self.used_summary
            || self.headers.discarded > 0
            || self.schemas.discarded > 0
            || self.channels.discarded > 0
            || self.chunks.discarded > 0
            || self.messages.discarded > 0
            || self.attachments.discarded > 0
            || self.metadata.discarded > 0
            || self.other_records.discarded > 0
    }

    fn discarded_counts(&self) -> Vec<(u64, &'static str)> {
        [
            (self.headers.discarded, "header"),
            (self.schemas.discarded, "schema"),
            (self.channels.discarded, "channel"),
            (self.messages.discarded, "message"),
            (self.attachments.discarded, "attachment"),
            (self.metadata.discarded, "metadata record"),
            (self.other_records.discarded, "other record"),
        ]
        .into_iter()
        .filter(|(count, _)| *count > 0)
        .collect()
    }

    fn record_kind_mut(&mut self, opcode: u8) -> &mut RecordRecoveryStats {
        match opcode {
            mcap::records::op::HEADER => &mut self.headers,
            mcap::records::op::SCHEMA => &mut self.schemas,
            mcap::records::op::CHANNEL => &mut self.channels,
            mcap::records::op::CHUNK => &mut self.chunks,
            mcap::records::op::MESSAGE => &mut self.messages,
            mcap::records::op::ATTACHMENT => &mut self.attachments,
            mcap::records::op::METADATA => &mut self.metadata,
            _ => &mut self.other_records,
        }
    }
}

// Bound the channel records retained after dispatch. Compression selection has its own staging.
const PENDING_CHANNEL_BYTE_LIMIT: usize = 4 * 1024 * 1024;
const PENDING_CHANNEL_ENTRY_LIMIT: usize = 1024;

struct PendingChannels {
    by_schema: BTreeMap<u16, Vec<(Channel, usize)>>,
    bytes: usize,
    len: usize,
    byte_limit: usize,
    entry_limit: usize,
}

impl Default for PendingChannels {
    fn default() -> Self {
        Self::new(PENDING_CHANNEL_BYTE_LIMIT, PENDING_CHANNEL_ENTRY_LIMIT)
    }
}

impl PendingChannels {
    fn new(byte_limit: usize, entry_limit: usize) -> Self {
        Self {
            by_schema: BTreeMap::new(),
            bytes: 0,
            len: 0,
            byte_limit,
            entry_limit,
        }
    }

    fn defer(&mut self, channel: Channel) -> std::result::Result<(), Channel> {
        if self.len >= self.entry_limit {
            return Err(channel);
        }

        // Charge owned string capacities and account for each metadata entry, even when
        // its strings are empty. The entry limit also bounds the queue's container overhead.
        let mut bytes = std::mem::size_of::<(Channel, usize)>()
            .saturating_add(channel.topic.capacity())
            .saturating_add(channel.message_encoding.capacity());
        for (key, value) in &channel.metadata {
            bytes = bytes
                .saturating_add(std::mem::size_of::<(String, String)>())
                .saturating_add(key.capacity())
                .saturating_add(value.capacity());
        }
        if bytes > self.byte_limit - self.bytes {
            return Err(channel);
        }

        self.bytes += bytes;
        self.len += 1;
        self.by_schema
            .entry(channel.schema_id)
            .or_default()
            .push((channel, bytes));
        Ok(())
    }

    /// The schema that a deferred definition of `channel_id` is waiting for.
    fn awaited_schema(&self, channel_id: u16) -> Option<u16> {
        self.by_schema
            .iter()
            .find(|(_, channels)| channels.iter().any(|(channel, _)| channel.id == channel_id))
            .map(|(schema_id, _)| *schema_id)
    }

    fn take(&mut self, schema_id: u16) -> impl Iterator<Item = Channel> {
        let channels = self.by_schema.remove(&schema_id).unwrap_or_default();
        self.len -= channels.len();
        self.bytes -= channels.iter().map(|(_, bytes)| bytes).sum::<usize>();
        channels.into_iter().map(|(channel, _)| channel)
    }
}

/// Schemas and channels repeated in the summary section, by ID.
#[derive(Default)]
struct SummaryDefinitions {
    schemas: BTreeMap<u16, Record<'static>>,
    channels: BTreeMap<u16, Channel>,
}

struct RecoveryState<'a> {
    input: &'a mut dyn ByteSource,
    stats: RecoverStats,
    // Messages are written only after their channel is registered with the writer.
    known_channels: BTreeSet<u16>,
    // Read when the first message on an unknown channel turns up. Empty if it can't be read.
    summary: Option<SummaryDefinitions>,
    // Unknown channels already looked up in the summary, and warned about if that didn't help.
    // Losing the chunk that defines a channel can orphan every later message on it, so do this once
    // per channel rather than once per message.
    unknown_channels: BTreeSet<u16>,
    pending_channels: PendingChannels,
}

/// Recovers as much data as possible from a (possibly damaged) MCAP, writing a valid output.
///
/// Exit codes (mapped centrally by `CommandOutcome` in `main`):
/// - 0: successful recovery, no data loss (`CommandOutcome::Success`)
/// - 1: hard failure (`Err`, handled by `main`)
/// - 2: command-line parsing error (owned by clap)
/// - 3: successful recovery with warning-level data loss (`CommandOutcome::Warnings`)
pub fn run(ctx: &CommandContext, args: RecoverCommand) -> Result<CommandOutcome> {
    let source_options = source::SourceOptions::new(ctx.allow_remote_scan());
    if let (Some(input), Some(output)) = (args.file.as_deref(), args.output.as_deref()) {
        source::ensure_distinct_local_input_output(input, output)?;
    }
    // Recovery scans forward, and uses the summary only if it can seek, so stdin is read as it
    // arrives rather than spooled; a path or URL opens as a random-access source. A remote needs
    // the opt-in whether it is ranged or downloaded, checked before any request goes out.
    let mut input: Box<dyn ByteSource> = match args.file.as_deref() {
        Some(path) => byte_source::open_byte_source_for_scan(path, source_options)?,
        None => Box::new(byte_source::SequentialSource::stdin()?),
    };
    let compression = resolve_compression(&args.compression)?;

    let stats = if let Some(output) = &args.output {
        crate::output::write_file(output, true, |file| {
            let (stats, _) =
                recover_to_sink(input.as_mut(), file, compression, args.chunk_size, false)?;
            Ok(stats)
        })?
    } else {
        if std::io::stdout().is_terminal() {
            bail!("{}", source::PLEASE_REDIRECT);
        }
        let stdout = std::io::stdout();
        let writer = mcap::write::NoSeek::new(stdout.lock());
        let (stats, _) =
            recover_to_sink(input.as_mut(), writer, compression, args.chunk_size, true)?;
        stats
    };

    eprintln!(
        "Recovered {}, {}, and {}.",
        count(stats.messages.recovered, "message"),
        count(stats.attachments.recovered, "attachment"),
        count(stats.metadata.recovered, "metadata record"),
    );

    // A clean recovery exits 0; warning-level data loss reports `CommandOutcome::Warnings` (exit 3)
    // so `main` sets the exit code only after every output sink has been flushed and dropped.
    if stats.is_lossy() {
        let discarded: Vec<_> = stats
            .discarded_counts()
            .into_iter()
            .map(|(n, noun)| count(n, noun))
            .collect();
        let mut parts = Vec::new();
        // A damaged chunk may have been partly or fully recovered, so don't call it discarded.
        if stats.chunks.discarded > 0 {
            parts.push(format!(
                "{} damaged",
                count(stats.chunks.discarded, "chunk")
            ));
        }
        if !discarded.is_empty() {
            parts.push(format!("discarded {}", discarded.join(" and ")));
        }
        if stats.used_summary {
            parts.push("used channel definitions from the summary".to_string());
        }
        if stats.truncated {
            parts.push("stopped early (input truncated), so trailing data may be lost".to_string());
        }
        eprintln!("Recovery was lossy: {}.", parts.join("; "));
        return Ok(CommandOutcome::Warnings);
    }
    Ok(CommandOutcome::Success)
}

/// Formats a count with a naive plural (`1 message`, `0 messages`); nouns pluralize with a
/// trailing `s` (`metadata record` -> `metadata records`).
fn count(n: u64, noun: &str) -> String {
    if n == 1 {
        format!("{n} {noun}")
    } else {
        format!("{n} {noun}s")
    }
}

/// Resolves the requested output compression. `preserve` decides the codec from the input stream
/// (see [`CompressionSelection::Preserve`]); the explicit codecs map straight through.
fn resolve_compression(spec: &str) -> Result<CompressionSelection> {
    match spec {
        "preserve" => Ok(CompressionSelection::Preserve),
        "none" | "" => Ok(CompressionSelection::Explicit(None)),
        "zstd" => Ok(CompressionSelection::Explicit(Some(Compression::Zstd))),
        "lz4" => Ok(CompressionSelection::Explicit(Some(Compression::Lz4))),
        other => bail!(
            "unrecognized compression '{other}': valid options are 'preserve', 'none', 'zstd', or 'lz4'"
        ),
    }
}

fn compression_from_str(name: &str) -> Option<Compression> {
    match name {
        "zstd" => Some(Compression::Zstd),
        "lz4" => Some(Compression::Lz4),
        // Empty string means uncompressed; an unrecognized codec can't be preserved, so fall back
        // to uncompressed output for the re-encoded data.
        _ => None,
    }
}

fn recover_to_sink<W: Write + Seek>(
    input: &mut dyn ByteSource,
    sink: W,
    compression: CompressionSelection,
    chunk_size: u64,
    disable_seeking: bool,
) -> Result<(RecoverStats, W)> {
    let (stats, mut writer) = recover_records(
        input,
        sink,
        compression,
        chunk_size,
        disable_seeking,
        PendingChannels::default(),
    )?;
    writer.finish().context("failed to finish mcap writer")?;
    Ok((stats, writer.into_inner()))
}

fn build_writer<W: Write + Seek>(
    sink: W,
    header: Option<mcap::records::Header>,
    compression: Option<Compression>,
    chunk_size: u64,
    disable_seeking: bool,
) -> Result<mcap::Writer<W>> {
    let mut write_options = WriteOptions::new()
        .chunk_size(Some(chunk_size))
        .compression(compression)
        .disable_seeking(disable_seeking);

    write_options = write_options.library(crate::cli::LIBRARY_IDENTIFIER.clone());
    if let Some(header) = header {
        write_options = write_options.profile(header.profile);
    }

    write_options
        .create(sink)
        .context("failed to create mcap writer")
}

fn compression_for_writer(
    selection: CompressionSelection,
    first_chunk_compression: Option<&str>,
) -> Option<Compression> {
    match selection {
        CompressionSelection::Explicit(compression) => compression,
        CompressionSelection::Preserve => first_chunk_compression.and_then(compression_from_str),
    }
}

fn ensure_writer<'a, W: Write + Seek>(
    writer: &'a mut Option<mcap::Writer<W>>,
    sink: &mut Option<W>,
    header: &Option<mcap::records::Header>,
    compression: CompressionSelection,
    first_chunk_compression: Option<&str>,
    chunk_size: u64,
    disable_seeking: bool,
) -> Result<&'a mut mcap::Writer<W>> {
    if writer.is_none() {
        let sink = sink
            .take()
            .expect("sink should be available until writer is initialized");
        *writer = Some(build_writer(
            sink,
            header.clone(),
            compression_for_writer(compression, first_chunk_compression),
            chunk_size,
            disable_seeking,
        )?);
    }
    Ok(writer.as_mut().expect("writer should be initialized"))
}

/// Streams every record from a (possibly damaged) MCAP, decoding chunks, and re-writes the records
/// through the writer. The writer rebuilds chunks, indexes, the summary section, and CRCs, so the
/// output is always a valid MCAP.
fn recover_records<W: Write + Seek>(
    input: &mut dyn ByteSource,
    sink: W,
    compression: CompressionSelection,
    chunk_size: u64,
    disable_seeking: bool,
    pending_channels: PendingChannels,
) -> Result<(RecoverStats, mcap::Writer<W>)> {
    let mut reader = SansIoReader::new_with_options(
        LinearReaderOptions::default()
            .with_skip_end_magic(true)
            .with_emit_chunks(true)
            // Recover decodes chunk payloads even when the stored chunk CRC is wrong.
            .with_validate_chunk_crcs(false)
            .with_record_length_limit(RECOVER_RECORD_LENGTH_LIMIT),
    );

    let mut sink = Some(sink);
    let mut writer = None;
    let mut header = None;
    let mut pending_records: Vec<Record<'static>> = Vec::new();
    let mut state = RecoveryState {
        input,
        stats: RecoverStats::default(),
        known_channels: BTreeSet::new(),
        summary: None,
        unknown_channels: BTreeSet::new(),
        pending_channels,
    };
    let mut saw_any_record = false;
    let mut pos = 0u64;
    let mut next_record_offset = mcap::MAGIC.len() as u64;

    while let Some(event) = reader.next_event() {
        match event {
            Ok(LinearReadEvent::ReadRequest(need)) => {
                let buf = reader.insert(need);
                let n = match state.input.read_into(pos, buf) {
                    Ok(n) => n,
                    Err(err) if saw_any_record => {
                        warn!("{err:#} -- stopping recovery scan");
                        state.stats.truncated = true;
                        break;
                    }
                    Err(err) => return Err(err).context("failed to read input"),
                };
                if n == 0 && !saw_any_record {
                    return Err(mcap::McapError::UnexpectedEof.into());
                }
                reader.notify_read(n);
                pos = pos.saturating_add(n as u64);
            }
            Ok(LinearReadEvent::Record { opcode, data }) => {
                saw_any_record = true;
                let record_offset = next_record_offset;
                next_record_offset += 9 + data.len() as u64;
                let record = match mcap::parse_record(opcode, data) {
                    Ok(record) => record,
                    Err(err) => {
                        warn!(
                            "failed to parse record opcode 0x{opcode:02x} at offset {record_offset}: {err:#}; skipping"
                        );
                        state.stats.record_kind_mut(opcode).discarded += 1;
                        continue;
                    }
                };

                match record {
                    Record::Header(parsed_header) => {
                        if writer.is_none() {
                            header = Some(parsed_header);
                        }
                        state.stats.headers.recovered += 1;
                    }
                    Record::Chunk {
                        header: chunk_header,
                        data,
                    } => {
                        let writer = ensure_writer(
                            &mut writer,
                            &mut sink,
                            &header,
                            compression,
                            Some(&chunk_header.compression),
                            chunk_size,
                            disable_seeking,
                        )?;
                        flush_pending_records(writer, &mut state, &mut pending_records)?;
                        recover_chunk_records(
                            writer,
                            &mut state,
                            chunk_header,
                            data.as_ref(),
                            record_offset,
                        )?;
                    }
                    Record::DataEnd(_) | Record::Footer(_) => {
                        let writer = ensure_writer(
                            &mut writer,
                            &mut sink,
                            &header,
                            compression,
                            None,
                            chunk_size,
                            disable_seeking,
                        )?;
                        flush_pending_records(writer, &mut state, &mut pending_records)?;
                        break;
                    }
                    record => {
                        if should_buffer_until_compression_known(compression, &writer, &record) {
                            pending_records.push(record.into_owned());
                            continue;
                        }
                        // For `preserve` without a pre-detected source compression, loose
                        // schemas/channels/metadata are buffered above until a chunk can choose the
                        // codec. Reaching this path before a writer exists means either compression
                        // is already known, or a loose record that carries no codec signal (a
                        // message, attachment, or other record) has proven we should start with
                        // uncompressed output.
                        let writer = ensure_writer(
                            &mut writer,
                            &mut sink,
                            &header,
                            compression,
                            None,
                            chunk_size,
                            disable_seeking,
                        )?;
                        flush_pending_records(writer, &mut state, &mut pending_records)?;
                        recover_record(writer, &mut state, record)?;
                    }
                }
            }
            Err(err) => {
                if !saw_any_record {
                    return Err(err).context("failed to read any records from input");
                }
                // Warning-level data loss: the sans-io reader has no resync primitive after a
                // stream-level decode failure (truncation, corrupt top-level framing), so stop and
                // keep what we have.
                warn!("{err:#} -- stopping recovery scan");
                state.stats.truncated = true;
                break;
            }
        }
    }

    let writer = match writer {
        Some(writer) => writer,
        None => build_writer(
            sink.expect("sink should be available if writer was never initialized"),
            header,
            compression_for_writer(compression, None),
            chunk_size,
            disable_seeking,
        )?,
    };
    let mut writer = writer;
    flush_pending_records(&mut writer, &mut state, &mut pending_records)?;

    let unresolved = state.pending_channels.len as u64;
    if unresolved > 0 {
        warn!(
            "skipping {} whose schemas were never recovered",
            count(unresolved, "channel")
        );
        state.stats.channels.discarded += unresolved;
    }

    Ok((state.stats, writer))
}

/// Under `preserve`, the output codec is only knowable once we reach the first chunk, so we defer
/// creating the writer by buffering the small, structural records that the spec allows ahead of the
/// first chunk (`[Header][Schema/Channel/Metadata...][Chunk]`).
///
/// Attachments are deliberately *not* buffered: per the spec they never appear inside a chunk
/// (op=0x09 "Attachment records must not appear within a chunk"), so a loose attachment carries no
/// signal about the following chunks' compression, yet it can be arbitrarily large. Buffering it
/// would risk holding the whole attachment in memory to learn nothing. A message/attachment/other
/// record reached before any chunk instead commits the output to uncompressed; an attachment is
/// byte-identical regardless of file compression, so preservation only differs for the (rare)
/// chunks after it.
fn should_buffer_until_compression_known<W: Write + Seek>(
    compression: CompressionSelection,
    writer: &Option<mcap::Writer<W>>,
    record: &Record<'_>,
) -> bool {
    matches!(compression, CompressionSelection::Preserve)
        && writer.is_none()
        && matches!(
            record,
            Record::Schema { .. } | Record::Channel(_) | Record::Metadata(_)
        )
}

fn flush_pending_records<W: Write + Seek>(
    writer: &mut mcap::Writer<W>,
    state: &mut RecoveryState,
    pending_records: &mut Vec<Record<'static>>,
) -> Result<()> {
    for record in std::mem::take(pending_records) {
        recover_record(writer, state, record)?;
    }
    Ok(())
}

/// Recovers the records in one chunk, skipping what can't be read. A malformed record loses only
/// itself; a decompression or framing error loses the rest of the chunk. The chunk record's own
/// length says where the next record starts, so the scan can carry on after it.
fn recover_chunk_records<W: Write + Seek>(
    writer: &mut mcap::Writer<W>,
    state: &mut RecoveryState,
    chunk_header: mcap::records::ChunkHeader,
    chunk_data: &[u8],
    chunk_offset: u64,
) -> Result<()> {
    let mut chunk_reader = match mcap::read::ChunkReader::new(chunk_header, chunk_data) {
        Ok(reader) => reader,
        Err(err) => {
            warn!("failed to decode chunk at offset {chunk_offset}: {err:#}; skipping it");
            state.stats.chunks.discarded += 1;
            return Ok(());
        }
    };

    let mut damaged = false;
    loop {
        let err = match chunk_reader.next() {
            Some(Ok(Record::DataEnd(_) | Record::Footer(_))) => {
                anyhow!("unexpected data end or footer record")
            }
            Some(Ok(record)) => {
                recover_record(writer, state, record)?;
                continue;
            }
            // Terminal value for a chunk whose stored CRC doesn't match its (decodable) bytes.
            // `ChunkReader` post-validates, yielding every record before reporting this, so all
            // readable records were already recovered -- not lossy. The bad input CRC is ignored:
            // the writer recomputes a correct CRC on re-encode. (A payload that fails to decode
            // instead raises a different mid-stream error, handled as loss below.)
            Some(Err(mcap::McapError::BadChunkCrc { saved, calculated })) => {
                if !damaged {
                    info!(
                        "chunk at offset {chunk_offset} has a CRC mismatch (expected {saved:08X}, got {calculated:08X}); records were decoded and CRC will be recomputed"
                    );
                }
                break;
            }
            // The reader continues after a malformed record, and returns `None` after an error it
            // can't continue from.
            Some(Err(err)) => err.into(),
            None => break,
        };
        // Warn once per chunk, because every record in it may be malformed.
        // `{err:#}` would append a multi-line backtrace to a record parse error.
        if !damaged {
            warn!("damaged chunk at offset {chunk_offset}: {err}; skipping what can't be read");
            damaged = true;
        }
    }

    if damaged {
        state.stats.chunks.discarded += 1;
    } else {
        state.stats.chunks.recovered += 1;
    }
    Ok(())
}

fn recover_channel<W: Write + Seek>(
    writer: &mut mcap::Writer<W>,
    state: &mut RecoveryState,
    channel: Channel,
) -> Result<()> {
    match writer.add_channel_with_id(
        channel.id,
        channel.schema_id,
        &channel.topic,
        &channel.message_encoding,
        &channel.metadata,
    ) {
        Ok(_) => {
            state.known_channels.insert(channel.id);
            state.stats.channels.recovered += 1;
        }
        Err(mcap::McapError::UnknownSchema(..)) if !state.known_channels.contains(&channel.id) => {
            if let Err(channel) = state.pending_channels.defer(channel) {
                warn!(
                    "skipping channel id {} ({}): pending channel limit reached",
                    channel.id, channel.topic
                );
                state.stats.channels.discarded += 1;
            }
        }
        Err(err @ mcap::McapError::Io(_)) => {
            return Err(err).context("failed to write recovered channel");
        }
        Err(err) => {
            warn!(
                "skipping channel id {} ({}): {err:#}",
                channel.id, channel.topic
            );
            state.stats.channels.discarded += 1;
        }
    }
    Ok(())
}

/// Reads the schemas and channels in the summary section. Fails if the section is missing or
/// damaged, including when its CRC doesn't match.
fn read_summary_definitions(input: &mut dyn ByteSource) -> Result<SummaryDefinitions> {
    // The opcode, length and CRC of the data end record, which comes right before the summary.
    const DATA_END_RECORD_LEN: u64 = 9 + 4;

    let (footer_start, footer) = byte_source::read_footer(input)?;
    if footer.summary_start == 0 {
        bail!("the file has no summary");
    }
    // The reader starts checking the summary CRC at the data end record, so start there.
    let mut pos = footer
        .summary_start
        .checked_sub(DATA_END_RECORD_LEN)
        .filter(|_| footer.summary_start <= footer_start)
        .context("the footer has a bad summary offset")?;
    let mut reader = SansIoReader::new_with_options(
        LinearReaderOptions::default()
            .with_skip_start_magic(true)
            .with_skip_end_magic(true)
            .with_emit_chunks(true)
            .with_validate_summary_section_crc(true)
            .with_record_length_limit(RECOVER_RECORD_LENGTH_LIMIT),
    );
    let mut definitions = SummaryDefinitions::default();
    let mut saw_data_end = false;
    while let Some(event) = reader.next_event() {
        match event? {
            LinearReadEvent::ReadRequest(need) => {
                let n = input.read_into(pos, reader.insert(need))?;
                reader.notify_read(n);
                pos += n as u64;
            }
            LinearReadEvent::Record { opcode, data } => match opcode {
                op::DATA_END if !saw_data_end => saw_data_end = true,
                _ if !saw_data_end => bail!("the footer has a bad summary offset"),
                op::SCHEMA | op::CHANNEL => match mcap::parse_record(opcode, data)?.into_owned() {
                    Record::Channel(channel) => {
                        definitions.channels.insert(channel.id, channel);
                    }
                    Record::Schema { header, data } => {
                        definitions
                            .schemas
                            .insert(header.id, Record::Schema { header, data });
                    }
                    _ => {}
                },
                op::FOOTER => {
                    // A damaged opcode can make another record look like a footer without a CRC.
                    if !matches!(mcap::parse_record(opcode, data)?, Record::Footer(found) if found == footer)
                    {
                        bail!("the summary has an unexpected footer");
                    }
                    return Ok(definitions);
                }
                _ => {}
            },
        }
    }
    bail!("the summary has no footer")
}

/// Registers a channel that has messages but no usable definition before them, using the summary.
/// Does nothing if the summary can't help. A definition already found in the data section takes
/// priority, even if it is still waiting for its schema.
fn restore_channel_from_summary<W: Write + Seek>(
    writer: &mut mcap::Writer<W>,
    state: &mut RecoveryState,
    channel_id: u16,
) -> Result<()> {
    if state.summary.is_none() {
        // This always fails for stdin, which has no known size and can only be read forward.
        let definitions = read_summary_definitions(state.input).unwrap_or_else(|err| {
            info!("can't look up lost channels in the summary: {err}");
            SummaryDefinitions::default()
        });
        state.summary = Some(definitions);
    }
    if state.pending_channels.awaited_schema(channel_id).is_none() {
        let summary = state.summary.as_mut().expect("summary was just set");
        if let Some(channel) = summary.channels.remove(&channel_id) {
            recover_channel(writer, state, channel)?;
        }
    }
    // The channel is still waiting if its schema is lost too. Recovering the schema registers
    // every channel that waits for it.
    if let Some(schema_id) = state.pending_channels.awaited_schema(channel_id) {
        let summary = state.summary.as_mut().expect("summary was just set");
        if let Some(schema) = summary.schemas.remove(&schema_id) {
            recover_record(writer, state, schema)?;
        }
    }
    if state.known_channels.contains(&channel_id) {
        warn!("no usable definition of channel id {channel_id} before its messages; using the summary");
        state.stats.used_summary = true;
    }
    Ok(())
}

fn recover_record<W: Write + Seek>(
    writer: &mut mcap::Writer<W>,
    state: &mut RecoveryState,
    record: Record<'_>,
) -> Result<()> {
    match record {
        Record::Header(_) => {
            state.stats.headers.recovered += 1;
        }
        Record::Schema { header, data } => {
            match writer.add_schema_with_id(
                header.id,
                &header.name,
                &header.encoding,
                data.as_ref(),
            ) {
                Ok(_) => {
                    state.stats.schemas.recovered += 1;
                    for channel in state.pending_channels.take(header.id) {
                        recover_channel(writer, state, channel)?;
                    }
                }
                Err(err @ mcap::McapError::Io(_)) => {
                    return Err(err).context("failed to write recovered schema");
                }
                Err(err) => {
                    warn!(
                        "skipping schema id {} ({}): {err:#}",
                        header.id, header.name
                    );
                    state.stats.schemas.discarded += 1;
                }
            }
        }
        Record::Channel(channel) => recover_channel(writer, state, channel)?,
        Record::Message { header, data } => {
            if !state.known_channels.contains(&header.channel_id)
                && state.unknown_channels.insert(header.channel_id)
            {
                restore_channel_from_summary(writer, state, header.channel_id)?;
                if !state.known_channels.contains(&header.channel_id) {
                    warn!(
                        "skipping messages for unknown channel id {}",
                        header.channel_id
                    );
                }
            }
            if !state.known_channels.contains(&header.channel_id) {
                state.stats.messages.discarded += 1;
                return Ok(());
            }
            writer
                .write_to_known_channel(&header, data.as_ref())
                .context("failed to write recovered message")?;
            state.stats.messages.recovered += 1;
        }
        Record::Attachment { header, data, .. } => {
            writer
                .attach(&mcap::Attachment {
                    log_time: header.log_time,
                    create_time: header.create_time,
                    name: header.name,
                    media_type: header.media_type,
                    data,
                })
                .context("failed to write recovered attachment")?;
            state.stats.attachments.recovered += 1;
        }
        Record::Metadata(metadata) => {
            writer
                .write_metadata(&metadata)
                .context("failed to write recovered metadata")?;
            state.stats.metadata.recovered += 1;
        }
        // Indexes/statistics are regenerated.
        _ => {}
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::collections::BTreeMap;
    use std::io::Cursor;

    use mcap::records::{op, MessageHeader, Record};

    use super::{recover_to_sink, RecoverStats};
    use crate::cli::RecoverCommand;
    use crate::context::CommandContext;

    const OPCODE_LEN_SIZE: usize = 1 + 8;

    fn write_test_input(compression: Option<mcap::Compression>) -> Vec<u8> {
        let mut output = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(Some(1024 * 1024))
                .compression(compression)
                .library("test-recorder/0.0")
                .create(&mut output)
                .expect("writer");
            let schema_id = writer
                .add_schema("schema", "jsonschema", br#"{}"#)
                .expect("schema");
            let camera_a = writer
                .add_channel(schema_id, "camera_a", "json", &BTreeMap::new())
                .expect("channel");
            let camera_b = writer
                .add_channel(schema_id, "camera_b", "json", &BTreeMap::new())
                .expect("channel");
            let radar = writer
                .add_channel(0, "radar_a", "json", &BTreeMap::new())
                .expect("channel");
            for i in 0..100 {
                for (channel_id, byte) in [(camera_a, b'a'), (camera_b, b'b'), (radar, b'c')] {
                    writer
                        .write_to_known_channel(
                            &MessageHeader {
                                channel_id,
                                sequence: i,
                                log_time: i as u64,
                                publish_time: i as u64,
                            },
                            &[byte],
                        )
                        .expect("write");
                }
            }
            writer
                .attach(&mcap::Attachment {
                    log_time: 50,
                    create_time: 50,
                    name: "attachment".to_string(),
                    media_type: "application/octet-stream".to_string(),
                    data: Cow::Borrowed(&[1, 2, 3]),
                })
                .expect("attachment");
            writer
                .write_metadata(&mcap::records::Metadata {
                    name: "metadata".to_string(),
                    metadata: BTreeMap::from([("k".to_string(), "v".to_string())]),
                })
                .expect("metadata");
            writer.finish().expect("finish");
        }
        output.into_inner()
    }

    fn corrupt_leading_header_body(input: &[u8]) -> Vec<u8> {
        let header_offset = mcap::MAGIC.len();
        assert_eq!(input[header_offset], op::HEADER);
        let header_len = u64::from_le_bytes(
            input[header_offset + 1..header_offset + OPCODE_LEN_SIZE]
                .try_into()
                .expect("header length bytes"),
        ) as usize;
        let records_after_header = header_offset + OPCODE_LEN_SIZE + header_len;

        let mut corrupted = Vec::new();
        corrupted.extend_from_slice(mcap::MAGIC);
        corrupted.push(op::HEADER);
        corrupted.extend_from_slice(&1u64.to_le_bytes());
        corrupted.push(0);
        corrupted.extend_from_slice(&input[records_after_header..]);
        corrupted
    }

    fn input_with_huge_record_after_header() -> Vec<u8> {
        let input = write_test_input(None);
        let header_offset = mcap::MAGIC.len();
        assert_eq!(input[header_offset], op::HEADER);
        let header_len = u64::from_le_bytes(
            input[header_offset + 1..header_offset + OPCODE_LEN_SIZE]
                .try_into()
                .expect("header length bytes"),
        ) as usize;
        let records_after_header = header_offset + OPCODE_LEN_SIZE + header_len;

        let mut corrupted = input[..records_after_header].to_vec();
        corrupted.push(op::MESSAGE);
        corrupted.extend_from_slice(&u64::MAX.to_le_bytes());
        corrupted
    }

    fn bytes_before_data_end(bytes: &[u8]) -> &[u8] {
        let mut offset = mcap::MAGIC.len();
        let limit = bytes.len().saturating_sub(mcap::MAGIC.len());
        while offset + OPCODE_LEN_SIZE <= limit {
            let opcode = bytes[offset];
            let length = u64::from_le_bytes(
                bytes[offset + 1..offset + OPCODE_LEN_SIZE]
                    .try_into()
                    .expect("record length bytes"),
            ) as usize;
            if opcode == op::DATA_END {
                return &bytes[..offset];
            }
            offset += OPCODE_LEN_SIZE + length;
        }
        panic!("no DataEnd found");
    }

    fn append_chunks_from(source: &[u8], target: &mut Vec<u8>) {
        let mut offset = mcap::MAGIC.len();
        let limit = source.len().saturating_sub(mcap::MAGIC.len());
        while offset + OPCODE_LEN_SIZE <= limit {
            let opcode = source[offset];
            let length = u64::from_le_bytes(
                source[offset + 1..offset + OPCODE_LEN_SIZE]
                    .try_into()
                    .expect("record length bytes"),
            ) as usize;
            let end = offset + OPCODE_LEN_SIZE + length;
            if opcode == op::CHUNK {
                target.extend_from_slice(&source[offset..end]);
            }
            offset = end;
        }
    }

    fn write_metadata_then_zstd_chunk_input() -> Vec<u8> {
        let mut metadata_only = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .use_chunks(false)
                .create(&mut metadata_only)
                .expect("writer");
            writer
                .write_metadata(&mcap::records::Metadata {
                    name: "before-chunk".to_string(),
                    metadata: BTreeMap::from([("source".to_string(), "metadata".to_string())]),
                })
                .expect("metadata");
            writer.finish().expect("finish");
        }

        let zstd_chunked = write_test_input(Some(mcap::Compression::Zstd));
        let mut mixed = bytes_before_data_end(metadata_only.get_ref()).to_vec();
        append_chunks_from(&zstd_chunked, &mut mixed);
        mixed
    }

    fn write_attachment_then_zstd_chunk_input(attachment_size: usize) -> Vec<u8> {
        let mut attachment_only = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .use_chunks(false)
                .create(&mut attachment_only)
                .expect("writer");
            writer
                .attach(&mcap::Attachment {
                    log_time: 1,
                    create_time: 1,
                    name: "before-chunk".to_string(),
                    media_type: "application/octet-stream".to_string(),
                    data: Cow::Owned(vec![0xAB; attachment_size]),
                })
                .expect("attachment");
            writer.finish().expect("finish");
        }

        let zstd_chunked = write_test_input(Some(mcap::Compression::Zstd));
        let mut mixed = bytes_before_data_end(attachment_only.get_ref()).to_vec();
        append_chunks_from(&zstd_chunked, &mut mixed);
        mixed
    }

    fn recover_to_vec(input: &[u8], compression: &str) -> (Vec<u8>, RecoverStats) {
        let target = super::resolve_compression(compression).expect("compression");
        recover_to_vec_with_selection(input, target)
    }

    fn recover_to_vec_with_selection(
        input: &[u8],
        compression: super::CompressionSelection,
    ) -> (Vec<u8>, RecoverStats) {
        let mut source = crate::byte_source::MemorySource::new(input.to_vec());
        let (stats, output) = recover_to_sink(
            &mut source,
            Cursor::new(Vec::new()),
            compression,
            1024 * 1024,
            false,
        )
        .expect("recover should succeed");
        (output.into_inner(), stats)
    }

    fn count_output_records(bytes: &[u8]) -> (usize, usize, usize) {
        let message_count = mcap::MessageStream::new(bytes)
            .expect("message stream")
            .count();
        let mut attachment_count = 0usize;
        let mut metadata_count = 0usize;
        for record in mcap::read::LinearReader::new(bytes)
            .expect("linear reader")
            .map(|record| record.expect("record parse"))
        {
            match record {
                Record::Attachment { .. } => attachment_count += 1,
                Record::Metadata(_) => metadata_count += 1,
                _ => {}
            }
        }
        (message_count, attachment_count, metadata_count)
    }

    fn chunk_compressions(bytes: &[u8]) -> Vec<String> {
        mcap::read::LinearReader::new(bytes)
            .expect("linear reader")
            .filter_map(|record| match record.expect("record parse") {
                Record::Chunk { header, .. } => Some(header.compression),
                _ => None,
            })
            .collect()
    }

    fn first_chunk_crc_offset(input: &[u8]) -> Option<usize> {
        let mut offset = mcap::MAGIC.len();
        let limit = input.len().saturating_sub(mcap::MAGIC.len());
        while offset + OPCODE_LEN_SIZE <= limit {
            let opcode = input[offset];
            let length = u64::from_le_bytes(
                input[offset + 1..offset + OPCODE_LEN_SIZE]
                    .try_into()
                    .expect("record length bytes"),
            ) as usize;
            let end = offset + OPCODE_LEN_SIZE + length;
            if opcode == op::CHUNK {
                // uncompressed_crc sits after message_start_time + message_end_time +
                // uncompressed_size (3 * u64) within the chunk record body.
                let crc_offset = offset + OPCODE_LEN_SIZE + 24;
                return (crc_offset + 4 <= end).then_some(crc_offset);
            }
            offset = end;
        }
        None
    }

    // The writer enforces dependency order, so encode the few records we deliberately reorder.
    fn append_fixture_record(
        output: &mut Vec<u8>,
        opcode: u8,
        header: &impl binrw::BinWrite<Args<'static> = ()>,
        data: &[u8],
    ) {
        let mut body = Cursor::new(Vec::new());
        header
            .write_options(&mut body, binrw::Endian::Little, ())
            .expect("encode record fields");
        let body = body.into_inner();
        output.push(opcode);
        output.extend_from_slice(&((body.len() + data.len()) as u64).to_le_bytes());
        output.extend_from_slice(&body);
        output.extend_from_slice(data);
    }

    fn fixture_channel(id: u16, schema_id: u16) -> mcap::records::Channel {
        mcap::records::Channel {
            id,
            schema_id,
            topic: format!("/test/{id}"),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
        }
    }

    fn append_fixture_schema(output: &mut Vec<u8>, id: u16) {
        append_fixture_record(
            output,
            op::SCHEMA,
            &mcap::records::SchemaHeader {
                id,
                name: "Test".into(),
                encoding: "jsonschema".into(),
            },
            b"\x02\x00\x00\x00{}",
        );
    }

    fn append_fixture_message(output: &mut Vec<u8>, channel_id: u16, sequence: u32) {
        append_fixture_record(
            output,
            op::MESSAGE,
            &MessageHeader {
                channel_id,
                sequence,
                log_time: u64::from(sequence),
                publish_time: u64::from(sequence),
            },
            b"{}",
        );
    }

    fn out_of_order_input(records: &[u8], data_end: bool) -> Vec<u8> {
        let mut input = mcap::MAGIC.to_vec();
        append_fixture_record(
            &mut input,
            op::HEADER,
            &mcap::records::Header {
                profile: String::new(),
                library: "test".into(),
            },
            &[],
        );
        input.extend_from_slice(records);
        if data_end {
            append_fixture_record(
                &mut input,
                op::DATA_END,
                &mcap::records::DataEnd::default(),
                &[],
            );
        }
        input
    }

    #[test]
    fn out_of_order_channels_recover_from_loose_records_and_chunks() {
        let mut channel = Vec::new();
        append_fixture_record(&mut channel, op::CHANNEL, &fixture_channel(7, 9), &[]);

        for chunked_channel in [false, true] {
            let mut records = Vec::new();
            if chunked_channel {
                let size = channel.len() as u64;
                append_fixture_record(
                    &mut records,
                    op::CHUNK,
                    &mcap::records::ChunkHeader {
                        message_start_time: 0,
                        message_end_time: 0,
                        uncompressed_size: size,
                        uncompressed_crc: crc32fast::hash(&channel),
                        compression: String::new(),
                        compressed_size: size,
                    },
                    &channel,
                );
            } else {
                records.extend_from_slice(&channel);
            }
            append_fixture_schema(&mut records, 9);
            append_fixture_message(&mut records, 7, 1);

            let (output, stats) = recover_to_vec(&out_of_order_input(&records, true), "preserve");
            assert!(!stats.is_lossy());
            let messages: Vec<_> = mcap::MessageStream::new(&output)
                .unwrap()
                .collect::<mcap::McapResult<_>>()
                .unwrap();
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].channel.id, 7);
            assert_eq!(messages[0].data.as_ref(), b"{}");
            let summary = mcap::Summary::read(&output).unwrap().unwrap();
            assert_eq!(summary.channels[&7].schema.as_ref().unwrap().id, 9);
        }
    }

    #[test]
    fn out_of_order_channels_keep_later_messages_and_writer_id_rules() {
        let mut records = Vec::new();
        append_fixture_record(&mut records, op::CHANNEL, &fixture_channel(7, 9), &[]);
        append_fixture_record(&mut records, op::CHANNEL, &fixture_channel(8, 9), &[]);
        append_fixture_message(&mut records, 7, 1);
        // Register this ID as schemaless before the earlier pending definition becomes writable.
        append_fixture_record(&mut records, op::CHANNEL, &fixture_channel(8, 0), &[]);
        append_fixture_message(&mut records, 8, 2);
        append_fixture_schema(&mut records, 9);
        append_fixture_message(&mut records, 7, 3);
        append_fixture_message(&mut records, 8, 4);

        let (output, stats) = recover_to_vec(&out_of_order_input(&records, true), "preserve");
        assert!(stats.is_lossy());
        assert_eq!(stats.channels.recovered, 2);
        assert_eq!(stats.channels.discarded, 1);
        assert_eq!(stats.messages.discarded, 1);
        let messages: Vec<_> = mcap::MessageStream::new(&output)
            .unwrap()
            .collect::<mcap::McapResult<_>>()
            .unwrap();
        assert_eq!(
            messages.iter().map(|msg| msg.sequence).collect::<Vec<_>>(),
            [2, 3, 4]
        );
        assert!(messages[0].channel.schema.is_none());
        assert_eq!(messages[1].channel.schema.as_ref().unwrap().id, 9);
        assert!(messages[2].channel.schema.is_none());
    }

    #[test]
    fn out_of_order_channels_charge_metadata_against_byte_limit() {
        let plain = fixture_channel(7, 9);
        let mut with_metadata = plain.clone();
        with_metadata
            .metadata
            .insert("unit".into(), "meters".into());
        let plain_bytes = std::mem::size_of::<(mcap::records::Channel, usize)>()
            + plain.topic.capacity()
            + plain.message_encoding.capacity();
        let mut pending = super::PendingChannels::new(plain_bytes, 8);

        assert!(pending.defer(with_metadata).is_err());
        pending.defer(plain.clone()).unwrap();
        assert_eq!(pending.take(9).collect::<Vec<_>>(), [plain]);
    }

    #[test]
    fn out_of_order_channels_count_cap_rejections_and_unresolved_entries() {
        let mut records = Vec::new();
        append_fixture_record(&mut records, op::CHANNEL, &fixture_channel(1, 11), &[]);
        let mut with_metadata = fixture_channel(2, 12);
        with_metadata
            .metadata
            .insert("unit".into(), "meters".into());
        append_fixture_record(&mut records, op::CHANNEL, &with_metadata, &[]);
        append_fixture_schema(&mut records, 11);
        append_fixture_record(&mut records, op::CHANNEL, &fixture_channel(3, 13), &[]);
        append_fixture_schema(&mut records, 13);
        append_fixture_record(&mut records, op::CHANNEL, &fixture_channel(4, 14), &[]);

        for data_end in [true, false] {
            let mut input = out_of_order_input(&records, data_end);
            if data_end {
                // An otherwise usable schema after DataEnd cannot satisfy the pending channel.
                append_fixture_schema(&mut input, 14);
            }
            // One entry fits in each case. The byte cap has room for one ordinary channel.
            let one_channel_bytes = std::mem::size_of::<(mcap::records::Channel, usize)>() + 16;
            for pending in [
                super::PendingChannels::new(usize::MAX, 1),
                super::PendingChannels::new(one_channel_bytes, 8),
            ] {
                let mut source = crate::byte_source::MemorySource::new(input.clone());
                let (stats, mut output) = super::recover_records(
                    &mut source,
                    Cursor::new(Vec::new()),
                    super::CompressionSelection::Preserve,
                    1024,
                    false,
                    pending,
                )
                .unwrap();
                output.finish().unwrap();
                assert!(stats.is_lossy());
                assert_eq!(stats.channels.recovered, 2);
                assert_eq!(stats.channels.discarded, 2);
                let bytes = output.into_inner().into_inner();
                let summary = mcap::Summary::read(&bytes).unwrap().unwrap();
                assert_eq!(summary.channels.len(), 2);
                assert!(summary.channels.contains_key(&1));
                assert!(summary.channels.contains_key(&3));
            }
        }
    }

    #[test]
    fn recovers_valid_input_with_attachments_and_metadata() {
        let input = write_test_input(Some(mcap::Compression::Zstd));
        let (output, stats) = recover_to_vec(&input, "preserve");
        let (messages, attachments, metadata) = count_output_records(&output);
        assert_eq!(messages, 300);
        assert_eq!(attachments, 1);
        assert_eq!(metadata, 1);
        assert_eq!(stats.headers.recovered, 1);
        assert_eq!(stats.messages.recovered, 300);
        assert_eq!(stats.attachments.recovered, 1);
        assert_eq!(stats.metadata.recovered, 1);
        assert!(!stats.is_lossy());
    }

    #[test]
    fn run_rejects_same_input_and_output_without_truncating() {
        let input = write_test_input(Some(mcap::Compression::Zstd));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("same-path.mcap");
        std::fs::write(&path, &input).expect("write input");

        let err = super::run(
            &CommandContext::default(),
            RecoverCommand {
                file: Some(path.clone()),
                output: Some(path.clone()),
                chunk_size: mcap::WriteOptions::DEFAULT_CHUNK_SIZE,
                compression: "preserve".to_string(),
            },
        )
        .expect_err("same input/output should fail");

        assert!(err.to_string().contains("input and output paths"));
        assert_eq!(std::fs::read(&path).expect("read input"), input);
    }

    #[test]
    fn recover_stamps_cli_writer_library() {
        let input = write_test_input(Some(mcap::Compression::Zstd));
        let (output, _) = recover_to_vec(&input, "preserve");
        // The fixture's `test-recorder/0.0` library is overwritten with the CLI's own identity.
        let library = crate::parse::read_header(&output)
            .expect("read header")
            .expect("header present")
            .library;
        assert_eq!(library, *crate::cli::LIBRARY_IDENTIFIER);
    }

    #[test]
    fn recovers_data_after_corrupt_leading_header() {
        let input = corrupt_leading_header_body(&write_test_input(None));
        let (output, stats) = recover_to_vec(&input, "preserve");
        let (messages, attachments, metadata) = count_output_records(&output);
        assert_eq!(messages, 300);
        assert_eq!(attachments, 1);
        assert_eq!(metadata, 1);
        assert_eq!(stats.messages.recovered, 300);
        assert_eq!(stats.headers.discarded, 1);
        assert!(stats.is_lossy());
        // The source header was discarded, but the output is still stamped with the CLI writer
        // identity rather than falling back to the crate default.
        let library = crate::parse::read_header(&output)
            .expect("read header")
            .expect("header present")
            .library;
        assert_eq!(library, *crate::cli::LIBRARY_IDENTIFIER);
    }

    /// Reader that fails partway through its data, like a pipe whose writer died.
    struct FailingReader {
        data: Cursor<Vec<u8>>,
        fail_at: u64,
    }

    impl std::io::Read for FailingReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let remaining = self.fail_at.saturating_sub(self.data.position());
            if remaining == 0 {
                return Err(std::io::Error::other("input stream failed"));
            }
            let limit = usize::try_from(remaining)
                .unwrap_or(usize::MAX)
                .min(buf.len());
            self.data.read(&mut buf[..limit])
        }
    }

    #[test]
    fn sequential_input_failing_mid_stream_keeps_recovered_records() {
        // Many small chunks, so a failure partway through the data section leaves complete
        // chunks before it.
        let mut input = Vec::new();
        {
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(Some(256))
                .compression(None)
                .create(Cursor::new(&mut input))
                .expect("writer");
            let schema_id = writer
                .add_schema("schema", "jsonschema", br#"{}"#)
                .expect("schema");
            let channel_id = writer
                .add_channel(schema_id, "/demo", "json", &BTreeMap::new())
                .expect("channel");
            for i in 0..300u32 {
                writer
                    .write_to_known_channel(
                        &MessageHeader {
                            channel_id,
                            sequence: i,
                            log_time: u64::from(i),
                            publish_time: u64::from(i),
                        },
                        b"payload",
                    )
                    .expect("write");
            }
            writer.finish().expect("finish");
        }
        let summary = mcap::Summary::read(&input)
            .expect("read summary")
            .expect("summary present");
        assert!(
            summary.chunk_indexes.len() > 2,
            "fixture should span many chunks"
        );
        let fail_at = summary.chunk_indexes[summary.chunk_indexes.len() / 2].chunk_start_offset;

        let mut source = crate::byte_source::SequentialSource::new(
            FailingReader {
                data: Cursor::new(input),
                fail_at,
            },
            "<pipe>",
        );
        let target = super::resolve_compression("none").expect("compression");
        let (stats, output) =
            recover_to_sink(&mut source, Cursor::new(Vec::new()), target, 1024, false)
                .expect("a mid-stream read error is lossy, not fatal");
        assert!(stats.truncated);
        assert!(stats.is_lossy());
        let (messages, _, _) = count_output_records(&output.into_inner());
        assert!(
            messages > 0 && messages < 300,
            "expected a partial recovery, got {messages} of 300 messages"
        );
    }

    #[test]
    fn huge_record_length_after_header_is_lossy_not_oom() {
        let input = input_with_huge_record_after_header();
        let (output, stats) = recover_to_vec(&input, "preserve");
        let (messages, attachments, metadata) = count_output_records(&output);
        assert_eq!(messages, 0);
        assert_eq!(attachments, 0);
        assert_eq!(metadata, 0);
        assert!(stats.truncated);
        assert!(stats.is_lossy());
    }

    #[test]
    fn preserve_keeps_source_compression() {
        let input = write_test_input(Some(mcap::Compression::Zstd));
        let (output, _) = recover_to_vec(&input, "preserve");
        let compressions = chunk_compressions(&output);
        assert!(!compressions.is_empty());
        assert!(compressions.iter().all(|name| name == "zstd"));
    }

    #[test]
    fn preserve_uses_first_chunk_compression_after_loose_metadata() {
        let input = write_metadata_then_zstd_chunk_input();
        let (output, _) = recover_to_vec(&input, "preserve");
        let compressions = chunk_compressions(&output);
        assert!(!compressions.is_empty());
        assert!(compressions.iter().all(|name| name == "zstd"));
    }

    #[test]
    fn preserve_does_not_buffer_attachment_before_first_chunk() {
        // An attachment is never inside a chunk (spec op=0x09), so it carries no codec signal and
        // must not be buffered in memory. Under `preserve` it commits the output to uncompressed,
        // yet the attachment itself is still recovered intact.
        let input = write_attachment_then_zstd_chunk_input(4 * 1024 * 1024);
        let (output, stats) = recover_to_vec(&input, "preserve");
        let (_, attachments, _) = count_output_records(&output);
        assert_eq!(attachments, 1);
        assert_eq!(stats.attachments.recovered, 1);
        assert!(!stats.is_lossy());
        let compressions = chunk_compressions(&output);
        assert!(!compressions.is_empty());
        assert!(compressions.iter().all(|name| name.is_empty()));
    }

    #[test]
    fn preserve_keeps_uncompressed_source_uncompressed() {
        let input = write_test_input(None);
        let (output, _) = recover_to_vec(&input, "preserve");
        let compressions = chunk_compressions(&output);
        assert!(!compressions.is_empty());
        assert!(compressions.iter().all(|name| name.is_empty()));
    }

    #[test]
    fn rejects_unknown_compression_with_preserve_in_message() {
        let err =
            super::resolve_compression("snappy").expect_err("unknown codec should be rejected");
        let message = err.to_string();
        assert!(message.contains("preserve"), "message was: {message}");
        assert!(message.contains("zstd"), "message was: {message}");
    }

    #[test]
    fn explicit_compression_overrides_source() {
        let input = write_test_input(None);
        let (output, _) = recover_to_vec(&input, "zstd");
        let compressions = chunk_compressions(&output);
        assert!(!compressions.is_empty());
        assert!(compressions.iter().all(|name| name == "zstd"));
    }

    fn write_multi_chunk_input() -> Vec<u8> {
        let mut output = Cursor::new(Vec::new());
        {
            let mut writer = mcap::WriteOptions::new()
                .chunk_size(Some(128))
                .compression(None)
                .create(&mut output)
                .expect("writer");
            let channel = writer
                .add_channel_with_id(2, 0, "multi", "json", &BTreeMap::new())
                .expect("channel");
            for i in 0..100 {
                writer
                    .write_to_known_channel(
                        &MessageHeader {
                            channel_id: channel,
                            sequence: i,
                            log_time: i as u64,
                            publish_time: i as u64,
                        },
                        &[b'x'; 64],
                    )
                    .expect("write");
            }
            writer.finish().expect("finish");
        }
        output.into_inner()
    }

    #[test]
    fn rebuilds_valid_output_from_truncated_input() {
        let mut input = write_multi_chunk_input();
        // Truncate partway through the data section so trailing chunks/messages are lost.
        input.truncate(input.len() / 2);

        let (output, stats) = recover_to_vec(&input, "preserve");
        let (messages, _, _) = count_output_records(&output);
        assert!(messages > 0);
        assert!(messages < 100);
        assert_eq!(stats.messages.recovered as usize, messages);
        assert!(stats.truncated);
        assert!(stats.is_lossy());
    }

    #[test]
    fn recovers_all_records_despite_invalid_chunk_crc() {
        let mut input = write_test_input(Some(mcap::Compression::Zstd));
        let crc_offset = first_chunk_crc_offset(&input).expect("chunk crc offset");
        input[crc_offset] ^= 0xFF;

        // Recovery decodes chunk payloads regardless of the stored CRC, and re-encodes them into a
        // fresh, valid output whose CRCs are recomputed correctly.
        let (output, stats) = recover_to_vec(&input, "preserve");
        let (messages, attachments, metadata) = count_output_records(&output);
        assert_eq!(messages, 300);
        assert_eq!(attachments, 1);
        assert_eq!(metadata, 1);
        assert_eq!(stats.messages.recovered, 300);
        assert!(!stats.is_lossy());
    }

    /// Byte ranges of each chunk's stored payload, in file order.
    fn chunk_payloads(input: &[u8]) -> Vec<std::ops::Range<usize>> {
        let summary = mcap::Summary::read(input).unwrap().unwrap();
        summary
            .chunk_indexes
            .iter()
            .map(|index| {
                let end = (index.chunk_start_offset + index.chunk_length) as usize;
                end - index.compressed_size as usize..end
            })
            .collect()
    }

    fn output_sequences(output: &[u8]) -> Vec<u32> {
        mcap::MessageStream::new(output)
            .unwrap()
            .map(|message| message.unwrap().sequence)
            .collect()
    }

    /// One schemaless channel defined before the chunks, then three chunks of ten messages each.
    fn three_chunk_input(compression: Option<mcap::Compression>) -> Vec<u8> {
        let mut writer = mcap::WriteOptions::new()
            .compression(compression)
            .create(Cursor::new(Vec::new()))
            .unwrap();
        for sequence in 0..30 {
            if sequence % 10 == 0 {
                writer.flush().unwrap();
            }
            let channel = writer
                .add_channel(0, "/test", "json", &BTreeMap::new())
                .unwrap();
            writer
                .write_to_known_channel(
                    &MessageHeader {
                        channel_id: channel,
                        sequence,
                        log_time: u64::from(sequence),
                        publish_time: u64::from(sequence),
                    },
                    b"{}",
                )
                .unwrap();
        }
        writer.finish().unwrap();
        writer.into_inner().into_inner()
    }

    #[test]
    fn continues_after_chunk_that_fails_to_decompress() {
        for compression in [mcap::Compression::Zstd, mcap::Compression::Lz4] {
            let mut input = three_chunk_input(Some(compression));
            let payloads = chunk_payloads(&input);
            assert_eq!(payloads.len(), 3);
            input[payloads[1].clone()].fill(0xFF);

            let (output, stats) = recover_to_vec(&input, "preserve");
            let expected: Vec<u32> = (0..10).chain(20..30).collect();
            assert_eq!(output_sequences(&output), expected);
            assert_eq!(stats.chunks.recovered, 2);
            assert_eq!(stats.chunks.discarded, 1);
            assert!(!stats.truncated);
            assert!(stats.is_lossy());
        }
    }

    #[test]
    fn continues_after_chunk_with_unsupported_compression() {
        let mut input = three_chunk_input(Some(mcap::Compression::Zstd));
        // The compression name comes just before the payload's u64 length.
        let name_end = chunk_payloads(&input)[1].start - 8;
        assert_eq!(&input[name_end - 4..name_end], b"zstd");
        input[name_end - 4..name_end].copy_from_slice(b"oops");

        let (output, stats) = recover_to_vec(&input, "preserve");
        let expected: Vec<u32> = (0..10).chain(20..30).collect();
        assert_eq!(output_sequences(&output), expected);
        assert_eq!(stats.chunks.discarded, 1);
        assert!(!stats.truncated);
    }

    // Uncompressed messages in `three_chunk_input` take 9 + 22 + 2 bytes each.
    const TEST_MESSAGE_SIZE: usize = 33;

    #[test]
    fn keeps_records_before_damage_within_a_chunk() {
        let mut input = three_chunk_input(None);
        let end = chunk_payloads(&input)[1].end;
        // Overwrite the length of the chunk's eighth message, so the last three are lost.
        let message = end - 3 * TEST_MESSAGE_SIZE;
        assert_eq!(input[message], op::MESSAGE);
        input[message + 1..message + OPCODE_LEN_SIZE].fill(0xFF);

        let (output, stats) = recover_to_vec(&input, "preserve");
        let expected: Vec<u32> = (0..17).chain(20..30).collect();
        assert_eq!(output_sequences(&output), expected);
        assert_eq!(stats.chunks.discarded, 1);
        assert!(!stats.truncated);
    }

    #[test]
    fn data_end_or_footer_inside_a_chunk_does_not_end_recovery() {
        for opcode in [op::DATA_END, op::FOOTER] {
            let mut input = three_chunk_input(None);
            let message = chunk_payloads(&input)[1].end - 3 * TEST_MESSAGE_SIZE;
            assert_eq!(input[message], op::MESSAGE);
            input[message] = opcode;

            let (output, stats) = recover_to_vec(&input, "preserve");
            let expected: Vec<u32> = (0..30).filter(|sequence| *sequence != 17).collect();
            assert_eq!(output_sequences(&output), expected);
            assert_eq!(stats.chunks.discarded, 1);
            assert!(stats.is_lossy());
        }
    }

    #[test]
    fn malformed_record_inside_a_chunk_loses_only_itself() {
        let mut records = Vec::new();
        for sequence in 0..3 {
            append_fixture_message(&mut records, 7, sequence);
            // Too short to hold a message header.
            records.push(op::MESSAGE);
            records.extend_from_slice(&2u64.to_le_bytes());
            records.extend_from_slice(&[0; 2]);
        }
        let size = records.len() as u64;
        let mut input = Vec::new();
        append_fixture_record(&mut input, op::CHANNEL, &fixture_channel(7, 0), &[]);
        append_fixture_record(
            &mut input,
            op::CHUNK,
            &mcap::records::ChunkHeader {
                message_start_time: 0,
                message_end_time: 2,
                uncompressed_size: size,
                // Recovery must still count the chunk as damaged when its CRC is wrong too.
                uncompressed_crc: !crc32fast::hash(&records),
                compression: String::new(),
                compressed_size: size,
            },
            &records,
        );

        let (output, stats) = recover_to_vec(&out_of_order_input(&input, true), "preserve");
        assert_eq!(output_sequences(&output), [0, 1, 2]);
        assert_eq!(stats.chunks.recovered, 0);
        assert_eq!(stats.chunks.discarded, 1);
        assert!(!stats.truncated);
    }

    /// Three chunks of ten messages on channel 1, whose schema and channel are only in the first
    /// chunk and the summary.
    fn lost_first_chunk_input() -> Vec<u8> {
        let mut writer = mcap::WriteOptions::new()
            .create(Cursor::new(Vec::new()))
            .unwrap();
        let schema = writer.add_schema("Test", "jsonschema", b"{}").unwrap();
        let metadata = BTreeMap::from([("unit".to_string(), "meters".to_string())]);
        let channel_id = writer
            .add_channel(schema, "/test", "json", &metadata)
            .unwrap();
        for sequence in 0..30 {
            if sequence == 10 || sequence == 20 {
                writer.flush().unwrap();
            }
            let header = MessageHeader {
                channel_id,
                sequence,
                log_time: u64::from(sequence),
                publish_time: u64::from(sequence),
            };
            writer.write_to_known_channel(&header, b"{}").unwrap();
        }
        writer.finish().unwrap();
        let mut input = writer.into_inner().into_inner();
        let payload = chunk_payloads(&input)[0].clone();
        input[payload].fill(0xFF);
        input
    }

    #[test]
    fn restores_lost_channel_and_schema_from_summary() {
        let input = lost_first_chunk_input();
        let (output, stats) = recover_to_vec(&input, "preserve");
        assert_eq!(output_sequences(&output), (10..30).collect::<Vec<_>>());
        assert_eq!(stats.messages.discarded, 0);
        assert!(stats.used_summary);
        let before = mcap::Summary::read(&input).unwrap().unwrap();
        let after = mcap::Summary::read(&output).unwrap().unwrap();
        assert_eq!(after.channels, before.channels);
        assert_eq!(after.schemas, before.schemas);
    }

    #[test]
    fn ignores_damaged_summary() {
        let input = lost_first_chunk_input();
        let footer = input.len() - crate::parse::FOOTER_RECORD_AND_END_MAGIC_LEN;
        let start = u64::from_le_bytes(input[footer + 9..footer + 17].try_into().unwrap()) as usize;
        let topic = start
            + input[start..]
                .windows(5)
                .position(|w| w == b"/test")
                .unwrap();
        let mut statistics = start;
        while input[statistics] != op::STATISTICS {
            let length = input[statistics + 1..statistics + OPCODE_LEN_SIZE].try_into();
            statistics += OPCODE_LEN_SIZE + u64::from_le_bytes(length.unwrap()) as usize;
        }
        for (offset, bytes) in [
            // A changed topic still parses, so only the summary CRC shows the damage.
            (topic + 1, b"b".as_slice()),
            // The reader starts one data end record before the summary offset. Here that is the
            // summary's first record, and the CRC isn't checked without a data end record.
            (footer + 9, (start as u64 + 13).to_le_bytes().as_slice()),
            // A statistics record that now parses as a footer with a CRC of 0 ends the section
            // before the CRC check.
            (statistics, [op::FOOTER].as_slice()),
        ] {
            let mut input = input.clone();
            input[offset..offset + bytes.len()].copy_from_slice(bytes);
            let (output, stats) = recover_to_vec(&input, "preserve");
            assert!(output_sequences(&output).is_empty());
            assert_eq!(stats.messages.discarded, 20);
            assert!(!stats.used_summary);
        }
    }

    #[test]
    fn input_that_cannot_seek_does_not_use_summary() {
        let mut source = crate::byte_source::SequentialSource::new(
            Cursor::new(lost_first_chunk_input()),
            "<pipe>",
        );
        let target = super::resolve_compression("none").unwrap();
        let (stats, _) =
            recover_to_sink(&mut source, Cursor::new(Vec::new()), target, 1024, false).unwrap();
        assert_eq!(stats.messages.discarded, 20);
        assert!(!stats.truncated);
    }

    #[test]
    fn data_section_definitions_take_priority_over_summary() {
        for with_schema in [false, true] {
            let mut records = Vec::new();
            // The data section's channel 7 waits for schema 9. The summary disagrees about the
            // channel, and has the schema.
            append_fixture_record(&mut records, op::CHANNEL, &fixture_channel(7, 9), &[]);
            if with_schema {
                append_fixture_schema(&mut records, 9);
            }
            append_fixture_message(&mut records, 7, 1);
            append_fixture_message(&mut records, 8, 2);
            let mut input = out_of_order_input(&records, true);

            let summary_start = input.len() as u64;
            append_fixture_record(
                &mut input,
                op::SCHEMA,
                &mcap::records::SchemaHeader {
                    id: 9,
                    name: "FromSummary".into(),
                    encoding: "jsonschema".into(),
                },
                b"\x02\x00\x00\x00{}",
            );
            let mut channel = fixture_channel(7, 9);
            channel.topic = "/summary".into();
            append_fixture_record(&mut input, op::CHANNEL, &channel, &[]);
            append_fixture_record(&mut input, op::CHANNEL, &fixture_channel(8, 9), &[]);
            append_fixture_record(
                &mut input,
                op::FOOTER,
                &mcap::records::Footer {
                    summary_start,
                    ..Default::default()
                },
                &[],
            );
            input.extend_from_slice(mcap::MAGIC);

            let (output, stats) = recover_to_vec(&input, "preserve");
            assert_eq!(output_sequences(&output), [1, 2]);
            assert!(stats.used_summary);
            assert_eq!(stats.schemas.discarded, 0);
            assert_eq!(stats.channels.discarded, 0);
            assert!(stats.is_lossy());
            let summary = mcap::Summary::read(&output).unwrap().unwrap();
            assert_eq!(summary.channels[&7].topic, "/test/7");
            let expected = if with_schema { "Test" } else { "FromSummary" };
            assert_eq!(summary.schemas[&9].name, expected);
        }
    }
}

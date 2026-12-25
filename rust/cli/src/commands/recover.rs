use std::collections::{BTreeMap, BTreeSet};
use std::io::{IsTerminal as _, Seek, Write};
use std::ops::ControlFlow;

use anyhow::{bail, Context, Result};
use log::{info, warn};

use mcap::records::{Channel, ChunkHeader, Header, Record};
use mcap::{Compression, WriteOptions};

use super::lenient_scan::{
    self, ChunkCrcPolicy, CrcMismatch, LenientScanOptions, LenientScanVisitor, RecordLengthLimit,
    RecordLocation, SummaryPolicy, TopLevelLocation,
};
use crate::byte_source::{self, ByteSource};
use crate::cli::RecoverCommand;
use crate::commands::CommandOutcome;
use crate::context::CommandContext;
use crate::source;

// 1 GB upper limit on top-level record lengths while scanning the stream. This only bounds
// records read by the linear reader (including a compressed chunk record's own length); it does
// not bound chunk decompression, so a chunk's decoded `uncompressed_size` can still exceed this.
const RECOVER_RECORD_LENGTH_LIMIT: usize = 1_000_000_000;

/// Explicit lenient-scan policy for `mcap recover`:
/// - Stop at the data-section boundary (`SummaryPolicy::Ignore`) since indexes and summary records
///   are rebuilt from scratch by the output writer.
/// - Treat chunk CRC mismatches on decodable payloads as benign (`ChunkCrcPolicy::Ignore`) because
///   the writer recomputes fresh CRCs when re-encoding.
/// - Enforce a fixed top-level record ceiling so streaming `stdin` inputs stay bounded in memory.
const RECOVER_SCAN_OPTIONS: LenientScanOptions = LenientScanOptions {
    summary: SummaryPolicy::Ignore,
    chunk_crc: ChunkCrcPolicy::Ignore,
    record_length_limit: RecordLengthLimit::Fixed(RECOVER_RECORD_LENGTH_LIMIT),
};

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
// - warn!: corrupt or malformed input records that are skipped, messages dropped because their
//   channel could not be recovered, or an early stop caused by truncation/corrupt chunk payloads.
//   Every warning corresponds to data loss and therefore to exit code 3.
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
/// Discarded counts and `truncated` cover real input data loss. Rebuilt indexes/CRCs and missing
/// records are not counted as loss.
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
    /// Recovery stopped before a clean end (truncated mid-record, or a mid-stream decode error
    /// halted the scan), so trailing data was lost.
    truncated: bool,
}

impl RecoverStats {
    /// True if any real data was lost (a complete record/message was discarded, or the scan
    /// stopped before a clean end so a partial trailing message was dropped).
    fn is_lossy(&self) -> bool {
        self.truncated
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
            (self.chunks.discarded, "chunk"),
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

    fn take(&mut self, schema_id: u16) -> impl Iterator<Item = Channel> {
        let channels = self.by_schema.remove(&schema_id).unwrap_or_default();
        self.len -= channels.len();
        self.bytes -= channels.iter().map(|(_, bytes)| bytes).sum::<usize>();
        channels.into_iter().map(|(channel, _)| channel)
    }
}

struct RecoveryState {
    stats: RecoverStats,
    // Messages are written only after their channel is registered with the writer.
    known_channels: BTreeSet<u16>,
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
    // Recovery only scans forward, so stdin is read as it arrives rather than spooled; a path or
    // URL opens as a random-access source. A remote needs the opt-in whether it is ranged or
    // downloaded, checked before any request goes out.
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
        if !discarded.is_empty() {
            parts.push(format!("discarded {}", discarded.join(" and ")));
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
struct RecoverScanVisitor<W: Write + Seek> {
    sink: Option<W>,
    writer: Option<mcap::Writer<W>>,
    header: Option<Header>,
    compression: CompressionSelection,
    chunk_size: u64,
    disable_seeking: bool,
    pending_records: Vec<Record<'static>>,
    state: RecoveryState,
}

impl<W: Write + Seek> RecoverScanVisitor<W> {
    fn should_buffer_before_first_chunk(&self, record: &Record<'_>) -> bool {
        matches!(self.compression, CompressionSelection::Preserve)
            && self.writer.is_none()
            && matches!(
                record,
                Record::Schema { .. } | Record::Channel(_) | Record::Metadata(_)
            )
    }

    fn ensure_writer_and_flush(&mut self, first_chunk_compression: Option<&str>) -> Result<()> {
        if self.writer.is_none() {
            let sink = self
                .sink
                .take()
                .expect("sink should be available until writer is initialized");
            self.writer = Some(build_writer(
                sink,
                self.header.clone(),
                compression_for_writer(self.compression, first_chunk_compression),
                self.chunk_size,
                self.disable_seeking,
            )?);
        }
        for pending in std::mem::take(&mut self.pending_records) {
            self.write_record(pending)?;
        }
        Ok(())
    }

    fn write_record(&mut self, record: Record<'_>) -> Result<()> {
        let writer = self
            .writer
            .as_mut()
            .expect("writer should be initialized before writing records");
        match record {
            Record::Header(_) => self.state.stats.headers.recovered += 1,
            Record::Schema { header, data } => {
                match writer.add_schema_with_id(
                    header.id,
                    &header.name,
                    &header.encoding,
                    data.as_ref(),
                ) {
                    Ok(_) => {
                        self.state.stats.schemas.recovered += 1;
                        for channel in self.state.pending_channels.take(header.id) {
                            recover_channel(writer, &mut self.state, channel)?;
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
                        self.state.stats.schemas.discarded += 1;
                    }
                }
            }
            Record::Channel(channel) => recover_channel(writer, &mut self.state, channel)?,
            Record::Message { header, data } => {
                if !self.state.known_channels.contains(&header.channel_id) {
                    warn!(
                        "skipping message for unknown channel id {}",
                        header.channel_id
                    );
                    self.state.stats.messages.discarded += 1;
                    return Ok(());
                }
                writer
                    .write_to_known_channel(&header, data.as_ref())
                    .context("failed to write recovered message")?;
                self.state.stats.messages.recovered += 1;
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
                self.state.stats.attachments.recovered += 1;
            }
            Record::Metadata(metadata) => {
                writer
                    .write_metadata(&metadata)
                    .context("failed to write recovered metadata")?;
                self.state.stats.metadata.recovered += 1;
            }
            // Indexes/statistics are regenerated; chunks and section boundaries are handled by
            // `lenient_scan`.
            _ => {}
        }
        Ok(())
    }
}

impl<W: Write + Seek> LenientScanVisitor for RecoverScanVisitor<W> {
    type Error = anyhow::Error;

    fn on_source_read_error(
        &mut self,
        _offset: u64,
        saw_any_record: bool,
        err: anyhow::Error,
    ) -> Result<()> {
        if saw_any_record {
            warn!("{err:#} -- stopping recovery scan");
            Ok(())
        } else {
            Err(err).context("failed to read input")
        }
    }

    fn on_reader_error(
        &mut self,
        saw_any_record: bool,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>> {
        if !saw_any_record {
            if matches!(err, mcap::McapError::UnexpectedEof) {
                return Err(err.into());
            }
            return Err(err).context("failed to read any records from input");
        }
        // Warning-level data loss: the sans-io reader has no resync primitive after a stream-level
        // decode failure (truncation, corrupt top-level framing), so stop and keep what we have.
        warn!("{err:#} -- stopping recovery scan");
        Ok(ControlFlow::Break(()))
    }

    fn on_top_level_parse_error(
        &mut self,
        _loc: TopLevelLocation,
        opcode: u8,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>> {
        warn!("failed to parse record opcode 0x{opcode:02x}: {err:#}; skipping");
        self.state.stats.record_kind_mut(opcode).discarded += 1;
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_start(
        &mut self,
        _loc: TopLevelLocation,
        chunk_header: &ChunkHeader,
    ) -> Result<ControlFlow<()>> {
        self.ensure_writer_and_flush(Some(&chunk_header.compression))?;
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_open_error(
        &mut self,
        _loc: TopLevelLocation,
        _header: &ChunkHeader,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>> {
        warn!("failed to decode chunk: {err:#}; stopping recovery scan");
        self.state.stats.chunks.discarded += 1;
        Ok(ControlFlow::Break(()))
    }

    fn on_chunk_record_error(
        &mut self,
        _chunk_offset: u64,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>> {
        warn!("{err:#} -- stopping recovery scan");
        self.state.stats.chunks.discarded += 1;
        Ok(ControlFlow::Break(()))
    }

    fn on_chunk_end(
        &mut self,
        _loc: TopLevelLocation,
        _header: &ChunkHeader,
        benign_crc_mismatch: Option<CrcMismatch>,
    ) -> Result<ControlFlow<()>> {
        if let Some(CrcMismatch { saved, calculated }) = benign_crc_mismatch {
            info!(
                "chunk CRC mismatch (expected {saved:08X}, got {calculated:08X}); records were decoded and CRC will be recomputed"
            );
        }
        self.state.stats.chunks.recovered += 1;
        Ok(ControlFlow::Continue(()))
    }

    fn on_record(&mut self, loc: RecordLocation, record: Record<'_>) -> Result<ControlFlow<()>> {
        if let Record::Header(parsed_header) = record {
            if loc.is_top_level() && self.writer.is_none() {
                self.header = Some(parsed_header);
            }
            self.state.stats.headers.recovered += 1;
            return Ok(ControlFlow::Continue(()));
        }
        if loc.is_top_level() && self.should_buffer_before_first_chunk(&record) {
            self.pending_records.push(record.into_owned());
            return Ok(ControlFlow::Continue(()));
        }
        // Under `preserve`, reaching this path before any chunk means a loose record without codec
        // signal (message, attachment, or other record) has committed the output to uncompressed.
        self.ensure_writer_and_flush(None)?;
        self.write_record(record)?;
        Ok(ControlFlow::Continue(()))
    }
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
    let mut visitor = RecoverScanVisitor {
        sink: Some(sink),
        writer: None,
        header: None,
        compression,
        chunk_size,
        disable_seeking,
        pending_records: Vec::new(),
        state: RecoveryState {
            stats: RecoverStats::default(),
            known_channels: BTreeSet::new(),
            pending_channels,
        },
    };

    let outcome = lenient_scan::scan(input, RECOVER_SCAN_OPTIONS, &mut visitor)?;
    visitor.state.stats.truncated = outcome.stopped_early;
    visitor.ensure_writer_and_flush(None)?;

    let writer = visitor
        .writer
        .expect("writer should be initialized after final flush");
    let mut state = visitor.state;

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

#[cfg(test)]
mod tests;

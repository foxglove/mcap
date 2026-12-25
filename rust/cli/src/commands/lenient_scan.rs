//! Shared lenient, single-pass MCAP scanner used by `mcap recover` and `mcap doctor`.
//!
//! Both commands walk potentially damaged MCAP inputs in a single bounded-memory pass using
//! [`mcap::sans_io::LinearReader`] (`emit_chunks: true`) and decode chunks lazily through
//! [`mcap::read::ChunkReader`], continuing past malformed top-level records where framing permits.
//!
//! They diverge intentionally in policy, which [`LenientScanOptions`] requires callers to state
//! explicitly rather than hiding behind defaults:
//! - `doctor` scans the entire file including the summary section ([`SummaryPolicy::Validate`]),
//!   validates data/summary section CRCs, bounds record lengths by file size, and reports chunk CRC
//!   mismatches as errors ([`ChunkCrcPolicy::Error`]).
//! - `recover` scans only the data section ([`SummaryPolicy::Ignore`], stopping at `DataEnd` or
//!   `Footer`), caps top-level record lengths by a fixed streaming ceiling, and treats chunk CRC
//!   mismatches on decodable payloads as benign ([`ChunkCrcPolicy::Ignore`], recomputing CRCs when
//!   re-encoding).

use std::ops::ControlFlow;

use mcap::records::{ChunkHeader, Record};
use mcap::sans_io::{LinearReadEvent, LinearReader, LinearReaderOptions};

use crate::byte_source::{self, ByteSource};

/// Whether the scan stops at the end of the data section or continues through the summary section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SummaryPolicy {
    /// Stop cleanly at `DataEnd` or `Footer`, skip trailing magic and section CRCs, and ignore any
    /// summary records (used by `recover`, which regenerates indexes and summaries from scratch).
    Ignore,
    /// Validate data and summary section CRCs, transition to [`ScanSection::Summary`] at
    /// `DataEnd`, visit summary records and `Footer`, and check trailing magic (used by `doctor`).
    Validate,
}

/// How the scanner classifies a [`mcap::McapError::BadChunkCrc`] reported by
/// [`mcap::read::ChunkReader`] after yielding a chunk's records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChunkCrcPolicy {
    /// Treat a chunk CRC mismatch on decodable records as benign and surface it via
    /// [`LenientScanVisitor::on_chunk_end`] (used by `recover`, which writes a fresh CRC).
    Ignore,
    /// Report a chunk CRC mismatch as an error via [`LenientScanVisitor::on_chunk_crc_error`]
    /// (used by `doctor`).
    Error,
}

/// Upper bound on top-level record lengths buffered by [`LinearReader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordLengthLimit {
    /// Bound top-level record lengths by [`ByteSource::size`] when known (used by `doctor`).
    SourceSize,
    /// Bound top-level record lengths by a fixed byte ceiling (used by `recover`, including on
    /// non-seekable `stdin` streams whose total size is unknown).
    Fixed(usize),
}

/// Explicit policy configuration for [`scan`].
///
/// Intentionally omits [`Default`] so every command states its summary, chunk-CRC, and
/// record-length policies explicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LenientScanOptions {
    pub summary: SummaryPolicy,
    pub chunk_crc: ChunkCrcPolicy,
    pub record_length_limit: RecordLengthLimit,
}

/// Section of the MCAP stream where a record was encountered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScanSection {
    Data,
    Summary,
}

/// File position and section of a top-level record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TopLevelLocation {
    /// Byte offset of the record's 9-byte opcode + length prefix from the start of the stream.
    pub offset: u64,
    /// Full serialized record length in bytes, including the 9-byte opcode + length prefix.
    pub length: u64,
    /// Whether the record appeared before or after a top-level `DataEnd`.
    pub section: ScanSection,
}

/// Origin of a non-chunk record dispatched during [`scan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordLocation {
    TopLevel(TopLevelLocation),
    InChunk {
        #[allow(dead_code)]
        chunk_offset: u64,
        section: ScanSection,
    },
}

impl RecordLocation {
    pub(crate) fn is_top_level(self) -> bool {
        matches!(self, Self::TopLevel(_))
    }

    pub(crate) fn section(self) -> ScanSection {
        match self {
            Self::TopLevel(loc) => loc.section,
            Self::InChunk { section, .. } => section,
        }
    }
}

/// Stored versus computed CRC values from a [`mcap::McapError::BadChunkCrc`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CrcMismatch {
    pub saved: u32,
    pub calculated: u32,
}

/// Summary of how [`scan`] terminated.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ScanOutcome {
    /// At least one framed top-level record was reached (even if its body failed to parse).
    pub saw_any_record: bool,
    /// A top-level `DataEnd` record was parsed.
    pub saw_data_end: bool,
    /// A top-level `Footer` record was parsed.
    pub saw_footer: bool,
    /// The scan halted before reaching the end of its configured scope due to an input read error,
    /// a terminal [`LinearReader`] framing/EOF error, or [`ControlFlow::Break`] from the visitor.
    ///
    /// Stopping at `DataEnd` or `Footer` under [`SummaryPolicy::Ignore`] is a clean boundary stop
    /// and leaves `stopped_early` as `false`.
    pub stopped_early: bool,
}

/// Zero-copy visitor over top-level and chunk-decoded records produced by [`scan`].
pub(crate) trait LenientScanVisitor {
    type Error;

    fn on_source_read_error(
        &mut self,
        offset: u64,
        saw_any_record: bool,
        err: anyhow::Error,
    ) -> Result<(), Self::Error>;

    fn on_reader_error(
        &mut self,
        saw_any_record: bool,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error>;

    fn on_top_level_parse_error(
        &mut self,
        loc: TopLevelLocation,
        opcode: u8,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error>;

    fn on_chunk_start(
        &mut self,
        _loc: TopLevelLocation,
        _header: &ChunkHeader,
    ) -> Result<ControlFlow<()>, Self::Error> {
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_open_error(
        &mut self,
        loc: TopLevelLocation,
        header: &ChunkHeader,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error>;

    fn on_chunk_record_error(
        &mut self,
        chunk_offset: u64,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error>;

    fn on_chunk_crc_error(
        &mut self,
        _chunk_offset: u64,
        _mismatch: CrcMismatch,
        _unreadable_records: u64,
    ) -> Result<ControlFlow<()>, Self::Error> {
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_end(
        &mut self,
        _loc: TopLevelLocation,
        _header: &ChunkHeader,
        _benign_crc_mismatch: Option<CrcMismatch>,
    ) -> Result<ControlFlow<()>, Self::Error> {
        Ok(ControlFlow::Continue(()))
    }

    fn on_record(
        &mut self,
        loc: RecordLocation,
        record: Record<'_>,
    ) -> Result<ControlFlow<()>, Self::Error>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepFlow {
    Continue,
    PolicyBoundaryStop,
    VisitorStop,
}

impl From<ControlFlow<()>> for StepFlow {
    fn from(flow: ControlFlow<()>) -> Self {
        match flow {
            ControlFlow::Continue(()) => Self::Continue,
            ControlFlow::Break(()) => Self::VisitorStop,
        }
    }
}

/// Walks `source` in a single lenient pass under `options`, dispatching records and faults to
/// `visitor`.
pub(crate) fn scan<V: LenientScanVisitor>(
    source: &mut dyn ByteSource,
    options: LenientScanOptions,
    visitor: &mut V,
) -> Result<ScanOutcome, V::Error> {
    let validate_summary = matches!(options.summary, SummaryPolicy::Validate);
    let mut reader_options = LinearReaderOptions::default()
        .with_emit_chunks(true)
        .with_skip_end_magic(!validate_summary)
        .with_validate_data_section_crc(validate_summary)
        .with_validate_summary_section_crc(validate_summary);

    let record_limit = match options.record_length_limit {
        RecordLengthLimit::SourceSize => source.size().and_then(|size| usize::try_from(size).ok()),
        RecordLengthLimit::Fixed(limit) => Some(limit),
    };
    if let Some(limit) = record_limit {
        reader_options = reader_options.with_record_length_limit(limit);
    }

    let mut reader = LinearReader::new_with_options(reader_options);
    let mut pos = 0u64;
    let mut next_record_offset = mcap::MAGIC.len() as u64;
    let mut section = ScanSection::Data;
    let mut outcome = ScanOutcome::default();

    while let Some(event) = reader.next_event() {
        match event {
            Err(err) => {
                // Non-terminal errors (such as data/summary section CRC mismatches) allow
                // `LinearReader` to continue on the next `next_event()` call; unrecoverable
                // framing errors leave `reader.failed() == true` and end the loop with `None`.
                if visitor
                    .on_reader_error(outcome.saw_any_record, err)?
                    .is_break()
                {
                    outcome.stopped_early = true;
                    break;
                }
            }
            Ok(LinearReadEvent::ReadRequest(need)) => {
                let buf = reader.insert(need);
                let n = match source.read_into(pos, buf) {
                    Ok(n) => n,
                    Err(err) => {
                        visitor.on_source_read_error(pos, outcome.saw_any_record, err)?;
                        outcome.stopped_early = true;
                        break;
                    }
                };
                reader.notify_read(n);
                pos = pos.saturating_add(n as u64);
            }
            Ok(LinearReadEvent::Record { opcode, data }) => {
                outcome.saw_any_record = true;
                let offset = next_record_offset;
                let length = byte_source::RECORD_PREFIX_LEN as u64 + data.len() as u64;
                next_record_offset += length;
                let loc = TopLevelLocation {
                    offset,
                    length,
                    section,
                };

                let record = match mcap::parse_record(opcode, data) {
                    Ok(record) => record,
                    Err(err) => {
                        if visitor
                            .on_top_level_parse_error(loc, opcode, err)?
                            .is_break()
                        {
                            outcome.stopped_early = true;
                            break;
                        }
                        continue;
                    }
                };

                let step = match record {
                    Record::Chunk { header, data } => {
                        scan_chunk(loc, header, data.as_ref(), options, visitor)?
                    }
                    Record::DataEnd(_) => {
                        outcome.saw_data_end = true;
                        if matches!(options.summary, SummaryPolicy::Ignore) {
                            StepFlow::PolicyBoundaryStop
                        } else {
                            section = ScanSection::Summary;
                            visitor
                                .on_record(RecordLocation::TopLevel(loc), record)?
                                .into()
                        }
                    }
                    Record::Footer(_) => {
                        outcome.saw_footer = true;
                        if matches!(options.summary, SummaryPolicy::Ignore) {
                            StepFlow::PolicyBoundaryStop
                        } else {
                            visitor
                                .on_record(RecordLocation::TopLevel(loc), record)?
                                .into()
                        }
                    }
                    other => visitor
                        .on_record(RecordLocation::TopLevel(loc), other)?
                        .into(),
                };

                match step {
                    StepFlow::Continue => {}
                    StepFlow::PolicyBoundaryStop => break,
                    StepFlow::VisitorStop => {
                        outcome.stopped_early = true;
                        break;
                    }
                }
            }
        }
    }

    if reader.failed() {
        outcome.stopped_early = true;
    } else if !outcome.saw_any_record && !outcome.stopped_early {
        // Under `skip_end_magic` (`SummaryPolicy::Ignore`), `LinearReader` treats clean EOF on a
        // record boundary as end-of-stream, including at offset 0 or immediately after the 8-byte
        // start magic when no records exist at all. Surface that empty/recordless stream as EOF.
        outcome.stopped_early = true;
        let _ = visitor.on_reader_error(false, mcap::McapError::UnexpectedEof)?;
    }

    Ok(outcome)
}

fn scan_chunk<V: LenientScanVisitor>(
    loc: TopLevelLocation,
    header: ChunkHeader,
    data: &[u8],
    options: LenientScanOptions,
    visitor: &mut V,
) -> Result<StepFlow, V::Error> {
    if visitor.on_chunk_start(loc, &header)?.is_break() {
        return Ok(StepFlow::VisitorStop);
    }

    let chunk_reader = match mcap::read::ChunkReader::new(header.clone(), data) {
        Ok(reader) => reader,
        Err(err) => {
            return Ok(visitor.on_chunk_open_error(loc, &header, err)?.into());
        }
    };

    let nested_loc = RecordLocation::InChunk {
        chunk_offset: loc.offset,
        section: loc.section,
    };
    let mut unreadable_records = 0u64;
    let mut benign_crc_mismatch = None;

    for nested in chunk_reader {
        let record = match nested {
            Ok(record) => record,
            // `ChunkReader` post-validates the uncompressed CRC after yielding all decodable
            // records in the chunk.
            Err(mcap::McapError::BadChunkCrc { saved, calculated }) => {
                let mismatch = CrcMismatch { saved, calculated };
                match options.chunk_crc {
                    ChunkCrcPolicy::Ignore => benign_crc_mismatch = Some(mismatch),
                    ChunkCrcPolicy::Error => {
                        if visitor
                            .on_chunk_crc_error(loc.offset, mismatch, unreadable_records)?
                            .is_break()
                        {
                            return Ok(StepFlow::VisitorStop);
                        }
                    }
                }
                continue;
            }
            Err(err) => {
                unreadable_records += 1;
                if visitor.on_chunk_record_error(loc.offset, err)?.is_break() {
                    return Ok(StepFlow::VisitorStop);
                }
                continue;
            }
        };

        if matches!(record, Record::DataEnd(_) | Record::Footer(_))
            && matches!(options.summary, SummaryPolicy::Ignore)
        {
            return Ok(StepFlow::PolicyBoundaryStop);
        }
        if visitor.on_record(nested_loc, record)?.is_break() {
            return Ok(StepFlow::VisitorStop);
        }
    }

    Ok(visitor
        .on_chunk_end(loc, &header, benign_crc_mismatch)?
        .into())
}

#[cfg(test)]
mod tests;

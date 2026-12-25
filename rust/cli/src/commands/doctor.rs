mod summary;

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::ops::ControlFlow;

use anyhow::Result;

use super::lenient_scan::{
    self, ChunkCrcPolicy, CrcMismatch, LenientScanOptions, LenientScanVisitor, RecordLengthLimit,
    RecordLocation, ScanOutcome, ScanSection, SummaryPolicy, TopLevelLocation,
};
use crate::byte_source::{self, ByteSource};
use crate::cli::DoctorCommand;
use crate::context::CommandContext;
use crate::source;

/// Explicit lenient-scan policy for `mcap doctor`:
/// - Walk the entire file including the summary section (`SummaryPolicy::Validate`) and check
///   data/summary section CRCs and trailing magic.
/// - Report chunk CRC mismatches as diagnostic errors (`ChunkCrcPolicy::Error`).
/// - Cap top-level record allocations at the input's byte size (`RecordLengthLimit::SourceSize`).
const DOCTOR_SCAN_OPTIONS: LenientScanOptions = LenientScanOptions {
    summary: SummaryPolicy::Validate,
    chunk_crc: ChunkCrcPolicy::Error,
    record_length_limit: RecordLengthLimit::SourceSize,
};

pub fn run(ctx: &CommandContext, args: DoctorCommand) -> Result<()> {
    // Doctor always walks the full file, so remote inputs need an explicit opt-in even when
    // range requests are available.
    let source_options = source::SourceOptions::new(ctx.allow_remote_scan());
    let mut input = byte_source::open_byte_source_for_scan(&args.file, source_options)?;

    let diagnosis = diagnose_byte_source(input.as_mut(), args.strict_message_order);
    for warning in &diagnosis.warnings {
        eprintln!("Warning: {warning}");
    }
    for error in &diagnosis.errors {
        eprintln!("Error: {error}");
    }

    if !diagnosis.errors.is_empty() {
        anyhow::bail!("encountered {} errors", diagnosis.errors.len());
    }

    Ok(())
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Diagnosis {
    errors: Vec<String>,
    warnings: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedSchema {
    header: mcap::records::SchemaHeader,
    data: Vec<u8>,
}

#[derive(Debug, Clone)]
struct ScannedChunk {
    header: mcap::records::ChunkHeader,
    /// Full record length including the opcode and length prefix.
    record_length: u64,
}

#[derive(Debug, Default)]
struct ActiveChunk {
    referenced_channels: BTreeSet<u16>,
    min_log_time: Option<u64>,
    max_log_time: Option<u64>,
    message_count: u64,
}

#[derive(Debug)]
struct Doctor {
    strict_message_order: bool,
    diagnosis: Diagnosis,
    schemas_in_data_section: BTreeMap<u16, ParsedSchema>,
    channels_in_data_section: BTreeMap<u16, mcap::records::Channel>,
    channels_referenced_in_chunks_by_offset: BTreeMap<u64, BTreeSet<u16>>,
    channel_ids_in_summary_section: BTreeSet<u16>,
    schema_ids_in_summary_section: BTreeSet<u16>,
    chunk_indexes: BTreeMap<u64, mcap::records::ChunkIndex>,
    /// Chunk headers the scan saw, by record offset, so chunk index validation needs no second
    /// read of the data section.
    scanned_chunks: BTreeMap<u64, ScannedChunk>,
    active_chunk: Option<ActiveChunk>,
    saw_top_level_message: bool,
    message_index_warning_emitted: bool,
    last_top_level_message_time: Option<u64>,
    global_max_log_time: Option<u64>,
    min_log_time: Option<u64>,
    max_log_time: Option<u64>,
    message_count: u64,
    statistics: Option<mcap::records::Statistics>,
    duplicate_schema_warning_ids: BTreeSet<u16>,
    duplicate_channel_warning_ids: BTreeSet<u16>,
}

/// Every failure, including a read that cannot complete, becomes a finding in the diagnosis.
fn diagnose_byte_source(source: &mut dyn ByteSource, strict_message_order: bool) -> Diagnosis {
    let mut doctor = Doctor::new(strict_message_order);
    let Ok(outcome) = lenient_scan::scan(source, DOCTOR_SCAN_OPTIONS, &mut doctor);
    doctor.finalize_record_presence(outcome);
    doctor.validate_chunk_indexes(source);
    doctor.validate_statistics();
    doctor.diagnosis
}

#[cfg(test)]
fn diagnose_mcap(mcap: &[u8], strict_message_order: bool) -> Diagnosis {
    let mut source = byte_source::MemorySource::new(mcap.to_vec());
    diagnose_byte_source(&mut source, strict_message_order)
}

impl Doctor {
    fn new(strict_message_order: bool) -> Self {
        Self {
            strict_message_order,
            diagnosis: Diagnosis::default(),
            schemas_in_data_section: BTreeMap::new(),
            channels_in_data_section: BTreeMap::new(),
            channels_referenced_in_chunks_by_offset: BTreeMap::new(),
            channel_ids_in_summary_section: BTreeSet::new(),
            schema_ids_in_summary_section: BTreeSet::new(),
            chunk_indexes: BTreeMap::new(),
            scanned_chunks: BTreeMap::new(),
            active_chunk: None,
            saw_top_level_message: false,
            message_index_warning_emitted: false,
            last_top_level_message_time: None,
            global_max_log_time: None,
            min_log_time: None,
            max_log_time: None,
            message_count: 0,
            statistics: None,
            duplicate_schema_warning_ids: BTreeSet::new(),
            duplicate_channel_warning_ids: BTreeSet::new(),
        }
    }

    fn warn(&mut self, message: impl Into<String>) {
        self.diagnosis.warnings.push(message.into());
    }

    fn error(&mut self, message: impl Into<String>) {
        self.diagnosis.errors.push(message.into());
    }

    fn finalize_record_presence(&mut self, outcome: ScanOutcome) {
        if outcome.stopped_early {
            // The scan never reached the end of the file, so it cannot say whether these
            // records are missing. The error that stopped it is already reported.
            return;
        }
        if !outcome.saw_data_end {
            self.error("File does not contain a DataEnd record");
        }
        if !outcome.saw_footer {
            self.error("File does not contain a Footer record");
        }
    }

    fn warn_message_index_outside_chunks_once(&mut self) {
        if self.message_index_warning_emitted {
            return;
        }
        self.message_index_warning_emitted = true;
        self.warn(
            "Message index in file has message records outside chunks. Indexed readers will miss these messages.",
        );
    }

    fn examine_schema(
        &mut self,
        section: ScanSection,
        header: mcap::records::SchemaHeader,
        data: &[u8],
    ) {
        if header.encoding.is_empty() {
            if data.is_empty() {
                self.warn(format!(
                    "Schema with ID: {}, Name: {:?} has empty Encoding and Data fields",
                    header.id, header.name
                ));
            } else {
                self.error(format!(
                    "Schema with ID: {} has empty Encoding but Data is non-empty",
                    header.id
                ));
            }
        }

        if header.id == 0 {
            self.error("Schema.ID 0 is reserved. Do not make Schema records with ID 0.");
        }

        let parsed = ParsedSchema {
            header: header.clone(),
            data: data.to_vec(),
        };
        if let Some(previous) = self.schemas_in_data_section.get(&header.id).cloned() {
            if previous.header.name != header.name {
                self.error(format!(
                    "Two schema records with same ID {} but different names ({:?} != {:?})",
                    header.id, header.name, previous.header.name
                ));
            }
            if previous.header.encoding != header.encoding {
                self.error(format!(
                    "Two schema records with same ID {} but different encodings ({:?} != {:?})",
                    header.id, header.encoding, previous.header.encoding
                ));
            }
            if previous.data != parsed.data {
                self.error(format!(
                    "Two schema records with different data present with same ID {}",
                    header.id
                ));
            }
        }

        if section == ScanSection::Summary {
            if !self.schemas_in_data_section.contains_key(&header.id) {
                self.error(format!(
                    "Schema with id {} in summary section does not exist in data section",
                    header.id
                ));
            }
            self.schema_ids_in_summary_section.insert(header.id);
        } else {
            if self.schemas_in_data_section.contains_key(&header.id)
                && self.duplicate_schema_warning_ids.insert(header.id)
            {
                self.warn(format!(
                    "Duplicate schema records in data section with ID {}",
                    header.id
                ));
            }
            self.schemas_in_data_section.insert(header.id, parsed);
        }
    }

    fn examine_channel(&mut self, section: ScanSection, channel: mcap::records::Channel) {
        if let Some(previous) = self.channels_in_data_section.get(&channel.id).cloned() {
            if previous.schema_id != channel.schema_id {
                self.error(format!(
                    "Two channel records with same ID {} but different schema IDs ({} != {})",
                    channel.id, channel.schema_id, previous.schema_id
                ));
            }
            if previous.topic != channel.topic {
                self.error(format!(
                    "Two channel records with same ID {} but different topics ({:?} != {:?})",
                    channel.id, channel.topic, previous.topic
                ));
            }
            if previous.message_encoding != channel.message_encoding {
                self.error(format!(
                    "Two channel records with same ID {} but different message encodings ({:?} != {:?})",
                    channel.id, channel.message_encoding, previous.message_encoding
                ));
            }
            if previous.metadata != channel.metadata {
                self.error(format!(
                    "Two channel records with different metadata present with same ID {}",
                    channel.id
                ));
            }
        }

        if section == ScanSection::Summary {
            if !self.channels_in_data_section.contains_key(&channel.id) {
                self.error(format!(
                    "Channel with ID {} in summary section does not exist in data section",
                    channel.id
                ));
            }
            self.channel_ids_in_summary_section.insert(channel.id);
        } else {
            if self.channels_in_data_section.contains_key(&channel.id)
                && self.duplicate_channel_warning_ids.insert(channel.id)
            {
                self.warn(format!(
                    "Duplicate channel records in data section with ID {}",
                    channel.id
                ));
            }
            self.channels_in_data_section
                .insert(channel.id, channel.clone());
        }

        if channel.schema_id != 0
            && !self
                .schemas_in_data_section
                .contains_key(&channel.schema_id)
        {
            self.error(format!(
                "Encountered Channel ({}) with unknown Schema ({})",
                channel.id, channel.schema_id
            ));
        }
    }

    fn examine_top_level_message(&mut self, header: &mcap::records::MessageHeader) {
        let channel_topic = self
            .channels_in_data_section
            .get(&header.channel_id)
            .map(|channel| channel.topic.clone());
        if channel_topic.is_none() {
            self.error(format!(
                "Got a Message record for channel: {} before a channel record.",
                header.channel_id
            ));
        }

        if let Some(previous) = self.last_top_level_message_time {
            self.check_message_order(
                header.log_time,
                channel_topic.as_deref(),
                previous,
                "previous message record time",
            );
        }
        self.last_top_level_message_time = Some(header.log_time);
        self.observe_message_time(header.log_time);
    }

    fn examine_chunk_message(&mut self, header: &mcap::records::MessageHeader) {
        let channel_topic = self
            .channels_in_data_section
            .get(&header.channel_id)
            .map(|channel| channel.topic.clone());
        if channel_topic.is_none() {
            self.error(format!(
                "Got a Message record for channel: {} before a channel record.",
                header.channel_id
            ));
        }

        if let Some(latest_log_time) = self.global_max_log_time {
            self.check_message_order(
                header.log_time,
                channel_topic.as_deref(),
                latest_log_time,
                "latest log time",
            );
        }

        let chunk = self
            .active_chunk
            .as_mut()
            .expect("chunk message dispatched while chunk is active");
        chunk.referenced_channels.insert(header.channel_id);
        chunk.min_log_time = Some(
            chunk
                .min_log_time
                .map_or(header.log_time, |min| min.min(header.log_time)),
        );
        chunk.max_log_time = Some(
            chunk
                .max_log_time
                .map_or(header.log_time, |max| max.max(header.log_time)),
        );
        chunk.message_count += 1;
        self.observe_message_time(header.log_time);
    }

    fn observe_message_time(&mut self, log_time: u64) {
        self.message_count += 1;
        self.global_max_log_time = Some(
            self.global_max_log_time
                .map_or(log_time, |max| max.max(log_time)),
        );
        self.min_log_time = Some(self.min_log_time.map_or(log_time, |min| min.min(log_time)));
        self.max_log_time = Some(self.max_log_time.map_or(log_time, |max| max.max(log_time)));
    }

    fn check_message_order(
        &mut self,
        log_time: u64,
        topic: Option<&str>,
        reference_time: u64,
        reference_name: &str,
    ) {
        if log_time < reference_time {
            let topic = topic.unwrap_or("<unknown>");
            let message = format!(
                "Message.log_time {log_time} on {topic:?} is less than the {reference_name} {reference_time}",
            );
            if self.strict_message_order {
                self.error(message);
            } else {
                self.warn(message);
            }
        }
    }
}

impl LenientScanVisitor for Doctor {
    type Error = Infallible;

    fn on_source_read_error(
        &mut self,
        offset: u64,
        _saw_any_record: bool,
        err: anyhow::Error,
    ) -> Result<(), Self::Error> {
        // Report the failure as a finding so the ones gathered before it still reach the user.
        self.error(format!("Failed to read file at offset {offset}: {err:#}"));
        Ok(())
    }

    fn on_reader_error(
        &mut self,
        _saw_any_record: bool,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.error(format!("Failed to read next token: {err:#}"));
        Ok(ControlFlow::Continue(()))
    }

    fn on_top_level_parse_error(
        &mut self,
        loc: TopLevelLocation,
        _opcode: u8,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.error(format!(
            "Failed to parse top-level record at offset {}: {err:#}",
            loc.offset
        ));
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_start(
        &mut self,
        loc: TopLevelLocation,
        header: &mcap::records::ChunkHeader,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.scanned_chunks.insert(
            loc.offset,
            ScannedChunk {
                header: header.clone(),
                record_length: loc.length,
            },
        );
        self.active_chunk = Some(ActiveChunk::default());
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_open_error(
        &mut self,
        loc: TopLevelLocation,
        _header: &mcap::records::ChunkHeader,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.active_chunk = None;
        self.error(format!(
            "failed to read chunk at offset {}: {err:#}",
            loc.offset
        ));
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_record_error(
        &mut self,
        chunk_offset: u64,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.error(format!(
            "failed to parse nested chunk record at {chunk_offset}: {err:#}"
        ));
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_crc_error(
        &mut self,
        chunk_offset: u64,
        CrcMismatch { saved, calculated }: CrcMismatch,
        unreadable_records: u64,
    ) -> Result<ControlFlow<()>, Self::Error> {
        // ChunkReader checks the CRC after yielding the last record, so every record has been
        // examined by now. Parsing only checks framing: a damaged payload byte parses cleanly, and
        // payloads are most of a chunk, so clean parsing must not be read as a stale CRC field.
        let records = match unreadable_records {
            0 => "every record inside it parsed, but the CRC does not confirm that \
                  the payloads are intact"
                .to_string(),
            1 => "1 record inside it could not be read, which points at corrupted \
                  data"
                .to_string(),
            n => format!(
                "{n} records inside it could not be read, which points at corrupted \
                 data"
            ),
        };
        self.error(format!(
            "Chunk at offset {chunk_offset} has a CRC mismatch (stored {saved:08X}, \
             computed {calculated:08X}); {records}. `mcap recover` writes a new CRC \
             from the current bytes; run it only if you accept the payloads as they \
             are."
        ));
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_end(
        &mut self,
        loc: TopLevelLocation,
        header: &mcap::records::ChunkHeader,
        _benign_crc_mismatch: Option<CrcMismatch>,
    ) -> Result<ControlFlow<()>, Self::Error> {
        let chunk = self
            .active_chunk
            .take()
            .expect("chunk state should exist at chunk end");

        if chunk.message_count > 0 {
            let observed_min = chunk.min_log_time.expect("min present for non-empty chunk");
            let observed_max = chunk.max_log_time.expect("max present for non-empty chunk");
            if observed_min != header.message_start_time {
                self.error(format!(
                    "Chunk.message_start_time {} does not match the earliest message log time {}",
                    header.message_start_time, observed_min
                ));
            }
            if observed_max != header.message_end_time {
                self.error(format!(
                    "Chunk.message_end_time {} does not match the latest message log time {}",
                    header.message_end_time, observed_max
                ));
            }
        }

        self.channels_referenced_in_chunks_by_offset
            .insert(loc.offset, chunk.referenced_channels);
        Ok(ControlFlow::Continue(()))
    }

    fn on_record(
        &mut self,
        loc: RecordLocation,
        record: mcap::records::Record<'_>,
    ) -> Result<ControlFlow<()>, Self::Error> {
        let section = loc.section();
        match loc {
            RecordLocation::InChunk { .. } => match record {
                mcap::records::Record::Schema { header, data } => {
                    self.examine_schema(section, header, data.as_ref());
                }
                mcap::records::Record::Channel(channel) => {
                    self.examine_channel(section, channel);
                }
                mcap::records::Record::Message { header, .. } => {
                    self.examine_chunk_message(&header);
                }
                other => {
                    self.error(format!(
                        "Illegal record in chunk: {}",
                        summary::opcode_name(other.opcode())
                    ));
                }
            },
            RecordLocation::TopLevel(_) => match record {
                mcap::records::Record::Header(header) => {
                    if header.library.is_empty() {
                        self.warn(
                            "Set the Header.library field to a value that identifies the software that produced the file.",
                        );
                    }
                    if !header.profile.is_empty()
                        && header.profile != "ros1"
                        && header.profile != "ros2"
                    {
                        self.warn(format!(
                            "Header.profile field {:?} is not a well-known profile.",
                            header.profile
                        ));
                    }
                }
                mcap::records::Record::Schema { header, data } => {
                    self.examine_schema(section, header, data.as_ref());
                }
                mcap::records::Record::Channel(channel) => {
                    self.examine_channel(section, channel);
                }
                mcap::records::Record::Message { header, .. } => {
                    self.saw_top_level_message = true;
                    self.examine_top_level_message(&header);
                }
                mcap::records::Record::MessageIndex(_) => {
                    if self.saw_top_level_message {
                        self.warn_message_index_outside_chunks_once();
                    }
                }
                mcap::records::Record::ChunkIndex(chunk_index) => {
                    if self.saw_top_level_message {
                        self.warn_message_index_outside_chunks_once();
                    }
                    if self
                        .chunk_indexes
                        .insert(chunk_index.chunk_start_offset, chunk_index.clone())
                        .is_some()
                    {
                        self.error(format!(
                            "Multiple chunk indexes found for chunk at offset {}",
                            chunk_index.chunk_start_offset
                        ));
                    }
                }
                mcap::records::Record::Statistics(statistics) => {
                    if self.statistics.is_some() {
                        self.error("File contains multiple Statistics records");
                    }
                    if section == ScanSection::Summary {
                        // Validate inline so later Channel records cannot satisfy the ordering rule.
                        self.validate_statistics_summary_channels(&statistics);
                    }
                    self.statistics = Some(statistics);
                }
                mcap::records::Record::Unknown { opcode, .. } => {
                    self.warn(format!(
                        "Encountered unknown top-level record opcode 0x{opcode:02x}"
                    ));
                }
                _ => {}
            },
        }
        Ok(ControlFlow::Continue(()))
    }
}

#[cfg(test)]
mod tests;

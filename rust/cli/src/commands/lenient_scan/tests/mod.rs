use std::collections::BTreeMap;
use std::convert::Infallible;
use std::io::Cursor;
use std::ops::ControlFlow;

use mcap::records::{op, MessageHeader, Record};

use super::{
    scan, ChunkCrcPolicy, CrcMismatch, LenientScanOptions, LenientScanVisitor, RecordLengthLimit,
    RecordLocation, ScanSection, SummaryPolicy, TopLevelLocation,
};
use crate::byte_source::MemorySource;

fn build_chunked_mcap() -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut writer = mcap::WriteOptions::new()
            .compression(None)
            .chunk_size(Some(1024))
            .create(Cursor::new(&mut buf))
            .expect("writer");
        let schema_id = writer
            .add_schema("demo_schema", "jsonschema", b"{}")
            .expect("schema");
        let channel_id = writer
            .add_channel(schema_id, "/demo", "json", &BTreeMap::new())
            .expect("channel");
        for seq in 0..3u32 {
            writer
                .write_to_known_channel(
                    &MessageHeader {
                        channel_id,
                        sequence: seq,
                        log_time: u64::from(seq) * 10,
                        publish_time: u64::from(seq) * 10,
                    },
                    b"{}",
                )
                .expect("message");
        }
        writer.finish().expect("finish");
    }
    buf
}

fn first_record_offset(mcap: &[u8], target_opcode: u8) -> usize {
    let mut offset = mcap::MAGIC.len();
    let limit = mcap.len().saturating_sub(mcap::MAGIC.len());
    while offset + 9 <= limit {
        let opcode = mcap[offset];
        let len = u64::from_le_bytes(mcap[offset + 1..offset + 9].try_into().unwrap()) as usize;
        if opcode == target_opcode {
            return offset;
        }
        offset += 9 + len;
    }
    panic!("opcode 0x{target_opcode:02x} not found");
}

#[derive(Default)]
struct RecordingVisitor {
    summary_schemas: usize,
    data_schemas: usize,
    messages: usize,
    saw_statistics: bool,
    saw_footer_cb: bool,
    crc_errors: Vec<(u64, CrcMismatch, u64)>,
    benign_crc_mismatches: Vec<CrcMismatch>,
    reader_errors: Vec<String>,
}

impl LenientScanVisitor for RecordingVisitor {
    type Error = Infallible;

    fn on_source_read_error(
        &mut self,
        _offset: u64,
        _saw_any_record: bool,
        err: anyhow::Error,
    ) -> Result<(), Self::Error> {
        self.reader_errors.push(err.to_string());
        Ok(())
    }

    fn on_reader_error(
        &mut self,
        _saw_any_record: bool,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.reader_errors.push(err.to_string());
        Ok(ControlFlow::Continue(()))
    }

    fn on_top_level_parse_error(
        &mut self,
        _loc: TopLevelLocation,
        _opcode: u8,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.reader_errors.push(err.to_string());
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_open_error(
        &mut self,
        _loc: TopLevelLocation,
        _header: &mcap::records::ChunkHeader,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.reader_errors.push(err.to_string());
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_record_error(
        &mut self,
        _chunk_offset: u64,
        err: mcap::McapError,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.reader_errors.push(err.to_string());
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_crc_error(
        &mut self,
        chunk_offset: u64,
        mismatch: CrcMismatch,
        unreadable_records: u64,
    ) -> Result<ControlFlow<()>, Self::Error> {
        self.crc_errors
            .push((chunk_offset, mismatch, unreadable_records));
        Ok(ControlFlow::Continue(()))
    }

    fn on_chunk_end(
        &mut self,
        _loc: TopLevelLocation,
        _header: &mcap::records::ChunkHeader,
        benign_crc_mismatch: Option<CrcMismatch>,
    ) -> Result<ControlFlow<()>, Self::Error> {
        if let Some(mismatch) = benign_crc_mismatch {
            self.benign_crc_mismatches.push(mismatch);
        }
        Ok(ControlFlow::Continue(()))
    }

    fn on_record(
        &mut self,
        loc: RecordLocation,
        record: Record<'_>,
    ) -> Result<ControlFlow<()>, Self::Error> {
        match record {
            Record::Schema { .. } => match loc.section() {
                ScanSection::Data => self.data_schemas += 1,
                ScanSection::Summary => self.summary_schemas += 1,
            },
            Record::Message { .. } => self.messages += 1,
            Record::Statistics(_) => self.saw_statistics = true,
            Record::Footer(_) => self.saw_footer_cb = true,
            _ => {}
        }
        Ok(ControlFlow::Continue(()))
    }
}

#[test]
fn summary_policy_toggles_data_end_stop_vs_summary_walk() {
    let bytes = build_chunked_mcap();

    let mut ignore_visitor = RecordingVisitor::default();
    let Ok(ignore_outcome) = scan(
        &mut MemorySource::new(bytes.clone()),
        LenientScanOptions {
            summary: SummaryPolicy::Ignore,
            chunk_crc: ChunkCrcPolicy::Ignore,
            record_length_limit: RecordLengthLimit::Fixed(1_000_000),
        },
        &mut ignore_visitor,
    );
    assert!(ignore_outcome.saw_any_record);
    assert!(ignore_outcome.saw_data_end);
    assert!(!ignore_outcome.saw_footer);
    assert!(!ignore_outcome.stopped_early);
    assert_eq!(ignore_visitor.messages, 3);
    assert_eq!(ignore_visitor.data_schemas, 1);
    assert_eq!(ignore_visitor.summary_schemas, 0);
    assert!(!ignore_visitor.saw_statistics);
    assert!(!ignore_visitor.saw_footer_cb);

    let mut validate_visitor = RecordingVisitor::default();
    let Ok(validate_outcome) = scan(
        &mut MemorySource::new(bytes),
        LenientScanOptions {
            summary: SummaryPolicy::Validate,
            chunk_crc: ChunkCrcPolicy::Error,
            record_length_limit: RecordLengthLimit::SourceSize,
        },
        &mut validate_visitor,
    );
    assert!(validate_outcome.saw_data_end);
    assert!(validate_outcome.saw_footer);
    assert!(!validate_outcome.stopped_early);
    assert_eq!(validate_visitor.messages, 3);
    assert_eq!(validate_visitor.data_schemas, 1);
    assert_eq!(validate_visitor.summary_schemas, 1);
    assert!(validate_visitor.saw_statistics);
    assert!(validate_visitor.saw_footer_cb);
}

#[test]
fn chunk_crc_policy_routes_bad_crc_to_benign_or_error_path() {
    let mut bytes = build_chunked_mcap();
    let chunk_offset = first_record_offset(&bytes, op::CHUNK);
    let data_end_offset = first_record_offset(&bytes, op::DATA_END);
    // Flip chunk uncompressed_crc and zero data_section_crc so only the chunk CRC fails.
    bytes[chunk_offset + 9 + 24] ^= 0xFF;
    bytes[data_end_offset + 9..data_end_offset + 13].copy_from_slice(&[0; 4]);

    let mut benign_visitor = RecordingVisitor::default();
    let Ok(benign_outcome) = scan(
        &mut MemorySource::new(bytes.clone()),
        LenientScanOptions {
            summary: SummaryPolicy::Ignore,
            chunk_crc: ChunkCrcPolicy::Ignore,
            record_length_limit: RecordLengthLimit::Fixed(1_000_000),
        },
        &mut benign_visitor,
    );
    assert!(!benign_outcome.stopped_early);
    assert_eq!(benign_visitor.messages, 3);
    assert!(benign_visitor.crc_errors.is_empty());
    assert_eq!(benign_visitor.benign_crc_mismatches.len(), 1);

    let mut strict_visitor = RecordingVisitor::default();
    let Ok(strict_outcome) = scan(
        &mut MemorySource::new(bytes),
        LenientScanOptions {
            summary: SummaryPolicy::Validate,
            chunk_crc: ChunkCrcPolicy::Error,
            record_length_limit: RecordLengthLimit::SourceSize,
        },
        &mut strict_visitor,
    );
    assert!(!strict_outcome.stopped_early);
    assert_eq!(strict_visitor.messages, 3);
    assert!(strict_visitor.benign_crc_mismatches.is_empty());
    assert_eq!(strict_visitor.crc_errors.len(), 1);
    assert_eq!(strict_visitor.crc_errors[0].0, chunk_offset as u64);
    assert_eq!(strict_visitor.crc_errors[0].2, 0);
}

#[test]
fn empty_or_magic_only_stream_reports_eof_under_ignore_summary_policy() {
    for input in [Vec::new(), mcap::MAGIC.to_vec()] {
        let mut visitor = RecordingVisitor::default();
        let Ok(outcome) = scan(
            &mut MemorySource::new(input),
            LenientScanOptions {
                summary: SummaryPolicy::Ignore,
                chunk_crc: ChunkCrcPolicy::Ignore,
                record_length_limit: RecordLengthLimit::Fixed(1_000_000),
            },
            &mut visitor,
        );
        assert!(!outcome.saw_any_record);
        assert!(outcome.stopped_early);
        assert_eq!(visitor.reader_errors.len(), 1);
    }
}

#[test]
fn fixed_record_length_limit_stops_oversized_top_level_record() {
    let bytes = build_chunked_mcap();
    let mut visitor = RecordingVisitor::default();
    let Ok(outcome) = scan(
        &mut MemorySource::new(bytes),
        LenientScanOptions {
            summary: SummaryPolicy::Ignore,
            chunk_crc: ChunkCrcPolicy::Ignore,
            record_length_limit: RecordLengthLimit::Fixed(4),
        },
        &mut visitor,
    );
    assert!(outcome.stopped_early);
    assert_eq!(visitor.reader_errors.len(), 1);
}

use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

use super::diagnose_mcap;
use crate::byte_source::InstrumentedSource;
use mcap::records::op;

fn write_mcap(
    configure: impl FnOnce(mcap::WriteOptions) -> mcap::WriteOptions,
    schema_id: Option<u16>,
    message_times: &[u64],
) -> Vec<u8> {
    let mut buffer = Vec::new();
    {
        let options = configure(mcap::WriteOptions::new().chunk_size(Some(64)));
        let mut writer = options
            .create(std::io::Cursor::new(&mut buffer))
            .expect("create writer");

        let schema_id = schema_id.unwrap_or_else(|| {
            writer
                .add_schema("test_schema", "raw", b"{}")
                .expect("add schema")
        });
        let channel_id = writer
            .add_channel(schema_id, "/demo", "raw", &BTreeMap::new())
            .expect("add channel");

        for (sequence, log_time) in message_times.iter().copied().enumerate() {
            writer
                .write_to_known_channel(
                    &mcap::records::MessageHeader {
                        channel_id,
                        sequence: sequence as u32,
                        log_time,
                        publish_time: log_time,
                    },
                    b"payload",
                )
                .expect("write message");
        }

        writer.finish().expect("finish writer");
    }
    buffer
}

#[test]
fn no_error_on_messageless_chunks() {
    let mcap = write_mcap(|opts| opts, Some(0), &[]);
    let diagnosis = diagnose_mcap(&mcap, false);
    assert!(diagnosis.errors.is_empty(), "{:?}", diagnosis.errors);
}

#[test]
fn no_error_on_schemaless_messages() {
    let mcap = write_mcap(|opts| opts, Some(0), &[10]);
    let diagnosis = diagnose_mcap(&mcap, false);
    assert!(diagnosis.errors.is_empty(), "{:?}", diagnosis.errors);
}

#[test]
fn requires_duplicated_schemas_for_indexed_messages() {
    let mcap = write_mcap(
        |opts| opts.repeat_channels(false).repeat_schemas(false),
        None,
        &[10],
    );
    let diagnosis = diagnose_mcap(&mcap, false);
    assert!(
        diagnosis
            .errors
            .iter()
            .any(|msg| msg.contains("channel (1)")),
        "{:?}",
        diagnosis.errors
    );
    assert!(
        diagnosis
            .errors
            .iter()
            .any(|msg| msg.contains("schema (1)")),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn passes_indexed_messages_with_repeated_schemas() {
    let mcap = write_mcap(|opts| opts, None, &[10]);
    let diagnosis = diagnose_mcap(&mcap, false);
    assert!(diagnosis.errors.is_empty(), "{:?}", diagnosis.errors);
}

#[test]
fn statistics_requires_summary_channels() {
    let mcap = write_mcap(
        |opts| opts.use_chunks(false).repeat_channels(false),
        Some(0),
        &[10],
    );

    let diagnosis = diagnose_mcap(&mcap, false);

    let expected =
        "Channel with ID 1 is missing from the summary section before the Statistics record";
    assert!(
        diagnosis.errors.iter().any(|msg| msg.contains(expected)),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn statistics_requires_summary_channels_before_statistics() {
    let mut mcap = write_mcap(
        |opts| opts.use_chunks(false).calculate_summary_section_crc(false),
        Some(0),
        &[10],
    );
    move_first_summary_channel_after_statistics(&mut mcap);

    let diagnosis = diagnose_mcap(&mcap, false);

    let expected =
        "Channel with ID 1 is missing from the summary section before the Statistics record";
    assert!(
        diagnosis.errors.iter().any(|msg| msg.contains(expected)),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn strict_message_order_toggles_warning_vs_error_for_chunked_messages() {
    let mcap = write_mcap(|opts| opts, None, &[20, 10]);

    let non_strict = diagnose_mcap(&mcap, false);
    assert!(
        non_strict
            .warnings
            .iter()
            .any(|msg| msg.contains("less than the latest log time")),
        "{:?}",
        non_strict.warnings
    );
    assert!(non_strict.errors.is_empty(), "{:?}", non_strict.errors);

    let strict = diagnose_mcap(&mcap, true);
    assert!(
        strict
            .errors
            .iter()
            .any(|msg| msg.contains("less than the latest log time")),
        "{:?}",
        strict.errors
    );
}

#[test]
fn strict_message_order_toggles_warning_vs_error_for_top_level_messages() {
    let mcap = write_mcap(|opts| opts.use_chunks(false), None, &[20, 10]);

    let non_strict = diagnose_mcap(&mcap, false);
    assert!(
        non_strict
            .warnings
            .iter()
            .any(|msg| msg.contains("less than the previous message record time")),
        "{:?}",
        non_strict.warnings
    );
    assert!(non_strict.errors.is_empty(), "{:?}", non_strict.errors);

    let strict = diagnose_mcap(&mcap, true);
    assert!(
        strict
            .errors
            .iter()
            .any(|msg| msg.contains("less than the previous message record time")),
        "{:?}",
        strict.errors
    );
}

#[test]
fn top_level_messages_keep_previous_message_order_baseline() {
    let mcap = write_mcap(|opts| opts.use_chunks(false), None, &[100, 1, 2, 99]);

    let diagnosis = diagnose_mcap(&mcap, false);
    assert_eq!(diagnosis.warnings.len(), 1, "{:?}", diagnosis.warnings);
    assert!(
        diagnosis.warnings[0].contains("less than the previous message record time"),
        "{:?}",
        diagnosis.warnings
    );
    assert!(diagnosis.errors.is_empty(), "{:?}", diagnosis.errors);
}

#[test]
fn continues_scanning_after_corrupt_top_level_record() {
    let mut mcap = write_mcap(
        |opts| {
            opts.use_chunks(false)
                .repeat_channels(false)
                .repeat_schemas(false)
        },
        None,
        &[10],
    );

    corrupt_first_schema_data_length(&mut mcap);

    let diagnosis = diagnose_mcap(&mcap, false);
    assert!(
        diagnosis
            .errors
            .iter()
            .any(|err| err.contains("Failed to parse top-level record")),
        "{:?}",
        diagnosis.errors
    );
    assert!(
        diagnosis
            .errors
            .iter()
            .any(|err| err.contains("unknown Schema")),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn chunk_index_pointing_at_a_huge_record_length_is_reported_not_fatal() {
    // A message payload that, read as a record header, is a Chunk with a length near
    // u64::MAX. The fixture is otherwise valid, so only the chunk index is corrupted.
    let mut payload = vec![op::CHUNK];
    payload.extend_from_slice(&(u64::MAX - 1).to_le_bytes());
    let mut mcap = Vec::new();
    {
        let mut writer = mcap::WriteOptions::new()
            .compression(None)
            .create(std::io::Cursor::new(&mut mcap))
            .expect("create writer");
        let schema_id = writer
            .add_schema("test_schema", "raw", b"{}")
            .expect("add schema");
        let channel_id = writer
            .add_channel(schema_id, "/demo", "raw", &BTreeMap::new())
            .expect("add channel");
        writer
            .write_to_known_channel(
                &mcap::records::MessageHeader {
                    channel_id,
                    sequence: 0,
                    log_time: 10,
                    publish_time: 10,
                },
                &payload,
            )
            .expect("write message");
        writer.finish().expect("finish writer");
    }

    let payload_offset = mcap
        .windows(payload.len())
        .position(|window| window == payload)
        .expect("uncompressed payload should be in the file") as u64;
    set_chunk_index_start_offset(&mut mcap, payload_offset);

    let diagnosis = diagnose_mcap(&mcap, false);
    assert!(
        diagnosis.errors.iter().any(|err| {
            err.contains(&format!("Chunk index points to offset {payload_offset}"))
                && err.contains("encountered an error parsing the chunk at that offset")
        }),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn chunk_index_pointing_at_another_record_names_its_type() {
    let mut mcap = write_mcap(|opts| opts, None, &[10]);
    let schema_offset = first_record_offset(&mcap, op::SCHEMA).expect("schema record") as u64;
    set_chunk_index_start_offset(&mut mcap, schema_offset);

    let diagnosis = diagnose_mcap(&mcap, false);
    assert!(
        diagnosis.errors.iter().any(|err| {
            err.contains(&format!("Chunk index points to offset {schema_offset}"))
                && err.contains("the record at this offset is a Schema")
        }),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn chunk_index_fields_are_checked_against_the_scanned_chunk_header() {
    let mut mcap = write_mcap(|opts| opts, None, &[10]);
    let chunk_index_offset =
        first_record_offset(&mcap, op::CHUNK_INDEX).expect("chunk index should exist");
    // ChunkIndex body starts with message_start_time.
    let field = chunk_index_offset + 9;
    mcap[field..field + 8].copy_from_slice(&999u64.to_le_bytes());
    zero_summary_crc(&mut mcap);

    let diagnosis = diagnose_mcap(&mcap, false);
    assert!(
        diagnosis.errors.iter().any(|err| {
            err.contains("has message start time 0, but its chunk index has message start time 999")
        }),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn read_failure_is_reported_after_earlier_findings() {
    let mut mcap = write_mcap(
        |opts| {
            opts.use_chunks(false)
                .repeat_channels(false)
                .repeat_schemas(false)
        },
        None,
        &[10],
    );
    corrupt_first_schema_data_length(&mut mcap);
    let fail_at = first_record_offset(&mcap, op::MESSAGE).expect("message should exist");

    // Every read at or past the first message fails, standing in for a disk or network
    // error partway through the scan.
    let fail_at = fail_at as u64;
    let mut source = InstrumentedSource::new(mcap, move |offset, _: &[u8]| {
        if offset >= fail_at {
            anyhow::bail!("simulated read failure");
        }
        Ok(())
    });
    let diagnosis = super::diagnose_byte_source(&mut source, false);

    let parse_error = diagnosis
        .errors
        .iter()
        .position(|err| err.contains("Failed to parse top-level record"));
    let read_error = diagnosis.errors.iter().position(|err| {
        err.contains(&format!("Failed to read file at offset {fail_at}"))
            && err.contains("simulated read failure")
    });
    assert!(
        matches!((parse_error, read_error), (Some(parse), Some(read)) if parse < read),
        "{:?}",
        diagnosis.errors
    );
    // The scan never reached the end of the file, so it cannot claim records are missing.
    assert!(
        !diagnosis
            .errors
            .iter()
            .any(|err| err.contains("does not contain a")),
        "{:?}",
        diagnosis.errors
    );
}

fn uncompressed_single_chunk_mcap() -> Vec<u8> {
    write_mcap(
        |opts| opts.compression(None).chunk_size(Some(1024 * 1024)),
        None,
        &[10, 20, 30],
    )
}

#[test]
fn reports_a_nested_record_the_reader_cannot_skip_once() {
    let mut mcap = uncompressed_single_chunk_mcap();
    let chunk_offset = first_record_offset(&mcap, op::CHUNK).expect("chunk record");
    let first_nested_record = chunk_records_offset(&mcap, chunk_offset);
    // Claim far more bytes than the chunk holds for the first nested record.
    mcap[first_nested_record + 1..first_nested_record + 9]
        .copy_from_slice(&(u64::MAX / 2).to_le_bytes());
    zero_chunk_and_data_section_crcs(&mut mcap, chunk_offset);

    let diagnosis = diagnose_mcap(&mcap, false);
    let nested_errors = diagnosis
        .errors
        .iter()
        .filter(|err| err.contains("failed to parse nested chunk record"))
        .count();
    assert_eq!(nested_errors, 1, "{:?}", diagnosis.errors);
}

#[test]
fn keeps_examining_a_chunk_after_a_nested_record_fails_to_parse() {
    let mut mcap = uncompressed_single_chunk_mcap();
    let chunk_offset = first_record_offset(&mcap, op::CHUNK).expect("chunk record");
    let schema_offset = chunk_records_offset(&mcap, chunk_offset);
    assert_eq!(
        mcap[schema_offset],
        op::SCHEMA,
        "the chunk opens with the schema"
    );
    corrupt_schema_data_length(&mut mcap, schema_offset);
    zero_chunk_and_data_section_crcs(&mut mcap, chunk_offset);

    let diagnosis = diagnose_mcap(&mcap, false);
    let nested_errors = diagnosis
        .errors
        .iter()
        .filter(|err| err.contains("failed to parse nested chunk record"))
        .count();
    assert_eq!(nested_errors, 1, "{:?}", diagnosis.errors);
    // The channel after the bad schema was still examined: it names a schema the scan
    // never saw.
    assert!(
        diagnosis
            .errors
            .iter()
            .any(|err| err.contains("unknown Schema")),
        "{:?}",
        diagnosis.errors
    );
    // And the messages after the channel were checked against it.
    assert!(
        !diagnosis
            .errors
            .iter()
            .any(|err| err.contains("before a channel record")),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn chunk_index_validation_reads_the_file_once() {
    let mcap = write_mcap(|opts| opts, None, &[10, 20, 30, 40]);
    let bytes_read = Rc::new(Cell::new(0u64));
    let mut source = InstrumentedSource::new(mcap.clone(), {
        let bytes_read = Rc::clone(&bytes_read);
        move |_, bytes: &[u8]| {
            bytes_read.set(bytes_read.get() + bytes.len() as u64);
            Ok(())
        }
    });
    let diagnosis = super::diagnose_byte_source(&mut source, false);
    assert!(diagnosis.errors.is_empty(), "{:?}", diagnosis.errors);
    assert!(
        first_record_offset(&mcap, op::CHUNK_INDEX).is_some(),
        "fixture should have chunk indexes to validate"
    );
    assert_eq!(
        bytes_read.get(),
        mcap.len() as u64,
        "validating chunk indexes should not re-read the data section"
    );
}

fn set_chunk_index_start_offset(mcap: &mut [u8], start_offset: u64) {
    let chunk_index_offset =
        first_record_offset(mcap, op::CHUNK_INDEX).expect("chunk index should exist");
    // ChunkIndex body: message_start_time, message_end_time, chunk_start_offset, ...
    let field = chunk_index_offset + 9 + 16;
    mcap[field..field + 8].copy_from_slice(&start_offset.to_le_bytes());
    zero_summary_crc(mcap);
}

/// Footer body: summary_start, summary_offset_start, summary_crc. A zero CRC is "not
/// computed", so the scan reaches a corrupted summary record without a CRC error.
fn zero_summary_crc(mcap: &mut [u8]) {
    let footer_offset = mcap.len() - mcap::MAGIC.len() - 9 - 20;
    assert_eq!(mcap[footer_offset], op::FOOTER);
    let crc_field = footer_offset + 9 + 16;
    mcap[crc_field..crc_field + 4].copy_from_slice(&[0; 4]);
}

#[test]
fn a_reader_error_it_cannot_resume_from_stops_the_scan_without_presence_claims() {
    let mcap = write_mcap(|opts| opts, None, &[10, 20, 30]);
    // Cut the file off inside its last chunk.
    let chunk_offset = first_record_offset(&mcap, op::CHUNK).expect("chunk record");
    let truncated = &mcap[..chunk_offset + 9 + 24];

    let diagnosis = diagnose_mcap(truncated, false);
    assert!(
        diagnosis
            .errors
            .iter()
            .any(|err| err.contains("Failed to read next token")),
        "{:?}",
        diagnosis.errors
    );
    assert!(
        !diagnosis
            .errors
            .iter()
            .any(|err| err.contains("does not contain a")),
        "{:?}",
        diagnosis.errors
    );
}

#[test]
fn reports_a_chunk_crc_mismatch_and_keeps_scanning() {
    let mut mcap = uncompressed_single_chunk_mcap();
    let chunk_offset = first_record_offset(&mcap, op::CHUNK).expect("chunk record");
    // ChunkHeader: message_start_time, message_end_time, uncompressed_size (8 each), then
    // uncompressed_crc.
    mcap[chunk_offset + 9 + 24] ^= 0xFF;
    zero_data_section_crc(&mut mcap);

    let diagnosis = diagnose_mcap(&mcap, false);
    assert_eq!(diagnosis.errors.len(), 1, "{:?}", diagnosis.errors);
    let error = &diagnosis.errors[0];
    assert!(error.contains("has a CRC mismatch"), "{error}");
    assert!(
        error.contains("every record inside it parsed, but the CRC does not confirm"),
        "{error}"
    );
    assert!(
        error.contains("run it only if you accept the payloads as they are"),
        "{error}"
    );
}

#[test]
fn a_chunk_crc_mismatch_names_records_it_could_not_read() {
    let mut mcap = uncompressed_single_chunk_mcap();
    let chunk_offset = first_record_offset(&mcap, op::CHUNK).expect("chunk record");
    let schema_offset = chunk_records_offset(&mcap, chunk_offset);
    corrupt_schema_data_length(&mut mcap, schema_offset);
    zero_data_section_crc(&mut mcap);

    let diagnosis = diagnose_mcap(&mcap, false);
    let crc_error = diagnosis
        .errors
        .iter()
        .find(|err| err.contains("has a CRC mismatch"))
        .expect("chunk crc mismatch reported");
    assert!(
        crc_error.contains("1 record inside it could not be read"),
        "{crc_error}"
    );
}

#[test]
fn reports_a_bad_data_section_crc_and_still_checks_the_summary() {
    let mut mcap = write_mcap(|opts| opts, None, &[10, 20, 30]);
    let data_end = first_record_offset(&mcap, op::DATA_END).expect("data end record");
    mcap[data_end + 9] ^= 0xFF;

    let diagnosis = diagnose_mcap(&mcap, false);
    assert_eq!(diagnosis.errors.len(), 1, "{:?}", diagnosis.errors);
    assert!(
        diagnosis.errors[0].contains("Data section CRC failed"),
        "{:?}",
        diagnosis.errors
    );
    // The scan went on past DataEnd: the summary was read and found consistent, and the
    // Footer was seen.
    assert!(
        !diagnosis
            .errors
            .iter()
            .any(|err| err.contains("does not contain a")),
        "{:?}",
        diagnosis.errors
    );
}

/// Zeroes the data section CRC (zero means "not computed") so a chunk edited by a test is
/// reported for its own CRC alone.
fn zero_data_section_crc(mcap: &mut [u8]) {
    let data_end = first_record_offset(mcap, op::DATA_END).expect("data end record");
    mcap[data_end + 9..data_end + 13].copy_from_slice(&[0; 4]);
}

/// Offset of the first record inside an uncompressed chunk's records field.
fn chunk_records_offset(mcap: &[u8], chunk_offset: usize) -> usize {
    // ChunkHeader: message_start_time, message_end_time, uncompressed_size (8 each),
    // uncompressed_crc (4), compression string (4 + len), compressed_size (8).
    let header_offset = chunk_offset + 9;
    let compression_len = u32::from_le_bytes(
        mcap[header_offset + 28..header_offset + 32]
            .try_into()
            .expect("compression length"),
    ) as usize;
    header_offset + 32 + compression_len + 8
}

/// Zeroes the chunk's CRC and the data section CRC (zero means "not computed") so a
/// corrupted chunk is examined record by record and the scan reaches the summary.
fn zero_chunk_and_data_section_crcs(mcap: &mut [u8], chunk_offset: usize) {
    let crc_field = chunk_offset + 9 + 24;
    mcap[crc_field..crc_field + 4].copy_from_slice(&[0; 4]);
    zero_data_section_crc(mcap);
}

fn corrupt_first_schema_data_length(mcap: &mut [u8]) {
    let schema_record_offset =
        first_record_offset(mcap, op::SCHEMA).expect("schema record should exist");
    corrupt_schema_data_length(mcap, schema_record_offset);
}

/// Sets the data length of the schema record at `schema_record_offset` to u32::MAX so it
/// fails to parse.
fn corrupt_schema_data_length(mcap: &mut [u8], schema_record_offset: usize) {
    let body_offset = schema_record_offset + 9;
    let body_len = read_record_len(mcap, schema_record_offset) as usize;
    let body = &mut mcap[body_offset..body_offset + body_len];

    let mut cursor = 0usize;
    cursor += 2; // schema id

    let name_len = u32::from_le_bytes(
        body[cursor..cursor + 4]
            .try_into()
            .expect("name len slice should exist"),
    ) as usize;
    cursor += 4 + name_len;

    let encoding_len = u32::from_le_bytes(
        body[cursor..cursor + 4]
            .try_into()
            .expect("encoding len slice should exist"),
    ) as usize;
    cursor += 4 + encoding_len;

    body[cursor..cursor + 4].copy_from_slice(&u32::MAX.to_le_bytes());
}

fn move_first_summary_channel_after_statistics(mcap: &mut Vec<u8>) {
    let data_end_offset =
        first_record_offset(mcap, op::DATA_END).expect("data end record should exist");
    let summary_start = record_end(mcap, data_end_offset);
    let channel_offset = first_record_offset_after(mcap, op::CHANNEL, summary_start)
        .expect("summary channel record should exist");
    let statistics_offset = first_record_offset_after(mcap, op::STATISTICS, channel_offset)
        .expect("summary statistics record should exist");
    assert!(channel_offset < statistics_offset);

    let channel_end = record_end(mcap, channel_offset);
    let statistics_end = record_end(mcap, statistics_offset);

    let mut reordered = Vec::with_capacity(mcap.len());
    reordered.extend_from_slice(&mcap[..channel_offset]);
    reordered.extend_from_slice(&mcap[statistics_offset..statistics_end]);
    reordered.extend_from_slice(&mcap[channel_end..statistics_offset]);
    reordered.extend_from_slice(&mcap[channel_offset..channel_end]);
    reordered.extend_from_slice(&mcap[statistics_end..]);
    *mcap = reordered;
}

fn first_record_offset(mcap: &[u8], opcode: u8) -> Option<usize> {
    first_record_offset_after(mcap, opcode, mcap::MAGIC.len())
}

fn first_record_offset_after(mcap: &[u8], opcode: u8, min_offset: usize) -> Option<usize> {
    let mut offset = mcap::MAGIC.len();
    let end_magic_start = mcap.len().saturating_sub(mcap::MAGIC.len());
    while offset + 9 <= end_magic_start {
        let record_opcode = mcap[offset];
        if offset >= min_offset && record_opcode == opcode {
            return Some(offset);
        }
        let len = read_record_len(mcap, offset) as usize;
        offset += 9 + len;
    }
    None
}

fn record_end(mcap: &[u8], offset: usize) -> usize {
    offset + 9 + read_record_len(mcap, offset) as usize
}

fn read_record_len(mcap: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        mcap[offset + 1..offset + 9]
            .try_into()
            .expect("record length slice should exist"),
    )
}

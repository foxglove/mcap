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

fn offset_after_leading_header(input: &[u8]) -> usize {
    let header_offset = mcap::MAGIC.len();
    assert_eq!(input[header_offset], op::HEADER);
    let header_len = u64::from_le_bytes(
        input[header_offset + 1..header_offset + OPCODE_LEN_SIZE]
            .try_into()
            .expect("header length bytes"),
    ) as usize;
    header_offset + OPCODE_LEN_SIZE + header_len
}

fn corrupt_leading_header_body(input: &[u8]) -> Vec<u8> {
    let records_after_header = offset_after_leading_header(input);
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
    let mut corrupted = input[..offset_after_leading_header(&input)].to_vec();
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
    let mut source = crate::byte_source::MemorySource::new(input.to_vec());
    let (stats, output) = recover_to_sink(
        &mut source,
        Cursor::new(Vec::new()),
        target,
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
    let err = super::resolve_compression("snappy").expect_err("unknown codec should be rejected");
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
                        publish_time: u64::from(i),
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

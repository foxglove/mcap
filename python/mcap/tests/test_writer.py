import array
import contextlib
import json
import os
import struct
import zlib
from io import BytesIO
from tempfile import TemporaryFile
from typing import Any, Dict, List, cast

import lz4.frame
import numpy as np
import pytest

from mcap.opcode import Opcode
from mcap.reader import NonSeekingReader, make_reader
from mcap.records import Chunk, ChunkIndex, DataEnd, Footer, Header, Statistics
from mcap.stream_reader import StreamReader
from mcap.writer import LIBRARY_IDENTIFIER, CompressionType, IndexType, Writer


@contextlib.contextmanager
def generate_sample_data(compression: CompressionType):
    file = TemporaryFile("w+b")
    writer = Writer(file, compression=compression)
    writer.start(library="test")
    schema_id = writer.register_schema(
        name="sample",
        encoding="jsonschema",
        data=json.dumps(
            {
                "type": "object",
                "properties": {
                    "sample": {
                        "type": "string",
                    }
                },
            }
        ).encode(),
    )

    channel_id = writer.register_channel(
        schema_id=schema_id,
        topic="sample_topic",
        message_encoding="json",
    )

    writer.add_message(
        channel_id=channel_id,
        log_time=0,
        data=json.dumps({"sample": "test"}).encode("utf-8"),
        publish_time=0,
    )

    writer.finish()
    file.seek(0)

    yield file


def test_lz4_chunks():
    """tests that compression metadata is correctly written to chunks and chunk indices."""
    chunks: List[Chunk] = []
    chunk_indexes: List[ChunkIndex] = []
    with generate_sample_data(CompressionType.LZ4) as t:
        for record in StreamReader(t, emit_chunks=True).records:
            if isinstance(record, Chunk):
                chunks.append(record)
            elif isinstance(record, ChunkIndex):
                chunk_indexes.append(record)

    assert len(chunks) == 1
    assert len(chunk_indexes) == 1

    for chunk, index in zip(chunks, chunk_indexes):
        assert index.compressed_size == len(chunk.data)
        assert index.uncompressed_size == chunk.uncompressed_size
        uncompressed_data: bytes = lz4.frame.decompress(chunk.data)
        assert chunk.uncompressed_size == len(uncompressed_data)
        assert chunk.uncompressed_crc == zlib.crc32(uncompressed_data)


def test_default_library_identifier():
    io = BytesIO()
    writer = Writer(io)
    writer.start()
    writer.finish()

    io.seek(0)
    records = list(StreamReader(io).records)
    header = next(r for r in records if isinstance(r, Header))

    assert header.library == LIBRARY_IDENTIFIER
    assert header.library.startswith("mcap-python/")


@pytest.mark.parametrize("use_chunking", [True, False])
def test_pipe_output_matches_seekable_output(use_chunking: bool):
    def record(output):
        writer = Writer(output, use_chunking=use_chunking)
        writer.start()
        schema = writer.register_schema("scan", "custom", b"definition")
        channel = writer.register_channel("/scan", "raw", schema)
        writer.add_message(channel, 2, b"first", 1)
        writer.flush()
        writer.add_metadata("sensor", {"frame": "laser"})
        writer.add_attachment(3, 4, "calibration", "text/plain", b"data")
        writer.add_message(channel, 5, b"second", 4)
        writer.finish()

    expected = BytesIO()
    record(expected)
    rx, tx = os.pipe()
    with os.fdopen(rx, "rb") as source:
        with os.fdopen(tx, "wb", buffering=0) as sink:
            record(sink)
            assert not sink.closed
        assert source.read() == expected.getvalue()


def test_output_without_tell():
    class Sink:
        def __init__(self):
            self.data = bytearray()

        def write(self, data):
            self.data += data

    def record(output):
        writer = Writer(output)
        writer.start()
        channel = writer.register_channel("/scan", "raw", 0)
        writer.add_message(channel, 1, b"data", 1)
        writer.add_attachment(2, 3, "calibration", "text/plain", b"data")
        writer.finish()

    expected = BytesIO()
    record(expected)
    sink = Sink()
    record(sink)
    assert bytes(sink.data) == expected.getvalue()


@pytest.mark.parametrize(
    "compression_type,length", [(CompressionType.ZSTD, 741), (CompressionType.LZ4, 779)]
)
def test_decode_read(compression_type, length):
    """tests that chunk compression is happening when writing."""
    with generate_sample_data(compression_type) as t:
        data = t.read()
        assert len(data) == length


def test_register_channel_snapshots_metadata():
    io = BytesIO()
    writer = Writer(io, compression=CompressionType.NONE)
    writer.start()
    metadata = {"frame_id": "camera"}
    for timestamp, frame_id in enumerate(("camera", "base")):
        metadata["frame_id"] = frame_id
        channel_id = writer.register_channel(
            topic=f"/{frame_id}",
            message_encoding="json",
            schema_id=0,
            metadata=metadata,
        )
        writer.add_message(
            channel_id=channel_id,
            log_time=timestamp,
            publish_time=timestamp,
            data=b"{}",
        )
    metadata.clear()
    writer.finish()

    sequential_channels = [
        channel
        for _, channel, _ in NonSeekingReader(BytesIO(io.getvalue())).iter_messages()
    ]
    indexed_channels = [
        channel for _, channel, _ in make_reader(BytesIO(io.getvalue())).iter_messages()
    ]

    assert [channel.metadata for channel in sequential_channels] == [
        {"frame_id": "camera"},
        {"frame_id": "base"},
    ]
    assert indexed_channels == sequential_channels


def test_out_of_order_messages():
    io = BytesIO()
    writer = Writer(io, compression=CompressionType.ZSTD)
    writer.start(library="test")
    schema_id = writer.register_schema("schema", "unknown", b"")
    channel_id = writer.register_channel("topic", "enc", schema_id)
    writer.add_message(channel_id, 100, b"a", 100)
    writer.add_message(channel_id, 0, b"b", 0)
    writer.add_message(channel_id, 1, b"c", 1)
    writer.finish()

    io.seek(0)
    reader = StreamReader(io)
    records = list(reader.records)

    statistics = next(r for r in records if isinstance(r, Statistics))
    assert statistics == Statistics(
        attachment_count=0,
        channel_count=1,
        channel_message_counts={channel_id: 3},
        chunk_count=1,
        message_count=3,
        schema_count=1,
        metadata_count=0,
        message_start_time=0,
        message_end_time=100,
    )

    chunk_index = next(r for r in records if isinstance(r, ChunkIndex))
    assert chunk_index.message_start_time == 0
    assert chunk_index.message_end_time == 100


def test_write_numpy_buffer():
    # One element, because numpy adds it to every byte of the record written so far.
    payload = np.array([7], dtype=np.uint8)
    output = BytesIO()
    writer = Writer(output)
    writer.start()
    schema_id = writer.register_schema("s", "raw", cast(bytes, payload))
    channel_id = writer.register_channel("/t", "raw", schema_id)
    writer.add_message(channel_id, 1, cast(bytes, payload), 1)
    writer.add_attachment(1, 1, "a", "raw", cast(bytes, payload))
    writer.finish()

    output.seek(0)
    reader = make_reader(output)
    [(schema, _, message)] = reader.iter_messages()
    [attachment] = reader.iter_attachments()
    assert schema is not None
    assert [schema.data, message.data, attachment.data] == [b"\x07"] * 3


@pytest.mark.parametrize("use_chunking", [True, False])
def test_write_multi_byte_element_buffer(use_chunking: bool):
    # The writer measures any buffer in bytes, so a buffer whose elements are wider
    # than one byte gets the right record length even though len() counts elements.
    payload = array.array("d", [1.0, 2.0, 3.0])
    output = BytesIO()
    writer = Writer(output, use_chunking=use_chunking)
    writer.start()
    channel_id = writer.register_channel("/t", "raw", 0)
    writer.add_message(channel_id, 1, cast(bytes, payload), 1)
    writer.finish()
    output.seek(0)
    [(_, _, message)] = make_reader(output).iter_messages()
    assert message.data == payload.tobytes()  # cspell:disable-line


def test_multi_byte_attachment_length():
    payload = array.array("I", [1, 2, 3])
    output = BytesIO()
    writer = Writer(output)
    writer.start()
    writer.add_attachment(
        1, 2, "calibration", "application/octet-stream", cast(bytes, payload)
    )
    writer.finish()

    output.seek(0)
    reader = make_reader(output)
    summary = reader.get_summary()
    assert summary is not None
    [index] = summary.attachment_indexes
    assert index.data_size == memoryview(payload).nbytes  # cspell:disable-line
    [attachment] = reader.iter_attachments()
    assert attachment.data == payload.tobytes()  # cspell:disable-line


def test_multi_byte_schema_length():
    payload = array.array("H", [1, 2, 3])
    output = BytesIO()
    writer = Writer(output)
    writer.start()
    schema_id = writer.register_schema("sample", "custom", cast(bytes, payload))
    writer.finish()

    output.seek(0)
    summary = make_reader(output).get_summary()
    assert summary is not None
    assert summary.schemas[schema_id].data == payload.tobytes()  # cspell:disable-line


def _data_section_crc(data: bytes):
    """Returns (stored CRC, CRC of the bytes before the DataEnd record)."""
    magic_size = 8
    record_header_size = 9
    offset = magic_size
    while data[offset] != Opcode.DATA_END:
        (length,) = struct.unpack_from("<Q", data, offset + 1)
        offset += record_header_size + length
    (stored,) = struct.unpack_from("<I", data, offset + record_header_size)
    return stored, zlib.crc32(data[:offset])


@pytest.mark.parametrize("trailing", ["schema", "channel", "both"])
def test_unchunked_data_section_crc_covers_trailing_schema_and_channel(trailing: str):
    output = BytesIO()
    writer = Writer(output, use_chunking=False)
    writer.start()
    schema_id = writer.register_schema(name="s", encoding="jsonschema", data=b"{}")
    channel_id = writer.register_channel(
        topic="/a", message_encoding="json", schema_id=schema_id
    )
    writer.add_message(channel_id, log_time=1, data=b"{}", publish_time=1)
    # Registered after the last message, so nothing writes them out before finish().
    if trailing in ("schema", "both"):
        schema_id = writer.register_schema(name="t", encoding="jsonschema", data=b"{}")
    if trailing in ("channel", "both"):
        writer.register_channel(
            topic="/b", message_encoding="json", schema_id=schema_id
        )
    writer.finish()
    stored, actual = _data_section_crc(output.getvalue())
    assert stored == actual


def test_unchunked_data_section_crc_without_any_message():
    output = BytesIO()
    writer = Writer(output, use_chunking=False)
    writer.start()
    writer.register_channel(topic="/a", message_encoding="json", schema_id=0)
    writer.finish()
    stored, actual = _data_section_crc(output.getvalue())
    assert stored == actual


@pytest.mark.parametrize(
    "options, expect_crcs, expect_data_crc",
    [
        ({}, True, True),
        ({"enable_crcs": False}, False, False),
        ({"enable_data_crcs": False}, True, False),
        ({"enable_crcs": False, "enable_data_crcs": True}, False, True),
    ],
)
def test_crc_options(options: Dict[str, Any], expect_crcs: bool, expect_data_crc: bool):
    output = BytesIO()
    writer = Writer(output, **options)
    writer.start()
    channel_id = writer.register_channel("/a", message_encoding="json", schema_id=0)
    writer.add_message(channel_id, log_time=1, data=b"{}", publish_time=1)
    writer.finish()
    data = output.getvalue()
    records = list(StreamReader(BytesIO(data), emit_chunks=True).records)
    (chunk,) = [r for r in records if isinstance(r, Chunk)]
    (footer,) = [r for r in records if isinstance(r, Footer)]
    assert (chunk.uncompressed_crc != 0) == expect_crcs
    assert (footer.summary_crc != 0) == expect_crcs
    stored, actual = _data_section_crc(data)
    assert stored == (actual if expect_data_crc else 0)


def _data_section_record_types(data: bytes) -> List[str]:
    types: List[str] = []
    for record in StreamReader(BytesIO(data), skip_magic=False).records:
        if isinstance(record, DataEnd):
            break
        types.append(type(record).__name__)
    return types


@pytest.mark.parametrize("repeat", [True, False])
def test_chunked_schema_and_channel_without_messages_are_in_data_section(
    repeat: bool,
):
    output = BytesIO()
    writer = Writer(output, repeat_schemas=repeat, repeat_channels=repeat)
    writer.start()
    schema_id = writer.register_schema(name="s", encoding="jsonschema", data=b"{}")
    writer.register_channel(topic="/a", message_encoding="json", schema_id=schema_id)
    writer.finish()
    data = output.getvalue()
    assert _data_section_record_types(data) == ["Header", "Schema", "Channel"]
    summary = make_reader(BytesIO(data)).get_summary()
    assert summary is not None and summary.statistics is not None
    stats = summary.statistics
    assert (stats.schema_count, stats.channel_count) == (1, 1)


def test_chunked_schema_and_channel_after_a_full_chunk_are_in_data_section():
    output = BytesIO()
    writer = Writer(output, chunk_size=1)
    writer.start()
    schema_id = writer.register_schema(name="s", encoding="jsonschema", data=b"{}")
    channel_id = writer.register_channel(
        topic="/a", message_encoding="json", schema_id=schema_id
    )
    writer.add_message(channel_id, log_time=1, data=b"{}", publish_time=1)
    # The message above filled the chunk, so no later chunk holds these.
    schema_id = writer.register_schema(name="t", encoding="jsonschema", data=b"{}")
    writer.register_channel(topic="/b", message_encoding="json", schema_id=schema_id)
    writer.finish()
    data = output.getvalue()
    types = _data_section_record_types(data)
    assert (types.count("Schema"), types.count("Channel")) == (2, 2)
    stored, actual = _data_section_crc(data)
    assert stored == actual
    reader = make_reader(BytesIO(data))
    assert [c.topic for _, c, _ in reader.iter_messages()] == ["/a"]


@pytest.mark.parametrize("index_types", [IndexType.NONE, IndexType.ALL])
def test_footer_offsets_are_zero_without_summary_records(index_types: IndexType):
    output = BytesIO()
    writer = Writer(
        output,
        index_types=index_types,
        repeat_channels=False,
        repeat_schemas=False,
        use_chunking=False,
        use_statistics=False,
    )
    writer.start()
    channel_id = writer.register_channel("/t", "raw", 0)
    writer.add_message(channel_id, 1, b"", 1)
    writer.finish()
    *_, footer = StreamReader(BytesIO(output.getvalue())).records
    assert isinstance(footer, Footer)
    assert (footer.summary_start, footer.summary_offset_start) == (0, 0)

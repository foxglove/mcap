import tracemalloc
from io import BytesIO
from typing import Type, Union

import lz4.frame as lz4
import pytest
import zstandard

from mcap.exceptions import McapError, UnsupportedCompressionError
from mcap.reader import NonSeekingReader, SeekingReader
from mcap.records import Chunk
from mcap.stream_reader import breakup_chunk
from mcap.writer import CompressionType, Writer

RECORDS = b"\x00" * 32


def _chunk(compression: str, data: bytes, uncompressed_size: int) -> Chunk:
    return Chunk(
        compression=compression,
        data=data,
        message_end_time=0,
        message_start_time=0,
        uncompressed_crc=0,
        uncompressed_size=uncompressed_size,
    )


@pytest.mark.parametrize("compression", ["brotli", "none", "ZSTD"])
def test_unknown_chunk_compression_raises(compression: str):
    with pytest.raises(UnsupportedCompressionError, match=compression):
        breakup_chunk(_chunk(compression, RECORDS, len(RECORDS)))


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_readers_reject_unknown_chunk_compression(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    buf = BytesIO()
    writer = Writer(buf, compression=CompressionType.ZSTD)
    writer.start()
    channel_id = writer.register_channel(
        topic="/t", message_encoding="raw", schema_id=0
    )
    writer.add_message(channel_id, log_time=1, data=b"hello", publish_time=1)
    writer.finish()
    # Rename the compression in the chunk and its index. The replacement has the
    # same length, so every offset in the file stays valid.
    mcap_bytes = buf.getvalue().replace(
        b"\x04\x00\x00\x00zstd", b"\x04\x00\x00\x00gzip"
    )

    with pytest.raises(UnsupportedCompressionError, match="gzip"):
        list(reader_cls(BytesIO(mcap_bytes)).iter_messages())


@pytest.mark.parametrize(
    "compression,data",
    [
        ("", RECORDS),
        ("zstd", zstandard.compress(RECORDS)),
        ("lz4", lz4.compress(RECORDS)),
        # A zstd frame without a content size, as a streaming compressor writes.
        (
            "zstd",
            zstandard.ZstdCompressor(write_content_size=False).compress(RECORDS),
        ),
    ],
)
def test_chunk_uncompressed_size_mismatch_raises(compression: str, data: bytes):
    with pytest.raises(McapError, match="uncompressed size mismatch"):
        breakup_chunk(_chunk(compression, data, len(RECORDS) + 16))


@pytest.mark.parametrize("compression", ["zstd", "lz4"])
@pytest.mark.parametrize("uncompressed_size", [2**30, 2**64 - 1])
def test_impossible_uncompressed_size_raises(compression: str, uncompressed_size: int):
    data = (
        zstandard.compress(RECORDS) if compression == "zstd" else lz4.compress(RECORDS)
    )
    with pytest.raises(McapError, match="cannot decompress to"):
        breakup_chunk(_chunk(compression, data, uncompressed_size))


@pytest.mark.parametrize("compression", ["zstd", "lz4"])
def test_chunk_longer_than_its_uncompressed_size_is_not_decompressed(compression: str):
    records = bytes(64 * 2**20)
    data = (
        zstandard.compress(records) if compression == "zstd" else lz4.compress(records)
    )
    tracemalloc.start()
    try:
        with pytest.raises(McapError, match="uncompressed size mismatch"):
            breakup_chunk(_chunk(compression, data, len(RECORDS)))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 2**20


@pytest.mark.parametrize("compression", ["zstd", "lz4"])
def test_most_compressible_chunk_is_read(compression: str):
    # Zeros come close to the highest ratio that each format allows. The content is one
    # record with an unknown opcode, which is skipped.
    length = 32 * 2**20
    records = b"\x80" + length.to_bytes(8, "little") + bytes(length)
    data = (
        zstandard.compress(records) if compression == "zstd" else lz4.compress(records)
    )
    assert breakup_chunk(_chunk(compression, data, len(records))) == []


def test_lz4_chunk_cut_off_after_its_records_raises():
    data = lz4.compress(RECORDS)[:-4]  # without the end mark
    with pytest.raises(McapError, match="ends in the middle"):
        breakup_chunk(_chunk("lz4", data, len(RECORDS)))

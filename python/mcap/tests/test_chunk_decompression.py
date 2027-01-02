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

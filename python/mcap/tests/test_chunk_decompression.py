from io import BytesIO
from typing import Callable, Optional, Type, Union

import lz4.frame as lz4
import pytest
import zstandard

from mcap.data_stream import RecordBuilder
from mcap.exceptions import McapError, UnsupportedCompressionError
from mcap.reader import NonSeekingReader, SeekingReader
from mcap.records import Chunk, ChunkIndex, DataEnd, Footer
from mcap.stream_reader import StreamReader, breakup_chunk, get_chunk_data_stream
from mcap.writer import MCAP0_MAGIC, CompressionType, IndexType, Writer


def _build_mcap(
    compression: CompressionType,
    mutate_chunk: Callable[[Chunk], None],
) -> bytes:
    """Writes a single-chunk MCAP and rewrites its chunk while keeping offsets valid."""
    buf = BytesIO()
    writer = Writer(
        buf,
        compression=compression,
        index_types=IndexType.CHUNK,
        use_summary_offsets=False,
    )
    writer.start()
    channel_id = writer.register_channel(
        topic="/t", message_encoding="raw", schema_id=0
    )
    writer.add_message(channel_id, log_time=1, data=b"hello", publish_time=1)
    writer.finish()
    buf.seek(0)

    builder = RecordBuilder()
    builder.write(MCAP0_MAGIC)
    chunk_start_offset = 0
    chunk_length = 0
    mutated_chunk: Optional[Chunk] = None
    summary_start = 0

    for record in StreamReader(buf, emit_chunks=True).records:
        if isinstance(record, Chunk):
            mutate_chunk(record)
            mutated_chunk = record
            chunk_start_offset = builder.count
            record.write(builder)
            chunk_length = builder.count - chunk_start_offset
        elif isinstance(record, DataEnd):
            record.data_section_crc = 0
            record.write(builder)
            summary_start = builder.count
        elif isinstance(record, ChunkIndex):
            assert mutated_chunk is not None
            record.chunk_start_offset = chunk_start_offset
            record.chunk_length = chunk_length
            record.compression = mutated_chunk.compression
            record.compressed_size = len(mutated_chunk.data)
            record.uncompressed_size = mutated_chunk.uncompressed_size
            record.message_index_offsets = {}
            record.message_index_length = 0
            record.write(builder)
        elif isinstance(record, Footer):
            record.summary_start = summary_start
            record.summary_offset_start = 0
            record.summary_crc = 0
            record.write(builder)
        else:
            record.write(builder)

    builder.write(MCAP0_MAGIC)
    return bytes(builder.end())


def _extract_chunk(mcap_bytes: bytes) -> Chunk:
    return next(
        r
        for r in StreamReader(BytesIO(mcap_bytes), emit_chunks=True).records
        if isinstance(r, Chunk)
    )


@pytest.mark.parametrize("compression", ["brotli", "gzip", "none", "ZSTD", "LZ4"])
@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_unknown_chunk_compression_raises(
    compression: str,
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    mcap_bytes = _build_mcap(
        CompressionType.NONE,
        lambda c: setattr(c, "compression", compression),
    )

    reader = reader_cls(BytesIO(mcap_bytes))
    with pytest.raises(UnsupportedCompressionError, match=compression):
        list(reader.iter_messages())


def test_unknown_chunk_compression_helpers_and_emit_chunks():
    mcap_bytes = _build_mcap(
        CompressionType.NONE,
        lambda c: setattr(c, "compression", "brotli"),
    )

    # emit_chunks=True yields raw Chunk records without decompressing them.
    chunk = _extract_chunk(mcap_bytes)
    assert chunk.compression == "brotli"

    with pytest.raises(UnsupportedCompressionError, match="brotli"):
        breakup_chunk(chunk)

    with pytest.raises(UnsupportedCompressionError, match="brotli"):
        get_chunk_data_stream(chunk)

    with pytest.raises(UnsupportedCompressionError, match="brotli"):
        list(StreamReader(BytesIO(mcap_bytes)).records)


@pytest.mark.parametrize(
    "compression",
    [CompressionType.NONE, CompressionType.ZSTD, CompressionType.LZ4],
)
@pytest.mark.parametrize("delta", [16, -1])
@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_chunk_uncompressed_size_mismatch_raises(
    compression: CompressionType,
    delta: int,
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    mcap_bytes = _build_mcap(
        compression,
        lambda c: setattr(c, "uncompressed_size", c.uncompressed_size + delta),
    )

    reader = reader_cls(BytesIO(mcap_bytes))
    with pytest.raises(McapError, match="uncompressed size mismatch"):
        list(reader.iter_messages())


def test_chunk_uncompressed_size_mismatch_helpers():
    mcap_bytes = _build_mcap(
        CompressionType.ZSTD,
        lambda c: setattr(c, "uncompressed_size", c.uncompressed_size + 16),
    )
    chunk = _extract_chunk(mcap_bytes)

    with pytest.raises(McapError, match="uncompressed size mismatch"):
        breakup_chunk(chunk)

    with pytest.raises(McapError, match="uncompressed size mismatch"):
        get_chunk_data_stream(chunk)


def test_chunk_uncompressed_size_zero_on_nonempty_chunk_raises():
    mcap_bytes = _build_mcap(
        CompressionType.ZSTD,
        lambda c: setattr(c, "uncompressed_size", 0),
    )
    with pytest.raises(McapError, match="uncompressed size mismatch"):
        list(NonSeekingReader(BytesIO(mcap_bytes)).iter_messages())


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_zstd_streaming_frame_uncompressed_size_too_large_raises(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    def recompress_streaming_with_wrong_size(chunk: Chunk) -> None:
        compressor = zstandard.ZstdCompressor(write_content_size=False)
        chunk.data = compressor.compress(chunk.data)
        chunk.compression = "zstd"
        chunk.uncompressed_size += 16

    mcap_bytes = _build_mcap(CompressionType.NONE, recompress_streaming_with_wrong_size)

    reader = reader_cls(BytesIO(mcap_bytes))
    with pytest.raises(McapError, match="uncompressed size mismatch"):
        list(reader.iter_messages())


@pytest.mark.parametrize(
    "compression",
    [CompressionType.NONE, CompressionType.ZSTD, CompressionType.LZ4],
)
@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_valid_chunk_compression_and_size_succeeds(
    compression: CompressionType,
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    mcap_bytes = _build_mcap(compression, lambda _c: None)
    reader = reader_cls(BytesIO(mcap_bytes))
    messages = list(reader.iter_messages())
    assert len(messages) == 1
    assert messages[0][2].data == b"hello"


@pytest.mark.parametrize(
    "compression,data",
    [
        ("", b""),
        ("zstd", zstandard.compress(b"")),
        ("lz4", lz4.compress(b"")),
    ],
)
def test_empty_chunk_with_zero_uncompressed_size(compression: str, data: bytes):
    chunk = Chunk(
        compression=compression,
        data=data,
        message_end_time=0,
        message_start_time=0,
        uncompressed_crc=0,
        uncompressed_size=0,
    )
    assert breakup_chunk(chunk) == []

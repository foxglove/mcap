import gc
import zlib
from io import BytesIO
from pathlib import Path

import pytest

from mcap.data_stream import ReadDataStream
from mcap.exceptions import EndOfFile
from mcap.reader import SeekingReader, make_reader
from mcap.records import Chunk, Header, Message
from mcap.stream_reader import StreamReader, breakup_chunk
from mcap.writer import CompressionType, IndexType, Writer


def test_breakup_chunk_raises_on_truncated_last_record():
    output = BytesIO()
    writer = Writer(output, compression=CompressionType.NONE)
    writer.start()
    channel_id = writer.register_channel(
        topic="/t", message_encoding="raw", schema_id=0
    )
    writer.add_message(channel_id, log_time=1, data=b"first", publish_time=1)
    writer.add_message(channel_id, log_time=2, data=b"second", publish_time=2)
    writer.finish()
    output.seek(0)
    records = StreamReader(output, emit_chunks=True).records
    chunk = next(r for r in records if isinstance(r, Chunk))
    messages = [r for r in breakup_chunk(chunk) if isinstance(r, Message)]
    assert [m.data for m in messages] == [b"first", b"second"]

    # Cut the chunk a few bytes into the last message's payload.
    chunk.data = chunk.data[:-3]
    chunk.uncompressed_size = len(chunk.data)
    with pytest.raises(EndOfFile):
        breakup_chunk(chunk)


class ShortReadStream(BytesIO):
    """Returns at most three bytes per read, as an unbuffered stream may."""

    def read(self, size=-1):  # type: ignore[override]
        return super().read(min(size, 3))


def test_read_data_stream_gathers_short_reads():
    stream = ReadDataStream(ShortReadStream(b"0123456789"), calculate_crc=True)
    assert stream.read(8) == b"01234567"
    assert stream.count == 8
    assert stream.checksum() == zlib.crc32(b"01234567")
    with pytest.raises(EndOfFile):
        stream.read(3)


def test_read_data_stream_rejects_non_blocking_stream():
    class NoDataStream(BytesIO):
        def read(self, size=-1):  # type: ignore[override]
            return None

    with pytest.raises(BlockingIOError):
        ReadDataStream(NoDataStream()).read(1)


def make_recording_without_metadata_index() -> bytes:
    output = BytesIO()
    writer = Writer(output, index_types=IndexType.CHUNK | IndexType.MESSAGE)
    writer.start()
    channel_id = writer.register_channel(
        topic="/t", message_encoding="raw", schema_id=0
    )
    writer.add_message(channel_id, log_time=1, data=b"first", publish_time=1)
    writer.add_metadata("name", {"key": "value"})
    writer.finish()
    return output.getvalue()


def test_unindexed_metadata_from_short_reads():
    reader = SeekingReader(ShortReadStream(make_recording_without_metadata_index()))
    assert [m.metadata for m in reader.iter_metadata()] == [{"key": "value"}]


def test_unbuffered_file_is_left_open(tmp_path: Path):
    path = tmp_path / "test.mcap"
    path.write_bytes(make_recording_without_metadata_index())
    with path.open("rb", buffering=0) as stream:
        reader = make_reader(stream)
        assert reader.get_summary() is not None
        assert [m.data for _, _, m in reader.iter_messages()] == [b"first"]
        del reader
        gc.collect()
        assert not stream.closed


def test_unbuffered_file_position_follows_reader(tmp_path: Path):
    path = tmp_path / "test.mcap"
    path.write_bytes(make_recording_without_metadata_index())
    with path.open("rb", buffering=0) as stream:
        assert isinstance(next(StreamReader(stream).records), Header)
        gc.collect()
        header_end = stream.tell()
        assert header_end < 100
        # The stream carries on from the record after the Header.
        rest = list(StreamReader(stream, skip_magic=True).records)
        assert not any(isinstance(r, Header) for r in rest)
        assert any(isinstance(r, Message) for r in rest)

"""Exercise the binary stream contracts of the Python readers."""

from io import BytesIO
from pathlib import Path
from typing import Optional, Type, Union
from zlib import crc32

import pytest

from mcap.data_stream import ReadDataStream
from mcap.exceptions import EndOfFile
from mcap.reader import NonSeekingReader, SeekingReader, make_reader
from mcap.writer import IndexType, Writer


class ShortReadStream(BytesIO):
    def read(self, size: Optional[int] = -1) -> bytes:
        assert size is not None and size > 0
        return super().read(min(3, size))


@pytest.fixture
def recording() -> bytes:
    output = BytesIO()
    writer = Writer(
        output, index_types=IndexType.CHUNK | IndexType.MESSAGE, enable_data_crcs=True
    )
    writer.start()
    channel = writer.register_channel("/camera", "raw", 0)
    writer.add_message(channel, 10, b"frame data", 9)
    writer.add_metadata("camera", {"frame_id": "optical"})
    writer.finish()
    return output.getvalue()


def test_unbuffered_file_stays_open(recording: bytes, tmp_path: Path):
    path = tmp_path / "camera.mcap"
    path.write_bytes(recording)
    with path.open("rb", buffering=0) as stream:
        reader = make_reader(stream)
        assert reader.get_summary() is not None
        assert [msg.data for _, _, msg in reader.iter_messages()] == [b"frame data"]
        assert stream.seek(0) == 0


@pytest.mark.parametrize("reader_type", [NonSeekingReader, SeekingReader])
def test_fragmented_messages(
    recording: bytes, reader_type: Union[Type[NonSeekingReader], Type[SeekingReader]]
):
    reader = reader_type(ShortReadStream(recording), validate_crcs=True)
    assert [msg.data for _, _, msg in reader.iter_messages()] == [b"frame data"]


def test_fragmented_unindexed_metadata(recording: bytes):
    reader = SeekingReader(ShortReadStream(recording))
    assert [meta.metadata for meta in reader.iter_metadata()] == [
        {"frame_id": "optical"}
    ]


def test_eof_during_fragmented_read():
    stream = ReadDataStream(ShortReadStream(b"abcde"), calculate_crc=True)
    with pytest.raises(EndOfFile):
        stream.read(8)
    assert stream.count == 5
    assert stream.checksum() == crc32(b"abcde")

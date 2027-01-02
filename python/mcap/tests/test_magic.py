from io import BytesIO

import pytest

from mcap.exceptions import InvalidMagic
from mcap.reader import SeekingReader
from mcap.records import Footer, Header, Message
from mcap.stream_reader import MAGIC_SIZE, StreamReader
from mcap.writer import CompressionType, Writer


def make_recording() -> bytes:
    output = BytesIO()
    writer = Writer(output, compression=CompressionType.NONE)
    writer.start()
    channel_id = writer.register_channel(
        topic="/t", message_encoding="raw", schema_id=0
    )
    writer.add_message(channel_id, log_time=1, data=b"first", publish_time=1)
    writer.finish()
    return output.getvalue()


def test_skip_magic_does_not_expect_trailing_magic():
    data = make_recording()
    records = list(
        StreamReader(BytesIO(data[MAGIC_SIZE:-MAGIC_SIZE]), skip_magic=True).records
    )
    assert isinstance(records[0], Header)
    assert isinstance(records[-1], Footer)
    assert [r.data for r in records if isinstance(r, Message)] == [b"first"]


def test_seeking_reader_rejects_damaged_trailing_magic():
    data = bytearray(make_recording())
    data[-1] ^= 0xFF
    with pytest.raises(InvalidMagic):
        SeekingReader(BytesIO(bytes(data))).get_summary()

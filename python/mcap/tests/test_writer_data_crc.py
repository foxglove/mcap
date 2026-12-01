import struct
import zlib
from io import BytesIO

import pytest

from mcap.opcode import Opcode
from mcap.writer import CompressionType, Writer

MAGIC_SIZE = 8
RECORD_HEADER_SIZE = 9


def _data_section_crc(data: bytes):
    """Returns (stored CRC, CRC of the bytes before the DataEnd record)."""
    offset = MAGIC_SIZE
    while data[offset] != Opcode.DATA_END:
        (length,) = struct.unpack_from("<Q", data, offset + 1)
        offset += RECORD_HEADER_SIZE + length
    (stored,) = struct.unpack_from("<I", data, offset + RECORD_HEADER_SIZE)
    return stored, zlib.crc32(data[:offset])


@pytest.mark.parametrize("use_chunking", [True, False])
@pytest.mark.parametrize("trailing", ["nothing", "schema", "channel", "both"])
def test_data_section_crc_covers_trailing_schema_and_channel(use_chunking, trailing):
    output = BytesIO()
    writer = Writer(
        output,
        use_chunking=use_chunking,
        compression=CompressionType.NONE,
        enable_data_crcs=True,
    )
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


def test_data_section_crc_without_any_message():
    output = BytesIO()
    writer = Writer(output, use_chunking=False, enable_data_crcs=True)
    writer.start()
    writer.register_channel(topic="/a", message_encoding="json", schema_id=0)
    writer.finish()
    stored, actual = _data_section_crc(output.getvalue())
    assert stored == actual

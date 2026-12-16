import struct
import zlib
from io import BytesIO
from typing import List

import pytest

from mcap.opcode import Opcode
from mcap.reader import make_reader
from mcap.records import Footer
from mcap.stream_reader import StreamReader
from mcap.writer import CompressionType, IndexType, Writer


def _record_offsets(data: bytes, wanted_opcode: Opcode) -> List[int]:
    offsets: List[int] = []
    position = 8
    while position < len(data) - 8:
        opcode, length = struct.unpack_from("<BQ", data, position)
        if opcode == wanted_opcode:
            offsets.append(position)
        position += 9 + length
    assert position == len(data) - 8
    return offsets


@pytest.mark.parametrize("use_chunking", [False, True], ids=["unchunked", "chunked"])
@pytest.mark.parametrize(
    "enable_crcs", [False, True], ids=["crc_disabled", "crc_enabled"]
)
@pytest.mark.parametrize(
    "use_statistics,use_summary_offsets",
    [
        pytest.param(False, True, id="no_summary"),
        pytest.param(True, False, id="offsets_disabled"),
        pytest.param(True, True, id="with_offsets"),
    ],
)
def test_footer_summary_offset_section(
    use_chunking: bool,
    enable_crcs: bool,
    use_statistics: bool,
    use_summary_offsets: bool,
):
    output = BytesIO()
    writer = Writer(
        output,
        compression=CompressionType.NONE,
        index_types=IndexType.NONE,
        repeat_channels=False,
        repeat_schemas=False,
        use_chunking=use_chunking,
        use_statistics=use_statistics,
        use_summary_offsets=use_summary_offsets,
        enable_crcs=enable_crcs,
    )
    writer.start(library="test")
    channel_id = writer.register_channel("/test", "raw", 0)
    writer.add_message(channel_id, 1, b"one", 1)
    writer.add_message(channel_id, 2, b"two", 2)
    writer.finish()
    data = output.getvalue()

    messages = make_reader(BytesIO(data)).iter_messages(log_time_order=False)
    assert [message.data for _, _, message in messages] == [b"one", b"two"]
    records = list(StreamReader(BytesIO(data), emit_chunks=True).records)
    footer = next(record for record in records if isinstance(record, Footer))
    footer_offset = _record_offsets(data, Opcode.FOOTER)[0]
    summary_offsets = _record_offsets(data, Opcode.SUMMARY_OFFSET)

    # The summary CRC includes the footer prefix through summary_offset_start,
    # excluding the final four-byte CRC field. With no summary, it starts at the footer.
    if enable_crcs:
        crc_start = footer.summary_start or footer_offset
        crc_end = footer_offset + struct.calcsize("<BQQQ")
        assert footer.summary_crc == zlib.crc32(data[crc_start:crc_end])
    else:
        assert footer.summary_crc == 0

    assert bool(footer.summary_start) == use_statistics
    if summary_offsets:
        assert footer.summary_offset_start == summary_offsets[0]
    else:
        assert footer.summary_offset_start == 0

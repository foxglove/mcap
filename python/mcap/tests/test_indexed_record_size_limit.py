from io import BytesIO
from typing import Optional

import pytest

from mcap.exceptions import RecordLengthLimitExceeded
from mcap.reader import SeekingReader
from mcap.writer import CompressionType, Writer


def make_indexed_recording() -> tuple[bytes, int]:
    output = BytesIO()
    writer = Writer(output, compression=CompressionType.NONE)
    writer.start()
    channel_id = writer.register_channel("/large", "raw", 0)
    writer.add_message(channel_id, log_time=1, publish_time=1, data=b"x" * 4096)
    writer.finish()
    recording = output.getvalue()
    summary = SeekingReader(BytesIO(recording)).get_summary()
    assert summary is not None
    assert len(summary.chunk_indexes) == 1
    # A record's length excludes its opcode and eight-byte length prefix.
    record_length = summary.chunk_indexes[0].chunk_length - 9
    return recording, record_length


@pytest.mark.parametrize(
    "log_time_order,reverse", [(True, False), (False, False), (True, True)]
)
def test_indexed_chunk_respects_record_size_limit(
    log_time_order: bool, reverse: bool
) -> None:
    recording, record_length = make_indexed_recording()
    limit = record_length - 1
    reader = SeekingReader(BytesIO(recording), record_size_limit=limit)
    with pytest.raises(
        RecordLengthLimitExceeded,
        match=f"CHUNK record has length {record_length} that exceeds limit {limit}",
    ):
        list(reader.iter_messages(log_time_order=log_time_order, reverse=reverse))


@pytest.mark.parametrize("use_limit", [False, True])
def test_indexed_chunk_at_limit_or_without_limit(use_limit: bool) -> None:
    recording, record_length = make_indexed_recording()
    limit: Optional[int] = record_length if use_limit else None
    reader = SeekingReader(BytesIO(recording), record_size_limit=limit)
    messages = list(reader.iter_messages())
    assert len(messages) == 1
    assert messages[0][2].data == b"x" * 4096

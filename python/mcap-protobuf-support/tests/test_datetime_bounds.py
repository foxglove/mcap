from datetime import datetime, timezone
from io import BytesIO

from google.protobuf.timestamp_pb2 import Timestamp
from mcap_protobuf.reader import read_protobuf_messages
from mcap_protobuf.writer import Writer


def test_datetime_bounds_preserve_exact_microseconds():
    start = datetime(2024, 1, 1, microsecond=1, tzinfo=timezone.utc)
    end = start.replace(microsecond=2)
    start_ns = 1_704_067_200_000_001_000
    end_ns = start_ns + 1000
    stream = BytesIO()
    with Writer(stream) as writer:
        for t in (start_ns - 1, start_ns, end_ns - 1, end_ns):
            writer.write_message("/test", Timestamp(), log_time=t)

    stream.seek(0)
    messages = read_protobuf_messages(stream, start_time=start, end_time=end)
    assert [m.log_time_ns for m in messages] == [start_ns, end_ns - 1]

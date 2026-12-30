from datetime import datetime, timedelta, timezone
from io import BytesIO

from mcap_ros2.reader import read_ros2_messages
from mcap_ros2.writer import Writer


def test_datetime_bounds_preserve_exact_microseconds():
    start = datetime(2024, 1, 1, microsecond=1, tzinfo=timezone.utc)
    end = start.replace(microsecond=2)
    start_ns = 1_704_067_200_000_001_000
    end_ns = start_ns + 1000
    stream = BytesIO()
    with Writer(stream) as writer:
        schema = writer.register_msgdef("example/Reading", "int32 value")
        for t in (start_ns - 1, start_ns, end_ns - 1, end_ns):
            writer.write_message("/test", schema, {"value": 1}, log_time=t)

    stream.seek(0)
    messages = read_ros2_messages(stream, start_time=start, end_time=end)
    assert [m.log_time_ns for m in messages] == [start_ns, end_ns - 1]


def test_extreme_datetime_bounds_do_not_require_a_utc_datetime():
    start = datetime.min.replace(tzinfo=timezone(timedelta(hours=5)))
    end = datetime.max.replace(tzinfo=timezone(timedelta(hours=-5)))
    stream = BytesIO()
    with Writer(stream) as writer:
        schema = writer.register_msgdef("example/Reading", "int32 value")
        writer.write_message("/test", schema, {"value": 1}, log_time=1000)

    for lower, upper in [(start, end), (datetime.min, datetime.max)]:
        stream.seek(0)
        messages = read_ros2_messages(stream, start_time=lower, end_time=upper)
        assert [m.log_time_ns for m in messages] == [1000]

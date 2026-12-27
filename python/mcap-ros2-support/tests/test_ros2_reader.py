from io import BytesIO
from unittest.mock import patch

import pytest
from mcap_ros2.reader import read_ros2_messages

from mcap.exceptions import InvalidMagic


def test_path_closed_on_reader_init_error():
    stream = BytesIO(b"not mcap")
    with patch("mcap_ros2.reader.open", return_value=stream):
        with pytest.raises(InvalidMagic):
            next(read_ros2_messages("recording.mcap"))
    assert stream.closed


def test_caller_stream_stays_open_on_reader_init_error():
    stream = BytesIO(b"not mcap")
    with pytest.raises(InvalidMagic):
        next(read_ros2_messages(stream))
    assert not stream.closed

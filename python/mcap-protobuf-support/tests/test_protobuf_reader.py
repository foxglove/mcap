from io import BytesIO
from unittest.mock import patch

import pytest
from mcap_protobuf.reader import read_protobuf_messages

from mcap.exceptions import InvalidMagic


def test_path_closed_on_reader_init_error():
    stream = BytesIO(b"not mcap")
    with patch("mcap_protobuf.reader.open", return_value=stream):
        with pytest.raises(InvalidMagic):
            next(read_protobuf_messages("recording.mcap"))
    assert stream.closed

from io import BytesIO

import pytest
from mcap_ros1.decoder import DecoderFactory, McapROS1DecodeError

from mcap.reader import make_reader
from mcap.writer import Writer

from .generate import generate_sample_data

SEPARATOR = "=" * 80


def test_ros_decoder():
    with generate_sample_data() as m:
        reader = make_reader(m, decoder_factories=[DecoderFactory()])
        count = 0

        for index, (_, _, _, ros_msg) in enumerate(reader.iter_decoded_messages()):
            assert ros_msg.data == f"string message {index}"
            count += 1
        assert count == 10


def _single_message_mcap(name: str, data: str) -> BytesIO:
    buff = BytesIO()
    writer = Writer(buff)
    writer.start(profile="ros1", library="test")
    schema_id = writer.register_schema(
        name=name, encoding="ros1msg", data=data.encode()
    )
    channel_id = writer.register_channel(
        topic="/test", message_encoding="ros1", schema_id=schema_id
    )
    writer.add_message(
        channel_id=channel_id, log_time=0, publish_time=0, data=b"\x2a\x00\x00\x00"
    )
    writer.finish()
    buff.seek(0)
    return buff


@pytest.mark.parametrize(
    "name",
    [
        "Plain",
        "test_msgs/_Leading",
        "test_msgs/3D",
        "test_msgs/Gr\u00fc\u00dfe",
        "test_msgs/",
    ],
)
def test_ros_decoder_accepts_identifier_type_names(name: str):
    reader = make_reader(
        _single_message_mcap(name, "int32 value"), decoder_factories=[DecoderFactory()]
    )
    messages = [msg for _, _, _, msg in reader.iter_decoded_messages()]
    assert [msg.value for msg in messages] == [42]


@pytest.mark.parametrize(
    "name,data",
    [
        ('test_msgs/Bad"Name', "int32 value"),
        ("test_msgs/Bad Name", "int32 value"),
        ("test_msgs/Bad/Name", "int32 value"),
        (
            "test_msgs/Good",
            f'int32 value\n{SEPARATOR}\nMSG: dep_msgs/Bad"Name\nint32 x',
        ),
    ],
)
def test_ros_decoder_rejects_invalid_type_names(name: str, data: str):
    reader = make_reader(
        _single_message_mcap(name, data), decoder_factories=[DecoderFactory()]
    )
    with pytest.raises(McapROS1DecodeError, match="invalid ROS 1 message type name"):
        list(reader.iter_decoded_messages())


def test_ros_decoder_accepts_keyword_constant_names():
    reader = make_reader(
        _single_message_mcap("test_msgs/Good", "int32 class=1\nint32 value"),
        decoder_factories=[DecoderFactory()],
    )
    messages = [msg for _, _, _, msg in reader.iter_decoded_messages()]
    assert [msg.value for msg in messages] == [42]
    assert messages[0].class_ == 1


@pytest.mark.parametrize(
    "data",
    [
        "int32 a;b=1\nint32 value",
        "string a;b=xy\nint32 value",
        "string a,b=xy\nint32 value",
        f"int32 value\n{SEPARATOR}\nMSG: dep_msgs/Dep\nint32 a;b=1",
    ],
)
def test_ros_decoder_rejects_invalid_constant_names(data: str):
    reader = make_reader(
        _single_message_mcap("test_msgs/Good", data),
        decoder_factories=[DecoderFactory()],
    )
    with pytest.raises(McapROS1DecodeError, match="invalid ROS 1 constant name"):
        list(reader.iter_decoded_messages())

import struct
from io import BytesIO

import pytest
from mcap_ros2.decoder import DecoderFactory
from mcap_ros2.writer import Writer

from mcap.reader import make_reader
from mcap.records import Schema
from mcap.writer import CompressionType

from .generate import generate_sample_data


def test_ros2_decoder():
    with generate_sample_data() as m:
        reader = make_reader(m, decoder_factories=[DecoderFactory()])
        count = 0
        for index, (_, _, _, ros_msg) in enumerate(
            reader.iter_decoded_messages("/chatter")
        ):
            assert ros_msg.data == f"string message {index}"
            assert ros_msg._type == "std_msgs/String"
            assert ros_msg._full_text == "# std_msgs/String\nstring data"
            count += 1
        assert count == 10

        count = 0
        for _, _, _, ros_msg in reader.iter_decoded_messages("/empty"):
            assert ros_msg._type == "std_msgs/Empty"
            assert ros_msg._full_text == "# std_msgs/Empty"
            count += 1
        assert count == 10


def test_ros2_decoder_msg_eq():
    with generate_sample_data() as m:
        reader = make_reader(m, decoder_factories=[DecoderFactory()])

        decoded_messages = reader.iter_decoded_messages("/chatter")
        _, _, _, msg0 = next(decoded_messages)
        _, _, _, msg1 = next(decoded_messages)
        assert msg0.data == "string message 0"
        assert msg1.data == "string message 1"
        assert msg0 == msg0 and msg1 == msg1
        assert msg0 != msg1 and msg1 != msg0


def test_ros2_decoder_rejects_sequence_longer_than_payload():
    schema = Schema(
        id=1,
        name="test_msgs/msg/Items",
        encoding="ros2msg",
        data=b"Item[] items\n" + b"=" * 80 + b"\nMSG: test_msgs/Item\nuint8[2] b",
    )
    decoder = DecoderFactory().decoder_for("cdr", schema)
    # Claims 2**32 - 1 items with no item data; this used to loop instead of raising
    with pytest.raises(struct.error):
        decoder(b"\x00\x01\x00\x00\xff\xff\xff\xff")


def test_ros2_decoder_char_is_unsigned():
    # std_msgs/msg/Char with data=200, as ROS 2 serializes it
    schema = Schema(
        id=1, name="std_msgs/msg/Char", encoding="ros2msg", data=b"char data"
    )
    decoder = DecoderFactory().decoder_for("cdr", schema)
    assert decoder(b"\x00\x01\x00\x00\xc8").data == 200


def test_ros2_decoder_builtin_time_and_duration_fallback():
    # Neither builtin_interfaces type has a nested definition, so both use the
    # built-in fallback.
    schema = Schema(
        id=1,
        name="test_msgs/msg/Timing",
        encoding="ros2msg",
        data=b"builtin_interfaces/Time stamp\nbuiltin_interfaces/Duration elapsed",
    )
    decoder = DecoderFactory().decoder_for("cdr", schema)
    msg = decoder(b"\x00\x01\x00\x00" + struct.pack("<iIiI", 1, 2, -3, 4))
    assert (msg.stamp.sec, msg.stamp.nanosec) == (1, 2)
    assert (msg.elapsed.sec, msg.elapsed.nanosec) == (-3, 4)
    assert type(msg.stamp).__name__ == "Time"
    assert msg.stamp._type == "builtin_interfaces/Time"
    assert type(msg.elapsed).__name__ == "Duration"
    assert msg.elapsed._type == "builtin_interfaces/Duration"
    assert type(msg.stamp) is not type(msg.elapsed)
    assert repr(msg.elapsed).startswith("Duration(")


def test_ros2_decoder_recursive_type():
    schema = Schema(
        id=1,
        name="test_msgs/msg/Node",
        encoding="ros2msg",
        data=b"Node[] children\nint32 value",
    )
    decoder = DecoderFactory().decoder_for("cdr", schema)
    # value=1 with one child (value=2, no children)
    msg = decoder(bytes.fromhex("00010000" "01000000" "00000000" "02000000" "01000000"))
    assert msg.value == 1
    assert [child.value for child in msg.children] == [2]
    assert msg.children[0].children == []


@pytest.mark.parametrize(
    "name",
    [
        "msg/Count",
        "srv/Count_Event",
        "action/Count_FeedbackMessage",
        "action/Count_SendGoal_Request",
        "action/Count_SendGoal_Response",
        "action/Count_SendGoal_Event",
        "action/Count_GetResult_Request",
        "action/Count_GetResult_Response",
        "action/Count_GetResult_Event",
    ],
)
def test_ros2_decoder_generated_type_names(name):
    # rosidl generates the srv and action types here. They are the types of service
    # event and action topics, and of fields in those types. foxglove_bridge writes
    # field types with the msg, srv or action part included.
    field_type = f"test_msgs/{name}"
    separator = "=" * 80
    schema = Schema(
        id=1,
        name=field_type,
        encoding="ros2msg",
        data=f"int32 value\n{field_type}[<=1] nested\n{separator}\n"
        f"MSG: {field_type}\nint32 value\n{field_type}[<=1] nested".encode(),
    )
    decoder = DecoderFactory().decoder_for("cdr", schema)
    msg = decoder(bytes.fromhex("00010000" "2a000000" "01000000" "07000000" "00000000"))
    assert msg.value == 42
    assert [nested.value for nested in msg.nested] == [7]


@pytest.mark.parametrize("second_name", ["test_msgs/Reading", "test_msgs/OtherReading"])
@pytest.mark.parametrize(
    "second_definition",
    ["float64 measured\nfloat64 reference", "float64 reference\nfloat64 measured"],
)
def test_shared_decoder_factory_across_files(second_name, second_definition):
    original = ("test_msgs/Reading", "float64 measured\nfloat64 reference")
    factory = DecoderFactory()

    for name, definition in (original, (second_name, second_definition), original):
        stream = BytesIO()
        with Writer(stream, compression=CompressionType.NONE) as writer:
            schema = writer.register_msgdef(name, definition)
            writer.write_message(
                "/reading", schema, {"measured": 48.0, "reference": 17.0}
            )

        stream.seek(0)
        reader = make_reader(stream, decoder_factories=[factory])
        (message,) = reader.iter_decoded_messages()
        assert message.schema.id == 1
        assert message.decoded_message._type == name
        assert message.decoded_message.measured == 48.0
        assert message.decoded_message.reference == 17.0

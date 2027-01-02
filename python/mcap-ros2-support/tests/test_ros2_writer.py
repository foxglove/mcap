import struct
from array import array
from io import BytesIO

import numpy as np
import pytest
from mcap_ros2._dynamic import serialize_dynamic
from mcap_ros2.decoder import DecoderFactory
from mcap_ros2.writer import Writer as Ros2Writer

from mcap.reader import make_reader


def read_ros2_messages(stream: BytesIO):
    reader = make_reader(stream, decoder_factories=[DecoderFactory()])
    return reader.iter_decoded_messages()


def test_write_messages():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/TestData", "string a\nint32 b")
    for i in range(0, 10):
        ros_writer.write_message(
            topic="/test",
            schema=schema,
            message={"a": f"string message {i}", "b": i},
            log_time=i,
            publish_time=i,
            sequence=i,
        )
    ros_writer.finish()

    output.seek(0)
    for index, msg in enumerate(read_ros2_messages(output)):
        assert msg.channel.topic == "/test"
        assert msg.schema.name == "test_msgs/TestData"
        assert msg.decoded_message.a == f"string message {index}"
        assert msg.decoded_message.b == index
        assert msg.message.log_time == index
        assert msg.message.publish_time == index
        assert msg.message.sequence == index


def test_write_std_msgs_empty_messages():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("std_msgs/msg/Empty", "")
    for i in range(0, 10):
        ros_writer.write_message(
            topic="/test",
            schema=schema,
            message={},
            log_time=i,
            publish_time=i,
            sequence=i,
        )
    ros_writer.finish()

    output.seek(0)
    for index, msg in enumerate(read_ros2_messages(output)):
        assert msg.channel.topic == "/test"
        assert msg.schema.name == "std_msgs/msg/Empty"
        assert msg.message.log_time == index
        assert msg.message.publish_time == index
        assert msg.message.sequence == index


def test_write_uint8_array_with_py_array():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/ByteArray", "uint8[] data")

    for i in range(10):
        byte_array = array("B", [i] * 5)
        ros_writer.write_message(
            topic="/image",
            schema=schema,
            message={"data": byte_array},
            log_time=i,
            publish_time=i,
            sequence=i,
        )

    ros_writer.finish()

    output.seek(0)
    for i, msg in enumerate(read_ros2_messages(output)):
        assert msg.channel.topic == "/image"
        assert msg.schema.name == "test_msgs/ByteArray"
        assert list(msg.decoded_message.data) == [i] * 5
        assert msg.message.log_time == i
        assert msg.message.publish_time == i
        assert msg.message.sequence == i


def test_write_fixed_size_arrays_does_not_mutate_message():
    msgdef = (
        "float64[3] values\n"
        "Point[2] points\n"
        "================================================================================\n"
        "MSG: test_msgs/Point\n"
        "float64 x"
    )

    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/FixedArrays", msgdef)
    message = {"values": [1.0], "points": [{"x": 2.0}]}
    ros_writer.write_message(
        topic="/fixed",
        schema=schema,
        message=message,
        log_time=0,
        publish_time=0,
        sequence=0,
    )
    ros_writer.finish()

    # Short fixed-size arrays are padded in the output, not in the caller's message.
    assert message == {"values": [1.0], "points": [{"x": 2.0}]}

    output.seek(0)
    (msg,) = read_ros2_messages(output)
    assert list(msg.decoded_message.values) == [1.0, 0.0, 0.0]
    assert [p.x for p in msg.decoded_message.points] == [2.0, 0.0]


def test_decode_nested_array_reuses_message_class():
    nested_msgdef = (
        "Point[] points\n"
        "================================================================================\n"
        "MSG: test_msgs/Point\n"
        "float64 x\n"
        "float64 y"
    )

    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/PointCloud", nested_msgdef)
    offsets = [0, 1, 0]
    for i, offset in enumerate(offsets):
        ros_writer.write_message(
            topic="/points",
            schema=schema,
            message={
                "points": [{"x": float(j), "y": float(j + offset)} for j in range(4)]
            },
            log_time=i,
            publish_time=i,
            sequence=i,
        )
    ros_writer.finish()

    output.seek(0)
    decoded = [msg.decoded_message for msg in read_ros2_messages(output)]
    assert len(decoded) == 3

    for offset, msg in zip(offsets, decoded):
        assert [(p.x, p.y) for p in msg.points] == [
            (float(j), float(j + offset)) for j in range(4)
        ]

    # Classes are reused within arrays and across messages on the same channel.
    first = decoded[0]
    assert all(type(p) is type(first.points[0]) for p in first.points)
    assert type(decoded[1].points[0]) is type(first.points[0])
    assert type(decoded[2]) is type(first)
    # Shared classes enable structural equality.
    assert decoded[0] != decoded[1]
    assert decoded[0] == decoded[2]


def test_write_metadata():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    ros_writer.add_metadata("test_metadata", {"key": "value"})
    ros_writer.finish()

    output.seek(0)
    reader = make_reader(output, decoder_factories=[DecoderFactory()])
    metadata = list(reader.iter_metadata())
    assert len(metadata) == 1
    assert metadata[0].name == "test_metadata"
    assert metadata[0].metadata == {"key": "value"}


def test_write_attachment():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    ros_writer.add_attachment(10, 10, "test_attachment", "text/plain", b"test_data")
    ros_writer.finish()

    output.seek(0)
    reader = make_reader(output, decoder_factories=[DecoderFactory()])
    attachments = list(reader.iter_attachments())
    assert len(attachments) == 1
    assert attachments[0].name == "test_attachment"
    assert attachments[0].media_type == "text/plain"
    assert attachments[0].data == b"test_data"


def test_write_array_field_named_values():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/Pts", "float64[] values")
    ros_writer.write_message(
        topic="/test",
        schema=schema,
        message={"values": [1.0, 2.0, 3.0]},
        log_time=0,
        publish_time=0,
        sequence=0,
    )
    ros_writer.finish()

    output.seek(0)
    for msg in read_ros2_messages(output):
        assert list(msg.decoded_message.values) == [1.0, 2.0, 3.0]


def test_write_array_field_named_items():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/Pts", "int32[] items")
    ros_writer.write_message(
        topic="/test",
        schema=schema,
        message={"items": [10, 20, 30]},
        log_time=0,
        publish_time=0,
        sequence=0,
    )
    ros_writer.finish()

    output.seek(0)
    for msg in read_ros2_messages(output):
        assert list(msg.decoded_message.items) == [10, 20, 30]


@pytest.mark.parametrize("builtin", ["Time", "Duration"])
@pytest.mark.parametrize("sec,nanosec", [(-2, 300_000_000), (2**31 - 1, 999_999_999)])
def test_builtin_time_signed_seconds(builtin: str, sec: int, nanosec: int):
    # Schemas that reference builtin_interfaces/Time or Duration without a nested
    # definition use the built-in fallback, which must declare `sec` as int32.
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef(
        "test_msgs/Stamped", f"builtin_interfaces/{builtin} stamp"
    )
    ros_writer.write_message(
        topic="/stamped",
        schema=schema,
        message={"stamp": {"sec": sec, "nanosec": nanosec}},
        log_time=0,
        publish_time=0,
        sequence=0,
    )
    ros_writer.finish()

    output.seek(0)
    (msg,) = read_ros2_messages(output)
    assert msg.message.data == b"\x00\x01\x00\x00" + struct.pack("<iI", sec, nanosec)
    assert (msg.decoded_message.stamp.sec, msg.decoded_message.stamp.nanosec) == (
        sec,
        nanosec,
    )


@pytest.mark.parametrize("value", [0, 127, 128, 255])
def test_char_is_unsigned(value: int):
    # ROS 2 maps `char` to the IDL type uint8
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("std_msgs/msg/Char", "char data")
    ros_writer.write_message(
        topic="/char",
        schema=schema,
        message={"data": value},
        log_time=0,
        publish_time=0,
        sequence=0,
    )
    ros_writer.finish()

    output.seek(0)
    (msg,) = read_ros2_messages(output)
    assert msg.message.data == b"\x00\x01\x00\x00" + bytes([value])
    assert msg.decoded_message.data == value


def test_char_array_is_unsigned():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/Chars", "char[] data")
    for data in ([0, 128, 255], b"\x00\x80\xff"):
        ros_writer.write_message(
            topic="/chars",
            schema=schema,
            message={"data": data},
            log_time=0,
            publish_time=0,
            sequence=0,
        )
    ros_writer.finish()

    output.seek(0)
    messages = list(read_ros2_messages(output))
    assert [msg.message.data for msg in messages] == [
        b"\x00\x01\x00\x00\x03\x00\x00\x00\x00\x80\xff"
    ] * 2
    assert [msg.decoded_message.data for msg in messages] == [b"\x00\x80\xff"] * 2


@pytest.mark.parametrize(
    "field",
    [
        "int32[] data [1, 2, 3]",
        "int32[<=4] data [1, 2, 3]",
        "int32[3] data [1, 2, 3]",
        "uint8[] data [1, 2, 3]",
    ],
)
def test_array_field_default_value(field: str):
    # A given array is written as is, and an omitted one gets the field's default
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/Defaults", field)
    for message in ({"data": [7, 8, 9]}, {}):
        ros_writer.write_message(
            topic="/defaults",
            schema=schema,
            message=message,
            log_time=0,
            publish_time=0,
            sequence=0,
        )
    ros_writer.finish()

    output.seek(0)
    assert [list(msg.decoded_message.data) for msg in read_ros2_messages(output)] == [
        [7, 8, 9],
        [1, 2, 3],
    ]


def test_write_numpy_arrays():
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef(
        "test_msgs/NumpyArrays",
        "float64[9] orientation_covariance\n"
        "float64[] values\n"
        "uint8[] data\n"
        "uint8[3] fixed_data",
    )
    ros_writer.write_message(
        topic="/numpy",
        schema=schema,
        message={
            "orientation_covariance": np.arange(9, dtype=np.float64),
            "values": np.array([1.5, 2.5], dtype=np.float64),
            "data": np.array([1, 2, 3], dtype=np.uint8),
            "fixed_data": np.array([4, 5], dtype=np.uint8),
        },
        log_time=0,
        publish_time=0,
        sequence=0,
    )
    ros_writer.finish()

    output.seek(0)
    (msg,) = read_ros2_messages(output)
    assert list(msg.decoded_message.orientation_covariance) == list(range(9))
    assert list(msg.decoded_message.values) == [1.5, 2.5]
    assert list(msg.decoded_message.data) == [1, 2, 3]
    # Short fixed-size arrays are padded with zeros.
    assert list(msg.decoded_message.fixed_data) == [4, 5, 0]


def test_write_array_like_complex_type():
    msgdef = (
        "Point[] points\n"
        "================================================================================\n"
        "MSG: test_msgs/Point\n"
        "float64 x"
    )
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/Points", msgdef)
    ros_writer.write_message(
        topic="/points",
        schema=schema,
        message={"points": ({"x": 1.0}, {"x": 2.0})},
        log_time=0,
        publish_time=0,
        sequence=0,
    )
    ros_writer.finish()

    output.seek(0)
    (msg,) = read_ros2_messages(output)
    assert [p.x for p in msg.decoded_message.points] == [1.0, 2.0]


@pytest.mark.parametrize("bad_value", [{"a": 1}, "abc", 42])
def test_write_non_array_value_for_array_field(bad_value):
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef("test_msgs/Values", "float64[] values")
    with pytest.raises(ValueError, match="is not an array"):
        ros_writer.write_message(
            topic="/values",
            schema=schema,
            message={"values": bad_value},
            log_time=0,
            publish_time=0,
            sequence=0,
        )


def _write_one(msgdef: str, message, schema_name: str = "test_msgs/Values"):
    output = BytesIO()
    ros_writer = Ros2Writer(output=output)
    schema = ros_writer.register_msgdef(schema_name, msgdef)
    ros_writer.write_message(
        topic="/values",
        schema=schema,
        message=message,
        log_time=0,
        publish_time=0,
        sequence=0,
    )
    ros_writer.finish()
    output.seek(0)
    (msg,) = read_ros2_messages(output)
    return msg.decoded_message


@pytest.mark.parametrize(
    "msgdef,bad_value",
    [
        ("float64[] values", np.array(42.0)),
        ("float64[] values", np.zeros((2, 3))),
        ("string[] values", np.zeros((2, 3))),
        ("uint8[] values", np.zeros((2, 3), dtype=np.uint8)),
        # Byte-like values are not a float64 array, like bytes.
        ("float64[] values", bytearray(b"abc")),
        ("float64[] values", memoryview(b"abc")),
    ],
)
def test_write_invalid_array_like_value(msgdef, bad_value):
    with pytest.raises(ValueError, match="values"):
        _write_one(msgdef, {"values": bad_value})


def test_write_numpy_uint8_array_for_float64_field():
    decoded = _write_one(
        "float64[] values", {"values": np.array([1, 2, 3], dtype=np.uint8)}
    )
    assert list(decoded.values) == [1.0, 2.0, 3.0]


@pytest.mark.parametrize(
    "value", [bytearray(b"\x01\x02\x03"), memoryview(b"\x01\x02\x03")]
)
def test_write_byte_like_for_uint8_field(value):
    decoded = _write_one("uint8[] values", {"values": value})
    assert list(decoded.values) == [1, 2, 3]


def test_write_numpy_array_truncated_to_upper_bound():
    decoded = _write_one(
        "uint8[<=3] values",
        {"values": np.array([1, 2, 3, 4, 5], dtype=np.uint8)},
    )
    assert list(decoded.values) == [1, 2, 3]


_POINTS_MSGDEF = (
    "Point[] points\n"
    "================================================================================\n"
    "MSG: test_msgs/Point\n"
    "float64 x"
)


@pytest.mark.parametrize(
    "bad_value",
    [
        bytearray(b"abc"),
        memoryview(b"abc"),
        np.array([1.0, 2.0]),
        [1.0, 2.0],
        ["a"],
    ],
)
def test_write_non_complex_items_for_complex_array_field(bad_value):
    with pytest.raises(ValueError, match="points"):
        _write_one(_POINTS_MSGDEF, {"points": bad_value}, "test_msgs/Points")


def test_write_complex_array_only_first_item_validated():
    # Only the first item is validated, for performance with large arrays
    # of message types; a bad later item is not rejected up front (here it
    # serializes with default field values).
    decoded = _write_one(
        _POINTS_MSGDEF, {"points": [{"x": 1.0}, 2.0]}, "test_msgs/Points"
    )
    assert [p.x for p in decoded.points] == [1.0, 0.0]

    decoded = _write_one(_POINTS_MSGDEF, {"points": []}, "test_msgs/Points")
    assert list(decoded.points) == []


def test_write_omitted_field_named_like_a_dict_method():
    decoded = _write_one("string items\nfloat64 keys 1.5\nfloat64[] values", {})
    assert decoded.items == ""
    assert decoded.keys == 1.5
    assert list(decoded.values) == []


@pytest.mark.parametrize("value", [b"\x00", b"\x02", b"1", b"\xff", bytearray(b"\x02")])
def test_write_byte_as_bytes(value):
    # Messages from rclpy hold a byte as bytes of length 1
    decoded = _write_one("byte level", {"level": value})
    assert decoded.level == value[0]


@pytest.mark.parametrize("msgdef", ["byte[] values", "byte[3] values"])
def test_write_byte_array_as_list_of_bytes(msgdef):
    decoded = _write_one(msgdef, {"values": [b"\x00", b"1", b"\xff"]})
    assert decoded.values == b"\x001\xff"


def test_write_byte_as_bytes_of_wrong_length():
    with pytest.raises(TypeError, match="length 2"):
        _write_one("byte level", {"level": b"12"})


def test_changed_schema_on_one_topic():
    output = BytesIO()
    with Ros2Writer(output) as writer:
        old = writer.register_msgdef("test_msgs/Range", "int32 data")
        new = writer.register_msgdef("test_msgs/Range", "float32 data")
        other = writer.register_msgdef("test_msgs/Label", "string data")
        writer.write_message("/range", old, {"data": 7}, 1)
        writer.write_message("/range", new, {"data": 1.5}, 2)
        writer.write_message("/range", other, {"data": "near"}, 3)
        writer.write_message("/range", old, {"data": 9}, 4)
        writer.write_message("/backup", old, {"data": 9}, 5)

    output.seek(0)
    messages = list(read_ros2_messages(output))
    assert [m.decoded_message.data for m in messages] == [7, 1.5, "near", 9, 9]
    assert [m.schema for m in messages] == [old, new, other, old, old]
    first, second, third, last, backup = (m.channel.id for m in messages)
    assert first == last
    assert len({first, second, third, backup}) == 4


def test_register_same_msgdef_again():
    output = BytesIO()
    with Ros2Writer(output) as writer:
        for i in range(3):
            schema = writer.register_msgdef("test_msgs/Range", "int32 data")
            writer.write_message("/range", schema, {"data": i}, i)

    output.seek(0)
    messages = list(read_ros2_messages(output))
    assert [m.decoded_message.data for m in messages] == [0, 1, 2]
    assert len({(m.schema.id, m.channel.id) for m in messages}) == 1


@pytest.mark.parametrize(
    "field_type",
    ["int8", "int16", "int32", "int64", "uint16", "uint32", "uint64"]
    + ["float32", "float64"],
)
@pytest.mark.parametrize("shape", ["[]", "[3]", "[6]", "[<=3]"])
def test_write_numeric_arrays_match_list(field_type: str, shape: str):
    # The fields before and after the array check its alignment and length
    msgdef = f"uint8 before\n{field_type}{shape} data\nuint8 after"
    encode = serialize_dynamic("test_msgs/Values", msgdef)["test_msgs/Values"]
    for count in (0, 4):
        values = np.arange(1, count + 1, dtype=field_type)
        # Arrays must encode like a list, whether they are copied or converted
        expected = encode({"before": 1, "data": values.tolist(), "after": 2})
        for data in (
            values,
            np.repeat(values, 2)[::2],
            values.astype(values.dtype.str.replace("<", ">")),
            array(values.dtype.char, values.tolist()),
        ):
            assert encode({"before": 1, "data": data, "after": 2}) == expected


def test_write_empty_array_is_not_aligned():
    msgdef = "float64[] data\nuint8 after"
    encode = serialize_dynamic("test_msgs/Values", msgdef)["test_msgs/Values"]
    for data in ([], np.array([], dtype=np.float64)):
        assert encode({"data": data, "after": 2})[4:] == struct.pack("<IB", 0, 2)


def test_write_short_fixed_size_list():
    decoded = _write_one("int32[3] values", {"values": [1, None]})
    assert decoded.values == [1, 0, 0]


def test_write_numpy_array_of_other_type():
    encode = serialize_dynamic("test_msgs/Values", "int32[] data")["test_msgs/Values"]
    for dtype in (np.float32, np.float64):
        data = np.array([1.9, -2.0], dtype=dtype)
        assert encode({"data": data}) == encode({"data": [1, -2]})
    with pytest.raises(struct.error):
        encode({"data": np.array([2**31], dtype=np.int64)})


def test_write_numpy_subclass_converts_each_element():
    class Scaled(np.ndarray):
        def __iter__(self):
            return (10 * value for value in super().__iter__())

    encode = serialize_dynamic("test_msgs/Values", "int32[] data")["test_msgs/Values"]
    scaled = np.array([1, 2], dtype=np.int32).view(Scaled)
    assert encode({"data": scaled}) == encode({"data": [10, 20]})

    masked = np.ma.masked_array(np.array([1, 2], dtype=np.int32), mask=[False, True])
    with pytest.raises(np.ma.MaskError):
        encode({"data": masked})

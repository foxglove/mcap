import struct
from io import BytesIO
from typing import Any

import pytest
from mcap_ros1._vendor.genpy import dynamic as vendored_dynamic
from mcap_ros1.decoder import DecoderFactory, McapROS1DecodeError

from mcap.reader import make_reader
from mcap.records import Schema
from mcap.writer import CompressionType, Writer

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


@pytest.mark.parametrize("second_name", ["test_msgs/Reading", "test_msgs/OtherReading"])
@pytest.mark.parametrize(
    "second_fields", [("measured", "reference"), ("reference", "measured")]
)
def test_shared_decoder_factory_across_files(second_name, second_fields):
    original = ("test_msgs/Reading", ("measured", "reference"))
    values = {"measured": 48.0, "reference": 17.0}
    factory = DecoderFactory()

    for name, fields in (original, (second_name, second_fields), original):
        stream = BytesIO()
        writer = Writer(stream, compression=CompressionType.NONE)
        writer.start(profile="ros1")
        schema_id = writer.register_schema(
            name=name,
            encoding="ros1msg",
            data="\n".join(f"float64 {field}" for field in fields).encode(),
        )
        channel_id = writer.register_channel("/reading", "ros1", schema_id)
        writer.add_message(
            channel_id=channel_id,
            log_time=0,
            publish_time=0,
            data=struct.pack("<dd", *(values[field] for field in fields)),
        )
        writer.finish()

        stream.seek(0)
        reader = make_reader(stream, decoder_factories=[factory])
        (message,) = reader.iter_decoded_messages()
        assert message.schema.id == 1
        assert message.decoded_message._type == name
        assert message.decoded_message.measured == 48.0
        assert message.decoded_message.reference == 17.0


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
        " string\r  a=xy\nint32 value",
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


def test_vendored_genpy_does_not_mask_import_errors(monkeypatch: pytest.MonkeyPatch):
    def fail_open(*args: Any, **kwargs: Any):
        raise PermissionError("unexpected open()")

    monkeypatch.setattr(vendored_dynamic, "open", fail_open, raising=False)
    # A field and a constant with the same name make the generated class invalid.
    with pytest.raises(ValueError, match="'value' in __slots__"):
        vendored_dynamic.generate_dynamic("test_msgs/Bad", "int32 value=1\nint32 value")


@pytest.mark.parametrize(
    "text",
    [
        "back\\slash \\n \\",
        "'single' and \"double\"",
        "triple \"\"\" and '''",
        "import test_msgs.msg test_msgs.msg.Good class Good( super(Good,",
        "line\rbreaks\x0b\x0c\x85\u2028and\0null",
        "Gr\u00fc\u00dfe \U0001f916",
    ],
)
def test_ros_decoder_preserves_schema_text(text: str):
    # Comments and string constants can hold any text. It must never become code.
    data = f"int32 value\nstring TEXT={text}\n# {text}"
    dependency = f"{SEPARATOR}\nMSG: dep_msgs/Dep\nstring TEXT={text}\n# {text}"
    reader = make_reader(
        _single_message_mcap("test_msgs/Good", f"{data}\n# {text}\\\n{dependency}"),
        decoder_factories=[DecoderFactory()],
    )
    ((_, _, _, msg),) = reader.iter_decoded_messages()
    assert msg.value == 42
    assert msg.TEXT == text
    assert msg._full_text == f"{data}\n# {text}\\"


def test_ros_decoder_ignores_locale_encoding(monkeypatch: pytest.MonkeyPatch):
    named_temporary_file = vendored_dynamic.tempfile.NamedTemporaryFile

    def ascii_by_default(*args: Any, **kwargs: Any):
        kwargs.setdefault("encoding", "ascii")
        return named_temporary_file(*args, **kwargs)

    monkeypatch.setattr(
        vendored_dynamic.tempfile, "NamedTemporaryFile", ascii_by_default
    )
    reader = make_reader(
        _single_message_mcap("test_msgs/Good", "int32 gr\u00fc\u00dfe=7\nint32 value"),
        decoder_factories=[DecoderFactory()],
    )
    ((_, _, _, msg),) = reader.iter_decoded_messages()
    assert getattr(msg, "gr\u00fc\u00dfe") == 7


def test_ros_decoder_returns_installed_genpy_messages():
    genpy = pytest.importorskip("genpy")
    for data in (b"int32 value", b"time value"):
        decoder = DecoderFactory().decoder_for(
            "ros1", Schema(id=1, data=data, encoding="ros1msg", name="test_msgs/Good")
        )
        assert decoder is not None
        msg = decoder(bytes(8))
        assert isinstance(msg, genpy.Message)
    assert isinstance(msg.value, genpy.Time)

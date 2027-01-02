from io import BytesIO

import pytest
from google.protobuf.descriptor_pb2 import FieldDescriptorProto, FileDescriptorProto
from google.protobuf.descriptor_pool import DescriptorPool
from google.protobuf.duration_pb2 import Duration
from google.protobuf.message_factory import GetMessageClass
from google.protobuf.timestamp_pb2 import Timestamp
from mcap_protobuf.decoder import DecoderFactory
from mcap_protobuf.writer import Writer

from mcap.reader import make_reader


def read_protobuf_messages(stream: BytesIO):
    return make_reader(
        stream, decoder_factories=[DecoderFactory()]
    ).iter_decoded_messages()


def _make_message_class(file_name: str, field_name: str, field_type: int):
    pool = DescriptorPool()
    fdp = FileDescriptorProto(name=file_name, package="example", syntax="proto3")
    fdp.message_type.add(name="Reading").field.add(
        name=field_name,
        number=1,
        label=FieldDescriptorProto.LABEL_OPTIONAL,
        type=field_type,
    )
    pool.Add(fdp)
    return GetMessageClass(pool.FindMessageTypeByName("example.Reading"))


def _make_wrapper_classes(dep_field_type: int):
    pool = DescriptorPool()
    dep = FileDescriptorProto(name="inner.proto", package="example", syntax="proto3")
    dep.message_type.add(name="Inner").field.add(
        name="value",
        number=1,
        label=FieldDescriptorProto.LABEL_OPTIONAL,
        type=dep_field_type,
    )
    pool.Add(dep)
    outer = FileDescriptorProto(
        name="outer.proto",
        package="example",
        syntax="proto3",
        dependency=["inner.proto"],
    )
    outer.message_type.add(name="Outer").field.add(
        name="inner",
        number=1,
        label=FieldDescriptorProto.LABEL_OPTIONAL,
        type=FieldDescriptorProto.TYPE_MESSAGE,
        type_name=".example.Inner",
    )
    pool.Add(outer)
    return (
        GetMessageClass(pool.FindMessageTypeByName("example.Outer")),
        GetMessageClass(pool.FindMessageTypeByName("example.Inner")),
    )


def test_write_one():
    io = BytesIO()
    with Writer(io) as writer:
        writer.write_message("timestamps", Timestamp(seconds=5, nanos=10), log_time=15)
    io.seek(0)

    items = list(read_protobuf_messages(io))
    assert len(items) == 1
    _, channel, message, decoded_message = items[0]
    assert decoded_message.seconds == 5
    assert decoded_message.nanos == 10
    assert message.log_time == 15
    assert message.publish_time == 15
    assert channel.topic == "timestamps"


def test_default_and_explicit_publish_times(monkeypatch):
    ticks = iter([100, 101])
    monkeypatch.setattr("mcap_protobuf.writer.time.time_ns", lambda: next(ticks))
    output = BytesIO()
    with Writer(output) as writer:
        writer.write_message("timestamps", Timestamp())
        writer.write_message("timestamps", Timestamp(), log_time=200, publish_time=0)
    output.seek(0)
    messages = [msg for _, _, msg in make_reader(output).iter_messages()]
    assert [(m.log_time, m.publish_time) for m in messages] == [(100, 100), (200, 0)]


def test_write_wrong_schema():
    io = BytesIO()
    with Writer(io) as writer:
        writer.write_message("timestamps", Timestamp(seconds=5, nanos=10))
        with pytest.raises(ValueError):
            writer.write_message("timestamps", Duration(seconds=5, nanos=10))


def test_write_same_name_different_schema():
    msg_v1 = _make_message_class(
        "reading.proto", "count", FieldDescriptorProto.TYPE_INT32
    )
    msg_v2 = _make_message_class(
        "reading.proto", "label", FieldDescriptorProto.TYPE_STRING
    )
    io = BytesIO()
    with Writer(io) as writer:
        writer.write_message("/readings", msg_v1(count=42), log_time=1)
        with pytest.raises(ValueError, match="different schema definition"):
            writer.write_message("/readings", msg_v2(label="sensor-a"), log_time=2)
    io.seek(0)
    assert [m.count for _, _, _, m in read_protobuf_messages(io)] == [42]


def test_write_same_name_different_dependency():
    outer_v1, inner_v1 = _make_wrapper_classes(FieldDescriptorProto.TYPE_INT32)
    outer_v2, inner_v2 = _make_wrapper_classes(FieldDescriptorProto.TYPE_STRING)
    io = BytesIO()
    with Writer(io) as writer:
        writer.write_message("/outer", outer_v1(inner=inner_v1(value=7)), log_time=1)
        with pytest.raises(ValueError, match="different schema definition"):
            writer.write_message(
                "/outer", outer_v2(inner=inner_v2(value="seven")), log_time=2
            )


def test_write_same_definition_different_pools():
    msg_a = _make_message_class(
        "reading.proto", "count", FieldDescriptorProto.TYPE_INT32
    )
    msg_b = _make_message_class(
        "reading.proto", "count", FieldDescriptorProto.TYPE_INT32
    )
    io = BytesIO()
    with Writer(io) as writer:
        writer.write_message("/readings", msg_a(count=1), log_time=1)
        writer.write_message("/readings", msg_b(count=2), log_time=2)
    io.seek(0)
    assert [m.count for _, _, _, m in read_protobuf_messages(io)] == [1, 2]


def test_write_same_name_different_topics():
    msg_v1 = _make_message_class("v1.proto", "count", FieldDescriptorProto.TYPE_INT32)
    msg_v2 = _make_message_class("v2.proto", "label", FieldDescriptorProto.TYPE_STRING)
    io = BytesIO()
    with Writer(io) as writer:
        writer.write_message("/v1", msg_v1(count=42), log_time=1)
        writer.write_message("/v2", msg_v2(label="sensor-a"), log_time=2)
    io.seek(0)
    items = list(read_protobuf_messages(io))
    assert [
        (ch.topic, m.count if ch.topic == "/v1" else m.label) for _, ch, _, m in items
    ] == [
        ("/v1", 42),
        ("/v2", "sensor-a"),
    ]


def test_write_metadata():
    output = BytesIO()
    writer = Writer(output=output)
    writer.add_metadata("test_metadata", {"key": "value"})
    writer.finish()

    output.seek(0)
    reader = make_reader(output, decoder_factories=[DecoderFactory()])
    metadata = list(reader.iter_metadata())
    assert len(metadata) == 1
    assert metadata[0].name == "test_metadata"
    assert metadata[0].metadata == {"key": "value"}


def test_write_attachment():
    output = BytesIO()
    writer = Writer(output=output)
    writer.add_attachment(10, 10, "test_attachment", "text/plain", b"test_data")
    writer.finish()

    output.seek(0)
    reader = make_reader(output, decoder_factories=[DecoderFactory()])
    attachments = list(reader.iter_attachments())
    assert len(attachments) == 1
    assert attachments[0].name == "test_attachment"
    assert attachments[0].media_type == "text/plain"
    assert attachments[0].data == b"test_data"


def test_write_custom_profile():
    output = BytesIO()
    writer = Writer(output=output, profile="custom_profile")
    writer.write_message("timestamps", Timestamp(seconds=5, nanos=10), log_time=15)
    writer.finish()

    output.seek(0)
    reader = make_reader(output, decoder_factories=[DecoderFactory()])
    assert reader.get_header().profile == "custom_profile"

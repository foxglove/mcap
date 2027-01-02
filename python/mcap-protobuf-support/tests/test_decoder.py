import struct
from io import BytesIO

import pytest
from google.protobuf.descriptor_pb2 import FieldDescriptorProto, FileDescriptorSet
from mcap_protobuf.decoder import DecoderFactory

from mcap.reader import make_reader
from mcap.writer import CompressionType, Writer

from .generate import (
    generate_sample_data,
    generate_sample_data_with_disordered_proto_fds,
)


def test_protobuf_decoder():
    output = BytesIO()
    generate_sample_data(output)

    decoder = DecoderFactory()
    reader = make_reader(output)
    count = 0
    for schema, channel, message in reader.iter_messages():
        proto_msg = decoder.decoder_for("protobuf", schema)(message.data)
        count += 1
        if channel.topic == "/complex_message":
            assert proto_msg.intermediate1.simple.data.startswith("Field A")
            assert proto_msg.intermediate2.simple.data.startswith("Field B")
        elif channel.topic == "/nested_type_message":
            assert proto_msg.nested_type_message_1.doubly_nested_type_message.data.startswith(
                "Field C"
            )
            assert proto_msg.nested_type_message_2.data.startswith("Field D")
        elif channel.topic == "/simple_message":
            assert proto_msg.data.startswith("Hello MCAP protobuf world")
        else:
            raise AssertionError(f"unrecognized topic {channel.topic}")

    assert count == 30


def test_with_disordered_file_descriptors():
    output = BytesIO()
    generate_sample_data_with_disordered_proto_fds(output)
    decoder = DecoderFactory()
    reader = make_reader(output, decoder_factories=[decoder])
    for schema, channel, msg, decoded_msg in reader.iter_decoded_messages():
        assert schema is not None and schema.name == "test_proto.ComplexMessage"
        assert channel.topic == "/complex_msgs"
        assert msg.log_time == 0
        assert decoded_msg.intermediate1.simple.data == "a"
        assert decoded_msg.intermediate2.simple.data == "b"


def test_decode_twice():
    output = BytesIO()
    generate_sample_data(output)
    # ensure that two decoders can exist and decode the same set of schemas
    # without failing with "A file with this name is already in the pool.".
    decoder_1 = DecoderFactory()
    decoder_2 = DecoderFactory()
    reader = make_reader(output)
    for schema, _, message in reader.iter_messages():
        decoder_1.decoder_for("protobuf", schema)(message.data)
        decoder_2.decoder_for("protobuf", schema)(message.data)


@pytest.mark.parametrize("second_name", ["test_msgs.Reading", "test_msgs.OtherReading"])
@pytest.mark.parametrize(
    "second_fields", [("measured", "reference"), ("reference", "measured")]
)
def test_shared_decoder_factory_across_files(second_name, second_fields):
    original = ("test_msgs.Reading", ("measured", "reference"))
    values = {"measured": 48.0, "reference": 17.0}
    factory = DecoderFactory()

    for name, fields in (original, (second_name, second_fields), original):
        descriptor_set = FileDescriptorSet()
        file_descriptor = descriptor_set.file.add(
            name="reading.proto", package="test_msgs", syntax="proto3"
        )
        # Keep both types in each schema so changing only the selected name leaves
        # the descriptor bytes unchanged.
        for type_name in ("Reading", "OtherReading"):
            message_descriptor = file_descriptor.message_type.add(name=type_name)
            for number, field in enumerate(fields, 1):
                message_descriptor.field.add(
                    name=field,
                    number=number,
                    type=FieldDescriptorProto.TYPE_DOUBLE,
                    label=FieldDescriptorProto.LABEL_OPTIONAL,
                )

        stream = BytesIO()
        writer = Writer(stream, compression=CompressionType.NONE)
        writer.start()
        schema_id = writer.register_schema(
            name=name,
            encoding="protobuf",
            data=descriptor_set.SerializeToString(),
        )
        channel_id = writer.register_channel("/reading", "protobuf", schema_id)
        # Protobuf fields 1 and 2 use the fixed64 wire type (tags 9 and 17).
        writer.add_message(
            channel_id=channel_id,
            log_time=0,
            publish_time=0,
            data=struct.pack("<BdBd", 9, values[fields[0]], 17, values[fields[1]]),
        )
        writer.finish()

        stream.seek(0)
        reader = make_reader(stream, decoder_factories=[factory])
        (message,) = reader.iter_decoded_messages()
        assert message.schema.id == 1
        assert message.decoded_message.DESCRIPTOR.full_name == name
        assert message.decoded_message.measured == 48.0
        assert message.decoded_message.reference == 17.0

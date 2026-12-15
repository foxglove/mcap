from io import BytesIO

from genpy.dynamic import generate_dynamic  # type: ignore
from mcap_ros1.decoder import DecoderFactory
from mcap_ros1.writer import Writer as Ros1Writer
from std_msgs.msg import Float32, String, UInt32  # type: ignore

from mcap.reader import make_reader


def read_ros1_messages(stream: BytesIO):
    reader = make_reader(stream, decoder_factories=[DecoderFactory()])
    return reader.iter_decoded_messages()


def test_write_messages():
    output = BytesIO()
    ros_writer = Ros1Writer(output=output)
    for i in range(0, 10):
        ros_writer.write_message("/chatter", String(data=f"string message {i}"), i)
    ros_writer.finish()

    output.seek(0)
    for index, msg in enumerate(read_ros1_messages(output)):
        assert msg.channel.topic == "/chatter"
        assert msg.decoded_message.data == f"string message {index}"
        assert msg.message.log_time == index


def test_changed_message_type_on_one_topic():
    output = BytesIO()
    with Ros1Writer(output) as writer:
        writer.write_message("/range", UInt32(data=7), 1)
        writer.write_message("/range", Float32(data=1.5), 2)
        writer.write_message("/range", UInt32(data=9), 3)

    output.seek(0)
    first, second, third = read_ros1_messages(output)
    assert [m.decoded_message.data for m in (first, second, third)] == [7, 1.5, 9]
    assert first.channel.id == third.channel.id != second.channel.id


def test_changed_dependency_with_same_message_name():
    def scan(field_type, value):
        definition = (
            "test_msgs/Range reading\n"
            + "=" * 80
            + f"\nMSG: test_msgs/Range\n{field_type} value"
        )
        msg = generate_dynamic("test_msgs/Scan", definition)["test_msgs/Scan"]()
        msg.reading.value = value
        return msg

    old, new = scan("uint32", 7), scan("float32", 1.5)
    output = BytesIO()
    with Ros1Writer(output) as writer:
        writer.write_message("/scan", old, 1)
        writer.write_message("/scan", new, 2)
        writer.write_message("/backup", new, 3)
        writer.write_message("/scan", old, 4)

    output.seek(0)
    messages = list(read_ros1_messages(output))
    assert [m.decoded_message.reading.value for m in messages] == [7, 1.5, 1.5, 7]
    first, second, backup, last = (m.channel for m in messages)
    assert first.id == last.id
    assert len({first.id, second.id, backup.id}) == 3
    assert first.schema_id != second.schema_id == backup.schema_id


def test_write_metadata():
    output = BytesIO()
    ros_writer = Ros1Writer(output=output)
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
    ros_writer = Ros1Writer(output=output)
    ros_writer.add_attachment(10, 10, "test_attachment", "text/plain", b"test_data")
    ros_writer.finish()

    output.seek(0)
    reader = make_reader(output, decoder_factories=[DecoderFactory()])
    attachments = list(reader.iter_attachments())
    assert len(attachments) == 1
    assert attachments[0].name == "test_attachment"
    assert attachments[0].media_type == "text/plain"
    assert attachments[0].data == b"test_data"

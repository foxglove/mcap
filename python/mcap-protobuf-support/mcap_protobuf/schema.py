from typing import Any, Set, Tuple

from google.protobuf.descriptor import FileDescriptor
from google.protobuf.descriptor_pb2 import FileDescriptorSet

from mcap.well_known import SchemaEncoding
from mcap.writer import Writer as McapWriter


def register_schema(writer: McapWriter, message_class: Any):
    schema_id, _ = _register_schema_with_data(writer, message_class)
    return schema_id


def _register_schema_with_data(
    writer: McapWriter, message_class: Any
) -> Tuple[int, bytes]:
    """Registers the schema for ``message_class`` and returns the schema id together
    with the serialized ``FileDescriptorSet`` that was written as the schema data.
    """
    data = build_file_descriptor_set(message_class=message_class).SerializeToString()
    schema_id = writer.register_schema(
        name=message_class.DESCRIPTOR.full_name,
        encoding=SchemaEncoding.Protobuf,
        data=data,
    )
    return schema_id, data


def build_file_descriptor_set(message_class: Any) -> FileDescriptorSet:
    file_descriptor_set = FileDescriptorSet()
    seen_dependencies: Set[str] = set()

    def append_file_descriptor(file_descriptor: FileDescriptor):
        for dep in file_descriptor.dependencies:
            if dep.name not in seen_dependencies:
                seen_dependencies.add(dep.name)
                append_file_descriptor(dep)
        file_descriptor.CopyToProto(file_descriptor_set.file.add())

    append_file_descriptor(message_class.DESCRIPTOR.file)
    return file_descriptor_set

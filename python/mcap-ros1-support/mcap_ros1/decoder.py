import warnings
from typing import Any, Callable, Dict, Optional, Tuple, Type

try:
    # If the user has genpy on their PATH from an existing ROS1 environment, use that.
    # This ensures that `isinstance(msg, genpy.Message)` succeeds on objects returned
    # by decode().
    from genpy import dynamic  # type: ignore
except ImportError:
    from ._vendor.genpy import dynamic  # type: ignore

from mcap.decoder import DecoderFactory as McapDecoderFactory
from mcap.exceptions import McapError
from mcap.records import Message, Schema
from mcap.well_known import MessageEncoding, SchemaEncoding


class McapROS1DecodeError(McapError):
    """Raised if a MCAP message record cannot be decoded as a ROS1 message."""

    pass


def _check_type_name(type_name: str) -> None:
    """Raise unless genpy can turn type_name into a Python class name.

    genpy formats message type names into the Python source it generates and imports, both as
    the class name ``_pkg__Name`` and inside string literals. A name that makes a valid
    identifier has no quotes, backslashes or newlines, so it cannot inject code in either place.
    """
    parts = type_name.split("/")
    if len(parts) == 1:
        parts.insert(0, "")
    if len(parts) != 2 or not f"_{parts[0]}__{parts[1]}".isidentifier():
        raise McapROS1DecodeError(f"invalid ROS 1 message type name: {type_name!r}")


def _check_constant_names(msg_text: str) -> None:
    """Raise unless every constant in one message definition is named by an identifier.

    genpy writes each constant into the generated class body as ``name = value``, so a name that
    is not an identifier would be run as code. The parsing matches ``genmsg``'s
    ``load_msg_from_string()``.
    """
    for orig_line in msg_text.split("\n"):
        clean_line = orig_line.split("#")[0].strip()
        if "=" not in clean_line:
            continue
        tokens = [token for token in clean_line.split(" ") if token]
        if tokens[0] == "string":
            name = orig_line[orig_line.find(" ") + 1 : orig_line.find("=")]
        else:
            name = " ".join(tokens[1:]).split("=")[0]
        if not name.strip().isidentifier():
            raise McapROS1DecodeError(f"invalid ROS 1 constant name: {name.strip()!r}")


def _check_schema_names(core_type: str, msg_cat: str) -> None:
    """Check the names that genpy will format into the source it generates for a schema.

    These are the schema name, every ``MSG:`` dependency name, and the name of every constant
    in the core and dependency definitions. The parsing matches
    ``genpy.dynamic.generate_dynamic()``.
    """
    _check_type_name(core_type)
    core_msg, *dep_msgs = msg_cat.split("\n" + "=" * 80 + "\n")
    _check_constant_names(core_msg)
    for dep_msg in dep_msgs:
        line_end = dep_msg.find("\n")
        msg_line = dep_msg[:line_end]
        if msg_line.startswith("MSG: "):
            _check_type_name(msg_line[5:].strip())
        _check_constant_names(dep_msg[line_end + 1 :])


class DecoderFactory(McapDecoderFactory):
    """Provides functionality to an :py:class:`~mcap.reader.McapReader` to decode ROS 1 messages.
    Requires a valid `ros1msg` schema to decode messages.
    """

    def __init__(self) -> None:
        self._types: Dict[int, Tuple[str, bytes, Type[Any]]] = {}

    def decoder_for(
        self, message_encoding: str, schema: Optional[Schema]
    ) -> Optional[Callable[[bytes], Any]]:
        if (
            message_encoding != MessageEncoding.ROS1
            or schema is None
            or schema.encoding != SchemaEncoding.ROS1
        ):
            return None
        # Schema IDs are local to a file. A factory can serve multiple readers.
        cached = self._types.get(schema.id)
        if cached is not None and cached[0] == schema.name and cached[1] == schema.data:
            generated_type = cached[2]
        else:
            msg_cat = schema.data.decode()
            _check_schema_names(schema.name, msg_cat)
            type_dict: Dict[str, Type[Any]] = dynamic.generate_dynamic(  # type: ignore
                schema.name, msg_cat
            )
            generated_type = type_dict[schema.name]
            self._types[schema.id] = (schema.name, schema.data, generated_type)

        def decoder(data: bytes):
            ros_msg = generated_type()
            ros_msg.deserialize(data)
            return ros_msg

        return decoder


class Decoder:
    """Decodes ROS 1 messages.

    .. deprecated:: 0.7.0
      Use :py:class:`~mcap_ros1.decoder.DecoderFactory` with :py:class:`~mcap.reader.McapReader`
      instead.
    """

    def __init__(self):
        warnings.warn(
            """The :py:class:`mcap_ros1.decoder.Decoder` class is deprecated.
For similar functionality, instantiate the :py:class:`mcap.reader.McapReader` with a
:py:class:`mcap_ros1.decoder.DecoderFactory` instance.""",
            DeprecationWarning,
        )
        self._decoder_factory = DecoderFactory()

    def decode(self, schema: Schema, message: Message) -> Any:
        decoder = self._decoder_factory.decoder_for(MessageEncoding.ROS1, schema)
        assert decoder is not None, "failed to construct a ROS1 decoder"
        return decoder(message.data)

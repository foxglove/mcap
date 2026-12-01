import warnings
from typing import Any, Callable, Dict, Optional, Type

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


def _check_type_names(core_type: str, msg_cat: str) -> None:
    """Check the schema name and every ``MSG:`` dependency name that genpy will generate code for.

    The parsing matches ``genpy.dynamic.generate_dynamic()``.
    """
    _check_type_name(core_type)
    msg_cat = msg_cat.replace("roslib/Header", "std_msgs/Header")
    for dep_msg in msg_cat.split("\n" + "=" * 80 + "\n")[1:]:
        msg_line = dep_msg[: dep_msg.find("\n")]
        if msg_line.startswith("MSG: "):
            _check_type_name(msg_line[5:].strip())


class DecoderFactory(McapDecoderFactory):
    """Provides functionality to an :py:class:`~mcap.reader.McapReader` to decode ROS 1 messages.
    Requires a valid `ros1msg` schema to decode messages.
    """

    def __init__(self) -> None:
        self._types: Dict[int, Type[Any]] = {}

    def decoder_for(
        self, message_encoding: str, schema: Optional[Schema]
    ) -> Optional[Callable[[bytes], Any]]:
        if (
            message_encoding != MessageEncoding.ROS1
            or schema is None
            or schema.encoding != SchemaEncoding.ROS1
        ):
            return None
        generated_type = self._types.get(schema.id)
        if generated_type is None:
            msg_cat = schema.data.decode()
            _check_type_names(schema.name, msg_cat)
            type_dict: Dict[str, Type[Any]] = dynamic.generate_dynamic(  # type: ignore
                schema.name, msg_cat
            )
            generated_type = type_dict[schema.name]
            self._types[schema.id] = generated_type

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

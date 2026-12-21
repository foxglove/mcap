"""ROS2 message definition parsing and message deserialization."""

import array as py_array
import re
import sys
from collections.abc import Mapping
from io import BytesIO
from numbers import Number
from types import SimpleNamespace
from typing import Any, Callable, Dict, FrozenSet, List, Optional, Set, Tuple, Union

from ._cdr import CdrReader, CdrWriter
from ._vendor.rosidl_adapter.parser import (
    Field,
    MessageSpecification,
    Type,
    parse_message_string,
)

# cSpell:words ftype wstring msgdefs typecode tobytes tolist itemsize dtype

DecodedMessage = SimpleNamespace
DecoderFunction = Callable[[bytes], DecodedMessage]
MessageReader = Callable[[CdrReader], DecodedMessage]
FieldReader = Callable[[CdrReader], Any]
EncoderFunction = Callable[[Any], bytes]
PrimitiveValue = Union[bool, int, float, str]
DefaultValue = Union[PrimitiveValue, List[PrimitiveValue]]


def _is_array_like(obj: Any) -> bool:
    """Check whether an object can be serialized as an array field.

    Accepts sequences and array-like objects (e.g. numpy arrays) by
    duck-typing on ``__len__`` and ``__getitem__``, without taking a
    runtime dependency on any array library. Strings, bytes, bytearray,
    memoryview, and mappings are not array fields (byte-like values are
    handled separately for primitive fields), and only one-dimensional
    arrays are accepted, as ROS 2 arrays have a single dimension.
    """
    return (
        hasattr(obj, "__len__")
        and hasattr(obj, "__getitem__")
        and not isinstance(obj, (str, bytes, bytearray, memoryview, Mapping))
        and getattr(obj, "ndim", 1) == 1
    )


# numpy dtype kinds (bool, signed, unsigned, float) whose scalars coerce to int,
# float and bool exactly like the Python scalars that tolist() yields
_PLAIN_DTYPE_KINDS = frozenset(("b", "i", "u", "f"))


def _is_masked(array: Any) -> bool:
    """Whether an array hides some of its elements behind a mask (e.g. a numpy
    masked array). Its buffer and tolist() expose the hidden values or None, so
    it is converted element by element instead."""
    return getattr(array, "mask", None) is not None


def _to_list(array: Any, type_name: str) -> List[Any]:
    """Copy a one-dimensional array-like into a new list of values to coerce to
    type_name."""
    # tolist() is much faster than list() for numpy arrays and array.array, but
    # yields Python scalars. Use it only where those coerce the same way as the
    # array's own scalars: never for string fields (str() of a numpy float32
    # differs from str() of a float), and only for plain numeric data.
    if type_name not in STRING_TYPES and not _is_masked(array):
        dtype = getattr(array, "dtype", None)
        if isinstance(array, py_array.array) or (
            getattr(dtype, "kind", None) in _PLAIN_DTYPE_KINDS
            and getattr(dtype, "itemsize", 0) <= 8
        ):
            result = array.tolist()
            if isinstance(result, list):
                return result
    return list(array)


def _as_uint8_bytes(array: Any) -> Optional[bytes]:
    """Return the bytes of a one-dimensional uint8 array, if it is one."""
    if isinstance(array, bytes):
        return array
    if _is_masked(array):
        return None
    try:
        view = memoryview(array)
    except (TypeError, ValueError):
        # numpy raises ValueError for dtypes with no buffer format (e.g. datetime64)
        return None
    if view.ndim != 1 or view.format != "B":
        return None
    return view.tobytes()


# Buffer format characters and item size that can be copied directly into each
# primitive array type. bool is deliberately absent: a raw buffer may hold bytes
# other than 0 and 1, so bool arrays always go through value coercion. uint8, byte
# and char arrays are written by the uint8 path instead.
_SIGNED_FORMATS = frozenset(("b", "h", "i", "l", "q"))
_UNSIGNED_FORMATS = frozenset(("B", "H", "I", "L", "Q"))
_FLOAT_FORMATS = frozenset(("f", "d"))

_RAW_ARRAY_FORMATS: Dict[str, Tuple[FrozenSet[str], int]] = {
    "int8": (_SIGNED_FORMATS, 1),
    "int16": (_SIGNED_FORMATS, 2),
    "int32": (_SIGNED_FORMATS, 4),
    "int64": (_SIGNED_FORMATS, 8),
    "uint16": (_UNSIGNED_FORMATS, 2),
    "uint32": (_UNSIGNED_FORMATS, 4),
    "uint64": (_UNSIGNED_FORMATS, 8),
    "float32": (_FLOAT_FORMATS, 4),
    "float64": (_FLOAT_FORMATS, 8),
}

_NATIVE_LITTLE_ENDIAN = sys.byteorder == "little"


def _as_raw_array(
    array: Any, ftype_type: str, little_endian: bool
) -> Optional[memoryview]:
    """Return a one-dimensional buffer whose memory is already the CDR encoding of
    a ftype_type[] array (e.g. a native-endian numpy float64 array for float64[]),
    or None if the value must go through element-by-element coercion instead."""
    expected = _RAW_ARRAY_FORMATS.get(ftype_type)
    if expected is None or _is_masked(array):
        return None
    try:
        view = memoryview(array)
    except (TypeError, ValueError):
        # numpy raises ValueError for dtypes with no buffer format (e.g. datetime64)
        return None
    if view.ndim != 1:
        return None

    fmt = view.format
    if len(fmt) == 2 and fmt[0] in "@=<>!":
        byte_order, fmt = fmt[0], fmt[1]
    else:
        byte_order = "@"
    if len(fmt) != 1 or fmt not in expected[0] or view.itemsize != expected[1]:
        return None

    view_little_endian = (
        _NATIVE_LITTLE_ENDIAN if byte_order in "@=" else byte_order == "<"
    )
    if expected[1] > 1 and view_little_endian != little_endian:
        return None
    return view


def _use_raw_array(raw_array: memoryview, ftype: Type) -> bool:
    """Whether a raw buffer can be written as-is for this field. Fixed-size arrays
    shorter than the field size need padding, which the coercion path handles."""
    return (
        not ftype.is_fixed_size_array()
        or ftype.array_size is None
        or len(raw_array) >= ftype.array_size
    )


def _parseWstring(reader: CdrReader) -> str:
    raise NotImplementedError("wstring parsing is not implemented")


def _parseWstringArray(reader: CdrReader, array_length: int) -> List[str]:
    raise NotImplementedError("wstring[] parsing is not implemented")


def _writeWstring(writer: CdrWriter, value: str):
    raise NotImplementedError("wstring writing is not implemented")


def _writeWstringArray(writer: CdrWriter, value: List[str]):
    raise NotImplementedError("wstring[] writing is not implemented")


FIELD_PARSERS = {
    "bool": CdrReader.boolean,
    "byte": CdrReader.uint8,
    "char": CdrReader.uint8,
    "float32": CdrReader.float32,
    "float64": CdrReader.float64,
    "int8": CdrReader.int8,
    "uint8": CdrReader.uint8,
    "int16": CdrReader.int16,
    "uint16": CdrReader.uint16,
    "int32": CdrReader.int32,
    "uint32": CdrReader.uint32,
    "int64": CdrReader.int64,
    "uint64": CdrReader.uint64,
    "string": CdrReader.string,
    "wstring": _parseWstring,
}

ARRAY_PARSERS = {
    "bool": CdrReader.boolean_array,
    "byte": CdrReader.uint8_array,
    "char": CdrReader.uint8_array,
    "float32": CdrReader.float32_array,
    "float64": CdrReader.float64_array,
    "int8": CdrReader.int8_array,
    "uint8": CdrReader.uint8_array,
    "int16": CdrReader.int16_array,
    "uint16": CdrReader.uint16_array,
    "int32": CdrReader.int32_array,
    "uint32": CdrReader.uint32_array,
    "int64": CdrReader.int64_array,
    "uint64": CdrReader.uint64_array,
    "string": CdrReader.string_array,
    "wstring": _parseWstringArray,
}

FIELD_WRITERS = {
    "bool": CdrWriter.write_boolean,
    "byte": CdrWriter.write_uint8,
    "char": CdrWriter.write_uint8,
    "float32": CdrWriter.write_float32,
    "float64": CdrWriter.write_float64,
    "int8": CdrWriter.write_int8,
    "uint8": CdrWriter.write_uint8,
    "int16": CdrWriter.write_int16,
    "uint16": CdrWriter.write_uint16,
    "int32": CdrWriter.write_int32,
    "uint32": CdrWriter.write_uint32,
    "int64": CdrWriter.write_int64,
    "uint64": CdrWriter.write_uint64,
    "string": CdrWriter.write_string,
    "wstring": _writeWstring,
}

ARRAY_WRITERS = {
    "bool": CdrWriter.write_boolean_array,
    "byte": CdrWriter.write_uint8_array,
    "char": CdrWriter.write_uint8_array,
    "float32": CdrWriter.write_float32_array,
    "float64": CdrWriter.write_float64_array,
    "int8": CdrWriter.write_int8_array,
    "uint8": CdrWriter.write_uint8_array,
    "int16": CdrWriter.write_int16_array,
    "uint16": CdrWriter.write_uint16_array,
    "int32": CdrWriter.write_int32_array,
    "uint32": CdrWriter.write_uint32_array,
    "int64": CdrWriter.write_int64_array,
    "uint64": CdrWriter.write_uint64_array,
    "string": CdrWriter.write_string_array,
    "wstring": _writeWstringArray,
}

STRING_TYPES = ("string", "wstring")
FLOAT_TYPES = ("float32", "float64")
INT_TYPES = (
    "byte",
    "char",
    "int8",
    "uint8",
    "int16",
    "uint16",
    "int32",
    "uint32",
    "int64",
    "uint64",
)

TimeDefinition = MessageSpecification(
    "builtin_interfaces",
    "Time",
    [Field(Type("int32"), "sec"), Field(Type("uint32"), "nanosec")],
    [],
)


def generate_dynamic(schema_name: str, schema_text: str) -> Dict[str, DecoderFunction]:
    """Convert a ROS2 concatenated message definition into a dictionary of message parsers.

    Modeled after the `generate_dynamic` function in ROS1 `genpy.dynamic`.

    :param schema_name: The name of the schema defined in `schema_text`.
    :param schema_text: The schema text to use for deserializing the message payload.
    :return: A dictionary mapping schema names to message parser.
    """
    msgdefs: Dict[str, MessageSpecification] = {
        "builtin_interfaces/Time": TimeDefinition,
        "builtin_interfaces/Duration": TimeDefinition,
    }
    decoders: Dict[str, DecoderFunction] = {}

    def handle_msgdef(
        cur_schema_name: str, short_name: str, msgdef: MessageSpecification
    ):
        # Add the message definition to the dictionary
        msgdefs[cur_schema_name] = msgdef
        msgdefs[short_name] = msgdef

        # Add the message decoder to the dictionary
        decoder: DecoderFunction = _make_read_message(cur_schema_name, msgdefs)
        decoders[cur_schema_name] = decoder
        decoders[short_name] = decoder

    _for_each_msgdef(schema_name, schema_text, handle_msgdef)
    return decoders


def serialize_dynamic(schema_name: str, schema_text: str) -> Dict[str, EncoderFunction]:
    """Convert a ROS2 concatenated message definition into a dictionary of message encoders.

    :param schema_name: The name of the schema defined in `schema_text`.
    :param schema_text: The schema text to use for serializing message payloads.
    :return: A dictionary mapping schema names to message encoders.
    """
    msgdefs: Dict[str, MessageSpecification] = {
        "builtin_interfaces/Time": TimeDefinition,
        "builtin_interfaces/Duration": TimeDefinition,
    }
    encoders: Dict[str, EncoderFunction] = {}

    def handle_msgdef(
        cur_schema_name: str, short_name: str, msgdef: MessageSpecification
    ):
        # Add the message definition to the dictionary
        msgdefs[cur_schema_name] = msgdef
        msgdefs[short_name] = msgdef

        # Add the message encoder to the dictionary
        encoder: EncoderFunction = _make_encode_message(cur_schema_name, msgdefs)
        encoders[cur_schema_name] = encoder
        encoders[short_name] = encoder

    _for_each_msgdef(schema_name, schema_text, handle_msgdef)
    return encoders


def read_message(
    schema_name: str,
    msgdefs: Dict[str, MessageSpecification],
    data: bytes,
) -> DecodedMessage:
    """Deserialize a ROS2 message from bytes.

    :param schema_name: The name of the schema to use for deserializing the message payload. This
        key must exist in the `msgdefs` dictionary
    :param msgdefs: A dictionary containing the message definitions for the top-level message and
        any nested messages.
    :param data: The message payload to deserialize.
    :return: The deserialized message.
    """
    return _schema_reader(schema_name, msgdefs, {}, {})(CdrReader(data))


def _schema_reader(
    schema_name: str,
    msgdefs: Dict[str, MessageSpecification],
    class_cache: Dict[str, type],
    reader_cache: Dict[str, MessageReader],
) -> MessageReader:
    msgdef = msgdefs.get(schema_name)
    if msgdef is None:
        raise ValueError(f'Message definition not found for "{schema_name}"')
    return _message_reader(msgdef, msgdefs, class_cache, reader_cache, set())


def encode_message(
    schema_name: str, msgdefs: Dict[str, MessageSpecification], ros2_msg: Any
) -> bytes:
    """Serialize a ROS2 message to bytes.

    :param schema_name: The name of the schema to use for deserializing the message payload. This
        key must exist in the `msgdefs` dictionary
    :param msgdefs: A dictionary containing the message definitions for the top-level message and
        any nested messages.
    :param ros2_msg: The message to serialize.
    :return: The serialized message.
    """
    msgdef = msgdefs.get(schema_name)
    if msgdef is None:
        raise ValueError(f'Message definition not found for "{schema_name}"')
    output = BytesIO()
    writer = CdrWriter(output)
    _write_complex_type(msgdef.msg_name, msgdef.fields, msgdefs, ros2_msg, writer)
    return output.getvalue()


def _make_read_message(
    schema_name: str, msgdefs: Dict[str, MessageSpecification]
) -> DecoderFunction:
    # Reuse generated classes and readers for this decoder's lifetime.
    class_cache: Dict[str, type] = {}
    reader_cache: Dict[str, MessageReader] = {}
    read: Optional[MessageReader] = None

    def decode(data: bytes) -> DecodedMessage:
        nonlocal read
        if read is None:
            # Compiled on first use: nested msgdefs are registered after this decoder
            read = _schema_reader(schema_name, msgdefs, class_cache, reader_cache)
        return read(CdrReader(data))

    return decode


def _make_encode_message(
    schema_name: str, msgdefs: Dict[str, MessageSpecification]
) -> EncoderFunction:
    return lambda msg: encode_message(schema_name, msgdefs, msg)


def _message_class(msgdef: MessageSpecification, class_cache: Dict[str, type]) -> type:
    """Return the cached class for a message definition, creating it if needed."""
    key = str(msgdef.base_type)
    cls = class_cache.get(key)
    if cls is None:
        cls = type(
            msgdef.msg_name,
            (SimpleNamespace,),
            {
                "__name__": msgdef.msg_name,
                "__slots__": [field.name for field in msgdef.fields],
                "__repr__": __repr__,
                "__str__": __repr__,
                "__eq__": __eq__,
                "__ne__": __ne__,
                "_type": str(msgdef.base_type),
                "_full_text": str(msgdef),
            },
        )
        # On CPython, atomic setdefault preserves class identity if callers race.
        cls = class_cache.setdefault(key, cls)
    return cls


def _message_reader(
    msgdef: MessageSpecification,
    msgdefs: Dict[str, MessageSpecification],
    class_cache: Dict[str, type],
    reader_cache: Dict[str, MessageReader],
    compiling: Set[str],
) -> MessageReader:
    """Return the cached reader for a message definition, compiling it if needed.

    The schema is walked once here instead of on every message. Errors for unknown
    types are deferred to the reader so they still surface while decoding the field.
    """
    key = str(msgdef.base_type)
    cached = reader_cache.get(key)
    if cached is not None:
        return cached
    if key in compiling:
        # Self-referencing type: resolve at call time, once compilation has finished
        return lambda reader: reader_cache[key](reader)

    Msg = _message_class(msgdef, class_cache)
    if len(msgdef.fields) == 0:
        # In case a message definition definition is empty, ROS 2 adds a
        # `uint8 structure_needs_at_least_one_member` field when converting to IDL,
        # to satisfy the requirement from IDL of not being empty.
        # See also https://design.ros2.org/articles/legacy_interface_definition.html
        def read(reader: CdrReader) -> DecodedMessage:
            reader.uint8()
            return Msg()

    else:
        compiling.add(key)
        fields = [
            (
                field.name,
                _field_reader(field, msgdefs, class_cache, reader_cache, compiling),
            )
            for field in msgdef.fields
        ]
        compiling.discard(key)

        def read(reader: CdrReader) -> DecodedMessage:
            msg = Msg()
            for name, read_field in fields:
                setattr(msg, name, read_field(reader))
            return msg

    return reader_cache.setdefault(key, read)


def _field_reader(
    field: Field,
    msgdefs: Dict[str, MessageSpecification],
    class_cache: Dict[str, type],
    reader_cache: Dict[str, MessageReader],
    compiling: Set[str],
) -> FieldReader:
    ftype = field.type
    array_size = (
        ftype.array_size
        if ftype.is_fixed_size_array() and ftype.array_size is not None
        else None
    )
    if ftype.is_primitive_type():
        if not ftype.is_array:
            parser_fn = FIELD_PARSERS.get(ftype.type)
            if parser_fn is None:
                return _failing_reader(
                    NotImplementedError,
                    f"Parsing for type {ftype.type} is not implemented",
                )
            return parser_fn

        array_parser_fn = ARRAY_PARSERS.get(ftype.type)
        if array_parser_fn is None:
            return _failing_reader(
                NotImplementedError,
                f"Parsing for type {ftype.type}[] is not implemented",
            )
        if array_size is not None:
            return lambda reader: array_parser_fn(reader, array_size)
        # For dynamic length arrays we need to read a uint32 prefix
        return lambda reader: array_parser_fn(reader, reader.sequence_length())

    nested_definition = msgdefs.get(f"{ftype.pkg_name}/{ftype.type}")
    if nested_definition is None:
        return _failing_reader(
            ValueError,
            f'Message definition not found for field "{field.name}" with '
            f'type "{ftype.type}"',
        )
    read_nested = _message_reader(
        nested_definition, msgdefs, class_cache, reader_cache, compiling
    )
    if not ftype.is_array:
        return read_nested
    if array_size is not None:
        return lambda reader: [read_nested(reader) for _ in range(array_size)]
    # For dynamic length arrays we need to read a uint32 prefix
    return lambda reader: [read_nested(reader) for _ in range(reader.uint32())]


def _failing_reader(error: type, message: str) -> FieldReader:
    def read(reader: CdrReader) -> Any:
        raise error(message)

    return read


def _write_complex_type(
    msg_name: str,
    fields: List[Field],
    msgdefs: Dict[str, MessageSpecification],
    ros2_msg: Any,
    writer: CdrWriter,
) -> None:
    if len(fields) == 0:
        # In case a message definition definition is empty, ROS 2 adds a
        # `uint8 structure_needs_at_least_one_member` field when converting to IDL,
        # to satisfy the requirement from IDL of not being empty.
        # See also https://design.ros2.org/articles/legacy_interface_definition.html
        writer.write_uint8(0x00)

    for field in fields:
        ftype = field.type
        if not ftype.is_primitive_type():
            # Complex type
            nested_definition = msgdefs.get(f"{ftype.pkg_name}/{ftype.type}")
            if nested_definition is None:
                raise ValueError(
                    f'Message definition not found for field "{field.name}" with '
                    f'type "{ftype.type}"'
                )

            if ftype.is_array:
                array: Union[List[Any], Tuple[Any], Any] = _get_property(
                    ros2_msg, field.name
                )
                if array is None:
                    array = []
                if not isinstance(array, list):
                    if not _is_array_like(array):
                        raise ValueError(
                            f'Field "{field.name}" is not an array but has array type '
                            f'"{ftype.type}[]"'
                        )
                    array = list(array)
                # Only validate the first item: checking every element is
                # too expensive for large arrays of message types. This
                # won't catch everything, but catches the common failure
                # of passing scalars instead of messages.
                if len(array) > 0:
                    item = array[0]
                    if (
                        isinstance(item, (Number, str, bytes, bytearray, memoryview))
                        or getattr(item, "ndim", None) == 0
                    ):
                        raise ValueError(
                            f'Field "{field.name}" is not an array of '
                            f'"{ftype.type}" but has array type "{ftype.type}[]"'
                        )

                if ftype.is_fixed_size_array() and ftype.array_size is not None:
                    # Fixed length array, pad or truncate to the correct length
                    # without mutating the caller's array
                    if len(array) < ftype.array_size:
                        array = array + [{}] * (ftype.array_size - len(array))
                    elif len(array) > ftype.array_size:
                        array = array[: ftype.array_size]

                    for item in array:
                        _write_complex_type(
                            nested_definition.msg_name,
                            nested_definition.fields,
                            msgdefs,
                            item,
                            writer,
                        )
                else:
                    # Limit the array to the upper bound length, if present
                    if (
                        ftype.is_upper_bound
                        and ftype.array_size is not None
                        and len(array) > ftype.array_size
                    ):
                        array = array[: ftype.array_size]

                    # Dynamic length array, write a uint32 prefix
                    writer.write_uint32(len(array))
                    # Write the array values
                    for item in array:
                        _write_complex_type(
                            nested_definition.msg_name,
                            nested_definition.fields,
                            msgdefs,
                            item,
                            writer,
                        )
            else:
                _write_complex_type(
                    nested_definition.msg_name,
                    nested_definition.fields,
                    msgdefs,
                    _get_property(ros2_msg, field.name) or {},
                    writer,
                )
        else:
            # Primitive type
            if ftype.is_array:
                array: Union[List[Any], Tuple[Any], Any] = _get_property(
                    ros2_msg, field.name
                )
                if array is None:
                    array = (
                        field.default_value
                        if isinstance(field.default_value, list)
                        else []
                    )
                if (
                    not isinstance(array, list)
                    and not isinstance(array, tuple)
                    and not isinstance(array, (bytes, bytearray))
                    and not (isinstance(array, memoryview) and array.ndim == 1)
                    and not isinstance(array, py_array.array)
                    and not _is_array_like(array)
                ):
                    raise ValueError(
                        f'Field "{field.name}" is not an array ({type(array)}) but has array type '
                        f'"{ftype.type}[]"'
                    )

                # Special handling for bytes and other uint8 arrays. Decide
                # up front whether the byte path applies, so plain lists
                # don't pay for a failed memoryview() call and a numpy
                # uint8 array given for a float64[] field is converted
                # element-wise below instead of rejected. Byte-like inputs
                # on a non-uint8 field keep the existing error.
                is_uint8_field = ftype.type in ("uint8", "byte", "char")
                uint8_bytes = (
                    _as_uint8_bytes(array)
                    if is_uint8_field
                    or isinstance(array, (bytes, bytearray, memoryview, py_array.array))
                    else None
                )
                # Buffers of other element types (e.g. a numpy float64 array for a
                # float64[] field) may already hold the CDR encoding of the array
                raw_array = (
                    None
                    if uint8_bytes is not None or isinstance(array, (list, tuple))
                    else _as_raw_array(array, ftype.type, writer.little_endian)
                )
                if uint8_bytes is not None:
                    byte_array: bytes = uint8_bytes
                    if not is_uint8_field:
                        raise ValueError(
                            f'Field "{field.name}" has type "uint8[]" but has type "{ftype.type}[]"'
                        )

                    if ftype.is_fixed_size_array() and ftype.array_size is not None:
                        # Fixed length byte array, ensure the input array is the correct length
                        while len(byte_array) < ftype.array_size:
                            byte_array += b"\0"
                        if len(byte_array) > ftype.array_size:
                            byte_array = byte_array[: ftype.array_size]

                        writer.write_bytes(byte_array)
                    else:
                        # Limit the byte array to the upper bound length, if present
                        if (
                            ftype.is_upper_bound
                            and ftype.array_size is not None
                            and len(array) > ftype.array_size
                        ):
                            byte_array = byte_array[: ftype.array_size]

                        # Dynamic length byte array, write a uint32 prefix
                        writer.write_uint32(len(byte_array))
                        # Write the byte array values
                        writer.write_bytes(byte_array)
                elif raw_array is not None and _use_raw_array(raw_array, ftype):
                    # Buffers already in the CDR encoding (e.g. native-endian numpy
                    # arrays of the field's type) are copied without per-element
                    # coercion. Short fixed-size arrays fall through to the padding
                    # logic below.
                    item_size = raw_array.itemsize
                    if ftype.is_fixed_size_array() and ftype.array_size is not None:
                        raw_array = raw_array[: ftype.array_size]
                    else:
                        # Limit the array to the upper bound length, if present
                        if ftype.is_upper_bound and ftype.array_size is not None:
                            raw_array = raw_array[: ftype.array_size]

                        # Dynamic length array, write a uint32 prefix
                        writer.write_uint32(len(raw_array))
                    writer.write_aligned_bytes(raw_array.tobytes(), item_size)
                else:
                    array_writer_fn = ARRAY_WRITERS.get(ftype.type)
                    if array_writer_fn is None:
                        raise NotImplementedError(
                            f"Writing for type {ftype.type}[] is not implemented"
                        )

                    if ftype.is_fixed_size_array() and ftype.array_size is not None:
                        # Fixed length array, pad or truncate a copy to the correct
                        # length without mutating the caller's array
                        list_array = _to_list(array, ftype.type)
                        if len(list_array) < ftype.array_size:
                            list_array += [None] * (ftype.array_size - len(list_array))
                        elif len(list_array) > ftype.array_size:
                            list_array = list_array[: ftype.array_size]

                        list_array: List[Any] = _coerce_values(list_array, ftype.type)
                        array_writer_fn(writer, list_array)
                    else:
                        # Limit the array to the upper bound length, if present
                        if (
                            ftype.is_upper_bound
                            and ftype.array_size is not None
                            and len(array) > ftype.array_size
                        ):
                            array = array[: ftype.array_size]

                        if not isinstance(array, (list, tuple)):
                            array = _to_list(array, ftype.type)
                        array = _coerce_values(array, ftype.type)

                        # Dynamic length array, write a uint32 prefix
                        writer.write_uint32(len(array))
                        # Write the array values
                        array_writer_fn(writer, array)
            else:
                writer_fn = FIELD_WRITERS.get(ftype.type)
                if writer_fn is None:
                    raise NotImplementedError(
                        f"Writing for type {ftype.type} is not implemented"
                    )

                value = _get_property(ros2_msg, field.name)
                value: Any = _coerce_value(value, ftype.type, field.default_value)
                writer_fn(writer, value)


def _for_each_msgdef(
    schema_name: str,
    schema_text: str,
    fn: Callable[[str, str, MessageSpecification], None],
) -> None:
    cur_schema_name = schema_name

    # Remove empty lines
    schema_text = "\n".join([s for s in schema_text.splitlines() if s.strip()])

    # Split schema_text by separator lines containing at least 3 = characters
    # (e.g. "===") using a regular expression
    for cur_schema_text in re.split(r"^={3,}$", schema_text, flags=re.MULTILINE):
        cur_schema_text = cur_schema_text.strip()

        # Check for a "MSG: pkg_name/msg_name" line
        match = re.match(r"^MSG:\s+(\S+)$", cur_schema_text, flags=re.MULTILINE)
        if match:
            cur_schema_name = match.group(1)
            # Remove this line from the message definition
            cur_schema_text = re.sub(
                r"^MSG:\s+(\S+)$", "", cur_schema_text, flags=re.MULTILINE
            )

        # Parse the package and message names from the schema name
        # (e.g. "std_msgs/msg/String" -> "std_msgs")
        pkg_name = cur_schema_name.split("/")[0]
        msg_name = cur_schema_name.split("/")[-1]
        short_name = pkg_name + "/" + msg_name
        msgdef = parse_message_string(pkg_name, msg_name, cur_schema_text)

        fn(cur_schema_name, short_name, msgdef)


def _get_property(obj: Any, name: str) -> Any:
    try:
        return obj[name]
    except (KeyError, TypeError):
        pass
    value = getattr(obj, name, None)
    # Skip methods, such as dict.items when a dict message has no "items" key
    return None if callable(value) else value


def _coerce_value(
    value: Any, type_name: str, default_value: Optional[DefaultValue]
) -> PrimitiveValue:
    if isinstance(default_value, list):
        raise ValueError("Default value for primitive types cannot be an array")

    if type_name in STRING_TYPES:
        return (
            str(value)
            if value is not None
            else default_value if default_value is not None else ""
        )
    elif type_name in FLOAT_TYPES:
        return (
            float(value)
            if value is not None
            else default_value if default_value is not None else 0.0
        )
    elif type_name in INT_TYPES:
        return (
            int(value)
            if value is not None
            else default_value if default_value is not None else 0
        )
    elif type_name == "bool":
        return (
            bool(value)
            if value is not None
            else default_value if default_value is not None else False
        )
    else:
        raise NotImplementedError(f'coercion for type "{type_name}" is not implemented')


def _coerce_values(
    values: Union[List[Any], Tuple[Any]], type_name: str
) -> List[PrimitiveValue]:
    # An array field's default is the whole array, not a value for each element, so
    # a missing element gets the zero value of its type. The type is resolved once
    # for the whole array.
    convert: Callable[[Any], PrimitiveValue]
    fallback: PrimitiveValue
    if type_name in STRING_TYPES:
        convert, fallback = str, ""
    elif type_name in FLOAT_TYPES:
        convert, fallback = float, 0.0
    elif type_name in INT_TYPES:
        convert, fallback = int, 0
    elif type_name == "bool":
        convert, fallback = bool, False
    else:
        raise NotImplementedError(f'coercion for type "{type_name}" is not implemented')

    return [convert(value) if value is not None else fallback for value in values]


def __repr__(self: Any) -> str:
    fields = ", ".join(f"{field}={getattr(self, field)}" for field in self.__slots__)
    return f"{self.__name__}({fields})"


def __eq__(self: Any, other: Any) -> bool:
    if not isinstance(other, type(self)):
        return False

    if (
        not hasattr(self, "__slots__")
        or not hasattr(other, "__slots__")
        or len(self.__slots__) != len(other.__slots__)
    ):
        return False

    for attr in self.__slots__:
        if getattr(self, attr) != getattr(other, attr):
            return False

    return True


def __ne__(self: Any, other: Any) -> bool:
    return not __eq__(self, other)

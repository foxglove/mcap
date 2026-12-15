"""Decoder registries accept every documented finite iterable form."""

import json
from io import BytesIO
from typing import Any, Callable, Optional

import pytest

from mcap.decoder import DecoderFactory
from mcap.reader import NonSeekingReader, SeekingReader
from mcap.records import Schema
from mcap.writer import CompressionType, Writer


class JsonFactory(DecoderFactory):
    def decoder_for(
        self, message_encoding: str, schema: Optional[Schema]
    ) -> Optional[Callable[[bytes], Any]]:
        if message_encoding != "json":
            return None
        schema_name = None if schema is None else schema.name
        return lambda data: (schema_name, json.loads(data))


class RawFactory(DecoderFactory):
    def decoder_for(
        self, message_encoding: str, schema: Optional[Schema]
    ) -> Optional[Callable[[bytes], Any]]:
        if message_encoding == "raw":
            return lambda data: data
        return None


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
@pytest.mark.parametrize("registry_kind", ["list", "tuple", "iterator", "generator"])
def test_decoder_factories_across_channels(reader_cls: Any, registry_kind: str):
    output = BytesIO()
    writer = Writer(output, compression=CompressionType.NONE)
    writer.start()
    plain = writer.register_channel("/plain", "json", 0)
    raw = writer.register_channel("/raw", "raw", 0)
    schema = writer.register_schema("typed", "jsonschema", b"{}")
    typed = writer.register_channel("/typed", "json", schema)
    writer.add_message(plain, 1, b'{"value": 1}', 1)
    writer.add_message(raw, 2, b"raw value", 2)
    writer.add_message(typed, 3, b'{"value": 2}', 3)
    writer.finish()

    factories = [JsonFactory(), RawFactory()]
    registry: Any
    if registry_kind == "list":
        registry = factories
    elif registry_kind == "tuple":
        registry = tuple(factories)
    elif registry_kind == "iterator":
        registry = iter(factories)
    else:
        registry = (factory for factory in factories)
    reader = reader_cls(BytesIO(output.getvalue()), decoder_factories=registry)
    messages = list(reader.iter_decoded_messages())

    assert [item.channel.topic for item in messages] == ["/plain", "/raw", "/typed"]
    assert [item.decoded_message for item in messages] == [
        (None, {"value": 1}),
        b"raw value",
        ("typed", {"value": 2}),
    ]

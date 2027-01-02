from io import BytesIO
from pathlib import Path
from typing import Type, Union

import pytest

from mcap.data_stream import RecordBuilder
from mcap.reader import NonSeekingReader, SeekingReader
from mcap.records import Attachment, Chunk, DataEnd, Footer
from mcap.stream_reader import CRCValidationError, StreamReader
from mcap.writer import MCAP0_MAGIC, IndexType, Writer

DEMO_MCAP = (
    Path(__file__).parent.parent.parent.parent / "testdata" / "mcap" / "demo.mcap"
)
ONE_MESSAGE_MCAP = (
    Path(__file__).parent.parent.parent.parent
    / "tests"
    / "conformance"
    / "data"
    / "OneMessage"
    / "OneMessage.mcap"
)

ReaderClass = Union[Type[SeekingReader], Type[NonSeekingReader]]


def produce_corrupted_mcap(filename: Path, to_corrupt: str) -> bytearray:
    builder = RecordBuilder()
    corrupted = False
    with open(filename, "rb") as f:
        sr = StreamReader(f, emit_chunks=True)
        builder.write(MCAP0_MAGIC)
        for record in sr.records:
            if (
                not corrupted
                and to_corrupt == "chunk"
                and isinstance(record, Chunk)
                and record.uncompressed_crc != 0
            ):
                record.uncompressed_crc += 1
                corrupted = True
            if (
                not corrupted
                and to_corrupt == "data_end"
                and isinstance(record, DataEnd)
                and record.data_section_crc != 0
            ):
                record.data_section_crc += 1
                corrupted = True
            record.write(builder)
        if not corrupted:
            raise AssertionError(
                f"Could not find a {to_corrupt} to corrupt in {filename}"
            )
        builder.write(MCAP0_MAGIC)
    return builder.end()


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_validation_passes(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    with open(DEMO_MCAP, "rb") as f:
        reader = reader_cls(f, validate_crcs=True)
        for _ in reader.iter_messages():
            pass
    with open(ONE_MESSAGE_MCAP, "rb") as f:
        reader = reader_cls(f, validate_crcs=True)
        for _ in reader.iter_messages():
            pass


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_crc_chunk_validation(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    content = produce_corrupted_mcap(DEMO_MCAP, "chunk")
    reader = reader_cls(BytesIO(content), validate_crcs=True)
    with pytest.raises(CRCValidationError):
        for _ in reader.iter_messages():
            pass


def test_crc_data_end_validation():
    content = produce_corrupted_mcap(ONE_MESSAGE_MCAP, "data_end")
    # Note: the seeking reader has no opportunity to validate the DataEnd CRC.
    reader = NonSeekingReader(BytesIO(content), validate_crcs=True)
    with pytest.raises(CRCValidationError):
        for _ in reader.iter_messages():
            pass


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
@pytest.mark.parametrize("index_types", [IndexType.ALL, IndexType.NONE])
def test_crc_attachment_validation(reader_cls: ReaderClass, index_types: IndexType):
    output = BytesIO()
    # Without a data section CRC, which would also catch the damage.
    writer = Writer(output, index_types=index_types, enable_data_crcs=False)
    writer.start()
    writer.add_attachment(0, 0, "name", "text/plain", b"payload")
    writer.finish()
    content = output.getvalue()

    reader = reader_cls(BytesIO(content), validate_crcs=True)
    assert [a.data for a in reader.iter_attachments()] == [b"payload"]

    content = content.replace(b"payload", b"damaged")
    reader = reader_cls(BytesIO(content))
    assert [a.data for a in reader.iter_attachments()] == [b"damaged"]
    reader = reader_cls(BytesIO(content), validate_crcs=True)
    with pytest.raises(CRCValidationError) as exc_info:
        list(reader.iter_attachments())
    assert isinstance(exc_info.value.record, Attachment)

    # A CRC of zero means that there is none to check.
    crc_start = content.index(b"damaged") + len(b"damaged")
    content = content[:crc_start] + bytes(4) + content[crc_start + 4 :]
    reader = reader_cls(BytesIO(content), validate_crcs=True)
    assert [a.data for a in reader.iter_attachments()] == [b"damaged"]


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
@pytest.mark.parametrize("enable_crcs", [True, False])
def test_crc_summary_validation(reader_cls: ReaderClass, enable_crcs: bool):
    output = BytesIO()
    writer = Writer(output, enable_crcs=enable_crcs)
    writer.start()
    writer.register_channel("topic", "json", 0)
    writer.finish()
    content = output.getvalue()
    assert reader_cls(BytesIO(content), validate_crcs=True).get_summary() is not None

    # The last copy of the topic is in the summary section.
    start = content.rindex(b"topic")
    content = content[:start] + b"other" + content[start + 5 :]
    assert reader_cls(BytesIO(content)).get_summary() is not None
    reader = reader_cls(BytesIO(content), validate_crcs=True)
    if enable_crcs:
        with pytest.raises(CRCValidationError) as exc_info:
            reader.get_summary()
        assert isinstance(exc_info.value.record, Footer)
    else:
        assert reader.get_summary() is not None


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_crc_footer_validation_without_summary(reader_cls: ReaderClass):
    content = bytearray(ONE_MESSAGE_MCAP.read_bytes())
    content[-len(MCAP0_MAGIC) - 1] ^= 0xFF
    with pytest.raises(CRCValidationError):
        reader_cls(BytesIO(content), validate_crcs=True).get_summary()

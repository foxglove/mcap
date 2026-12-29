import struct
import zlib
from io import BytesIO
from pathlib import Path
from typing import Type, Union

import pytest

from mcap.data_stream import RecordBuilder
from mcap.opcode import Opcode
from mcap.reader import NonSeekingReader, SeekingReader
from mcap.records import Attachment, Chunk, DataEnd, Footer, Header
from mcap.stream_reader import CRCValidationError, StreamReader
from mcap.writer import MCAP0_MAGIC, CompressionType, IndexType, Writer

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


def _write_mcap_with_attachment(
    index_types: IndexType = IndexType.ALL,
    enable_crcs: bool = True,
    enable_data_crcs: bool = False,
    use_statistics: bool = True,
    repeat_schemas: bool = True,
    repeat_channels: bool = True,
    use_summary_offsets: bool = True,
) -> bytes:
    buf = BytesIO()
    writer = Writer(
        buf,
        compression=CompressionType.NONE,
        index_types=index_types,
        enable_crcs=enable_crcs,
        enable_data_crcs=enable_data_crcs,
        use_statistics=use_statistics,
        repeat_schemas=repeat_schemas,
        repeat_channels=repeat_channels,
        use_summary_offsets=use_summary_offsets,
    )
    writer.start()
    channel_id = writer.register_channel("/t", "raw", 0)
    writer.add_message(channel_id, log_time=1, data=b"msg", publish_time=1)
    writer.add_attachment(
        create_time=10,
        log_time=20,
        name="calib.txt",
        media_type="text/plain",
        data=b"attachment-payload",
    )
    writer.finish()
    return buf.getvalue()


def _find_record_offset(data: Union[bytes, bytearray], target_opcode: int) -> int:
    pos = len(MCAP0_MAGIC)
    end = len(data) - len(MCAP0_MAGIC)
    while pos < end:
        opcode, length = struct.unpack_from("<BQ", data, pos)
        if opcode == target_opcode:
            return pos
        pos += 9 + length
    raise AssertionError(f"opcode {target_opcode} not found")


def _zero_attachment_crc(data: bytes) -> bytes:
    out = bytearray(data)
    offset = _find_record_offset(out, Opcode.ATTACHMENT)
    _, length = struct.unpack_from("<BQ", out, offset)
    crc_offset = offset + 9 + length - 4
    out[crc_offset : crc_offset + 4] = struct.pack("<I", 0)
    return bytes(out)


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
@pytest.mark.parametrize(
    "index_types,has_summary",
    [
        (IndexType.ALL, True),
        (IndexType.CHUNK | IndexType.MESSAGE, True),
        (IndexType.NONE, False),
    ],
)
def test_crc_attachment_validation(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
    index_types: IndexType,
    has_summary: bool,
):
    raw = _write_mcap_with_attachment(
        index_types=index_types,
        use_statistics=has_summary,
        repeat_schemas=has_summary,
        repeat_channels=has_summary,
        use_summary_offsets=has_summary,
    )
    corrupted = bytearray(raw)
    corrupted[corrupted.index(b"attachment-payload")] ^= 0xFF

    # Default validate_crcs=False still reads the attachment without error.
    assert len(list(reader_cls(BytesIO(corrupted)).iter_attachments())) == 1

    with pytest.raises(CRCValidationError) as exc_info:
        list(reader_cls(BytesIO(corrupted), validate_crcs=True).iter_attachments())
    assert isinstance(exc_info.value.record, Attachment)

    # Corrupting a header field (name) also fails Attachment CRC validation.
    corrupted_name = bytearray(raw)
    name_pos = corrupted_name.index(b"calib.txt")
    corrupted_name[name_pos] = ord("d")
    with pytest.raises(CRCValidationError) as exc_info:
        list(reader_cls(BytesIO(corrupted_name), validate_crcs=True).iter_attachments())
    assert isinstance(exc_info.value.record, Attachment)


def test_crc_attachment_extended_record():
    builder = RecordBuilder()
    Attachment(
        create_time=10,
        log_time=20,
        name="calib.txt",
        media_type="text/plain",
        data=b"payload",
    ).write(builder)
    raw = bytes(builder.end())
    extension = b"\x00future"
    extended = (
        raw[:1] + struct.pack("<Q", len(raw) - 9 + len(extension)) + raw[9:] + extension
    )

    record = next(
        StreamReader(BytesIO(extended), skip_magic=True, validate_crcs=True).records
    )
    assert isinstance(record, Attachment)
    assert record.data == b"payload"

    corrupted = bytearray(extended)
    corrupted[corrupted.index(b"payload")] ^= 0xFF
    with pytest.raises(CRCValidationError) as exc_info:
        next(
            StreamReader(
                BytesIO(corrupted), skip_magic=True, validate_crcs=True
            ).records
        )
    assert isinstance(exc_info.value.record, Attachment)


def test_crc_attachment_validation_stream_reader():
    raw = _write_mcap_with_attachment(enable_data_crcs=True)
    # Valid file with attachment and data section CRC passes end-to-end.
    records = list(StreamReader(BytesIO(raw), validate_crcs=True).records)
    assert any(isinstance(r, Attachment) for r in records)

    # Corrupting an attachment fails at the Attachment record even without DataEnd CRC.
    raw_no_data_crc = _write_mcap_with_attachment(enable_data_crcs=False)
    corrupted = bytearray(raw_no_data_crc)
    corrupted[corrupted.index(b"attachment-payload")] ^= 0xFF
    with pytest.raises(CRCValidationError) as exc_info:
        list(StreamReader(BytesIO(corrupted), validate_crcs=True).records)
    assert isinstance(exc_info.value.record, Attachment)


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
@pytest.mark.parametrize(
    "index_types",
    [IndexType.ALL, IndexType.CHUNK | IndexType.MESSAGE],
)
def test_crc_attachment_zero_skips_validation(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
    index_types: IndexType,
):
    raw = _zero_attachment_crc(_write_mcap_with_attachment(index_types=index_types))
    corrupted = bytearray(raw)
    corrupted[corrupted.index(b"attachment-payload")] ^= 0xFF
    # Per spec, a zero CRC means CRC validation should not be performed.
    attachments = list(
        reader_cls(BytesIO(corrupted), validate_crcs=True).iter_attachments()
    )
    assert len(attachments) == 1


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_crc_summary_validation_corrupted_summary_record(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    raw = _write_mcap_with_attachment(enable_crcs=True)
    corrupted = bytearray(raw)
    stats_offset = _find_record_offset(corrupted, Opcode.STATISTICS)
    # Flip a byte inside the Statistics record in the summary section.
    corrupted[stats_offset + 9] ^= 0xFF

    assert reader_cls(BytesIO(corrupted)).get_summary() is not None

    reader = reader_cls(BytesIO(corrupted), validate_crcs=True)
    with pytest.raises(CRCValidationError) as exc_info:
        reader.get_summary()
    assert isinstance(exc_info.value.record, Footer)
    if reader_cls is SeekingReader:
        # Failed summary CRC must not cache the corrupted summary.
        with pytest.raises(CRCValidationError):
            reader.get_summary()

    with pytest.raises(CRCValidationError) as exc_info:
        list(reader_cls(BytesIO(corrupted), validate_crcs=True).iter_messages())
    assert isinstance(exc_info.value.record, Footer)

    # Corrupting a byte in the SummaryOffset section is also covered by summary_crc.
    corrupted_offset = bytearray(raw)
    summary_offset_pos = _find_record_offset(corrupted_offset, Opcode.SUMMARY_OFFSET)
    corrupted_offset[summary_offset_pos + 10] ^= 0xFF
    with pytest.raises(CRCValidationError) as exc_info:
        reader_cls(BytesIO(corrupted_offset), validate_crcs=True).get_summary()
    assert isinstance(exc_info.value.record, Footer)


def test_crc_summary_validation_stream_reader():
    raw = _write_mcap_with_attachment(enable_crcs=True, enable_data_crcs=True)
    corrupted = bytearray(raw)
    # Flip a byte in Footer.summary_crc (the 4 bytes immediately before trailing magic).
    corrupted[-len(MCAP0_MAGIC) - 1] ^= 0xFF
    with pytest.raises(CRCValidationError) as exc_info:
        list(StreamReader(BytesIO(corrupted), validate_crcs=True).records)
    assert isinstance(exc_info.value.record, Footer)


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_crc_summary_validation_without_summary_section(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    corrupted = bytearray(ONE_MESSAGE_MCAP.read_bytes())
    # ONE_MESSAGE_MCAP has summary_start == 0 and a non-zero summary_crc.
    corrupted[-len(MCAP0_MAGIC) - 1] ^= 0xFF

    with pytest.raises(CRCValidationError) as exc_info:
        reader_cls(BytesIO(corrupted), validate_crcs=True).get_summary()
    assert isinstance(exc_info.value.record, Footer)


@pytest.mark.parametrize("reader_cls", [SeekingReader, NonSeekingReader])
def test_crc_summary_zero_skips_validation(
    reader_cls: Union[Type[SeekingReader], Type[NonSeekingReader]],
):
    raw = _write_mcap_with_attachment(enable_crcs=False)
    corrupted = bytearray(raw)
    stats_offset = _find_record_offset(corrupted, Opcode.STATISTICS)
    corrupted[stats_offset + 9] ^= 0xFF
    # Per spec, a zero summary_crc means the CRC is not available.
    assert reader_cls(BytesIO(corrupted), validate_crcs=True).get_summary() is not None


def test_crc_summary_validation_minimal_file_without_data_end():
    def build_minimal(summary_crc: int) -> bytes:
        builder = RecordBuilder()
        builder.write(MCAP0_MAGIC)
        Header(profile="", library="test").write(builder)
        Footer(summary_start=0, summary_offset_start=0, summary_crc=summary_crc).write(
            builder
        )
        builder.write(MCAP0_MAGIC)
        return bytes(builder.end())

    valid_crc = zlib.crc32(struct.pack("<BQQQ", Opcode.FOOTER, 20, 0, 0))
    valid_bytes = build_minimal(valid_crc)
    assert SeekingReader(BytesIO(valid_bytes), validate_crcs=True).get_summary() is None
    assert (
        NonSeekingReader(BytesIO(valid_bytes), validate_crcs=True).get_summary() is None
    )

    bad_bytes = build_minimal(valid_crc ^ 1)
    with pytest.raises(CRCValidationError):
        SeekingReader(BytesIO(bad_bytes), validate_crcs=True).get_summary()
    with pytest.raises(CRCValidationError):
        NonSeekingReader(BytesIO(bad_bytes), validate_crcs=True).get_summary()
    with pytest.raises(CRCValidationError):
        list(StreamReader(BytesIO(bad_bytes), validate_crcs=True).records)

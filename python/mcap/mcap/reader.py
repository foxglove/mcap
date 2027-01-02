"""High-level classes for reading content out of MCAP data sources."""

# cspell:words fstat
import io
import os
import stat
import warnings
from abc import ABC, abstractmethod
from typing import (
    IO,
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    NamedTuple,
    Optional,
    Tuple,
    Union,
)

from ._message_queue import KeyedMessage, LogTimeOrderQueue
from .data_stream import ReadDataStream, RecordBuilder
from .decoder import DecoderFactory
from .exceptions import DecoderNotFoundError, McapError, RecordLengthLimitExceeded
from .opcode import Opcode
from .records import (
    Attachment,
    AttachmentIndex,
    Channel,
    Chunk,
    ChunkIndex,
    Footer,
    Header,
    McapRecord,
    Message,
    Metadata,
    MetadataIndex,
    Schema,
    Statistics,
)
from .stream_reader import (
    _RECORD_PREFIX,
    _RECORD_PREFIX_SIZE,
    MAGIC_SIZE,
    StreamReader,
    _get_chunk_data,
    _parse_chunk_records,
    breakup_chunk,
    read_magic,
)
from .summary import Summary


def _resolve_time_range(
    start_time: Optional[int],
    end_time: Optional[int],
    starting_at: Optional[int],
    starting_after: Optional[int],
    ending_at: Optional[int],
    ending_before: Optional[int],
) -> Tuple[Optional[int], Optional[int]]:
    """Resolve the explicit and deprecated time bounds to an inclusive-start /
    exclusive-end pair, warning on deprecated names and rejecting conflicting bounds
    and crossed ranges. A start bound past every possible end bound (for example
    ``starting_after`` at the maximum timestamp) is an empty query, not an error,
    unless an end bound is also given below it.
    """
    if start_time is not None:
        warnings.warn(
            "start_time is deprecated; use starting_at (inclusive) or starting_after"
            " (exclusive) instead",
            DeprecationWarning,
            stacklevel=3,
        )
    if end_time is not None:
        warnings.warn(
            "end_time is deprecated; use ending_before (exclusive) or ending_at"
            " (inclusive) instead",
            DeprecationWarning,
            stacklevel=3,
        )
    if (
        sum(bound is not None for bound in (start_time, starting_at, starting_after))
        > 1
    ):
        raise ValueError(
            "provide at most one of start_time, starting_at, starting_after"
        )
    if sum(bound is not None for bound in (end_time, ending_at, ending_before)) > 1:
        raise ValueError("provide at most one of end_time, ending_at, ending_before")
    start = starting_at if starting_at is not None else start_time
    if starting_after is not None:
        start = starting_after + 1
    end = ending_before if ending_before is not None else end_time
    if ending_at is not None:
        end = ending_at + 1
    if start is not None and end is not None and start > end:
        raise ValueError("end time cannot come before start time")
    return start, end


def _get_record_size(record: McapRecord):
    """utility for counting the number of bytes a given record occupies in an MCAP."""
    rb = RecordBuilder()
    record.write(rb)
    return rb.count


FOOTER_SIZE = _get_record_size(Footer(0, 0, 0))


def _read_summary_from_stream_reader(stream_reader: StreamReader) -> Optional[Summary]:
    """read summary records from an MCAP stream reader, collecting them into a Summary."""
    summary = Summary()
    for record in stream_reader.records:
        if isinstance(record, Statistics):
            summary.statistics = record
        elif isinstance(record, Schema):
            summary.schemas[record.id] = record
        elif isinstance(record, Channel):
            summary.channels[record.id] = record
        elif isinstance(record, AttachmentIndex):
            summary.attachment_indexes.append(record)
        elif isinstance(record, ChunkIndex):
            summary.chunk_indexes.append(record)
        elif isinstance(record, MetadataIndex):
            summary.metadata_indexes.append(record)
        elif isinstance(record, Footer):
            # There is no summary!
            if record.summary_start == 0:
                return None
            else:
                return summary
    return summary


def _chunks_matching_topics(
    summary: Summary,
    find_channel: Callable[[int], Channel],
    topics: Optional[Iterable[str]],
    starting_at: Optional[float],
    ending_before: Optional[float],
) -> List[ChunkIndex]:
    """returns candidate ChunkIndex records that may include messages of the given topics.

    :param summary: the summary of this MCAP.
    :param find_channel: returns the channel with the given ID.
    :param topics: topics to match. If None, all chunk indices in the summary are returned.
    :param starting_at: if not None, messages from before this unix timestamp are not included.
    :param ending_before: if not None, messages at or after this unix timestamp are not included.
    """
    out: List[ChunkIndex] = []
    for chunk_index in summary.chunk_indexes:
        if starting_at is not None and chunk_index.message_end_time < starting_at:
            continue
        if (
            ending_before is not None
            and chunk_index.message_start_time >= ending_before
        ):
            continue
        if topics is None:
            out.append(chunk_index)
            continue
        if len(chunk_index.message_index_offsets) == 0:
            # Without message indexes, topic membership is unknown until the chunk is scanned.
            out.append(chunk_index)
            continue
        for channel_id in chunk_index.message_index_offsets.keys():
            if find_channel(channel_id).topic in topics:
                out.append(chunk_index)
                break
    return out


class DecodedMessageTuple(NamedTuple):
    """Yielded from every iteration of :py:meth:`~mcap.reader.McapReader.iter_decoded_messages`."""

    schema: Optional[Schema]
    channel: Channel
    message: Message
    decoded_message: Any


class McapReader(ABC):
    """Reads data out of an MCAP file, using the summary section where available to efficiently
    read only the parts of the file that are needed.

    :param decoder_factories: An iterable of :py:class:`~mcap.decoder.DecoderFactory`
        instances which can provide decoding functionality to
        :py:meth:`~mcap.reader.McapReader.iter_decoded_messages`.
    """

    def __init__(
        self,
        decoder_factories: Iterable[DecoderFactory] = (),
    ):
        self._decoder_factories = tuple(decoder_factories)
        self._decoders: dict[int, Callable[[bytes], Any]] = {}

    @abstractmethod
    def iter_messages(
        self,
        topics: Union[Iterable[str], str, None] = None,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        log_time_order: bool = True,
        reverse: bool = False,
        *,
        starting_at: Optional[int] = None,
        starting_after: Optional[int] = None,
        ending_at: Optional[int] = None,
        ending_before: Optional[int] = None,
    ) -> Iterator[Tuple[Optional[Schema], Channel, Message]]:
        """iterates through the messages in an MCAP.

        :param topics: if not None, only messages from these topics will be returned.
        :param start_time: deprecated alias for ``starting_at``; use ``starting_at`` or
            ``starting_after`` instead.
        :param end_time: deprecated alias for ``ending_before``; use ``ending_before`` or
            ``ending_at`` instead.
        :param log_time_order: if True, messages will be yielded in ascending log time order. If
            False, messages will be yielded in the order they appear in the MCAP file.
        :param reverse: if both ``log_time_order`` and ``reverse`` are True, messages will be
            yielded in descending log time order.
        :param starting_at: an integer nanosecond timestamp. if provided, messages logged before
            this timestamp are not included (inclusive lower bound).
        :param starting_after: an integer nanosecond timestamp. if provided, messages logged at or
            before this timestamp are not included (exclusive lower bound).
        :param ending_at: an integer nanosecond timestamp. if provided, messages logged after this
            timestamp are not included (inclusive upper bound).
        :param ending_before: an integer nanosecond timestamp. if provided, messages logged at or
            after this timestamp are not included (exclusive upper bound).

        At most one lower bound (``start_time``, ``starting_at``, ``starting_after``) and one upper
        bound (``end_time``, ``ending_at``, ``ending_before``) may be provided. The bounds
        resolve to a half-open range ``[start, end)``. ``start > end`` raises ``ValueError``;
        ``start == end`` is a valid empty range.
        """
        raise NotImplementedError()

    def iter_decoded_messages(
        self,
        topics: Union[Iterable[str], str, None] = None,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        log_time_order: bool = True,
        reverse: bool = False,
        *,
        starting_at: Optional[int] = None,
        starting_after: Optional[int] = None,
        ending_at: Optional[int] = None,
        ending_before: Optional[int] = None,
    ) -> Iterator[DecodedMessageTuple]:
        """iterates through messages in an MCAP, decoding their contents.

        Accepts the same arguments as :py:meth:`iter_messages`.
        """
        # Resolve the bounds here rather than in iter_messages so that a deprecation
        # warning is attributed to the caller of this generator, not to the loop below.
        starting_at, ending_before = _resolve_time_range(
            start_time, end_time, starting_at, starting_after, ending_at, ending_before
        )
        message_iterator = self.iter_messages(
            topics,
            log_time_order=log_time_order,
            reverse=reverse,
            starting_at=starting_at,
            ending_before=ending_before,
        )

        def decoded_message(
            schema: Optional[Schema], channel: Channel, message: Message
        ) -> Any:
            decoder = self._decoders.get(message.channel_id)
            if decoder is not None:
                return decoder(message.data)
            for factory in self._decoder_factories:
                decoder = factory.decoder_for(channel.message_encoding, schema)
                if decoder is not None:
                    self._decoders[message.channel_id] = decoder
                    return decoder(message.data)

            raise DecoderNotFoundError(
                f"no decoder factory supplied for message encoding {channel.message_encoding}, "
                f"schema {schema}"
            )

        for schema, channel, message in message_iterator:
            yield DecodedMessageTuple(
                schema, channel, message, decoded_message(schema, channel, message)
            )

    @abstractmethod
    def get_header(self) -> Header:
        """Reads the Header records from the beginning of the MCAP file."""
        raise NotImplementedError()

    @abstractmethod
    def get_summary(self) -> Optional[Summary]:
        """Reads the (optional) summary section from the MCAP file."""
        raise NotImplementedError()

    @abstractmethod
    def iter_attachments(self) -> Iterator[Attachment]:
        """Iterates through attachment records in the MCAP."""
        raise NotImplementedError()

    @abstractmethod
    def iter_metadata(self) -> Iterator[Metadata]:
        """Iterates through metadata records in the MCAP."""
        raise NotImplementedError()


def _is_pipe(stream: IO[bytes]) -> bool:
    """Checks for a pipe, which Python on Windows reports as seekable before version 3.16.
    See https://github.com/python/cpython/issues/86768."""
    # Pipes open as a FileIO, usually inside a buffer. Leave other streams alone, because
    # fileno() can have side effects: it makes a SpooledTemporaryFile move to disk.
    buffered = isinstance(stream, (io.BufferedReader, io.BufferedRandom))
    raw = stream.raw if buffered else stream
    if not isinstance(raw, io.FileIO):
        return False
    try:
        return stat.S_ISFIFO(os.fstat(raw.fileno()).st_mode)
    except OSError:
        return False  # fstat() fails for open files on some shared filesystems


def make_reader(
    stream: IO[bytes],
    validate_crcs: bool = False,
    decoder_factories: Iterable[DecoderFactory] = (),
) -> McapReader:
    """constructs the appropriate McapReader implementation for this data source."""
    if stream.seekable() and not _is_pipe(stream):
        return SeekingReader(
            stream, validate_crcs=validate_crcs, decoder_factories=decoder_factories
        )
    return NonSeekingReader(
        stream, validate_crcs=validate_crcs, decoder_factories=decoder_factories
    )


class _IndependentStream(io.RawIOBase):
    """Reads a shared seekable stream from its own position, so that other reads from
    the stream do not disturb a scan that is paused between messages. Closing it leaves
    the shared stream open."""

    def __init__(self, stream: IO[bytes]):
        self._stream = stream
        self._position = 0

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        self._stream.seek(self._position, io.SEEK_SET)
        # Not readinto: file-like objects may not have it, or may customize only read.
        data = self._stream.read(len(buffer))
        buffer[: len(data)] = data
        self._position += len(data)
        return len(data)


class SeekingReader(McapReader):
    """an McapReader for reading out of seekable data sources.

    :param stream: a file-like object for reading the source data from.
    :param validate_crcs: if ``True``, will validate the CRCs of the summary section and of any
        chunks and attachments read. This class does not validate the data section CRC in the
        DataEnd record because it is designed not to read the entire data section when reading
        messages. To read messages while validating the data section CRC, use
        :py:class:`NonSeekingReader`.
    :param decoder_factories: An iterable of :py:class:`~mcap.decoder.DecoderFactory`
        instances which can provide decoding functionality to
        :py:meth:`~mcap.reader.McapReader.iter_decoded_messages`.
    :param record_size_limit: An upper bound to the size of MCAP records that this reader will
        attempt to load in bytes, defaulting to 4 GiB. If this reader encounters a record with a
        greater length, it will throw an :py:class:`~mcap.exceptions.RecordLengthLimitExceeded`
        error.  Setting to ``None`` removes the limit, but can allow corrupted MCAP files to trigger
        a `MemoryError` exception.
    """

    def __init__(
        self,
        stream: IO[bytes],
        validate_crcs: bool = False,
        decoder_factories: Iterable[DecoderFactory] = (),
        record_size_limit: Optional[int] = 4 * 2**30,
    ):
        super().__init__(decoder_factories=decoder_factories)
        read_magic(ReadDataStream(stream, calculate_crc=False))
        self._stream = stream
        self._validate_crcs = validate_crcs
        self._summary: Optional[Summary] = None
        self._record_size_limit = record_size_limit
        # Every schema and channel found so far, in the summary or in the data section.
        self._schemas: Dict[int, Schema] = {}
        self._channels: Dict[int, Channel] = {}
        # Where _scan_for_definitions continues from.
        self._definition_offset = MAGIC_SIZE

    def iter_messages(
        self,
        topics: Union[Iterable[str], str, None] = None,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        log_time_order: bool = True,
        reverse: bool = False,
        *,
        starting_at: Optional[int] = None,
        starting_after: Optional[int] = None,
        ending_at: Optional[int] = None,
        ending_before: Optional[int] = None,
    ) -> Iterator[Tuple[Optional[Schema], Channel, Message]]:
        """iterates through the messages in an MCAP.

        See :py:meth:`McapReader.iter_messages` for a description of the arguments.
        """
        starting_at, ending_before = _resolve_time_range(
            start_time, end_time, starting_at, starting_after, ending_at, ending_before
        )
        if isinstance(topics, str):
            topics = [topics]
        if topics is not None:
            topics = set(topics)
        summary = self.get_summary()
        if summary is None or len(summary.chunk_indexes) == 0:
            # No chunk indices available, so there is no index to search for messages.
            # use a non-seeking reader to read linearly through the stream.
            self._stream.seek(0, io.SEEK_SET)
            stream = self._stream
            if not log_time_order:
                # The caller may move the stream between messages. In log time order, all
                # messages are read before the first one is returned.
                stream = io.BufferedReader(_IndependentStream(self._stream))
            yield from NonSeekingReader(
                stream,
                validate_crcs=self._validate_crcs,
                record_size_limit=self._record_size_limit,
            ).iter_messages(
                topics,
                log_time_order=log_time_order,
                reverse=reverse,
                starting_at=starting_at,
                ending_before=ending_before,
            )
            return

        self._schemas.update(summary.schemas)
        self._channels.update(summary.channels)
        chunk_indexes = _chunks_matching_topics(
            summary, self._find_channel, topics, starting_at, ending_before
        )
        if not log_time_order:
            if reverse:
                raise ValueError("reverse is only valid with log_time_order=True")
            # Summary indexes need not be in physical chunk order.
            chunk_indexes.sort(key=lambda index: index.chunk_start_offset)
            # `held` keeps the previous chunk alive, see _read_chunk_messages.
            for chunk_index in chunk_indexes:
                items, held = self._read_chunk_messages(
                    chunk_index, topics, starting_at, ending_before, False
                )
                for keyed in items:
                    yield keyed[3]
            return

        # Each chunk's messages go into the queue as one run sorted by (log time, chunk
        # offset, record index), and the queue merges the runs of chunks that overlap
        # in time. The messages at the head of the queue that sort before everything
        # else in it come back out as one list, which is a whole run at a time for a
        # file whose chunks do not overlap.
        queue = LogTimeOrderQueue(reverse)
        for chunk_index in chunk_indexes:
            queue.push(chunk_index)
        # `held` keeps the previous chunk alive, see _read_chunk_messages.
        while queue:
            run = queue.take_leading_run()
            if run is not None:
                for keyed in run:
                    yield keyed[3]
                continue
            item = queue.pop()
            if isinstance(item, ChunkIndex):
                items, held = self._read_chunk_messages(
                    item, topics, starting_at, ending_before, reverse
                )
                queue.push_chunk_messages(items)
            else:
                yield item

    def _read_chunk_messages(
        self,
        chunk_index: ChunkIndex,
        topics: Optional[Iterable[str]],
        starting_at: Optional[int],
        ending_before: Optional[int],
        reverse: bool,
    ) -> Tuple[List[KeyedMessage], bytes]:
        """Reads one chunk and returns its matching messages in file order, each under a
        sort key of (log time, chunk offset, record index), negated when reversed, so that
        a plain tuple sort orders them the way ``iter_messages`` promises.

        The chunk's buffer is returned too so the caller can keep it alive until the
        next chunk is read. Freeing it before the next buffer is allocated let glibc's
        allocator return the memory to the system, and every chunk read then faulted
        its buffer back in page by page, which doubled the time of a chunked read."""
        self._stream.seek(chunk_index.chunk_start_offset + 1, io.SEEK_SET)
        stream = ReadDataStream(self._stream)
        record_length = stream.read8()
        if (
            self._record_size_limit is not None
            and record_length > self._record_size_limit
        ):
            raise RecordLengthLimitExceeded(
                Opcode.CHUNK, record_length, self._record_size_limit
            )
        chunk = Chunk.read(stream)
        data = _get_chunk_data(chunk, validate_crc=self._validate_crcs)
        records = _parse_chunk_records(data)
        # Per channel: the (schema, channel) pair, or False when the topic is filtered out.
        resolved: Dict[int, Any] = {}
        chunk_offset = chunk_index.chunk_start_offset
        if reverse:
            chunk_offset = -chunk_offset
        out: List[KeyedMessage] = []
        append = out.append
        for index, record in enumerate(records):
            if not isinstance(record, Message):
                self._add_definition(record)
                continue
            log_time = record.log_time
            if starting_at is not None and log_time < starting_at:
                continue
            if ending_before is not None and log_time >= ending_before:
                continue
            channel_id = record.channel_id
            pair = resolved.get(channel_id)
            if pair is None:
                channel = self._find_channel(channel_id)
                if topics is not None and channel.topic not in topics:
                    resolved[channel_id] = False
                    continue
                if channel.schema_id == 0:
                    schema = None
                else:
                    schema = self._find_schema(channel.schema_id)
                pair = resolved[channel_id] = (schema, channel)
            elif pair is False:
                continue
            if reverse:
                append((-log_time, chunk_offset, -index, (pair[0], pair[1], record)))
            else:
                append((log_time, chunk_offset, index, (pair[0], pair[1], record)))
        return out, data

    def _find_channel(self, channel_id: int) -> Channel:
        while channel_id not in self._channels:
            if not self._scan_for_definitions():
                raise McapError(f"no channel record found with id {channel_id}")
        return self._channels[channel_id]

    def _find_schema(self, schema_id: int) -> Schema:
        while schema_id not in self._schemas:
            if not self._scan_for_definitions():
                raise McapError(f"no schema record found with id {schema_id}")
        return self._schemas[schema_id]

    def _scan_for_definitions(self) -> bool:
        """Adds any schemas and channels in the next record of the data section, looking
        inside it if it is a chunk. Returns False at the end of the data section.

        The spec requires a summary with chunk indexes to repeat the schemas and channels,
        but some files leave them out. Each call continues where the last one stopped, so
        a lookup reads only as far as the record it needs."""
        self._stream.seek(self._definition_offset, io.SEEK_SET)
        opcode, length = _RECORD_PREFIX.unpack(
            ReadDataStream(self._stream).read(_RECORD_PREFIX_SIZE)
        )
        if opcode == Opcode.DATA_END or opcode == Opcode.FOOTER:
            return False
        if opcode in (Opcode.SCHEMA, Opcode.CHANNEL, Opcode.CHUNK):
            self._stream.seek(self._definition_offset, io.SEEK_SET)
            record = next(
                StreamReader(
                    self._stream,
                    skip_magic=True,
                    emit_chunks=True,
                    record_size_limit=self._record_size_limit,
                ).records
            )
            if isinstance(record, Chunk):
                for item in breakup_chunk(record, validate_crc=self._validate_crcs):
                    self._add_definition(item)
            else:
                self._add_definition(record)
        self._definition_offset += _RECORD_PREFIX_SIZE + length
        return True

    def _add_definition(self, record: McapRecord):
        if isinstance(record, Schema):
            self._schemas.setdefault(record.id, record)
        elif isinstance(record, Channel):
            self._channels.setdefault(record.id, record)

    def get_header(self) -> Header:
        """Reads the Header record from the beginning of the MCAP file."""
        self._stream.seek(0)
        header = next(
            StreamReader(
                self._stream,
                skip_magic=False,
                record_size_limit=self._record_size_limit,
            ).records
        )
        if not isinstance(header, Header):
            raise McapError(
                f"expected header at beginning of MCAP file, found {type(header)}"
            )
        return header

    def get_summary(self) -> Optional[Summary]:
        """Reads the (optional) summary section from the MCAP file."""
        if self._summary is not None:
            return self._summary
        self._stream.seek(-(FOOTER_SIZE + MAGIC_SIZE), io.SEEK_END)
        footer = next(
            StreamReader(
                self._stream,
                skip_magic=True,
                validate_crcs=self._validate_crcs,
                record_size_limit=self._record_size_limit,
            ).records
        )
        if not isinstance(footer, Footer):
            raise McapError(
                f"expected footer at end of MCAP file, found {type(footer)}"
            )
        # The summary reader below skips magic, so validate the trailing magic here,
        # while the stream is positioned right after the footer.
        read_magic(ReadDataStream(self._stream))
        if footer.summary_start == 0:
            return None
        self._stream.seek(footer.summary_start, io.SEEK_SET)
        summary_reader = StreamReader(
            self._stream,
            skip_magic=True,
            validate_crcs=self._validate_crcs,
            record_size_limit=self._record_size_limit,
        )
        summary_reader._in_summary = True
        self._summary = _read_summary_from_stream_reader(summary_reader)
        return self._summary

    def _scan_data_section(self, opcode: Opcode) -> Iterator[McapRecord]:
        """Yields the records with the given opcode from the data section, in file order.

        Reads each record's opcode and length and seeks over the ones it does not want, so
        chunks are skipped without being read. Only suitable for records that are never inside
        a chunk, such as attachments and metadata. Stops at the DataEnd or Footer record, and
        raises EndOfFile if the stream ends before that.
        """
        self._stream.seek(0, io.SEEK_SET)
        stream = ReadDataStream(self._stream)
        read_magic(stream)
        offset = MAGIC_SIZE
        while True:
            # Seek on every pass: the caller may move the stream between yields.
            self._stream.seek(offset, io.SEEK_SET)
            found, length = _RECORD_PREFIX.unpack(stream.read(_RECORD_PREFIX_SIZE))
            if found == Opcode.DATA_END or found == Opcode.FOOTER:
                return
            if found == opcode:
                self._stream.seek(offset, io.SEEK_SET)
                yield next(
                    StreamReader(
                        self._stream,
                        skip_magic=True,
                        validate_crcs=self._validate_crcs,
                        record_size_limit=self._record_size_limit,
                    ).records
                )
            offset += _RECORD_PREFIX_SIZE + length

    def iter_attachments(self) -> Iterator[Attachment]:
        """Iterates through attachment records in the MCAP."""
        summary = self.get_summary()
        if summary is None or (
            summary.statistics.attachment_count > len(summary.attachment_indexes)
            if summary.statistics is not None
            else len(summary.attachment_indexes) == 0
        ):
            # no usable index: walk the data section, skipping every record we do not want.
            for record in self._scan_data_section(Opcode.ATTACHMENT):
                if isinstance(record, Attachment):
                    yield record
            return
        for attachment_index in summary.attachment_indexes:
            self._stream.seek(attachment_index.offset)
            record = next(
                StreamReader(
                    self._stream,
                    skip_magic=True,
                    validate_crcs=self._validate_crcs,
                    record_size_limit=self._record_size_limit,
                ).records
            )
            if isinstance(record, Attachment):
                yield record
            else:
                raise McapError(f"expected attachment record, got {type(record)}")

    def iter_metadata(self) -> Iterator[Metadata]:
        """Iterates through metadata records in the MCAP."""
        summary = self.get_summary()
        if summary is None or (
            summary.statistics.metadata_count > len(summary.metadata_indexes)
            if summary.statistics is not None
            else len(summary.metadata_indexes) == 0
        ):
            # no usable index: walk the data section, skipping every record we do not want.
            for record in self._scan_data_section(Opcode.METADATA):
                if isinstance(record, Metadata):
                    yield record
            return
        for metadata_index in summary.metadata_indexes:
            self._stream.seek(metadata_index.offset)
            record = next(
                StreamReader(
                    self._stream,
                    skip_magic=True,
                    record_size_limit=self._record_size_limit,
                ).records
            )
            if isinstance(record, Metadata):
                yield record
            else:
                raise McapError(f"expected attachment record, got {type(record)}")


class NonSeekingReader(McapReader):
    """an McapReader for reading out of non-seekable data sources, such as a pipe or socket.

    :param stream: a file-like object for reading the source data from.
    :param validate_crcs: if ``True``, will validate chunk, attachment, data section and summary
        section CRC values.
    :param decoder_factories: An iterable of :py:class:`~mcap.decoder.DecoderFactory`
        instances which can provide decoding functionality to
        :py:meth:`~mcap.reader.McapReader.iter_decoded_messages`.
    :param record_size_limit: An upper bound to the size of MCAP records that this reader will
        attempt to load in bytes, defaulting to 4 GiB. If this reader encounters a record with a
        greater length, it will throw an :py:class:`~mcap.exceptions.RecordLengthLimitExceeded`
        error.  Setting to ``None`` removes the limit, but can allow corrupted MCAP files to trigger
        a `MemoryError` exception.
    """

    def __init__(
        self,
        stream: IO[bytes],
        validate_crcs: bool = False,
        decoder_factories: Iterable[DecoderFactory] = (),
        record_size_limit: Optional[int] = 4 * 2**30,
    ):
        super().__init__(decoder_factories=decoder_factories)
        self._stream_reader = StreamReader(
            stream,
            validate_crcs=validate_crcs,
            record_size_limit=record_size_limit,
        )
        self._schemas: Dict[int, Schema] = {}
        self._channels: Dict[int, Channel] = {}
        self._spent: bool = False

    def _check_spent(self):
        if self._spent:
            raise RuntimeError(
                "cannot use more than one query against a non-seeking data source"
            )
        self._spent = True

    def get_header(self) -> Header:
        """Reads the Header record from the beginning of the MCAP file."""
        self._check_spent()
        header = next(self._stream_reader.records)
        if not isinstance(header, Header):
            raise McapError(
                f"expected header at beginning of MCAP file, found {type(header)}"
            )
        return header

    def iter_messages(
        self,
        topics: Union[Iterable[str], str, None] = None,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        log_time_order: bool = True,
        reverse: bool = False,
        *,
        starting_at: Optional[int] = None,
        starting_after: Optional[int] = None,
        ending_at: Optional[int] = None,
        ending_before: Optional[int] = None,
    ) -> Iterator[Tuple[Optional[Schema], Channel, Message]]:
        """Iterates through the messages in an MCAP.

        See :py:meth:`McapReader.iter_messages` for a description of the arguments.

        .. warning::
            setting log_time_order to True on a non-seekable stream will cause the entire content
            of the MCAP to be loaded into memory.
        """
        starting_at, ending_before = _resolve_time_range(
            start_time, end_time, starting_at, starting_after, ending_at, ending_before
        )
        if isinstance(topics, str):
            topics = [topics]
        if topics is not None:
            topics = set(topics)
        if not log_time_order:
            if reverse:
                raise ValueError("reverse is only valid with log_time_order=True")
            yield from self._iter_messages_internal(topics, starting_at, ending_before)
        else:
            messages = list(
                self._iter_messages_internal(topics, starting_at, ending_before)
            )
            messages.sort(key=lambda tup: tup[2].log_time)
            if reverse:
                # Reverse the stable sort so tied messages mirror the forward order.
                messages.reverse()
            yield from messages

    def _iter_messages_internal(
        self,
        topics: Optional[Iterable[str]] = None,
        starting_at: Optional[int] = None,
        ending_before: Optional[int] = None,
    ) -> Iterator[Tuple[Optional[Schema], Channel, Message]]:
        self._check_spent()
        channels = self._channels
        schemas = self._schemas
        for record in self._stream_reader.records:
            if isinstance(record, Message):
                channel = channels.get(record.channel_id)
                if channel is None:
                    raise McapError(
                        f"no channel record found with id {record.channel_id}"
                    )
                if topics is not None and channel.topic not in topics:
                    continue
                if starting_at is not None and record.log_time < starting_at:
                    continue
                if ending_before is not None and record.log_time >= ending_before:
                    continue
                if channel.schema_id == 0:
                    schema = None
                else:
                    schema = schemas[channel.schema_id]
                yield (schema, channel, record)
            elif isinstance(record, Schema):
                schemas[record.id] = record
            elif isinstance(record, Channel):
                if record.schema_id != 0 and record.schema_id not in schemas:
                    raise McapError(
                        f"no schema record found with id {record.schema_id}"
                    )
                channels[record.id] = record

    def get_summary(self) -> Optional[Summary]:
        """Returns a Summary object containing records from the (optional) summary section."""
        self._check_spent()
        return _read_summary_from_stream_reader(self._stream_reader)

    def iter_attachments(self) -> Iterator[Attachment]:
        """Iterates through attachment records in the MCAP."""
        self._check_spent()
        for record in self._stream_reader.records:
            if isinstance(record, Attachment):
                yield record

    def iter_metadata(self) -> Iterator[Metadata]:
        """Iterates through metadata records in the MCAP."""
        self._check_spent()
        for record in self._stream_reader.records:
            if isinstance(record, Metadata):
                yield record

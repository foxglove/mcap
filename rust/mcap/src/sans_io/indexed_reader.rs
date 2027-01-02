use binrw::{BinRead, BinReaderExt};

use crate::{
    records::{op, ChunkIndex, MessageHeader},
    sans_io::{
        check_len,
        decompressor::{Decompressor, Decompressors},
    },
    McapError, McapResult,
};
use std::{cmp::Reverse, collections::BTreeSet, sync::Mutex};

#[derive(Clone, Copy)]
struct MessageIndex {
    chunk_slot_idx: usize,
    log_time: u64,
    offset: usize,
}

/// Events yielded by the IndexedReader.
pub enum IndexedReadEvent<'a> {
    /// The reader needs the content of a chunk record to continue yielding messages.
    /// Read a slice out of the underlying file with the given offset and length into a buffer,
    /// and call [`IndexedReader::insert_chunk_record_data`] with the result to get more messages.
    ReadChunkRequest { offset: u64, length: usize },
    /// A message from the file. Use the channel ID in `header` to associate this message with its
    /// channel and schema information in the summary.
    Message {
        header: crate::records::MessageHeader,
        data: &'a [u8],
    },
}

struct ChunkSlot {
    buf: Vec<u8>,
    data_start: u64,
    message_count: usize,
}

/// Reads messages from an MCAP file using index information from the summary. This enables
/// efficient filtering by topic, time range, and efficient iteration in log-time order.
///
/// This struct does not perform any I/O on its own, instead it requests reads and seeks from the
/// caller and allows them to use their own I/O primitives.
/// ```no_run
/// use std::fs;
///
/// use std::io::{Read, Seek};
///
/// use mcap::sans_io::summary_reader::SummaryReadEvent;
/// use mcap::sans_io::indexed_reader::IndexedReadEvent;
/// use mcap::McapResult;
///
/// fn read_sync() -> McapResult<()> {
///     let mut file = fs::File::open("in.mcap")?;
///     let summary = {
///         let mut reader = mcap::sans_io::summary_reader::SummaryReader::new();
///         while let Some(event) = reader.next_event() {
///             match event? {
///                 SummaryReadEvent::ReadRequest(need) => {
///                     let written = file.read(reader.insert(need))?;
///                     reader.notify_read(written);
///                 },
///                 SummaryReadEvent::SeekRequest(to) => {
///                     reader.notify_seeked(file.seek(to)?);
///                 }
///             }
///         }
///         reader.finish().unwrap()
///     };
///     let mut reader = mcap::sans_io::indexed_reader::IndexedReader::new(&summary).expect("could not construct reader");
///     let mut buffer = Vec::new();
///     while let Some(event) = reader.next_event() {
///         match event? {
///             IndexedReadEvent::ReadChunkRequest{offset, length} => {
///                 file.seek(std::io::SeekFrom::Start(offset))?;
///                 buffer.resize(length, 0);
///                 file.read_exact(&mut buffer)?;
///                 reader.insert_chunk_record_data(offset, &buffer)?;
///             },
///             IndexedReadEvent::Message{ header, data } => {
///                 let channel = summary.channels.get(&header.channel_id).unwrap();
///                 // do something with the message header and data
///             }
///         }
///     }
///     Ok(())
/// }
/// ```
pub struct IndexedReader {
    // This MCAP's chunk indexes, pre-filtered by time range and topic and sorted in the order
    // they should be visited.
    chunk_indexes: Vec<ChunkIndex>,
    // The index in `chunk_indexes` of the current chunk to be loaded. cur_chunk_index >=
    // chunk_indexes.len() means that all chunks have been loaded.
    cur_chunk_index: usize,
    // A set of decompressed chunks. Slots are re-used when their message count reaches zero.  There
    // may be more than one chunk slot in use at a time if we are reading in log-time or
    // reverse-log-time order, and there are chunks that overlap in time range.
    chunk_slots: Vec<ChunkSlot>,
    // An index into the messages stored in chunk slots. Index entries are sorted in the order
    // they should be yielded.
    message_indexes: Vec<MessageIndex>,
    // The index in `message_indexes` of the next message to yield. cur_message_index >=
    // message_indexes.len() means that no more indexed messages are available, and more messages
    // should be loaded from the next chunk.
    cur_message_index: usize,
    // What order messages should be yielded
    order: ReadOrder,
    // Criteria for what messages from the MCAP should be yielded
    filter: Filter,
    // Reused across chunks. Starts with the built-in decoders. `Mutex` makes `IndexedReader`
    // `Sync` (`Box<dyn Decompressor>` is only `Send`); see `unpoisoned`.
    decompressors: Mutex<Decompressors>,
    /// If Some(limit), the reader will return an error on any non-chunk record with length > `limit`.
    /// If used in conjunction with `prevalidate_chunk_crcs`, the reader will return an error on any
    /// chunk record where the compressed OR decompressed length are > `limit`.
    pub record_length_limit: Option<usize>,
    validate_chunk_crcs: bool,
}

/// The offset and length of the part of a chunk record that the reader needs: the compressed data,
/// preceded by the rest of the record if the CRC in the chunk header is to be checked. `None` if
/// the length does not fit in memory.
fn chunk_request_range(index: &ChunkIndex, validate_chunk_crcs: bool) -> Option<(u64, usize)> {
    let data_offset = index
        .compressed_data_offset()
        .expect("chunk data offset checked in new()");
    let offset = if validate_chunk_crcs {
        index.chunk_start_offset
    } else {
        data_offset
    };
    let length = (data_offset - offset).checked_add(index.compressed_size)?;
    Some((offset, check_len(length, None)?))
}

fn chunk_request(
    index: &ChunkIndex,
    record_length_limit: Option<usize>,
    validate_chunk_crcs: bool,
) -> Option<McapResult<IndexedReadEvent<'static>>> {
    let range = check_len(index.compressed_size, record_length_limit)
        .and_then(|_| chunk_request_range(index, validate_chunk_crcs));
    let Some((offset, length)) = range else {
        return Some(Err(McapError::ChunkTooLarge(index.compressed_size)));
    };
    Some(Ok(IndexedReadEvent::ReadChunkRequest { offset, length }))
}

/// Splits a chunk record into the CRC from its header and its compressed data. Returns
/// [`McapError::BadIndex`] if the record's opcode, sizes or compression do not match `index`.
fn split_chunk_record<'a>(index: &ChunkIndex, record: &'a [u8]) -> McapResult<(u32, &'a [u8])> {
    let compression = index.compression.as_bytes();
    let mut cursor = std::io::Cursor::new(record);
    let (opcode, _record_length): (u8, u64) = cursor.read_le()?;
    let (_start_time, _end_time): (u64, u64) = cursor.read_le()?;
    let (uncompressed_size, crc, compression_len): (u64, u32, u32) = cursor.read_le()?;
    // The compression name is compared in place, so a damaged length is never allocated.
    let rest = &record[cursor.position() as usize..];
    let data = rest
        .strip_prefix(compression)
        .and_then(|rest| rest.strip_prefix(&index.compressed_size.to_le_bytes()));
    match data {
        Some(data)
            if opcode == op::CHUNK
                && uncompressed_size == index.uncompressed_size
                && compression_len as usize == compression.len() =>
        {
            Ok((crc, data))
        }
        _ => Err(McapError::BadIndex),
    }
}

impl IndexedReader {
    pub fn new(summary: &crate::Summary) -> McapResult<Self> {
        Self::new_with_options(summary, IndexedReaderOptions::default())
    }

    /// Create a reader over `summary` with the given options.
    ///
    /// The log-time bounds resolve to a half-open range `[start, end)`. Returns
    /// [`McapError::EndBeforeStart`] if `start > end`; `start == end` is a valid empty range.
    pub fn new_with_options(
        summary: &crate::Summary,
        options: IndexedReaderOptions,
    ) -> McapResult<Self> {
        // Taken before the include_topics partial move below.
        let bounds = options.log_time_bounds();
        // A crossed range is an error; an empty range is not.
        if bounds.is_crossed() {
            return Err(McapError::EndBeforeStart);
        }
        // `None` means no topic filter. `Some` with an empty set is a filter that matches no
        // channel in this file, so it yields nothing.
        let channel_ids = options.include_topics.map(|include_topics| {
            summary
                .channels
                .iter()
                .filter(|(_, channel)| include_topics.contains(&channel.topic))
                .map(|(id, _)| *id)
                .collect::<BTreeSet<u16>>()
        });

        // filter out chunks that we won't use
        let mut chunk_indexes: Vec<crate::records::ChunkIndex> = summary
            .chunk_indexes
            .iter()
            .filter(|chunk_index| {
                if !bounds.overlaps_log_times(
                    chunk_index.message_start_time,
                    chunk_index.message_end_time,
                ) {
                    return false;
                }
                let Some(channel_ids) = &channel_ids else {
                    return true;
                };
                // No message can match an empty set of channels, with or without message indexes.
                if channel_ids.is_empty() {
                    return false;
                }
                // NOTE: if there are no message indexes, we can't reject this chunk because
                // the file may not have message indexes included.
                if chunk_index.message_index_offsets.is_empty() {
                    return true;
                }
                for key in chunk_index.message_index_offsets.keys() {
                    if channel_ids.contains(key) {
                        return true;
                    }
                }
                false
            })
            .cloned()
            .collect();

        for chunk_index in chunk_indexes.iter() {
            // check that compressed data offset can be computed for every chunk index we intend to
            // use.
            chunk_index.compressed_data_offset()?;
        }

        // put the chunk indexes in the order that we want to read them
        match options.order {
            ReadOrder::File => {
                chunk_indexes.sort_by_key(|chunk_index| chunk_index.chunk_start_offset);
            }
            ReadOrder::LogTime => {
                // load chunk indexes in order of their start time, falling back to position in
                // file.
                chunk_indexes.sort_by_key(|chunk_index| {
                    (
                        chunk_index.message_start_time,
                        chunk_index.chunk_start_offset,
                    )
                });
            }
            ReadOrder::ReverseLogTime => {
                // load chunks in reverse order of their _end_ time, falling back to their
                // position in the file.
                chunk_indexes.sort_by_key(|chunk_index| {
                    Reverse((chunk_index.message_end_time, chunk_index.chunk_start_offset))
                });
            }
        };

        // check through all chunk indexes once to ensure that we have address space for an
        // uncompressed chunk.
        for chunk_index in chunk_indexes.iter() {
            check_len(chunk_index.compressed_size, options.record_length_limit)
                .ok_or(McapError::ChunkTooLarge(chunk_index.compressed_size))?;
            check_len(chunk_index.uncompressed_size, options.record_length_limit)
                .ok_or(McapError::ChunkTooLarge(chunk_index.compressed_size))?;
        }
        // need to deep-clone channels and schemas here.
        Ok(Self {
            chunk_indexes,
            chunk_slots: Vec::new(),
            message_indexes: Vec::new(),
            cur_message_index: 0,
            cur_chunk_index: 0,
            order: options.order,
            filter: Filter {
                bounds,
                channel_ids,
            },
            decompressors: Mutex::new(Decompressors::builtin()),
            record_length_limit: options.record_length_limit,
            validate_chunk_crcs: options.validate_chunk_crcs,
        })
    }

    /// Registers a decompressor for chunks whose `compression` field equals
    /// [`Decompressor::name`].
    ///
    /// Call this before reading the chunks it should decode. The built-in `"zstd"` and `"lz4"`
    /// decoders are registered by default when their features are enabled. Registering under an
    /// existing name replaces that decompressor; a chunk with no registration for its compression
    /// string returns [`McapError::UnsupportedCompression`].
    ///
    /// Each chunk is decoded in full inside
    /// [`insert_chunk_record_data`](Self::insert_chunk_record_data), so
    /// [`Decompressor::next_read_size`] is not used and a `decompress` call that makes no
    /// progress is an error.
    ///
    /// Returns [`McapError::EmptyDecompressorName`] when `name()` is empty.
    pub fn add_decompressor(
        &mut self,
        decompressor: impl Decompressor + 'static,
    ) -> McapResult<()> {
        unpoisoned(&mut self.decompressors).register(decompressor)
    }

    /// Returns the next event from the reader. Call this repeatedly and act on the resulting
    /// events in order to read messages from the MCAP.
    pub fn next_event(&mut self) -> Option<McapResult<IndexedReadEvent<'_>>> {
        // If this reader is aware of messages that haven't been yielded yet, try to yield them.
        if self.cur_message_index < self.message_indexes.len() {
            let message_index = &self.message_indexes[self.cur_message_index];
            // Check if another chunk needs to be loaded before yielding this message
            if self.cur_chunk_index < self.chunk_indexes.len() {
                let chunk_index = &self.chunk_indexes[self.cur_chunk_index];
                if self.yield_chunk_first(chunk_index, message_index) {
                    return chunk_request(
                        chunk_index,
                        self.record_length_limit,
                        self.validate_chunk_crcs,
                    );
                }
            }
            // slice the message out of its decompressed chunk buffer and yield it.
            let chunk_slot = &mut self.chunk_slots[message_index.chunk_slot_idx];
            let buf = &chunk_slot.buf[message_index.offset..];
            let Some((&[opcode], buf)) = buf.split_first_chunk() else {
                return Some(Err(McapError::UnexpectedEoc));
            };
            assert_eq!(
                opcode,
                op::MESSAGE,
                "invariant: message indexes should point to message records"
            );
            let Some((&len_buf, buf)) = buf.split_first_chunk() else {
                return Some(Err(McapError::UnexpectedEoc));
            };
            let msg_len = u64::from_le_bytes(len_buf);
            let msg_len = match check_len(msg_len, self.record_length_limit) {
                Some(len) => len,
                None => {
                    return Some(Err(McapError::RecordTooLarge {
                        opcode,
                        len: msg_len,
                    }))
                }
            };
            if buf.len() < msg_len {
                return Some(Err(McapError::UnexpectedEoc));
            }
            let msg_data = &buf[..msg_len];
            let mut reader = std::io::Cursor::new(msg_data);
            let header = match MessageHeader::read_le(&mut reader) {
                Ok(header) => header,
                Err(err) => return Some(Err(err.into())),
            };
            let data_start_offset = reader.position() as usize;
            let data = &msg_data[data_start_offset..];
            self.cur_message_index += 1;
            chunk_slot.message_count -= 1;
            return Some(Ok(IndexedReadEvent::Message { header, data }));
        }
        // we're out of message indexes, we need to load a chunk.
        // if we're out of chunks, we're done.
        if self.cur_chunk_index >= self.chunk_indexes.len() {
            return None;
        }
        chunk_request(
            &self.chunk_indexes[self.cur_chunk_index],
            self.record_length_limit,
            self.validate_chunk_crcs,
        )
    }

    /// Call to insert a chunk into this reader. `offset` and `chunk_data` must be the file offset
    /// and the bytes that an [`IndexedReadEvent::ReadChunkRequest`] asks for. By default, that is
    /// all of the chunk's compressed data. With [`IndexedReaderOptions::validate_chunk_crcs`], it
    /// is the chunk record from its opcode to the end of its compressed data.
    /// Chunk contents can be inserted into this reader in a different order than they are requested
    /// from `next_event`. Inserting the same chunk contents twice will result in an error.
    pub fn insert_chunk_record_data(&mut self, offset: u64, chunk_data: &[u8]) -> McapResult<()> {
        let chunk_indexes = &self.chunk_indexes[self.cur_chunk_index..];
        // linear search through our chunk indexes to figure out which one it is. In the common case,
        // the first chunk index will be right.
        let Some((i, chunk_index, length)) =
            chunk_indexes
                .iter()
                .enumerate()
                .find_map(|(i, chunk_index)| {
                    let (start, length) =
                        chunk_request_range(chunk_index, self.validate_chunk_crcs)?;
                    (start == offset).then_some((i, chunk_index, length))
                })
        else {
            return Err(McapError::UnexpectedChunkDataInserted);
        };
        if chunk_data.len() != length {
            return Err(McapError::UnexpectedChunkDataInserted);
        }
        let (crc, compressed_data) = if self.validate_chunk_crcs {
            split_chunk_record(chunk_index, chunk_data)?
        } else {
            (0, chunk_data)
        };
        let uncompressed_size = chunk_index.uncompressed_size as usize;
        let data_start = chunk_index
            .compressed_data_offset()
            .expect("chunk data offset checked in new()");
        let slot_idx = find_or_make_chunk_slot(&mut self.chunk_slots, data_start);

        let decompressors = unpoisoned(&mut self.decompressors);
        let slot = &mut self.chunk_slots[slot_idx];
        let compression = chunk_index.compression.as_str();
        if compression.is_empty() {
            if compressed_data.len() != uncompressed_size {
                return Err(McapError::DecompressionError(format!(
                    "uncompressed chunk size mismatch: expected {uncompressed_size}, got {}",
                    compressed_data.len()
                )));
            }
            // The length is already known to equal uncompressed_size, so copy the data in
            // directly rather than resize()-ing (which zero-fills the buffer first) and then
            // overwriting every byte.
            slot.buf.clear();
            slot.buf.extend_from_slice(compressed_data);
        } else {
            decompressors.decompress_chunk(
                compression,
                compressed_data,
                &mut slot.buf,
                uncompressed_size,
            )?;
        }
        // A CRC of zero means that the writer did not record one.
        if crc != 0 {
            let calculated = crc32fast::hash(&slot.buf);
            if calculated != crc {
                return Err(McapError::BadChunkCrc {
                    saved: crc,
                    calculated,
                });
            }
        }
        // index the current chunk slot
        // before starting, check if all existing message indexes have been exhausted and clear them
        // to re-use space in `self.message_indexes`. This is the common case, since most MCAPs do
        // not have overlapping chunks.
        if self.cur_message_index >= self.message_indexes.len() {
            self.cur_message_index = 0;
            self.message_indexes.clear();
        }
        // load new indexes into `self.message_indexes`
        let indexes_before = self.message_indexes.len();
        let message_count = index_messages(
            slot_idx,
            &self.chunk_slots,
            self.order,
            &self.filter,
            &mut self.message_indexes,
            self.cur_message_index,
            self.record_length_limit,
        )
        // Drop the messages found before the error. Their slot counts as free, so the next chunk
        // would overwrite it.
        .inspect_err(|_| self.message_indexes.truncate(indexes_before))?;
        self.chunk_slots[slot_idx].message_count = message_count;
        // If there is more dead space at the front of `self.message_indexes` than the
        // set of new message indexes, compact the message index array now.
        if message_count < (self.cur_message_index) {
            self.message_indexes.drain(0..self.cur_message_index);
            self.cur_message_index = 0;
        }
        // Now we need to remove the corresponding chunk index. In the common case, where
        // the caller has inserted the next-needed chunk, we can just increment the start index. In other
        // cases, we remove the chunk index, which is O(n).
        if i == 0 {
            self.cur_chunk_index += 1;
        } else {
            self.chunk_indexes.remove(self.cur_chunk_index + i);
        }
        Ok(())
    }

    // determine whether the chunk referred to by `chunk_index` should be loaded before the message
    // referred to by `message_index` is yielded.
    fn yield_chunk_first(&self, chunk_index: &ChunkIndex, message_index: &MessageIndex) -> bool {
        // Whether the chunk is earlier in the file than the message, which breaks log time ties.
        let chunk_is_earlier = || {
            let chunk_slot = &self.chunk_slots[message_index.chunk_slot_idx];
            let data_offset = chunk_index
                .compressed_data_offset()
                .expect("chunk data start offset checked in new()");
            data_offset < chunk_slot.data_start
        };
        let log_time = message_index.log_time;
        match self.order {
            ReadOrder::File => chunk_is_earlier(),
            ReadOrder::LogTime => {
                let start = chunk_index.message_start_time;
                start < log_time || (start == log_time && chunk_is_earlier())
            }
            ReadOrder::ReverseLogTime => {
                let end = chunk_index.message_end_time;
                end > log_time || (end == log_time && !chunk_is_earlier())
            }
        }
    }
}

struct Filter {
    // log time bounds, with the deprecated fields already folded in
    bounds: LogTimeBounds,
    // If Some, only channels with these IDs will be yielded
    channel_ids: Option<BTreeSet<u16>>,
}

/// A lower bound on message log times.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum LowerBound {
    /// No lower bound.
    #[default]
    Unbounded,
    /// Inclusive: log times at or after this time.
    At(u64),
    /// Exclusive: log times strictly after this time.
    After(u64),
}

/// An upper bound on message log times.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum UpperBound {
    /// No upper bound.
    #[default]
    Unbounded,
    /// Inclusive: log times at or before this time.
    At(u64),
    /// Exclusive: log times strictly before this time.
    Before(u64),
}

/// The log-time range of an [`IndexedReaderOptions`], with each bound kept as provided.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LogTimeBounds {
    /// The lower bound.
    pub lower: LowerBound,
    /// The upper bound.
    pub upper: UpperBound,
}

impl LogTimeBounds {
    fn lower_bound_includes(&self, log_time: u64) -> bool {
        match self.lower {
            LowerBound::Unbounded => true,
            LowerBound::At(start) => log_time >= start,
            LowerBound::After(start) => log_time > start,
        }
    }

    fn upper_bound_includes(&self, log_time: u64) -> bool {
        match self.upper {
            UpperBound::Unbounded => true,
            UpperBound::At(end) => log_time <= end,
            UpperBound::Before(end) => log_time < end,
        }
    }

    /// Whether a message logged at `log_time` falls inside the range.
    fn includes_log_time(&self, log_time: u64) -> bool {
        self.lower_bound_includes(log_time) && self.upper_bound_includes(log_time)
    }

    /// Whether any log time in the closed interval `[first, last]` falls inside the range.
    fn overlaps_log_times(&self, first: u64, last: u64) -> bool {
        self.lower_bound_includes(last) && self.upper_bound_includes(first)
    }

    /// Whether the upper bound lies strictly below the lower bound. An empty range such as
    /// `starting_at(5).ending_before(5)` is not crossed. The comparison is done in `u128` so
    /// that `u64::MAX + 1` is representable: a lower bound that admits nothing sits there, and
    /// so does an upper bound that rejects nothing.
    fn is_crossed(&self) -> bool {
        let first_included: u128 = match self.lower {
            LowerBound::Unbounded => return false,
            LowerBound::At(start) => start.into(),
            LowerBound::After(start) => u128::from(start) + 1,
        };
        let first_excluded: u128 = match self.upper {
            UpperBound::Unbounded => u128::from(u64::MAX) + 1,
            UpperBound::Before(end) => end.into(),
            UpperBound::At(end) => u128::from(end) + 1,
        };
        first_included > first_excluded
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub enum ReadOrder {
    /// Yield messages in order of message.log_time. For messages with equal log times, the message
    /// earlier in the underlying file will be yielded first.
    #[default]
    LogTime,
    /// Yield messages in reverse message.log_time order. For messages with equal log times, the
    /// message later in the underlying file will be yielded first.
    ReverseLogTime,
    /// Yield messages in the order they are present in the file.
    File,
}

#[derive(Default, Clone)]
pub struct IndexedReaderOptions {
    /// If Some, only messages with a log time greater or equal to this value will be yielded.
    ///
    /// A lower bound in [`Self::bounds`] takes precedence over this field.
    #[deprecated(
        since = "0.26.0",
        note = "use the starting_at (same inclusive behavior) or starting_after builder instead"
    )]
    pub start: Option<u64>,
    /// If Some, only messages with a log time less than this value will be yielded.
    ///
    /// An upper bound in [`Self::bounds`] takes precedence over this field.
    #[deprecated(
        since = "0.26.0",
        note = "use the ending_before (same exclusive behavior) or ending_at builder instead"
    )]
    pub end: Option<u64>,
    /// The log-time bounds, normally set through [`Self::starting_at`],
    /// [`Self::starting_after`], [`Self::ending_at`] and [`Self::ending_before`]. A bound set
    /// here takes precedence over the deprecated [`Self::start`]/[`Self::end`] fields.
    pub bounds: LogTimeBounds,
    /// The order in which to yield messages. Defaults to log-time order.
    pub order: ReadOrder,
    /// If Some, only messages on channels with topics contained in this set will be yielded.
    /// See [`Self::include_topics`](Self::include_topics()) for files with an incomplete summary.
    pub include_topics: Option<BTreeSet<String>>,
    /// If Some(limit), the reader will return an error on any record with length > `limit`. The
    /// reader will also return an error on any chunk record where the compressed OR decompressed
    /// length are > `limit`.
    pub record_length_limit: Option<usize>,
    /// Enables chunk CRC validation. The reader checks each chunk that it loads before yielding any
    /// messages from it. Chunks written without a CRC are not checked. Defaults to false.
    ///
    /// This changes the range in each [`IndexedReadEvent::ReadChunkRequest`]: it starts at the chunk
    /// record instead of at its compressed data. Insert exactly the range that the event asks for.
    pub validate_chunk_crcs: bool,
}

impl IndexedReaderOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure the reader to yield messages in the specified order (defaults to log-time order).
    pub fn with_order(mut self, order: ReadOrder) -> Self {
        self.order = order;
        self
    }

    /// Configure the reader to yield only messages from topics matching this set of strings.
    /// By default, all topics will be yielded.
    ///
    /// Topics are matched against the channels in the [`Summary`](crate::Summary) given to the
    /// reader. Messages on a channel that it does not contain are not yielded. The summary may lack
    /// a channel if a chunk index has no
    /// [`message_index_offsets`](crate::records::ChunkIndex::message_index_offsets), or has a key
    /// there that is not in [`Summary::channels`](crate::Summary::channels). The topic of such a
    /// channel is recorded only in the data section, so read the file with
    /// [`MessageReader`](super::MessageReader), which yields each message with its channel, and
    /// filter by topic there.
    pub fn include_topics<T: IntoIterator<Item = impl Into<String>>>(mut self, topics: T) -> Self {
        self.include_topics = Some(topics.into_iter().map(|p| p.into()).collect());
        self
    }

    /// Configure the reader to yield only messages with log time on or after this time
    /// (inclusive lower bound).
    ///
    /// Setting a start bound replaces any previously-set start bound.
    pub fn starting_at(mut self, start: u64) -> Self {
        self.bounds.lower = LowerBound::At(start);
        self
    }

    /// Configure the reader to yield only messages with log time strictly after this time
    /// (exclusive lower bound).
    ///
    /// `starting_after(u64::MAX)` matches nothing: a valid empty query on its own or with
    /// `ending_at(u64::MAX)`, a crossed range with any other end bound. Setting a start bound
    /// replaces any previously-set start bound.
    pub fn starting_after(mut self, start: u64) -> Self {
        self.bounds.lower = LowerBound::After(start);
        self
    }

    /// Configure the reader to yield only messages with log time on or before this time
    /// (inclusive upper bound).
    ///
    /// `ending_at(u64::MAX)` means no upper bound. Setting an end bound replaces any
    /// previously-set end bound.
    pub fn ending_at(mut self, end: u64) -> Self {
        self.bounds.upper = UpperBound::At(end);
        self
    }

    /// Configure the reader to yield only messages with log time strictly before this time
    /// (exclusive upper bound).
    ///
    /// Setting an end bound replaces any previously-set end bound.
    pub fn ending_before(mut self, end: u64) -> Self {
        self.bounds.upper = UpperBound::Before(end);
        self
    }

    /// Whether a message logged at `log_time` falls inside the configured time range,
    /// with the deprecated `start`/`end` fields folded in.
    #[cfg(test)]
    fn includes_log_time(&self, log_time: u64) -> bool {
        self.log_time_bounds().includes_log_time(log_time)
    }

    /// Whether any log time in the closed interval `[first, last]` falls inside the configured
    /// time range, with the deprecated `start`/`end` fields folded in.
    #[cfg(test)]
    fn overlaps_log_times(&self, first: u64, last: u64) -> bool {
        self.log_time_bounds().overlaps_log_times(first, last)
    }

    /// [`Self::bounds`] with the deprecated `start`/`end` fields folded in. Each deprecated
    /// field applies only when its side of `bounds` is unbounded.
    fn log_time_bounds(&self) -> LogTimeBounds {
        let mut bounds = self.bounds;
        #[allow(deprecated)]
        let (deprecated_start, deprecated_end) = (self.start, self.end);
        if let (LowerBound::Unbounded, Some(start)) = (bounds.lower, deprecated_start) {
            bounds.lower = LowerBound::At(start);
        }
        if let (UpperBound::Unbounded, Some(end)) = (bounds.upper, deprecated_end) {
            bounds.upper = UpperBound::Before(end);
        }
        bounds
    }

    /// Configure the reader to yield only messages with log time on or after this time.
    #[deprecated(since = "0.26.0", note = "use starting_at instead")]
    pub fn log_time_on_or_after(self, start: u64) -> Self {
        self.starting_at(start)
    }

    /// Configure the reader to yield only messages with log time before this time.
    #[deprecated(since = "0.26.0", note = "use ending_before instead")]
    pub fn log_time_before(self, end: u64) -> Self {
        self.ending_before(end)
    }

    /// Configure the reader to return an error on any record with length > `limit`. The
    /// reader will also return an error on any chunk record where the compressed OR decompressed
    /// length are > `limit`.
    pub fn with_record_length_limit(mut self, limit: usize) -> Self {
        self.record_length_limit = Some(limit);
        self
    }

    /// Configure whether the reader validates chunk CRCs. See [`Self::validate_chunk_crcs`].
    pub fn with_validate_chunk_crcs(mut self, validate_chunk_crcs: bool) -> Self {
        self.validate_chunk_crcs = validate_chunk_crcs;
        self
    }
}

/// Reaches the decompressors through `&mut`, which does not lock. The mutex is never locked, so
/// it cannot be poisoned; the fallback only keeps the type signature honest.
fn unpoisoned(decompressors: &mut Mutex<Decompressors>) -> &mut Decompressors {
    decompressors
        .get_mut()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Insert indexes into `message_indexes` for every message in this chunk that matches the filter
/// criteria.
fn index_messages(
    chunk_slot_idx: usize,
    chunk_slots: &[ChunkSlot],
    order: ReadOrder,
    filter: &Filter,
    message_indexes: &mut Vec<MessageIndex>,
    cur_message_index: usize,
    record_length_limit: Option<usize>,
) -> McapResult<usize> {
    let mut offset = 0usize;
    // sorting_required tracks whether the set of message indexes will need to be sorted after loading them.
    // If there are any unread indexes in `message_indexes` before we begin loading
    // the new chunk, they will need to be sorted with the new messages from the new chunk.
    // If not, and we also don't detect any out-of-order messages within the chunk, we skip sorting.
    let mut sorting_required = !message_indexes.is_empty();
    let mut latest_timestamp = 0;
    let new_message_index_start = message_indexes.len();
    let chunk_data = &chunk_slots[chunk_slot_idx].buf[..];
    while offset < chunk_data.len() {
        let buf = &chunk_data[offset..];
        let Some((&[opcode], buf)) = buf.split_first_chunk() else {
            return Err(McapError::UnexpectedEoc);
        };
        let Some((&len_buf, buf)) = buf.split_first_chunk() else {
            return Err(McapError::UnexpectedEoc);
        };
        let len = u64::from_le_bytes(len_buf);
        let len =
            check_len(len, record_length_limit).ok_or(McapError::RecordTooLarge { opcode, len })?;
        if buf.len() < len {
            return Err(McapError::UnexpectedEoc);
        }
        let record_data = &buf[..len];
        let next_offset = offset + 9 // opcode + record length
            + len;
        if opcode != op::MESSAGE {
            offset = next_offset;
            continue;
        }
        let msg = MessageHeader::read_le(&mut std::io::Cursor::new(record_data))?;
        if !filter.bounds.includes_log_time(msg.log_time) {
            offset = next_offset;
            continue;
        }
        if filter
            .channel_ids
            .as_ref()
            .is_some_and(|ids| !ids.contains(&msg.channel_id))
        {
            offset = next_offset;
            continue;
        }
        if !sorting_required && !matches!(order, ReadOrder::File) {
            sorting_required = msg.log_time < latest_timestamp;
        }
        latest_timestamp = latest_timestamp.max(msg.log_time);
        message_indexes.push(MessageIndex {
            chunk_slot_idx,
            log_time: msg.log_time,
            offset,
        });
        offset = next_offset
    }
    match order {
        ReadOrder::File => {
            // in file order, message indexes only need sorting if the caller has loaded chunks
            // out-of-order.
            if sorting_required {
                let unread_message_indexes = &mut message_indexes[cur_message_index..];
                unread_message_indexes.sort_by_key(|index| {
                    (chunk_slots[index.chunk_slot_idx].data_start, index.offset)
                });
            }
        }
        ReadOrder::LogTime => {
            if sorting_required {
                let unread_message_indexes = &mut message_indexes[cur_message_index..];
                unread_message_indexes.sort_by_key(|index| {
                    (
                        index.log_time,
                        chunk_slots[index.chunk_slot_idx].data_start,
                        index.offset,
                    )
                });
            }
        }
        ReadOrder::ReverseLogTime => {
            // first, reverse the order of the new message indexes. This removes the need to sort
            // in the common case, where all messages are already in log-time order.
            let new_message_indexes = &mut message_indexes[new_message_index_start..];
            new_message_indexes.reverse();
            if sorting_required {
                let unread_message_indexes = &mut message_indexes[cur_message_index..];
                unread_message_indexes.sort_by_key(|index| {
                    Reverse((
                        index.log_time,
                        chunk_slots[index.chunk_slot_idx].data_start,
                        index.offset,
                    ))
                });
            }
        }
    }
    Ok(message_indexes.len() - new_message_index_start)
}

/// Finds a free chunk slot or creates a new one if none are available, and returns its index.
fn find_or_make_chunk_slot(chunk_slots: &mut Vec<ChunkSlot>, data_start: u64) -> usize {
    for (i, slot) in chunk_slots.iter_mut().enumerate() {
        if slot.message_count == 0 {
            slot.data_start = data_start;
            slot.buf.clear();
            return i;
        }
    }
    let idx = chunk_slots.len();
    chunk_slots.push(ChunkSlot {
        message_count: 0,
        data_start,
        buf: Vec::new(),
    });
    idx
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn make_mcap(compression: Option<crate::Compression>, chunks: &[&[(u16, u64)]]) -> Vec<u8> {
        make_mcap_with(crate::WriteOptions::new().compression(compression), chunks)
    }

    /// Like `make_mcap`, but writes with `options`. Each slice in `chunks` is flushed as its own
    /// chunk.
    fn make_mcap_with(options: crate::WriteOptions, chunks: &[&[(u16, u64)]]) -> Vec<u8> {
        let mut writer = options
            .chunk_size(None)
            .create(std::io::Cursor::new(Vec::new()))
            .expect("could not make the writer");
        let mut sequence = 0;
        for chunk in chunks.iter() {
            for &(id, log_time) in chunk.iter() {
                writer
                    .write(&crate::Message {
                        channel: std::sync::Arc::new(crate::Channel {
                            id,
                            topic: if id % 2 == 0 {
                                "even".into()
                            } else {
                                "odd".into()
                            },
                            schema: None,
                            message_encoding: "ros1msg".into(),
                            metadata: BTreeMap::new(),
                        }),
                        sequence,
                        log_time,
                        publish_time: log_time,
                        data: std::borrow::Cow::Owned(vec![1, 2, 3]),
                    })
                    .expect("failed write");
                sequence += 1;
            }
            writer.flush().expect("failed to flush chunk");
        }
        writer.finish().expect("failed on finish");
        writer.into_inner().into_inner()
    }

    #[test]
    fn test_uncompressed_chunk_size_mismatch_errors() {
        let mcap = make_mcap(None, &[&[(1, 10)]]);
        let mut summary = crate::Summary::read(&mcap)
            .expect("summary reading should succeed")
            .expect("there should be a summary");
        // For an uncompressed chunk the writer sets compressed_size == uncompressed_size.
        // Make the declared uncompressed size disagree with the chunk data length.
        for ci in summary.chunk_indexes.iter_mut() {
            ci.uncompressed_size += 1;
        }
        let mut reader = IndexedReader::new(&summary).expect("reader construction should not fail");
        let mut saw_request = false;
        while let Some(event) = reader.next_event() {
            match event.expect("indexed reader failed") {
                IndexedReadEvent::ReadChunkRequest { offset, length } => {
                    saw_request = true;
                    let chunk_data = &mcap[offset as usize..][..length];
                    let result = reader.insert_chunk_record_data(offset, chunk_data);
                    assert!(matches!(result, Err(McapError::DecompressionError(_))));
                    break;
                }
                IndexedReadEvent::Message { .. } => {}
            }
        }
        assert!(saw_request, "expected a chunk read request");
    }

    /// Asks a new reader for its first chunk and inserts it.
    fn insert_first_chunk(
        mcap: &[u8],
        summary: &crate::Summary,
        validate_chunk_crcs: bool,
    ) -> McapResult<()> {
        let options = IndexedReaderOptions::new().with_validate_chunk_crcs(validate_chunk_crcs);
        let mut reader = IndexedReader::new_with_options(summary, options)?;
        match reader.next_event().expect("expected a chunk request")? {
            IndexedReadEvent::ReadChunkRequest { offset, length } => {
                reader.insert_chunk_record_data(offset, &mcap[offset as usize..][..length])
            }
            IndexedReadEvent::Message { .. } => panic!("expected a chunk request"),
        }
    }

    fn test_chunk_crc(compression: Option<crate::Compression>) {
        const CRC_OFFSET: usize = 1 + 8 + 8 + 8 + 8;
        let mut mcap = make_mcap(compression, &[&[(1, 10)]]);
        let summary = crate::Summary::read(&mcap).unwrap().unwrap();
        let crc_start = summary.chunk_indexes[0].chunk_start_offset as usize + CRC_OFFSET;
        let crc_bytes = crc_start..crc_start + 4;
        assert_ne!(mcap[crc_bytes.clone()], [0; 4], "expected a recorded CRC");
        insert_first_chunk(&mcap, &summary, true).expect("the CRC should match");

        mcap[crc_start] ^= 1;
        let result = insert_first_chunk(&mcap, &summary, true);
        assert!(
            matches!(result, Err(McapError::BadChunkCrc { .. })),
            "{result:?}"
        );
        insert_first_chunk(&mcap, &summary, false).expect("the CRC should not be checked");

        mcap[crc_bytes].fill(0);
        insert_first_chunk(&mcap, &summary, true).expect("a zero CRC should not be checked");
    }

    #[test]
    fn test_uncompressed_chunk_crc() {
        test_chunk_crc(None);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_chunk_crc() {
        test_chunk_crc(Some(crate::Compression::Zstd));
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_lz4_chunk_crc() {
        test_chunk_crc(Some(crate::Compression::Lz4));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_chunk_header_disagreeing_with_the_index_is_an_error() {
        let mcap = make_mcap(Some(crate::Compression::Zstd), &[&[(1, 10)]]);
        let summary = crate::Summary::read(&mcap).unwrap().unwrap();
        let chunk_start = summary.chunk_indexes[0].chunk_start_offset as usize;
        for (field, offset) in [
            ("opcode", 0),
            ("uncompressed size", 25),
            ("compression length", 40),
            ("compression", 41),
            ("compressed size", 45),
        ] {
            let mut mcap = mcap.clone();
            mcap[chunk_start + offset] ^= 0xff;
            let result = insert_first_chunk(&mcap, &summary, true);
            assert!(
                matches!(result, Err(McapError::BadIndex)),
                "{field}: {result:?}"
            );
            insert_first_chunk(&mcap, &summary, false).expect("the header should not be read");
        }
    }

    #[test]
    fn a_chunk_that_fails_to_insert_leaves_no_messages_behind() {
        // The chunks overlap, so the second is inserted while the first has an unread message.
        let mcap = make_mcap(None, &[&[(1, 10), (1, 30)], &[(1, 20), (1, 40)]]);
        let summary = crate::Summary::read(&mcap).unwrap().unwrap();
        let mut reader = IndexedReader::new(&summary).unwrap();
        let mut failed = BTreeSet::new();
        let mut log_times = Vec::new();
        while let Some(event) = reader.next_event() {
            match event.unwrap() {
                IndexedReadEvent::ReadChunkRequest { offset, length } => {
                    let chunk = &mcap[offset as usize..][..length];
                    if failed.insert(offset) {
                        // The last message claims to run past the chunk. The one before it is good.
                        let mut bad_chunk = chunk.to_vec();
                        let last_message = length - (9 + 22 + 3); // prefix, header, data
                        bad_chunk[last_message + 1] += 1;
                        let err = reader.insert_chunk_record_data(offset, &bad_chunk);
                        assert!(matches!(err, Err(McapError::UnexpectedEoc)), "{err:?}");
                    } else {
                        // The reader asks again for a chunk that failed.
                        reader.insert_chunk_record_data(offset, chunk).unwrap();
                    }
                }
                IndexedReadEvent::Message { header, .. } => log_times.push(header.log_time),
            }
        }
        assert_eq!(failed.len(), 2);
        assert_eq!(log_times, [10, 20, 30, 40]);
    }

    fn read_mcap(options: IndexedReaderOptions, mcap: &[u8]) -> Vec<(u16, u64)> {
        let summary = crate::Summary::read(mcap)
            .expect("summary reading should succeed")
            .expect("there should be a summary");
        let mut reader = IndexedReader::new_with_options(&summary, options)
            .expect("reader construction should not fail");
        let mut found = Vec::new();
        let mut iterations = 0;
        while let Some(event) = reader.next_event() {
            match event.expect("indexed reader failed") {
                IndexedReadEvent::ReadChunkRequest { offset, length } => {
                    let chunk_data = &mcap[offset as usize..][..length];
                    reader
                        .insert_chunk_record_data(offset, chunk_data)
                        .expect("failed to insert");
                }
                IndexedReadEvent::Message { header, .. } => {
                    found.push((header.channel_id, header.log_time));
                }
            }
            iterations += 1;
            if iterations > 100000 {
                panic!("too many iterations");
            }
        }
        found
    }

    /// Simulate a reader that always inserts chunks in the order they appear in the file.
    /// This lets readers iterate in log-time order over non-seekable sources, with a bit of
    /// extra buffering of chunks inside the reader.
    fn read_mcap_noseek(options: IndexedReaderOptions, mcap: &[u8]) -> Vec<(u16, u64)> {
        let summary = crate::Summary::read(mcap)
            .expect("summary reading should succeed")
            .expect("there should be a summary");
        let mut indexed_reader = IndexedReader::new_with_options(&summary, options)
            .expect("reader construction should not fail");
        let mut my_chunk_indexes = summary.chunk_indexes.clone();
        my_chunk_indexes.sort_by_key(|chunk_index| Reverse(chunk_index.chunk_start_offset));

        let mut found = Vec::new();
        let mut cur_chunk_index = 0;
        let mut iterations = 0;
        loop {
            iterations += 1;
            if iterations > 100000 {
                panic!("too many iterations");
            }
            // first check if the indexed reader is out of messages
            match indexed_reader.next_event() {
                None => return found,
                Some(Ok(IndexedReadEvent::Message { header, .. })) => {
                    found.push((header.channel_id, header.log_time));
                }
                Some(Err(err)) => panic!("indexed reader failed: {err}"),
                Some(Ok(IndexedReadEvent::ReadChunkRequest { .. })) => {
                    let chunk_index = &my_chunk_indexes[cur_chunk_index];
                    let offset = chunk_index
                        .compressed_data_offset()
                        .expect("chunk data start offset checked in new()");
                    let len = chunk_index.compressed_size as usize;
                    let chunk_buf = &mcap[offset as usize..][..len];
                    indexed_reader
                        .insert_chunk_record_data(offset, chunk_buf)
                        .expect("insert failed");
                    cur_chunk_index += 1;
                }
            };
        }
    }

    fn test_read_order(chunks: &[&[(u16, u64)]]) {
        let mcap = make_mcap(None, chunks);
        for order in [
            ReadOrder::LogTime,
            ReadOrder::ReverseLogTime,
            ReadOrder::File,
        ] {
            let mut expected: Vec<(u16, u64)> = chunks.iter().cloned().flatten().cloned().collect();
            match order {
                ReadOrder::File => {}
                // stable-sort in log time order, so that file order is preserved for equal values
                ReadOrder::LogTime => expected.sort_by_key(|(_, log_time)| *log_time),
                // stable-sort in log time order, then reverse to preserve reverse-file order for
                // equal values
                ReadOrder::ReverseLogTime => {
                    expected.sort_by_key(|(_, log_time)| *log_time);
                    expected.reverse();
                }
            }
            let found = read_mcap(IndexedReaderOptions::new().with_order(order), &mcap);
            assert_eq!(&found, &expected, "(seeking) order: {order:?}");
            let options = IndexedReaderOptions::new()
                .with_order(order)
                .with_validate_chunk_crcs(true);
            let found = read_mcap(options, &mcap);
            assert_eq!(&found, &expected, "(validating) order: {order:?}");
            let found_noseek =
                read_mcap_noseek(IndexedReaderOptions::new().with_order(order), &mcap);
            assert_eq!(&found_noseek, &expected, "(no seeking) order: {order:?}");
        }
    }
    #[test]
    fn test_simple_order() {
        test_read_order(&[
            &[(0, 1), (0, 2), (0, 3)],
            &[(0, 4), (0, 5), (0, 6)],
            &[(0, 7), (0, 8), (0, 9)],
        ]);
    }
    #[test]
    fn test_overlapping_chunks() {
        test_read_order(&[
            &[(0, 2), (0, 4), (0, 6)],
            &[(1, 1), (1, 3), (1, 5)],
            &[(2, 5), (2, 7), (2, 9)],
        ]);
    }

    #[test]
    fn test_in_chunk_disorder() {
        test_read_order(&[
            &[(0, 4), (0, 2), (0, 6)],
            &[(1, 5), (1, 3), (1, 1)],
            &[(2, 9), (2, 8), (2, 7)],
        ]);
    }
    #[test]
    fn test_continuing_overlap() {
        test_read_order(&[
            &[(0, 1), (0, 10)],
            &[(1, 2), (1, 3)],
            &[(2, 4), (2, 5)],
            &[(3, 6), (3, 7)],
            &[(4, 8), (4, 9)],
        ]);
    }

    #[test]
    fn test_equal_log_times_across_chunks() {
        // The first chunk in the file starts at a log time that the second chunk also contains,
        // so it must be loaded before the second chunk's message at that time is yielded.
        test_read_order(&[&[(0, 10), (0, 20)], &[(1, 1), (1, 10), (1, 30)]]);
    }
    #[test]
    fn test_equal_log_times_across_chunks_reversed() {
        // As above for reverse order: the second chunk ends at a log time inside the first.
        test_read_order(&[&[(0, 1), (0, 10), (0, 20)], &[(1, 2), (1, 10)]]);
    }

    #[test]
    fn test_time_range_filter() {
        let mcap = make_mcap(None, &[&[(0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (0, 6)]]);
        let messages = read_mcap_noseek(
            IndexedReaderOptions::new().starting_at(3).ending_before(6),
            &mcap,
        );
        assert_eq!(&messages, &[(0, 3), (0, 4), (0, 5)])
    }
    #[test]
    fn test_explicit_time_range_bounds() {
        let mcap = make_mcap(None, &[&[(0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (0, 6)]]);
        // Inclusive end includes the boundary message.
        let messages = read_mcap_noseek(
            IndexedReaderOptions::new().starting_at(3).ending_at(5),
            &mcap,
        );
        assert_eq!(&messages, &[(0, 3), (0, 4), (0, 5)]);
        // Exclusive start excludes the boundary message.
        let messages = read_mcap_noseek(
            IndexedReaderOptions::new().starting_after(3).ending_at(5),
            &mcap,
        );
        assert_eq!(&messages, &[(0, 4), (0, 5)]);
        // Equal inclusive bounds select the single matching log time.
        let messages = read_mcap_noseek(
            IndexedReaderOptions::new().starting_at(3).ending_at(3),
            &mcap,
        );
        assert_eq!(&messages, &[(0, 3)]);
        // The membership predicates evaluate the bounds exactly as provided.
        let options = IndexedReaderOptions::new().starting_after(3).ending_at(5);
        assert!(!options.includes_log_time(3));
        assert!(options.includes_log_time(4));
        assert!(options.includes_log_time(5));
        assert!(!options.includes_log_time(6));
        // A chunk overlaps the range if any log time in its closed span does.
        assert!(!options.overlaps_log_times(1, 3));
        assert!(options.overlaps_log_times(1, 4));
        assert!(options.overlaps_log_times(5, 9));
        assert!(!options.overlaps_log_times(6, 9));
        // ending_at(u64::MAX) means no upper bound.
        let messages = read_mcap_noseek(IndexedReaderOptions::new().ending_at(u64::MAX), &mcap);
        assert_eq!(&messages, &[(0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (0, 6)]);
    }
    #[test]
    fn test_max_timestamp_bound() {
        // A message logged at u64::MAX is included by default and by ending_at(u64::MAX).
        let mcap = make_mcap(None, &[&[(0, 3), (0, u64::MAX)]]);
        let messages = read_mcap_noseek(IndexedReaderOptions::new(), &mcap);
        assert_eq!(&messages, &[(0, 3), (0, u64::MAX)]);
        let messages = read_mcap_noseek(IndexedReaderOptions::new().ending_at(u64::MAX), &mcap);
        assert_eq!(&messages, &[(0, 3), (0, u64::MAX)]);
        // starting_after(u64::MAX) matches nothing and is not an error.
        let options = IndexedReaderOptions::new().starting_after(u64::MAX);
        assert!(!options.includes_log_time(u64::MAX));
        assert!(!options.overlaps_log_times(0, u64::MAX));
        let messages = read_mcap_noseek(options, &mcap);
        assert!(messages.is_empty());
        // With an end bound that also reaches u64::MAX it is still an empty query.
        let options = IndexedReaderOptions::new()
            .starting_after(u64::MAX)
            .ending_at(u64::MAX);
        let messages = read_mcap_noseek(options, &mcap);
        assert!(messages.is_empty());
        // An end bound that stops short of u64::MAX makes the range crossed, as it does for
        // an inclusive lower bound at u64::MAX.
        let summary = crate::Summary::read(&mcap).unwrap().unwrap();
        for options in [
            IndexedReaderOptions::new()
                .starting_after(u64::MAX)
                .ending_at(5),
            IndexedReaderOptions::new()
                .starting_after(u64::MAX)
                .ending_before(5),
            IndexedReaderOptions::new()
                .starting_at(u64::MAX)
                .ending_at(5),
        ] {
            let result = IndexedReader::new_with_options(&summary, options);
            assert!(matches!(result, Err(McapError::EndBeforeStart)));
        }
        // A later lower bound replaces the empty range.
        let options = IndexedReaderOptions::new()
            .starting_after(u64::MAX)
            .starting_at(3);
        assert!(options.includes_log_time(3));
        let messages = read_mcap_noseek(options, &mcap);
        assert_eq!(&messages, &[(0, 3), (0, u64::MAX)]);
        // starting_after below the maximum keeps its normal exclusive behavior.
        let messages = read_mcap_noseek(IndexedReaderOptions::new().starting_after(3), &mcap);
        assert_eq!(&messages, &[(0, u64::MAX)]);
    }
    #[test]
    fn test_time_range_bounds_with_duplicate_log_times() {
        // The three messages at log time 3 span three chunks.
        let mcap = make_mcap(None, &[&[(0, 2), (0, 3)], &[(0, 3)], &[(0, 3), (0, 4)]]);
        for order in [
            ReadOrder::File,
            ReadOrder::LogTime,
            ReadOrder::ReverseLogTime,
        ] {
            let read = |options: IndexedReaderOptions| read_mcap(options.with_order(order), &mcap);
            // Equal inclusive bounds keep every message at that log time, across chunks.
            assert_eq!(
                &read(IndexedReaderOptions::new().starting_at(3).ending_at(3)),
                &[(0, 3), (0, 3), (0, 3)]
            );
            // The exclusive spellings drop every one of them.
            assert_eq!(
                &read(IndexedReaderOptions::new().starting_after(3)),
                &[(0, 4)]
            );
            assert_eq!(
                &read(IndexedReaderOptions::new().ending_before(3)),
                &[(0, 2)]
            );
        }
    }
    #[test]
    fn test_crossed_time_range_errors() {
        let mcap = make_mcap(None, &[&[(0, 1), (0, 2), (0, 3)]]);
        let summary = crate::Summary::read(&mcap).unwrap().unwrap();
        // A strictly crossed range is a caller error.
        let result = IndexedReader::new_with_options(
            &summary,
            IndexedReaderOptions::new().starting_at(10).ending_before(5),
        );
        assert!(matches!(result, Err(McapError::EndBeforeStart)));
        // The deprecated fields resolve through the same check.
        #[allow(deprecated)]
        let options = {
            let mut options = IndexedReaderOptions::new();
            options.start = Some(10);
            options.end = Some(5);
            options
        };
        let result = IndexedReader::new_with_options(&summary, options);
        assert!(matches!(result, Err(McapError::EndBeforeStart)));
        // An empty range is not an error, whichever spelling produces it.
        let messages = read_mcap_noseek(
            IndexedReaderOptions::new().starting_at(5).ending_before(5),
            &mcap,
        );
        assert!(messages.is_empty());
        let messages = read_mcap_noseek(
            IndexedReaderOptions::new().starting_at(5).ending_at(4),
            &mcap,
        );
        assert!(messages.is_empty());
        let result = IndexedReader::new_with_options(
            &summary,
            IndexedReaderOptions::new().starting_at(6).ending_at(4),
        );
        assert!(matches!(result, Err(McapError::EndBeforeStart)));
    }
    #[test]
    #[allow(deprecated)]
    fn test_deprecated_time_range_names_unchanged() {
        // The deprecated builder methods must keep their exact historical behavior.
        let mcap = make_mcap(None, &[&[(0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (0, 6)]]);
        let messages = read_mcap_noseek(
            IndexedReaderOptions::new()
                .log_time_on_or_after(3)
                .log_time_before(5),
            &mcap,
        );
        assert_eq!(&messages, &[(0, 3), (0, 4)])
    }
    #[test]
    #[allow(deprecated)]
    fn test_deprecated_time_range_fields_unchanged() {
        // The deprecated start/end fields must keep their exact historical behavior.
        let mcap = make_mcap(None, &[&[(0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (0, 6)]]);
        let mut options = IndexedReaderOptions::new();
        options.start = Some(3);
        options.end = Some(5);
        assert!(!options.includes_log_time(2));
        assert!(options.includes_log_time(3));
        assert!(options.includes_log_time(4));
        assert!(!options.includes_log_time(5));
        let messages = read_mcap_noseek(options, &mcap);
        assert_eq!(&messages, &[(0, 3), (0, 4)]);
    }
    #[test]
    fn test_struct_literal_bounds() {
        // The bounds can be set directly, as when building the options with a struct literal.
        let mcap = make_mcap(None, &[&[(0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (0, 6)]]);
        let options = IndexedReaderOptions {
            bounds: LogTimeBounds {
                lower: LowerBound::After(2),
                upper: UpperBound::At(4),
            },
            ..Default::default()
        };
        assert_eq!(
            options.bounds,
            IndexedReaderOptions::new()
                .starting_after(2)
                .ending_at(4)
                .bounds
        );
        let messages = read_mcap_noseek(options, &mcap);
        assert_eq!(&messages, &[(0, 3), (0, 4)]);
    }
    #[test]
    #[allow(deprecated)]
    fn test_builder_bounds_take_precedence_over_deprecated_fields() {
        let mcap = make_mcap(None, &[&[(0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (0, 6)]]);
        // A builder-set bound wins over the deprecated field on its side.
        let mut options = IndexedReaderOptions::new();
        options.start = Some(1);
        options.end = Some(6);
        let options = options.starting_at(3).ending_before(5);
        let messages = read_mcap_noseek(options, &mcap);
        assert_eq!(&messages, &[(0, 3), (0, 4)]);
        // ending_at(u64::MAX) also wins over the deprecated end field.
        let mcap = make_mcap(None, &[&[(0, 3), (0, u64::MAX)]]);
        let mut options = IndexedReaderOptions::new();
        options.end = Some(4);
        let options = options.ending_at(u64::MAX);
        assert!(options.includes_log_time(u64::MAX));
        let messages = read_mcap_noseek(options, &mcap);
        assert_eq!(&messages, &[(0, 3), (0, u64::MAX)]);
    }
    #[test]
    fn test_compression() {
        let compressions = [
            None,
            #[cfg(feature = "lz4")]
            Some(crate::Compression::Lz4),
            #[cfg(feature = "zstd")]
            Some(crate::Compression::Zstd),
        ];
        for compression in compressions {
            let mcap = make_mcap(compression, &[&[(0, 1), (0, 2)], &[(0, 3), (0, 4)]]);
            let messages = read_mcap_noseek(IndexedReaderOptions::new(), &mcap);
            assert_eq!(
                &messages,
                &[(0, 1), (0, 2), (0, 3), (0, 4)],
                "decompression with {compression:?}"
            )
        }
    }

    #[test]
    fn test_channel_filter() {
        let mcap = make_mcap(None, &[&[(0, 1), (1, 2), (2, 3), (1, 4), (0, 5), (1, 6)]]);
        let messages =
            read_mcap_noseek(IndexedReaderOptions::new().include_topics(["even"]), &mcap);
        assert_eq!(&messages, &[(0, 1), (2, 3), (0, 5)])
    }

    #[test]
    fn test_channel_filter_with_no_matching_topics() {
        // A topic filter that matches no channel in the file must yield no messages, rather than
        // being treated as "no filter".
        let mcap = make_mcap(None, &[&[(0, 1), (1, 2)], &[(2, 3), (1, 4)]]);
        for options in [
            IndexedReaderOptions::new().include_topics(["missing"]),
            IndexedReaderOptions::new().include_topics(Vec::<String>::new()),
        ] {
            assert_eq!(read_mcap(options.clone(), &mcap), &[]);
            assert_eq!(read_mcap_noseek(options, &mcap), &[]);
        }
    }

    #[test]
    fn test_channel_filter_without_message_indexes() {
        // Without message indexes the chunk index cannot say which channels a chunk holds, so a
        // topic query must still read the chunk.
        let options = crate::WriteOptions::new().emit_message_indexes(false);
        let mcap = make_mcap_with(options, &[&[(0, 1), (0, 2)]]);
        let messages = read_mcap(IndexedReaderOptions::new().include_topics(["even"]), &mcap);
        assert_eq!(&messages, &[(0, 1), (0, 2)]);

        // A filter that matches no channel cannot match any message, so no chunk is requested.
        let summary = crate::Summary::read(&mcap).unwrap().unwrap();
        let options = IndexedReaderOptions::new().include_topics(["missing"]);
        let mut reader = IndexedReader::new_with_options(&summary, options).unwrap();
        assert!(reader.next_event().is_none());
    }

    #[test]
    fn test_record_length_limit() {
        let mcap = make_mcap(None, &[&[(0, 1), (1, 2)]]);
        let summary = crate::Summary::read(&mcap)
            .expect("summary reading should succeed")
            .expect("there should be a summary");
        // should discover chunks are too large from the indexes
        let result = IndexedReader::new_with_options(
            &summary,
            IndexedReaderOptions::default().with_record_length_limit(2),
        );
        assert!(matches!(result, Err(McapError::ChunkTooLarge(_))));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_against_fixtures() {
        use crate::sans_io::{SummaryReadEvent, SummaryReader};
        use std::io::{Read, Seek};

        let path = "tests/data/compressed.mcap";
        let count = 826;
        let block_sizes = [None, Some(16 * 1024), Some(1024), Some(128)];
        let mut buffer = Vec::new();
        for &block_size in block_sizes.iter() {
            let mut file = std::fs::File::open(path).expect("could not open file");
            let summary = {
                let mut reader = SummaryReader::new();
                while let Some(event) = reader.next_event() {
                    match event.expect("failed to get next summary read event") {
                        SummaryReadEvent::SeekRequest(pos) => {
                            reader.notify_seeked(file.seek(pos).expect("seek failed"));
                        }
                        SummaryReadEvent::ReadRequest(n) => {
                            let n = match block_size {
                                Some(block_size) => block_size,
                                None => n,
                            };
                            let read = file.read(reader.insert(n)).expect("read failed");
                            reader.notify_read(read);
                        }
                    }
                }
                reader.finish().expect("file should contain a summary")
            };
            let mut reader = IndexedReader::new(&summary).expect("failed to construct summary");
            let mut messages = Vec::new();
            while let Some(event) = reader.next_event() {
                match event.expect("failed to read next event") {
                    IndexedReadEvent::ReadChunkRequest { offset, length } => {
                        file.seek(std::io::SeekFrom::Start(offset))
                            .expect("failed seek");
                        buffer.resize(length, 0);
                        file.read_exact(&mut buffer).expect("failed read");
                        reader
                            .insert_chunk_record_data(offset, &buffer)
                            .expect("failed on insert");
                    }
                    IndexedReadEvent::Message { header, .. } => {
                        messages.push(header.log_time);
                    }
                }
            }
            assert_eq!(
                messages.len(),
                count,
                "wrong message count for fixture {path}"
            );
            let mut last_log_time = 0u64;
            for &log_time in messages.iter() {
                assert!(log_time >= last_log_time, "out-of-order for fixture {path}");
                last_log_time = log_time;
            }
        }
    }
}

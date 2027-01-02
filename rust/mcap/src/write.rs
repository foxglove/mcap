//! Write MCAP files

use std::{
    borrow::Cow,
    collections::{btree_map::Entry, BTreeMap, HashMap},
    io::{self, prelude::*, Cursor, SeekFrom},
    mem::{size_of, take},
    sync::Arc,
};

use bimap::BiHashMap;
use binrw::prelude::*;
use byteorder::{WriteBytesExt, LE};
use enumset::{EnumSet, EnumSetType};
#[cfg(feature = "zstd")]
use zraw::Operation as _;
#[cfg(feature = "zstd")]
use zstd::stream::{raw as zraw, zio};

// A zstd compression context kept alive across chunks so a new chunk can reuse its worker
// thread pool via `Operation::reinit()` instead of spawning `compression_threads` new OS
// threads every time a chunk starts. `()` when the zstd feature is off, so the reuse
// plumbing below compiles (and does nothing) regardless of feature flags.
#[cfg(feature = "zstd")]
type ReusableZstdEncoder = Option<zraw::Encoder<'static>>;
#[cfg(not(feature = "zstd"))]
type ReusableZstdEncoder = ();

// Bundles the zstd-only inputs to `ChunkWriter::new` into one parameter, instead of two
// separate `#[cfg(feature = "zstd")]` arguments, to stay under clippy's too_many_arguments.
#[cfg(feature = "zstd")]
struct ZstdChunkState {
    compression_threads: u32,
    reused_encoder: ReusableZstdEncoder,
}

use crate::{
    chunk_sink::{ChunkMode, ChunkSink},
    io_utils::CountingCrcWriter,
    records::{self, op, AttachmentHeader, AttachmentIndex, MessageHeader, Record},
    Attachment, Channel, Compression, McapError, McapResult, Message, Schema, Summary, MAGIC,
};

// re-export to help with linear writing
pub use binrw::io::NoSeek;

pub use records::Metadata;

enum WriteMode<W: Write + Seek> {
    Raw(CountingCrcWriter<W>),
    Chunk(ChunkWriter<W>),
    Attachment(AttachmentWriter<CountingCrcWriter<W>>),
    /// A write to the underlying stream failed. The stream is kept so that
    /// [`Writer::into_inner`] can still hand it back.
    Failed(W),
}

impl<W: Write + Seek> WriteMode<W> {
    /// Peels away all the layers of the writer to get the underlying stream.
    fn into_inner(self) -> W {
        match self {
            WriteMode::Raw(w) => w.finalize().0,
            WriteMode::Attachment(w) => w.writer.finalize().0.finalize().0,
            WriteMode::Chunk(w) => w.compressor.finalize().0.into_inner().finalize().0.inner,
            WriteMode::Failed(w) => w,
        }
    }
}

#[derive(EnumSetType, Debug)]
pub enum PrivateRecordOptions {
    /// If set and chunking is enabled, the private record will be written into a chunk. Otherwise, the record will be written directly to the file.
    IncludeInChunks,
}

fn op_and_len<W: Write>(w: &mut W, op: u8, len: u64) -> io::Result<()> {
    w.write_u8(op)?;
    w.write_u64::<LE>(len)?;
    Ok(())
}

fn write_record<W: Write>(mut w: &mut W, r: &Record) -> io::Result<()> {
    // Annoying: our stream isn't Seek if we're writing to a compressed chunk stream,
    // so we need an intermediate buffer.
    macro_rules! record {
        ($op:expr, $b:ident) => {{
            let mut rec_buf = Vec::new();
            Cursor::new(&mut rec_buf).write_le($b).unwrap();

            op_and_len(w, $op, rec_buf.len() as _)?;
            w.write_all(&rec_buf)?;
        }};
    }

    match r {
        Record::Header(h) => record!(op::HEADER, h),
        Record::Footer(_) => {
            unreachable!("Footer handles its own serialization because its CRC is self-referencing")
        }
        Record::Schema { header, data } => {
            let mut header_buf = Vec::new();
            Cursor::new(&mut header_buf).write_le(header).unwrap();

            op_and_len(
                w,
                op::SCHEMA,
                (header_buf.len() + size_of::<u32>() + data.len()) as _,
            )?;
            w.write_all(&header_buf)?;
            w.write_u32::<LE>(data.len() as u32)?;
            w.write_all(data)?;
        }
        Record::Channel(c) => record!(op::CHANNEL, c),
        Record::Message { header, data } => {
            let header_len = header.serialized_len();
            op_and_len(w, op::MESSAGE, header_len + data.len() as u64)?;
            NoSeek::new(&mut w)
                .write_le(header)
                .map_err(io::Error::other)?;
            w.write_all(data)?;
        }
        Record::Chunk { .. } => {
            unreachable!("Chunks handle their own serialization due to seeking shenanigans")
        }
        Record::MessageIndex(_) => {
            unreachable!("MessageIndexes handle their own serialization to recycle the buffer between indexes")
        }
        Record::ChunkIndex(c) => record!(op::CHUNK_INDEX, c),
        Record::Attachment { .. } => {
            unreachable!("Attachments handle their own serialization to handle large files")
        }
        Record::AttachmentIndex(ai) => record!(op::ATTACHMENT_INDEX, ai),
        Record::Statistics(s) => record!(op::STATISTICS, s),
        Record::Metadata(m) => record!(op::METADATA, m),
        Record::MetadataIndex(mi) => record!(op::METADATA_INDEX, mi),
        Record::SummaryOffset(so) => record!(op::SUMMARY_OFFSET, so),
        Record::DataEnd(eod) => record!(op::DATA_END, eod),
        Record::Unknown { opcode, data } => {
            let len = data.len();
            let op = *opcode;
            op_and_len(w, op, len as u64)?;
            w.write_all(data)?;
        }
    };
    Ok(())
}

#[derive(Debug, Clone)]
pub struct WriteOptions {
    compression: Option<Compression>,
    profile: String,
    library: String,
    chunk_size: Option<u64>,
    use_chunks: bool,
    disable_seeking: bool,
    emit_statistics: bool,
    emit_summary_offsets: bool,
    emit_message_indexes: bool,
    emit_chunk_indexes: bool,
    emit_attachment_indexes: bool,
    emit_metadata_indexes: bool,
    repeat_channels: bool,
    repeat_schemas: bool,
    calculate_chunk_crcs: bool,
    calculate_data_section_crc: bool,
    calculate_summary_section_crc: bool,
    calculate_attachment_crcs: bool,
    #[cfg(any(feature = "zstd", feature = "lz4"))]
    compression_level: u32,
    #[cfg(feature = "zstd")]
    compression_threads: u32,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            #[cfg(feature = "zstd")]
            compression: Some(Compression::Zstd),
            #[cfg(not(feature = "zstd"))]
            compression: None,
            profile: String::new(),
            library: crate::LIBRARY_IDENTIFIER.to_string(),
            chunk_size: Some(Self::DEFAULT_CHUNK_SIZE),
            use_chunks: true,
            disable_seeking: false,
            emit_statistics: true,
            emit_summary_offsets: true,
            emit_message_indexes: true,
            emit_chunk_indexes: true,
            emit_attachment_indexes: true,
            emit_metadata_indexes: true,
            repeat_channels: true,
            repeat_schemas: true,
            calculate_chunk_crcs: true,
            calculate_data_section_crc: true,
            calculate_summary_section_crc: true,
            calculate_attachment_crcs: true,
            #[cfg(any(feature = "zstd", feature = "lz4"))]
            compression_level: 0,
            #[cfg(feature = "zstd")]
            compression_threads: num_cpus::get_physical() as u32,
        }
    }
}

impl WriteOptions {
    /// Default target uncompressed chunk size used by [`WriteOptions`].
    pub const DEFAULT_CHUNK_SIZE: u64 = 1024 * 1024;

    pub fn new() -> Self {
        Self::default()
    }

    /// Specifies the compression that should be used on chunks.
    pub fn compression(self, compression: Option<Compression>) -> Self {
        Self {
            compression,
            ..self
        }
    }

    /// Specifies the profile that should be written to the MCAP Header record.
    pub fn profile<S: Into<String>>(self, profile: S) -> Self {
        Self {
            profile: profile.into(),
            ..self
        }
    }

    /// Specifies the library that should be written to the MCAP Header record.
    ///
    /// This is a free-form string that can be used to identify the library that wrote the file.
    /// It is not used for any other purpose.
    pub fn library<S: Into<String>>(self, library: S) -> Self {
        Self {
            library: library.into(),
            ..self
        }
    }

    /// Specifies the target uncompressed size of each chunk.
    ///
    /// Messages will be written to chunks until the uncompressed chunk is larger than the
    /// target chunk size, at which point the chunk will be closed and a new one started.
    /// If `None`, chunks will not be automatically closed and the user must call `flush()` to
    /// begin a new chunk.
    pub fn chunk_size(self, chunk_size: Option<u64>) -> Self {
        Self { chunk_size, ..self }
    }

    /// Specifies whether to use chunks for storing messages.
    ///
    /// If `false`, messages will be written directly to the data section of the file.
    /// This prevents using compression or indexing, but may be useful on small embedded systems
    /// that cannot afford the memory overhead of storing chunk metadata for the entire recording.
    ///
    /// Note that it's often useful to post-process a non-chunked file using `mcap recover` to add
    /// indexes for efficient processing.
    pub fn use_chunks(self, use_chunks: bool) -> Self {
        Self { use_chunks, ..self }
    }

    /// Specifies whether the writer should seek or not.
    ///
    /// Setting `true` will allow you to use [`NoSeek`] on the destination writer to support
    /// writing to a stream that does not support [`Seek`].
    ///
    /// By default the writer will seek the output to avoid buffering in memory. Seeking is an
    /// optimization and should only be disabled if the output is using [`NoSeek`].
    pub fn disable_seeking(mut self, disable_seeking: bool) -> Self {
        self.disable_seeking = disable_seeking;
        self
    }

    /// Specifies in whether to write any records to the [summary
    /// section](https://mcap.dev/spec#summary-section).
    ///
    /// If you want only want to include specific record types in the summary section, call this
    /// method with `false` and then enable the records you want. This ensures that no unwanted
    /// summary records will be written if the format changes in the future.
    ///
    /// Note that this does *not* control whether [summary offset
    /// records](https://mcap.dev/spec#summary-offset-op0x0e) are written, because they
    /// are not part of the [summary section](https://mcap.dev/spec#summary-section).
    pub fn emit_summary_records(mut self, value: bool) -> Self {
        self.emit_statistics = value;
        self.emit_chunk_indexes = value;
        self.emit_attachment_indexes = value;
        self.emit_metadata_indexes = value;
        self.repeat_channels = value;
        self.repeat_schemas = value;
        self
    }

    /// Specifies whether to write [summary offset
    /// records](https://mcap.dev/spec#summary-offset-op0x0e). This is on by default.
    pub fn emit_summary_offsets(mut self, emit_summary_offsets: bool) -> Self {
        self.emit_summary_offsets = emit_summary_offsets;
        self
    }

    /// Specifies whether to write a [statistics record](https://mcap.dev/spec#statistics-op0x0b) in
    /// the [summary section](https://mcap.dev/spec#summary-section). This is on by default.
    pub fn emit_statistics(mut self, emit_statistics: bool) -> Self {
        self.emit_statistics = emit_statistics;
        self
    }

    /// Specifies whether to write [message index
    /// records](https://mcap.dev/spec#message-index-op0x07) after each chunk. This is on by
    /// default.
    pub fn emit_message_indexes(mut self, emit_message_indexes: bool) -> Self {
        self.emit_message_indexes = emit_message_indexes;
        self
    }

    /// Specifies whether to write [chunk index records](https://mcap.dev/spec#chunk-index-op0x08)
    /// in the [summary section](https://mcap.dev/spec#summary-section). This is on by default.
    pub fn emit_chunk_indexes(mut self, emit_chunk_indexes: bool) -> Self {
        self.emit_chunk_indexes = emit_chunk_indexes;
        self
    }

    /// Specifies whether to write [attachment index
    /// records](https://mcap.dev/spec#attachment-index-op0x0a) in the [summary
    /// section](https://mcap.dev/spec#summary-section). This is on by default.
    pub fn emit_attachment_indexes(mut self, emit_attachment_indexes: bool) -> Self {
        self.emit_attachment_indexes = emit_attachment_indexes;
        self
    }

    /// Specifies whether to write [metadata index
    /// records](https://mcap.dev/spec#metadata-index-op0x0d) in the [summary
    /// section](https://mcap.dev/spec#summary-section). This is on by default.
    pub fn emit_metadata_indexes(mut self, emit_metadata_indexes: bool) -> Self {
        self.emit_metadata_indexes = emit_metadata_indexes;
        self
    }

    /// Specifies whether to repeat each [channel record](https://mcap.dev/spec#channel-op0x04) from
    /// the [data section](https://mcap.dev/spec#data-section) in the [summary
    /// section](https://mcap.dev/spec#summary-section). This is on by default.
    pub fn repeat_channels(mut self, repeat_channels: bool) -> Self {
        self.repeat_channels = repeat_channels;
        self
    }

    /// Specifies whether to repeat each [schema record](https://mcap.dev/spec#schema-op0x03) from
    /// the [data section](https://mcap.dev/spec#data-section) in the [summary
    /// section](https://mcap.dev/spec#summary-section). This is on by default.
    pub fn repeat_schemas(mut self, repeat_schemas: bool) -> Self {
        self.repeat_schemas = repeat_schemas;
        self
    }

    /// Specifies the compression level to use. A value of zero instructs the
    /// compressor to use the default compression level.
    #[cfg(any(feature = "zstd", feature = "lz4"))]
    pub fn compression_level(mut self, compression_level: u32) -> Self {
        self.compression_level = compression_level;
        self
    }

    /// Specifies how many threads to use for compression. A value of zero
    /// disables multithreaded compression. The default number of threads
    /// is equal to the number of physical CPUs.
    #[cfg(feature = "zstd")]
    pub fn compression_threads(mut self, compression_threads: u32) -> Self {
        self.compression_threads = compression_threads;
        self
    }

    /// Creates a [`Writer`] which writes to `w` using the given options
    pub fn create<W: Write + Seek>(self, w: W) -> McapResult<Writer<W>> {
        Writer::with_options(w, self)
    }

    /// Specifies whether to calculate and write CRCs for chunk records. This is on by default.
    pub fn calculate_chunk_crcs(mut self, calculate_chunk_crcs: bool) -> Self {
        self.calculate_chunk_crcs = calculate_chunk_crcs;
        self
    }

    /// Specifies whether to calculate and write a data section CRC into the DataEnd record. This is on by default.
    pub fn calculate_data_section_crc(mut self, calculate_data_section_crc: bool) -> Self {
        self.calculate_data_section_crc = calculate_data_section_crc;
        self
    }

    /// Specifies whether to calculate and write a summary section CRC into the Footer record. This is on by default.
    pub fn calculate_summary_section_crc(mut self, calculate_summary_section_crc: bool) -> Self {
        self.calculate_summary_section_crc = calculate_summary_section_crc;
        self
    }

    /// Specifies whether to calculate and write a CRC for attachments. This is on by default.
    pub fn calculate_attachment_crcs(mut self, calculate_attachment_crcs: bool) -> Self {
        self.calculate_attachment_crcs = calculate_attachment_crcs;
        self
    }
}

#[derive(Hash, PartialEq, Eq, Debug)]
struct ChannelContent<'a> {
    topic: Cow<'a, str>,
    schema_id: u16,
    message_encoding: Cow<'a, str>,
    metadata: Cow<'a, BTreeMap<String, String>>,
}

impl ChannelContent<'_> {
    fn into_owned(self) -> ChannelContent<'static> {
        ChannelContent {
            topic: Cow::Owned(self.topic.into_owned()),
            schema_id: self.schema_id,
            message_encoding: Cow::Owned(self.message_encoding.into_owned()),
            metadata: Cow::Owned(self.metadata.into_owned()),
        }
    }
}

#[derive(Hash, PartialEq, Eq, Debug)]
struct SchemaContent<'a> {
    name: Cow<'a, str>,
    encoding: Cow<'a, str>,
    data: Cow<'a, [u8]>,
}

impl SchemaContent<'_> {
    fn into_owned(self) -> SchemaContent<'static> {
        SchemaContent {
            name: Cow::Owned(self.name.into_owned()),
            encoding: Cow::Owned(self.encoding.into_owned()),
            data: Cow::Owned(self.data.into_owned()),
        }
    }
}

/// Writes an MCAP file to the given [writer](Write).
///
/// Users should call [`finish()`](Self::finish) to flush the stream
/// and check for errors when done; otherwise the result will be unwrapped on drop.
pub struct Writer<W: Write + Seek> {
    writer: Option<WriteMode<W>>,
    finished_summary: Option<Summary>,
    chunk_mode: ChunkMode,
    options: WriteOptions,
    // Maps all unique channel content to its "canonical" or first written ID.
    canonical_channels: BiHashMap<ChannelContent<'static>, u16>,
    // Maps all written IDs of channels to the canonical ID for their content.
    all_channel_ids: BTreeMap<u16, u16>,
    // Maps all unique schema content to its "canonical" or first written ID.
    canonical_schemas: BiHashMap<SchemaContent<'static>, u16>,
    // Maps all written IDs of schemas to the canonical ID for their content.
    all_schema_ids: BTreeMap<u16, u16>,
    next_schema_id: u16,
    next_channel_id: u16,
    chunk_indexes: Vec<records::ChunkIndex>,
    attachment_count: u32,
    attachment_indexes: Vec<records::AttachmentIndex>,
    metadata_count: u32,
    metadata_indexes: Vec<records::MetadataIndex>,
    /// Message start and end time, or None if there are no messages yet.
    message_bounds: Option<(u64, u64)>,
    channel_message_counts: BTreeMap<u16, u64>,
    reusable_zstd_encoder: ReusableZstdEncoder,
}

impl<W: Write + Seek> Writer<W> {
    /// Create a new MCAP [`Writer`] using the provided seeking writer.
    pub fn new(writer: W) -> McapResult<Self> {
        Self::with_options(writer, WriteOptions::default())
    }

    /// Create a new MCAP [`Writer`] using the provided seeking writer and [`WriteOptions`].
    pub fn with_options(writer: W, opts: WriteOptions) -> McapResult<Self> {
        let mut writer = CountingCrcWriter::new(writer, opts.calculate_data_section_crc);
        writer.write_all(MAGIC)?;

        write_record(
            &mut writer,
            &Record::Header(records::Header {
                profile: opts.profile.clone(),
                library: opts.library.clone(),
            }),
        )?;

        // If both the `use_chunks` and `disable_seeking` options are enabled set the chunk
        // mode and pre-allocate the buffer. Checking both avoids allocating the temporary buffer
        // if seeking is disabled but chunking is not.
        let chunk_mode = if opts.use_chunks && opts.disable_seeking {
            let buffer_size = opts.chunk_size.unwrap_or_default();

            let buffer = Vec::with_capacity(
                buffer_size
                    .try_into()
                    .map_err(|_| McapError::ChunkBufferTooLarge(buffer_size))?,
            );

            ChunkMode::Buffered { buffer }
        } else {
            ChunkMode::Direct
        };

        Ok(Self {
            writer: Some(WriteMode::Raw(writer)),
            finished_summary: None,
            options: opts,
            chunk_mode,
            canonical_schemas: Default::default(),
            canonical_channels: Default::default(),
            all_channel_ids: Default::default(),
            all_schema_ids: Default::default(),
            next_channel_id: 1,
            next_schema_id: 1,
            chunk_indexes: Default::default(),
            attachment_count: 0,
            attachment_indexes: Default::default(),
            metadata_count: 0,
            metadata_indexes: Default::default(),
            message_bounds: None,
            channel_message_counts: BTreeMap::new(),
            reusable_zstd_encoder: Default::default(),
        })
    }

    /// Adds a schema, returning its ID. If a schema with the same content has been added already,
    /// its ID is returned.
    ///
    /// * `name`: an identifier for the schema.
    /// * `encoding`: Describes the schema format.  The [well-known schema
    ///   encodings](https://mcap.dev/spec/registry#well-known-schema-encodings) are preferred. An
    ///   empty string indicates no schema is available.
    /// * `data`: The serialized schema content. If `encoding` is an empty string, `data` should
    ///   have zero length.
    pub fn add_schema(&mut self, name: &str, encoding: &str, data: &[u8]) -> McapResult<u16> {
        let content = SchemaContent {
            name: name.into(),
            encoding: encoding.into(),
            data: data.into(),
        };
        if let Some(&id) = self.canonical_schemas.get_by_left(&content) {
            return Ok(id);
        }
        while self.all_schema_ids.contains_key(&self.next_schema_id) {
            if self.next_schema_id == u16::MAX {
                return Err(McapError::TooManySchemas);
            }
            self.next_schema_id += 1;
        }
        let id = self.next_schema_id;
        self.next_schema_id = self.next_schema_id.saturating_add(1);
        self.write_schema(Schema {
            id,
            name: name.into(),
            encoding: encoding.into(),
            data: Cow::Owned(data.into()),
        })?;
        self.canonical_schemas
            .insert_no_overwrite(content.into_owned(), id)
            .expect("neither schema ID or content should be present in canonical_schemas");
        assert!(self.all_schema_ids.insert(id, id).is_none());
        Ok(id)
    }

    /// Adds a schema with an explicit ID.
    ///
    /// Unlike [`Self::add_schema`], this method does not coalesce away schema records with
    /// duplicate content. This is useful when preserving distinct schema IDs from an input file
    /// is required, even if multiple schemas share identical name/encoding/data.
    ///
    /// Adding an explicit ID does not advance the internal allocator used by
    /// [`Self::add_schema`]. Automatically allocated IDs continue to use the first available
    /// schema ID.
    ///
    /// If a schema with the same ID is already known:
    /// - returns `Ok(id)` if its content matches
    /// - returns [`McapError::ConflictingSchemas`] if its content differs
    ///
    /// Schema ID 0 is not valid and returns [`McapError::InvalidSchemaId`].
    ///
    /// When mixing this API with [`Self::add_schema`], whichever ID is canonical for a given
    /// schema content tuple is returned by `add_schema`. So if a schema content is first
    /// registered via `add_schema_with_id(9000, ...)`, a later `add_schema(...)` with the same
    /// content returns `9000`.
    pub fn add_schema_with_id(
        &mut self,
        id: u16,
        name: &str,
        encoding: &str,
        data: &[u8],
    ) -> McapResult<u16> {
        if id == 0 {
            return Err(McapError::InvalidSchemaId);
        }

        let content = SchemaContent {
            name: Cow::Borrowed(name),
            encoding: Cow::Borrowed(encoding),
            data: Cow::Borrowed(data),
        };

        if let Some(existing_canonical_id) = self.all_schema_ids.get(&id).copied() {
            let Some(current_canonical_id) = self.canonical_schemas.get_by_left(&content).copied()
            else {
                return Err(McapError::ConflictingSchemas(name.into()));
            };
            if existing_canonical_id != current_canonical_id {
                return Err(McapError::ConflictingSchemas(name.into()));
            }
            return Ok(id);
        }

        self.write_schema(Schema {
            id,
            name: name.into(),
            encoding: encoding.into(),
            data: Cow::Owned(data.into()),
        })?;

        if let Some(canonical_id) = self.canonical_schemas.get_by_left(&content).copied() {
            self.all_schema_ids.insert(id, canonical_id);
        } else {
            self.canonical_schemas
                .insert_no_overwrite(content.into_owned(), id)
                .expect("neither content nor new ID should be present in canonical_schemas");
            self.all_schema_ids.insert(id, id);
        }

        Ok(id)
    }

    /// Write a schema record into the MCAP.
    fn write_schema(&mut self, schema: Schema) -> McapResult<()> {
        let record = Record::Schema {
            header: records::SchemaHeader {
                id: schema.id,
                name: schema.name,
                encoding: schema.encoding,
            },
            data: schema.data,
        };
        if self.options.use_chunks {
            self.write_in_chunk(|c| c.write_record(&record))
        } else {
            self.write_raw(|w| Ok(write_record(w, &record)?))
        }
    }

    /// Adds a channel, returning its ID. If a channel with equivalent content was added previously,
    /// its ID is returned.
    ///
    /// Useful with subsequent calls to [`write_to_known_channel()`](Self::write_to_known_channel).
    ///
    /// * `schema_id`: a schema_id returned from [`Self::add_schema`], or 0 if the channel has no
    ///   schema.
    /// * `topic`: The topic name.
    /// * `message_encoding`: Encoding for messages on this channel. The [well-known message
    ///   encodings](https://mcap.dev/spec/registry#well-known-message-encodings) are preferred.
    ///  * `metadata`: Metadata about this channel.
    pub fn add_channel(
        &mut self,
        schema_id: u16,
        topic: &str,
        message_encoding: &str,
        metadata: &BTreeMap<String, String>,
    ) -> McapResult<u16> {
        let content = ChannelContent {
            topic: Cow::Borrowed(topic),
            schema_id,
            message_encoding: Cow::Borrowed(message_encoding),
            metadata: Cow::Borrowed(metadata),
        };
        if let Some(&id) = self.canonical_channels.get_by_left(&content) {
            return Ok(id);
        }
        if schema_id != 0 && !self.all_schema_ids.contains_key(&schema_id) {
            return Err(McapError::UnknownSchema(topic.into(), schema_id));
        }

        while self.all_channel_ids.contains_key(&self.next_channel_id) {
            if self.next_channel_id == u16::MAX {
                return Err(McapError::TooManyChannels);
            }
            self.next_channel_id += 1;
        }
        let id = self.next_channel_id;
        self.next_channel_id = self.next_channel_id.saturating_add(1);
        self.write_channel(records::Channel {
            id,
            schema_id,
            topic: topic.into(),
            message_encoding: message_encoding.into(),
            metadata: metadata.clone(),
        })?;
        self.canonical_channels
            .insert_no_overwrite(content.into_owned(), id)
            .expect("neither content nor new ID should be present in canonical_channels");
        assert!(self.all_channel_ids.insert(id, id).is_none());
        Ok(id)
    }

    /// Adds a channel with an explicit ID.
    ///
    /// Unlike [`Self::add_channel`], this method does not coalesce away channel records with
    /// duplicate content. This is useful when preserving distinct channel IDs from an input file
    /// is required, even if multiple channels share identical topic/schema/encoding/metadata.
    ///
    /// Adding an explicit ID does not advance the internal allocator used by
    /// [`Self::add_channel`]. Automatically allocated IDs continue to use the first available
    /// channel ID.
    ///
    /// If a channel with the same ID is already known:
    /// - returns `Ok(id)` if its content matches
    /// - returns [`McapError::ConflictingChannels`] if its content differs
    ///
    /// Channel ID 0 is accepted.
    ///
    /// When mixing this API with [`Self::add_channel`], whichever ID is canonical for a given
    /// channel content tuple is returned by `add_channel`. So if a channel content is first
    /// registered via `add_channel_with_id(9000, ...)`, a later `add_channel(...)` with the same
    /// content returns `9000`.
    pub fn add_channel_with_id(
        &mut self,
        id: u16,
        schema_id: u16,
        topic: &str,
        message_encoding: &str,
        metadata: &BTreeMap<String, String>,
    ) -> McapResult<u16> {
        if schema_id != 0 && !self.all_schema_ids.contains_key(&schema_id) {
            return Err(McapError::UnknownSchema(topic.into(), schema_id));
        }

        let content = ChannelContent {
            topic: Cow::Borrowed(topic),
            schema_id,
            message_encoding: Cow::Borrowed(message_encoding),
            metadata: Cow::Borrowed(metadata),
        };

        if let Some(existing_canonical_id) = self.all_channel_ids.get(&id).copied() {
            let Some(current_canonical_id) = self.canonical_channels.get_by_left(&content).copied()
            else {
                return Err(McapError::ConflictingChannels(topic.into()));
            };
            if existing_canonical_id != current_canonical_id {
                return Err(McapError::ConflictingChannels(topic.into()));
            }
            return Ok(id);
        }

        self.write_channel(records::Channel {
            id,
            schema_id,
            topic: topic.into(),
            message_encoding: message_encoding.into(),
            metadata: metadata.clone(),
        })?;

        if let Some(canonical_id) = self.canonical_channels.get_by_left(&content).copied() {
            self.all_channel_ids.insert(id, canonical_id);
        } else {
            self.canonical_channels
                .insert_no_overwrite(content.into_owned(), id)
                .expect("neither content nor new ID should be present in canonical_channels");
            self.all_channel_ids.insert(id, id);
        }

        Ok(id)
    }

    /// Write a channel record into the MCAP.
    fn write_channel(&mut self, channel: records::Channel) -> McapResult<()> {
        let record = Record::Channel(channel);
        if self.options.use_chunks {
            self.write_in_chunk(|c| c.write_record(&record))
        } else {
            self.write_raw(|w| Ok(write_record(w, &record)?))
        }
    }

    /// Write the given message, adding its channel (and schema) the first time its channel ID is
    /// seen. The provided channel ID and schema ID will be used as IDs in the resulting MCAP.
    ///
    /// If the channel ID is already known from an earlier `write`, [`Self::add_channel`], or
    /// [`Self::add_channel_with_id`], the message is written to that channel without comparing its
    /// channel or schema content. When combining sources whose IDs may collide, remap them to
    /// distinct IDs before writing.
    ///
    /// Returns [`McapError::ConflictingSchemas`] if a new channel's schema ID is already used by a
    /// schema with different content.
    pub fn write(&mut self, message: &Message) -> McapResult<()> {
        if !self.all_channel_ids.contains_key(&message.channel.id) {
            self.add_message_channel(&message.channel)?;
        }
        let header = MessageHeader {
            channel_id: message.channel.id,
            sequence: message.sequence,
            log_time: message.log_time,
            publish_time: message.publish_time,
        };
        self.write_to_known_channel(&header, &message.data)
    }

    /// Adds a channel whose ID is not yet known, and its schema if the schema ID is also new.
    fn add_message_channel(&mut self, channel: &Channel) -> McapResult<()> {
        if let Some(schema) = channel.schema.as_ref() {
            let content = SchemaContent {
                name: Cow::Borrowed(&schema.name),
                encoding: Cow::Borrowed(&schema.encoding),
                data: Cow::Borrowed(&schema.data),
            };
            let canonical_schema_id = self.canonical_schemas.get_by_left(&content);
            match self.all_schema_ids.entry(schema.id) {
                Entry::Occupied(other) => {
                    // ensure that this message schema does not conflict with the existing one's content
                    if canonical_schema_id != Some(other.get()) {
                        return Err(McapError::ConflictingSchemas(schema.name.clone()));
                    }
                }
                Entry::Vacant(entry) => {
                    // no previous schema has been written with this ID, but one may have with the same content.
                    // this is OK.
                    if let Some(canonical_schema_id) = canonical_schema_id {
                        entry.insert(*canonical_schema_id);
                    } else {
                        self.canonical_schemas.insert_no_overwrite(content.into_owned(), schema.id).expect(
                            "all right values in canonical_schemas should correspond to a key in all_schema_ids");
                        entry.insert(schema.id);
                    }
                    self.write_schema(schema.as_ref().clone())?;
                }
            }
        }
        let schema_id = channel.schema.as_ref().map(|s| s.id).unwrap_or(0);
        let channel_content = ChannelContent {
            topic: Cow::Borrowed(&channel.topic),
            schema_id,
            message_encoding: Cow::Borrowed(&channel.message_encoding),
            metadata: Cow::Borrowed(&channel.metadata),
        };
        self.write_channel(records::Channel {
            id: channel.id,
            schema_id,
            topic: channel.topic.clone(),
            message_encoding: channel.message_encoding.clone(),
            metadata: channel.metadata.clone(),
        })?;
        // Identical content may already be registered under another ID; this ID then maps to it.
        let canonical_channel_id = match self.canonical_channels.get_by_left(&channel_content) {
            Some(&id) => id,
            None => {
                self.canonical_channels
                    .insert_no_overwrite(channel_content.into_owned(), channel.id)
                    .expect("a channel ID absent from all_channel_ids is not canonical");
                channel.id
            }
        };
        self.all_channel_ids
            .insert(channel.id, canonical_channel_id);
        Ok(())
    }

    /// Write a message to an added channel, given its ID.
    ///
    /// This skips hash lookups of the channel and schema if you already added them.
    pub fn write_to_known_channel(
        &mut self,
        header: &MessageHeader,
        data: &[u8],
    ) -> McapResult<()> {
        if !self.all_channel_ids.contains_key(&header.channel_id) {
            return Err(McapError::UnknownChannel(
                header.sequence,
                header.channel_id,
            ));
        }

        self.message_bounds = Some(match self.message_bounds {
            None => (header.log_time, header.log_time),
            Some((start, end)) => (start.min(header.log_time), end.max(header.log_time)),
        });
        *self
            .channel_message_counts
            .entry(header.channel_id)
            .or_insert(0) += 1;

        // if the current chunk is larger than our target chunk size, finish it
        // and start a new one.
        if let (Some(WriteMode::Chunk(cw)), Some(target)) = (&self.writer, self.options.chunk_size)
        {
            let current_chunk_size = cw.compressor.position();
            if current_chunk_size > target {
                self.finish_chunk()?;
            }
        }

        if self.options.use_chunks {
            self.write_in_chunk(|c| c.write_message(header, data))
        } else {
            let record = Record::Message {
                header: *header,
                data: Cow::Borrowed(data),
            };
            self.write_raw(|w| Ok(write_record(w, &record)?))
        }
    }

    /// Write a private record using the provided options.
    ///
    /// Private records must have an opcode >= 0x80.
    pub fn write_private_record(
        &mut self,
        opcode: u8,
        data: &[u8],
        options: EnumSet<PrivateRecordOptions>,
    ) -> McapResult<()> {
        if opcode < 0x80 {
            return Err(McapError::PrivateRecordOpcodeIsReserved { opcode });
        }

        let record = Record::Unknown {
            opcode,
            data: Cow::Borrowed(data),
        };

        if self.options.use_chunks && options.contains(PrivateRecordOptions::IncludeInChunks) {
            self.write_in_chunk(|c| c.write_record(&record))
        } else {
            self.write_raw(|w| Ok(write_record(w, &record)?))
        }
    }

    /// Start writing an attachment.
    ///
    /// This is a low level API. For small attachments, use [`Self::attach`].
    ///
    /// To start writing an attachment call this method with the [`AttachmentHeader`] as well as
    /// the length of the attachment in bytes. It is important this length is exact otherwise the
    /// writer will be left in an error state.
    ///
    /// This call should be followed by one or more calls to [`Self::put_attachment_bytes`].
    ///
    /// Once all attachment bytes have been written the attachment must be completed with a call to
    /// [`Self::finish_attachment`]. Failing to finish the attachment will leave the write in an
    /// error state.
    ///
    /// # Example
    /// ```rust
    /// # use mcap::write::Writer;
    /// # use mcap::records::AttachmentHeader;
    /// #
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// # let mut output = vec![];
    /// # let mut writer = Writer::new(std::io::Cursor::new(&mut output))?;
    /// let attachment_length = 6;
    ///
    /// // Start the attachment
    /// writer.start_attachment(attachment_length, AttachmentHeader {
    ///     log_time: 100,
    ///     create_time: 200,
    ///     name: "my-attachment".into(),
    ///     media_type: "application/octet-stream".into()
    /// })?;
    ///
    /// // Write all the bytes for the attachment. The amount of bytes written must
    /// // match the length specified when the attachment was started.
    /// writer.put_attachment_bytes(&[ 1, 2, 3, 4 ])?;
    /// writer.put_attachment_bytes(&[ 5, 6 ])?;
    ///
    /// // Finish writing the attachment.
    /// writer.finish_attachment()?;
    /// #
    /// # Ok(())
    /// # }
    /// # run().expect("should succeed");
    /// ```
    pub fn start_attachment(
        &mut self,
        attachment_length: u64,
        header: AttachmentHeader,
    ) -> McapResult<()> {
        self.finish_chunk()?;
        let Some(WriteMode::Raw(w)) = self.writer.take() else {
            unreachable!(
                "since finish_chunk succeeded, write mode is guaranteed to be raw at this point"
            );
        };

        match AttachmentWriter::new(
            w,
            attachment_length,
            header,
            self.options.calculate_attachment_crcs,
        ) {
            Ok(attachment) => {
                self.writer = Some(WriteMode::Attachment(attachment));
                Ok(())
            }
            Err((w, err)) => {
                self.writer = Some(WriteMode::Failed(w.finalize().0));
                Err(err)
            }
        }
    }

    /// Write bytes to the current attachment.
    ///
    /// This is a low level API. For small attachments, use [`Self::attach`].
    ///
    /// Before calling this method call [`Self::start_attachment`].
    pub fn put_attachment_bytes(&mut self, bytes: &[u8]) -> McapResult<()> {
        if let Some(WriteMode::Failed(_)) = self.writer {
            return Err(McapError::AttemptedWriteAfterFailure);
        }
        let Some(WriteMode::Attachment(writer)) = &mut self.writer else {
            return Err(McapError::AttachmentNotInProgress);
        };

        let result = writer.put_bytes(bytes);
        self.fail_on_io_error(result)
    }

    /// Finish the current attachment.
    ///
    /// This is a low level API. For small attachments, use [`Self::attach`].
    ///
    /// Before calling this method call [`Self::start_attachment`] and write bytes to the
    /// attachment using [`Self::put_attachment_bytes`].
    ///
    /// Returns [`McapError::AttachmentIncomplete`] if fewer than `attachment_length` bytes have
    /// been written. The attachment stays open, so you can write the remaining bytes and call
    /// this again.
    pub fn finish_attachment(&mut self) -> McapResult<()> {
        if let Some(WriteMode::Failed(_)) = self.writer {
            return Err(McapError::AttemptedWriteAfterFailure);
        }
        let Some(WriteMode::Attachment(writer)) = &self.writer else {
            return Err(McapError::AttachmentNotInProgress);
        };

        // Check before taking the attachment writer, so a short attachment can still be completed.
        writer.check_complete()?;

        let Some(WriteMode::Attachment(writer)) = self.writer.take() else {
            unreachable!("WriteMode is guaranteed to be attachment by this point");
        };

        match writer.finish() {
            Ok((writer, attachment_index)) => {
                self.attachment_count += 1;
                if self.options.emit_attachment_indexes {
                    self.attachment_indexes.push(attachment_index);
                }
                self.writer = Some(WriteMode::Raw(writer));
                Ok(())
            }
            Err((w, err)) => {
                self.writer = Some(WriteMode::Failed(w.finalize().0));
                Err(err)
            }
        }
    }

    /// Write an attachment to the MCAP file. This finishes any current chunk before writing the
    /// attachment.
    pub fn attach(&mut self, attachment: &Attachment) -> McapResult<()> {
        let header = records::AttachmentHeader {
            log_time: attachment.log_time,
            create_time: attachment.create_time,
            name: attachment.name.clone(),
            media_type: attachment.media_type.clone(),
        };

        self.start_attachment(attachment.data.len() as _, header)?;
        self.put_attachment_bytes(&attachment.data[..])?;
        self.finish_attachment()?;

        Ok(())
    }

    /// Write a [Metadata](https://mcap.dev/spec#metadata-op0x0c) record to the MCAP file. This
    /// finishes any current chunk before writing the metadata.
    pub fn write_metadata(&mut self, metadata: &Metadata) -> McapResult<()> {
        let (offset, length) = self.write_raw(|w| {
            let offset = w.stream_position()?;
            // Should we specialize this to avoid taking a clone of the map?
            write_record(w, &Record::Metadata(metadata.clone()))?;
            let length = w.stream_position()? - offset;
            Ok((offset, length))
        })?;

        self.metadata_count += 1;
        if self.options.emit_metadata_indexes {
            self.metadata_indexes.push(records::MetadataIndex {
                offset,
                length,
                name: metadata.name.clone(),
            });
        }

        Ok(())
    }

    /// Set compression for subsequent chunks, or `None` to disable it.
    /// Changing the setting finishes the current chunk without flushing the underlying writer.
    pub fn set_compression(&mut self, compression: Option<Compression>) -> McapResult<()> {
        let chunk_open = matches!(self.writer, Some(WriteMode::Chunk(_)));
        if chunk_open && self.options.compression == compression {
            return Ok(());
        }
        self.finish_chunk()?;
        self.options.compression = compression;
        Ok(())
    }

    /// Finishes the current chunk, if we have one, and flushes the underlying
    /// [writer](Write).
    ///
    /// We finish the chunk to guarantee that the file can be streamed by future
    /// readers at least up to this point.
    /// (The alternative is to just flush the writer mid-chunk.
    /// But if we did that, and then writing was suddenly interrupted afterwards,
    /// readers would have to try to recover a half-written chunk,
    /// probably with an unfinished compression stream.)
    ///
    /// Note that lossless compression schemes like LZ4 and Zstd improve
    /// as they go, so larger chunks will tend to have better compression.
    /// (Of course, this depends heavily on the entropy of what's being compressed!
    /// A stream of zeroes will compress great at any chunk size, and a stream
    /// of random data will compress terribly at any chunk size.)
    pub fn flush(&mut self) -> McapResult<()> {
        self.write_raw(|w| Ok(w.flush()?))
    }

    /// Runs `f` on the current chunk, starting one if needed. See [`Self::fail_on_io_error`].
    fn write_in_chunk(
        &mut self,
        f: impl FnOnce(&mut ChunkWriter<W>) -> McapResult<()>,
    ) -> McapResult<()> {
        let result = self.start_chunk().and_then(f);
        self.fail_on_io_error(result)
    }

    /// Runs `f` on the raw stream, finishing the current chunk if needed. See
    /// [`Self::fail_on_io_error`].
    fn write_raw<T>(
        &mut self,
        f: impl FnOnce(&mut CountingCrcWriter<W>) -> McapResult<T>,
    ) -> McapResult<T> {
        let result = self.finish_chunk().and_then(f);
        self.fail_on_io_error(result)
    }

    /// Parks the stream in [`WriteMode::Failed`] if `result` is an I/O error.
    ///
    /// Once part of a record (or of a compressed chunk) has failed to reach the stream, nothing
    /// written after it can be read back, and a summary section would describe a file that is
    /// not there. So after an I/O error every later call, including [`Self::finish`], reports
    /// [`McapError::AttemptedWriteAfterFailure`] instead of writing anything more. Other errors
    /// are reported as they are: those paths return before touching the stream, so the caller can
    /// correct the input and carry on.
    fn fail_on_io_error<T>(&mut self, result: McapResult<T>) -> McapResult<T> {
        if let Err(McapError::Io(_)) = &result {
            if let Some(mode) = self.writer.take() {
                self.writer = Some(WriteMode::Failed(mode.into_inner()));
            }
        }
        result
    }

    fn assert_not_finished(&self) {
        assert!(
            self.finished_summary.is_none(),
            "{}",
            "Trying to write a record on a finished MCAP"
        );
    }

    /// Starts a new chunk if we haven't done so already.
    fn start_chunk(&mut self) -> McapResult<&mut ChunkWriter<W>> {
        // Checked before the finished assertion: a finish() whose footer failed to reach the
        // stream leaves the writer both finished and failed, and the failure is what matters.
        if let Some(WriteMode::Failed(_)) = self.writer {
            return Err(McapError::AttemptedWriteAfterFailure);
        }
        self.assert_not_finished();

        // It is not possible to start writing a chunk if we're still writing an attachment. Return
        // an error instead.
        if let Some(WriteMode::Attachment(..)) = self.writer {
            return Err(McapError::AttachmentNotInProgress);
        }

        assert!(
            self.options.use_chunks,
            "Trying to write to a chunk when chunking is disabled"
        );

        // This runs for every message. Leave the writer in place when a chunk is already open:
        // a take() and put-back moves the whole ChunkWriter, and the compiler does not always
        // remove that move.
        if !matches!(self.writer, Some(WriteMode::Chunk(_))) {
            self.open_chunk()?;
        }

        let Some(WriteMode::Chunk(c)) = &mut self.writer else {
            unreachable!("open_chunk() leaves a chunk writer in place")
        };

        Ok(c)
    }

    /// Starts a new chunk. Only called when no chunk is open.
    fn open_chunk(&mut self) -> McapResult<()> {
        // Rust forbids moving values out of a &mut reference. We made self.writer an Option so we
        // can work around this by using take() to temporarily replace it with None while we
        // construct the ChunkWriter. Every path below must put something back, or into_inner()
        // panics and every other call reports AttemptedWriteAfterFailure.
        let mode = match self.writer.take() {
            Some(WriteMode::Raw(w)) => {
                // It's chunkin time.
                match ChunkWriter::new(
                    w,
                    self.options.compression,
                    std::mem::take(&mut self.chunk_mode),
                    self.options.emit_message_indexes,
                    self.options.calculate_chunk_crcs,
                    #[cfg(any(feature = "zstd", feature = "lz4"))]
                    self.options.compression_level,
                    #[cfg(feature = "zstd")]
                    ZstdChunkState {
                        compression_threads: self.options.compression_threads,
                        reused_encoder: if self.options.compression == Some(Compression::Zstd) {
                            self.reusable_zstd_encoder.take()
                        } else {
                            None
                        },
                    },
                ) {
                    Ok(chunk) => WriteMode::Chunk(chunk),
                    Err((w, err)) => {
                        self.writer = Some(WriteMode::Failed(w));
                        return Err(err);
                    }
                }
            }
            Some(WriteMode::Failed(w)) => {
                self.writer = Some(WriteMode::Failed(w));
                return Err(McapError::AttemptedWriteAfterFailure);
            }
            Some(mode) => mode,
            None => return Err(McapError::AttemptedWriteAfterFailure),
        };
        self.writer = Some(mode);
        Ok(())
    }

    /// Finish the current chunk, if we have one.
    fn finish_chunk(&mut self) -> McapResult<&mut CountingCrcWriter<W>> {
        // See start_chunk() for why this comes before the finished assertion.
        if let Some(WriteMode::Failed(_)) = self.writer {
            return Err(McapError::AttemptedWriteAfterFailure);
        }
        self.assert_not_finished();
        // If we're currently writing an attachment then we're not writing a chunk. Return an
        // error instead.
        if let Some(WriteMode::Attachment(..)) = self.writer {
            return Err(McapError::AttachmentNotInProgress);
        }

        // See open_chunk() for why we use take() here.
        match self.writer.take() {
            Some(WriteMode::Chunk(c)) => match c.finish() {
                Ok((w, mode, index, reused_encoder)) => {
                    self.chunk_indexes.push(index);
                    self.chunk_mode = mode;
                    // Keep the cached encoder across intervening non-Zstd chunks.
                    #[cfg(feature = "zstd")]
                    let reused_encoder = reused_encoder.or(self.reusable_zstd_encoder.take());
                    self.reusable_zstd_encoder = reused_encoder;
                    self.writer = Some(WriteMode::Raw(w))
                }
                Err((w, err)) => {
                    self.writer = Some(WriteMode::Failed(w));
                    return Err(err);
                }
            },
            Some(WriteMode::Failed(w)) => {
                self.writer = Some(WriteMode::Failed(w));
                return Err(McapError::AttemptedWriteAfterFailure);
            }
            Some(mode) => self.writer = Some(mode),
            // Should be unreachable, but this runs from Drop, so it must never panic.
            None => return Err(McapError::AttemptedWriteAfterFailure),
        };

        let Some(WriteMode::Raw(w)) = &mut self.writer else {
            unreachable!("we're not in an attachment and write mode raw was set above")
        };

        Ok(w)
    }

    /// Finishes any current chunk and writes out the summary section of the file.
    ///
    /// Returns a [`Summary`] of data written to the file.  Subsequent calls to other methods will
    /// panic.
    ///
    /// If an I/O error occurs while writing the summary section or footer, the file is not a
    /// complete MCAP, and the error is returned. The write is not retried: every later call to
    /// this method or to a write method, including the `finish()` made on drop, returns
    /// [`McapError::AttemptedWriteAfterFailure`] instead of panicking. Use
    /// [`Self::into_inner()`] to get the underlying stream back.
    pub fn finish(&mut self) -> McapResult<Summary> {
        if let Some(summary) = &self.finished_summary {
            // We already called finish().
            // Maybe we're dropping after the user called it?
            if let Some(WriteMode::Failed(_)) = self.writer {
                // The summary section or footer never reached the stream, so the file is not a
                // complete MCAP. Say so again rather than hand back a summary describing one.
                return Err(McapError::AttemptedWriteAfterFailure);
            }
            return Ok(summary.clone());
        }
        // Finish any chunk we were working on and update stats, indexes, etc.
        self.finish_chunk()?;
        // finish_chunk() just handed back the last chunk's zstd encoder (and its worker
        // thread pool, if any) into reusable_zstd_encoder for the next chunk to reinit.
        // There is no next chunk -- finish() means we're done, so nothing can legally
        // call start_chunk() again -- so drop it now instead of keeping the context (and
        // compression_threads worker OS threads, which default to the physical CPU
        // count) alive for as long as the caller happens to hold onto this now-finished
        // Writer before dropping it.
        self.reusable_zstd_encoder = Default::default();

        let summary = self.take_summary();
        self.finished_summary = Some(summary.clone());

        // Take the writer out while writing the summary section. See start_chunk() for why we
        // use take() here. On error the stream is parked in Failed, so that a later finish()
        // reports the failure instead of the cached summary, and into_inner() still works.
        let Some(WriteMode::Raw(mut writer)) = self.writer.take() else {
            // We called finish_chunk() above, so we're back to raw writes for the summary section.
            unreachable!("finish_chunk() leaves the writer in raw mode")
        };
        let data_section_crc = writer.current_checksum();
        let stream = writer.get_mut();
        // We're done with the data section!
        let result = write_record(
            stream,
            &Record::DataEnd(records::DataEnd { data_section_crc }),
        )
        .map_err(McapError::from)
        .and_then(|()| {
            write_summary_and_footer_magic(
                stream,
                &summary,
                &self.all_schema_ids,
                &self.all_channel_ids,
                &self.options,
            )
        });
        self.writer = Some(match &result {
            Ok(()) => WriteMode::Raw(writer),
            Err(_) => WriteMode::Failed(writer.finalize().0),
        });
        result?;
        Ok(summary)
    }

    /// moves writer bookkeeping fields into a summary struct, which can be returned on finish.
    fn take_summary(&mut self) -> Summary {
        // Grab stats before we munge all the self fields below.
        let message_bounds = self.message_bounds.unwrap_or((0, 0));
        let channel_message_counts = take(&mut self.channel_message_counts);
        let stats = records::Statistics {
            message_count: channel_message_counts.values().sum(),
            schema_count: self.all_schema_ids.len() as u16,
            channel_count: self.all_channel_ids.len() as u32,
            attachment_count: self.attachment_count,
            metadata_count: self.metadata_count,
            chunk_count: self.chunk_indexes.len() as u32,
            message_start_time: message_bounds.0,
            message_end_time: message_bounds.1,
            channel_message_counts,
        };
        let mut schemas: HashMap<u16, Arc<Schema<'static>>> =
            HashMap::with_capacity(self.all_schema_ids.len());
        let mut channels = HashMap::with_capacity(self.all_channel_ids.len());
        for (schema_id, canonical_id) in self.all_schema_ids.iter() {
            let schema_content = self
                .canonical_schemas
                .get_by_right(canonical_id)
                .expect("schema content must be present for canonical id");
            schemas.insert(
                *schema_id,
                Arc::new(Schema {
                    id: *schema_id,
                    name: schema_content.name.clone().into(),
                    encoding: schema_content.encoding.clone().into(),
                    data: schema_content.data.clone(),
                }),
            );
        }
        for (channel_id, canonical_id) in self.all_channel_ids.iter() {
            let channel_content = self
                .canonical_channels
                .get_by_right(canonical_id)
                .expect("channel content must be present for canonical id");
            channels.insert(
                *channel_id,
                Arc::new(Channel {
                    id: *channel_id,
                    topic: channel_content.topic.clone().into(),
                    schema: schemas.get(&channel_content.schema_id).cloned(),
                    message_encoding: channel_content.message_encoding.clone().into(),
                    metadata: channel_content.metadata.as_ref().to_owned(),
                }),
            );
        }
        Summary {
            stats: Some(stats),
            channels,
            schemas,
            chunk_indexes: take(&mut self.chunk_indexes),
            attachment_indexes: take(&mut self.attachment_indexes),
            metadata_indexes: take(&mut self.metadata_indexes),
        }
    }

    /// Consumes this writer, returning the underlying stream. Unless [`Self::finish()`] was called
    /// first, the underlying stream __will not contain a complete MCAP.__
    ///
    /// Use this if you wish to handle any errors returned when the underlying stream is closed. In
    /// particular, if using [`std::fs::File`], you may wish to call [`std::fs::File::sync_all()`]
    /// to ensure all data was sent to the filesystem.
    pub fn into_inner(mut self) -> W {
        if self.finished_summary.is_none() {
            self.finished_summary = Some(self.take_summary());
        }
        self.writer
            .take()
            .expect("self.writer is put back after every write, failed or not")
            .into_inner()
    }
}

impl<W: Write + Seek> Drop for Writer<W> {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

/// Write out summary section, footer and end magic to the file.
fn write_summary_and_footer_magic<W: Write + Seek>(
    writer: &mut W,
    summary: &Summary,
    schema_ids: &BTreeMap<u16, u16>,
    channel_ids: &BTreeMap<u16, u16>,
    options: &WriteOptions,
) -> McapResult<()> {
    let summary_start = writer.stream_position()?;
    let summary_offset_start;
    // Let's get a CRC of the summary section.
    let mut ccw;

    let mut offsets = Vec::new();

    let mut summary_end = summary_start;
    ccw = CountingCrcWriter::new(writer, options.calculate_summary_section_crc);

    fn posit<W: Write + Seek>(ccw: &mut CountingCrcWriter<W>) -> io::Result<u64> {
        ccw.get_mut().stream_position()
    }

    // Write all schemas.
    if options.repeat_schemas && !schema_ids.is_empty() {
        let schemas_start: u64 = summary_start;
        for &id in schema_ids.keys() {
            let schema = summary
                .schemas
                .get(&id)
                .expect("all schema IDs must be present in the summary");
            write_record(
                &mut ccw,
                &Record::Schema {
                    header: records::SchemaHeader {
                        id,
                        name: schema.name.clone(),
                        encoding: schema.encoding.clone(),
                    },
                    data: schema.data.clone(),
                },
            )?;
        }
        summary_end = posit(&mut ccw)?;
        offsets.push(records::SummaryOffset {
            group_opcode: op::SCHEMA,
            group_start: schemas_start,
            group_length: summary_end - schemas_start,
        });
    }

    // Write all channels.
    if options.repeat_channels && !channel_ids.is_empty() {
        let channels_start = summary_end;
        for &id in channel_ids.keys() {
            let channel = summary
                .channels
                .get(&id)
                .expect("all channel IDs must be present in the summary");
            let schema_id = channel.schema.as_ref().map(|schema| schema.id).unwrap_or(0);
            write_record(
                &mut ccw,
                &Record::Channel(records::Channel {
                    id,
                    schema_id,
                    topic: channel.topic.clone(),
                    message_encoding: channel.message_encoding.clone(),
                    metadata: channel.metadata.clone(),
                }),
            )?;
        }
        summary_end = posit(&mut ccw)?;
        offsets.push(records::SummaryOffset {
            group_opcode: op::CHANNEL,
            group_start: channels_start,
            group_length: summary_end - channels_start,
        });
    }

    if options.emit_statistics {
        let statistics_start = summary_end;
        write_record(
            &mut ccw,
            &Record::Statistics(
                summary
                    .stats
                    .clone()
                    .expect("summarize always emits Some(stats)"),
            ),
        )?;
        summary_end = posit(&mut ccw)?;
        offsets.push(records::SummaryOffset {
            group_opcode: op::STATISTICS,
            group_start: statistics_start,
            group_length: summary_end - statistics_start,
        });
    }

    if options.emit_chunk_indexes && !summary.chunk_indexes.is_empty() {
        // Write all chunk indexes.
        let chunk_indexes_start = summary_end;
        for index in &summary.chunk_indexes {
            write_record(&mut ccw, &Record::ChunkIndex(index.clone()))?;
        }
        summary_end = posit(&mut ccw)?;
        offsets.push(records::SummaryOffset {
            group_opcode: op::CHUNK_INDEX,
            group_start: chunk_indexes_start,
            group_length: summary_end - chunk_indexes_start,
        });
    }

    // ...and attachment indexes
    if options.emit_attachment_indexes && !summary.attachment_indexes.is_empty() {
        let attachment_indexes_start = summary_end;
        for index in &summary.attachment_indexes {
            write_record(&mut ccw, &Record::AttachmentIndex(index.clone()))?;
        }
        summary_end = posit(&mut ccw)?;
        offsets.push(records::SummaryOffset {
            group_opcode: op::ATTACHMENT_INDEX,
            group_start: attachment_indexes_start,
            group_length: summary_end - attachment_indexes_start,
        });
    }

    // ...and metadata indexes
    if options.emit_metadata_indexes && !summary.metadata_indexes.is_empty() {
        let metadata_indexes_start = summary_end;
        for index in &summary.metadata_indexes {
            write_record(&mut ccw, &Record::MetadataIndex(index.clone()))?;
        }
        summary_end = posit(&mut ccw)?;
        offsets.push(records::SummaryOffset {
            group_opcode: op::METADATA_INDEX,
            group_start: metadata_indexes_start,
            group_length: summary_end - metadata_indexes_start,
        });
    }

    // Write the summary offsets we've been accumulating
    if options.emit_summary_offsets {
        summary_offset_start = summary_end;
        for offset in offsets {
            write_record(&mut ccw, &Record::SummaryOffset(offset))?;
        }
    } else {
        summary_offset_start = 0;
    }

    let summary_start = if summary_end > summary_start {
        summary_start
    } else {
        0 // We didn't write anything to the summary section.
    };

    // The CRC in the footer _includes_ part of the footer.
    op_and_len(
        &mut ccw,
        op::FOOTER,
        8   // summary start
            + 8   // summary offset start
            + 4, // summary CRC
    )?;
    ccw.write_u64::<LE>(summary_start)?;
    ccw.write_u64::<LE>(summary_offset_start)?;
    let (writer, summary_hasher) = ccw.finalize();
    let summary_crc = summary_hasher.map(|hasher| hasher.finalize()).unwrap_or(0);

    writer.write_u32::<LE>(summary_crc)?;

    writer.write_all(MAGIC)?;
    writer.flush()?;
    Ok(())
}

enum Compressor<W: Write> {
    Null(W),
    // zstd's Encoder wrapper doesn't let us get the inner writer without calling finish(), so use
    // zio::Writer directly instead.
    #[cfg(feature = "zstd")]
    Zstd(zio::Writer<W, zraw::Encoder<'static>>),
    #[cfg(feature = "lz4")]
    Lz4(lz4::Encoder<W>),
}

impl<W: Write> Compressor<W> {
    fn finish(self) -> (W, std::io::Result<()>, ReusableZstdEncoder) {
        match self {
            Compressor::Null(w) => (w, Ok(()), Default::default()),
            #[cfg(feature = "zstd")]
            Compressor::Zstd(mut w) => {
                let result = w.finish();
                let (writer, enc) = w.into_inner();
                (writer, result, Some(enc))
            }
            #[cfg(feature = "lz4")]
            Compressor::Lz4(w) => {
                let (w, result) = w.finish();
                (w, result, Default::default())
            }
        }
    }

    fn into_inner(self) -> W {
        match self {
            Compressor::Null(w) => w,
            #[cfg(feature = "zstd")]
            Compressor::Zstd(w) => w.into_inner().0,
            #[cfg(feature = "lz4")]
            Compressor::Lz4(w) => w.finish().0,
        }
    }
}

impl<W: Write> Write for Compressor<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Compressor::Null(w) => w.write(buf),
            #[cfg(feature = "zstd")]
            Compressor::Zstd(w) => w.write(buf),
            #[cfg(feature = "lz4")]
            Compressor::Lz4(w) => w.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Compressor::Null(w) => w.flush(),
            #[cfg(feature = "zstd")]
            Compressor::Zstd(w) => w.flush(),
            #[cfg(feature = "lz4")]
            Compressor::Lz4(w) => w.flush(),
        }
    }
}

type ChunkFinishResult<W> = Result<
    (
        CountingCrcWriter<W>,
        ChunkMode,
        records::ChunkIndex,
        ReusableZstdEncoder,
    ),
    (W, McapError),
>;

struct ChunkWriter<W: Write> {
    chunk_offset: u64,
    header_start: u64,
    data_start: u64,

    /// Message start and end time, or None if there are no messages yet.
    message_bounds: Option<(u64, u64)>,
    compression_name: &'static str,
    compressor: CountingCrcWriter<Compressor<CountingCrcWriter<ChunkSink<W>>>>,
    indexes: BTreeMap<u16, Vec<records::MessageIndexEntry>>,

    // Hasher from data before the chunk.
    pre_chunk_crc: Option<crc32fast::Hasher>,

    emit_message_indexes: bool,
}

impl<W: Write + Seek> ChunkWriter<W> {
    /// Starts a chunk by writing a placeholder chunk header to the stream. On failure the stream
    /// is handed back with the error.
    fn new(
        mut writer: CountingCrcWriter<W>,
        compression: Option<Compression>,
        mode: ChunkMode,
        emit_message_indexes: bool,
        calculate_chunk_crcs: bool,
        #[cfg(any(feature = "zstd", feature = "lz4"))] compression_level: u32,
        #[cfg(feature = "zstd")] zstd_state: ZstdChunkState,
    ) -> Result<Self, (W, McapError)> {
        // Relative to start of original stream.
        let chunk_offset = match writer.stream_position() {
            Ok(offset) => offset,
            Err(err) => return Err((writer.finalize().0, err.into())),
        };

        let (writer, pre_chunk_crc) = writer.finalize();
        let mut sink = ChunkSink::new(writer, mode);

        let compression_name = match compression {
            #[cfg(feature = "zstd")]
            Some(Compression::Zstd) => "zstd",
            #[cfg(feature = "lz4")]
            Some(Compression::Lz4) => "lz4",
            #[cfg(not(any(feature = "zstd", feature = "lz4")))]
            Some(_) => unreachable!("`Compression` is an empty enum that cannot be instantiated"),
            None => "",
        };

        let (header_start, data_start) =
            match Self::write_placeholder_header(&mut sink, compression_name) {
                Ok(offsets) => offsets,
                Err(err) => return Err((sink.inner, err)),
            };
        let sink = CountingCrcWriter::new(sink, pre_chunk_crc.is_some());

        let compressor = match compression {
            #[cfg(feature = "zstd")]
            Some(Compression::Zstd) => {
                let enc = match Self::zstd_encoder(zstd_state, compression_level) {
                    Ok(enc) => enc,
                    Err(err) => return Err((sink.finalize().0.inner, err)),
                };
                Compressor::Zstd(zio::Writer::new(sink, enc))
            }
            #[cfg(feature = "lz4")]
            Some(Compression::Lz4) => {
                // The lz4 encoder writes its frame header, in a single write, during build(),
                // and drops the sink if that write fails. Have the sink hold the frame header in
                // memory so the write cannot fail; the sink writes it through ahead of the next
                // write, by which point we own the encoder.
                let mut sink = sink;
                sink.get_mut().hold_frame_header();
                // Note: lz4-1.10.0 supports multithreaded compression
                // (github.com/lz4/lz4/pull/1336), but this is not yet
                // available through the lz4 / lz4-sys crates.
                let encoder = lz4::EncoderBuilder::new()
                    .level(compression_level)
                    // Disable the block checksum for wider compatibility with MCAP tooling that
                    // includes a fault block checksum calculation. Since the MCAP spec includes a
                    // CRC for the compressed chunk this would be a superfluous check anyway.
                    .block_checksum(lz4::liblz4::BlockChecksum::NoBlockChecksum)
                    .build(sink)
                    // With the frame header held, only liblz4 setup can fail here, and in
                    // practice only its context allocation, which is out-of-memory territory.
                    // If a future lz4 release wrote its frame header in more than one write,
                    // an I/O error could reach this point and panic instead of being returned;
                    // io_error_on_the_lz4_frame_header_does_not_lose_the_stream guards that.
                    .expect("lz4 encoder setup failed");
                Compressor::Lz4(encoder)
            }
            #[cfg(not(any(feature = "zstd", feature = "lz4")))]
            Some(_) => unreachable!("`Compression` is an empty enum that cannot be instantiated"),
            None => Compressor::Null(sink),
        };
        let compressor = CountingCrcWriter::new(compressor, calculate_chunk_crcs);
        Ok(Self {
            chunk_offset,
            data_start,
            header_start,
            compressor,
            compression_name,
            message_bounds: None,
            indexes: BTreeMap::new(),
            pre_chunk_crc,
            emit_message_indexes,
        })
    }

    /// Writes the chunk opcode, a placeholder length, and a placeholder header for
    /// [`Self::finish`] to overwrite. Returns the header and data offsets within the sink.
    fn write_placeholder_header(
        sink: &mut ChunkSink<W>,
        compression_name: &str,
    ) -> McapResult<(u64, u64)> {
        let header_start = sink.stream_position()?;
        op_and_len(sink, op::CHUNK, !0)?;
        let header = records::ChunkHeader {
            message_start_time: 0,
            message_end_time: 0,
            uncompressed_size: !0,
            uncompressed_crc: !0,
            compression: String::from(compression_name),
            compressed_size: !0,
        };
        sink.write_le(&header)?;
        let data_start = sink.stream_position()?;
        Ok((header_start, data_start))
    }

    #[cfg(feature = "zstd")]
    fn zstd_encoder(
        zstd_state: ZstdChunkState,
        compression_level: u32,
    ) -> McapResult<zraw::Encoder<'static>> {
        let ZstdChunkState {
            compression_threads,
            reused_encoder,
        } = zstd_state;
        match reused_encoder {
            // Reuse the existing compression context -- and its worker thread pool, if
            // any -- for the new chunk instead of spawning `compression_threads` new OS
            // threads. `SessionOnly` resets frame state while leaving parameters
            // (including `NbWorkers`) untouched.
            Some(mut enc) => {
                enc.reinit()?;
                Ok(enc)
            }
            None => {
                #[allow(unused_mut)]
                let mut enc = zraw::Encoder::with_dictionary(compression_level as i32, &[])?;
                // Enable multithreaded encoding on non-WASM targets.
                #[cfg(not(target_arch = "wasm32"))]
                enc.set_parameter(zraw::CParameter::NbWorkers(compression_threads))?;
                // zstd has no worker threads on wasm, so the setting is unused there.
                #[cfg(target_arch = "wasm32")]
                let _ = compression_threads;
                Ok(enc)
            }
        }
    }

    fn write_record(&mut self, record: &Record) -> McapResult<()> {
        write_record(&mut self.compressor, record)?;
        Ok(())
    }

    fn write_message(&mut self, header: &MessageHeader, data: &[u8]) -> McapResult<()> {
        // Update min/max time for the chunk
        self.message_bounds = Some(match self.message_bounds {
            None => (header.log_time, header.log_time),
            Some((start, end)) => (start.min(header.log_time), end.max(header.log_time)),
        });

        if self.emit_message_indexes {
            // Add an index for this message
            self.indexes
                .entry(header.channel_id)
                .or_default()
                .push(records::MessageIndexEntry {
                    log_time: header.log_time,
                    offset: self.compressor.position(),
                });
        }

        self.write_record(&Record::Message {
            header: *header,
            data: Cow::Borrowed(data),
        })?;

        Ok(())
    }

    fn finish(self) -> ChunkFinishResult<W> {
        // Get the number of uncompressed bytes written and the CRC.
        fn unwrap_writer<W>(writer: CountingCrcWriter<ChunkSink<W>>) -> W {
            writer.finalize().0.inner
        }

        let uncompressed_size = self.compressor.position();
        let (stream, uncompressed_crc) = self.compressor.finalize();

        // Finalize the compression stream - it maintains an internal buffer.
        let (writer, result, reused_encoder) = stream.finish();

        if let Err(err) = result {
            return Err((unwrap_writer(writer), err.into()));
        }
        let compressed_size = writer.position();
        let (mut sink, compressed_crc) = writer.finalize();
        let data_end = match sink.stream_position() {
            Ok(v) => v,
            Err(err) => return Err((sink.inner, err.into())),
        };
        // let compressed_size =  data_end - self.data_start;
        let record_size = (data_end - self.header_start) - 9; // opcode + record length

        // Now that we know the size of the chunk data and the CRC of the uncompressed data, we
        // rewind the stream and overwrite the dummy chunk header with the true header.
        if let Err(err) = sink.seek(SeekFrom::Start(self.header_start)) {
            return Err((sink.inner, err.into()));
        }
        // Compute the CRC of the pre-chunk data concatenated with the chunk header.
        let mut writer = CountingCrcWriter::with_hasher(sink, self.pre_chunk_crc);

        if let Err(err) = op_and_len(&mut writer, op::CHUNK, record_size) {
            return Err((unwrap_writer(writer), err.into()));
        }
        let message_bounds = self.message_bounds.unwrap_or((0, 0));
        let header = records::ChunkHeader {
            message_start_time: message_bounds.0,
            message_end_time: message_bounds.1,
            uncompressed_size,
            uncompressed_crc: uncompressed_crc
                .map(|hasher| hasher.finalize())
                .unwrap_or(0),
            compression: String::from(self.compression_name),
            compressed_size,
        };
        if let Err(err) = writer.write_le(&header) {
            return Err((unwrap_writer(writer), err.into()));
        }
        let (mut sink, mut post_chunk_header_crc) = writer.finalize();
        let position = match sink.stream_position() {
            Ok(v) => v,
            Err(err) => return Err((sink.inner, err.into())),
        };
        assert_eq!(self.data_start, position);
        // We're done with all the chunk data. Move the cursor past the end and go back to just
        // appending records.
        if let Err(err) = sink.seek(SeekFrom::End(0)) {
            return Err((sink.inner, err.into()));
        }
        let chunk_length = data_end - self.header_start;
        let (writer, mode_result) = sink.finish();
        let mode = match mode_result {
            Ok(mode) => mode,
            Err(err) => return Err((writer, err.into())),
        };

        // Compute the CRC of the pre-chunk data + chunk header + compressed chunk data. That is,
        // the CRC of the entire MCAP file up to the end of this chunk. This is necessary because
        // we ultimately have to produce a correct CRC of the MCAP file until the DataEnd record.
        if let (Some(hasher), Some(compressed_crc)) = (&mut post_chunk_header_crc, &compressed_crc)
        {
            hasher.combine(compressed_crc);
        }
        let mut writer = CountingCrcWriter::with_hasher(writer, post_chunk_header_crc);
        // Write our message indexes
        let data_end = match writer.stream_position() {
            Ok(v) => v,
            Err(err) => {
                return Err((writer.finalize().0, err.into()));
            }
        };
        let mut message_index_offsets: BTreeMap<u16, u64> = BTreeMap::new();
        let mut index_buf = Vec::new();
        for (channel_id, records) in self.indexes {
            let position = match writer.stream_position() {
                Ok(v) => v,
                Err(err) => return Err((writer.finalize().0, err.into())),
            };
            let existing_offset = message_index_offsets.insert(channel_id, position);
            assert!(existing_offset.is_none());

            index_buf.clear();
            let index = records::MessageIndex {
                channel_id,
                records,
            };
            if let Err(err) = Cursor::new(&mut index_buf).write_le(&index) {
                return Err((writer.finalize().0, err.into()));
            }
            if let Err(err) = op_and_len(&mut writer, op::MESSAGE_INDEX, index_buf.len() as _) {
                return Err((writer.finalize().0, err.into()));
            }
            if let Err(err) = writer.write_all(&index_buf) {
                return Err((writer.finalize().0, err.into()));
            }
        }
        let position = match writer.stream_position() {
            Ok(pos) => pos,
            Err(err) => {
                return Err((writer.finalize().0, err.into()));
            }
        };
        let message_index_length = position - data_end;

        let index = records::ChunkIndex {
            message_start_time: header.message_start_time,
            message_end_time: header.message_end_time,
            chunk_start_offset: self.chunk_offset,
            chunk_length,
            message_index_offsets,
            message_index_length,
            compression: header.compression,
            compressed_size: header.compressed_size,
            uncompressed_size: header.uncompressed_size,
        };

        Ok((writer, mode, index, reused_encoder))
    }
}

struct AttachmentWriter<W> {
    record_offset: u64,
    attachment_offset: u64,
    attachment_length: u64,
    header: AttachmentHeader,
    writer: CountingCrcWriter<W>,
}

impl<W: Write + Seek> AttachmentWriter<W> {
    /// Create a new [`AttachmentWriter`] and write the attachment header to the output.
    ///
    /// On failure the stream is handed back with the error.
    fn new(
        mut writer: W,
        attachment_length: u64,
        header: AttachmentHeader,
        calculate_crc: bool,
    ) -> Result<Self, (W, McapError)> {
        let record_offset = match writer.stream_position() {
            Ok(offset) => offset,
            Err(err) => return Err((writer, err.into())),
        };

        // We have to write to a temporary buffer here as the CountingCrcWriter doesn't support
        // seeking.
        let mut header_buf = vec![];
        if let Err(err) = Cursor::new(&mut header_buf).write_le(&header) {
            return Err((writer, err.into()));
        }

        let record_length = header_buf.len() as u64
            // attachment_length
            + size_of::<u64>() as u64
            // attachment
            + attachment_length
            // crc
            + size_of::<u32>() as u64;
        if let Err(err) = op_and_len(&mut writer, op::ATTACHMENT, record_length) {
            return Err((writer, err.into()));
        }

        let mut writer = CountingCrcWriter::new(writer, calculate_crc);
        if let Err(err) = writer.write_all(&header_buf) {
            return Err((writer.finalize().0, err.into()));
        }
        if let Err(err) = writer.write_u64::<LE>(attachment_length) {
            return Err((writer.finalize().0, err.into()));
        }

        let attachment_offset = writer.position();

        Ok(Self {
            record_offset,
            attachment_offset,
            attachment_length,
            header,
            writer,
        })
    }

    /// Write bytes to the attachment.
    ///
    /// This method will return an error if the provided bytes exceed the space remaining in the
    /// attachment.
    fn put_bytes(&mut self, bytes: &[u8]) -> McapResult<()> {
        let attachment_position = self.writer.position() - self.attachment_offset;

        let space = self.attachment_length - attachment_position;
        let byte_length = bytes.len() as u64;

        if byte_length > space {
            return Err(McapError::AttachmentTooLarge {
                excess: byte_length - space,
                attachment_length: self.attachment_length,
            });
        }

        self.writer.write_all(bytes)?;
        Ok(())
    }

    /// Returns an error unless exactly `attachment_length` bytes have been written.
    fn check_complete(&self) -> McapResult<()> {
        let expected = self.attachment_length;
        let current = self.writer.position() - self.attachment_offset;

        if expected != current {
            return Err(McapError::AttachmentIncomplete { expected, current });
        }
        Ok(())
    }

    /// Finish the attachment and write the CRC to the output, returning the [`AttachmentIndex`]
    /// for the written attachment.
    ///
    /// On failure the stream is handed back with the error.
    fn finish(self) -> Result<(W, AttachmentIndex), (W, McapError)> {
        // Defensive; the caller checks this first so a short attachment stays recoverable.
        if let Err(err) = self.check_complete() {
            return Err((self.writer.finalize().0, err));
        }

        let (mut writer, hasher) = self.writer.finalize();
        let crc = hasher.map(|hasher| hasher.finalize()).unwrap_or(0);
        if let Err(err) = writer.write_u32::<LE>(crc) {
            return Err((writer, err.into()));
        }

        let offset = self.record_offset;
        let length = match writer.stream_position() {
            Ok(end) => end - offset,
            Err(err) => return Err((writer, err.into())),
        };

        Ok((
            writer,
            AttachmentIndex {
                offset,
                length,
                log_time: self.header.log_time,
                media_type: self.header.media_type,
                name: self.header.name,
                create_time: self.header.create_time,
                data_size: self.attachment_length,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use assert_matches::assert_matches;
    use std::sync::Arc;

    use crate::read::LinearReader;
    use crate::test_util::FullDisk;

    use super::*;

    #[cfg(feature = "zstd")]
    const DEFAULT_LIBRARY_LENGTH: u64 = crate::LIBRARY_IDENTIFIER.len() as u64;

    #[test]
    fn writes_all_channel_ids() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let custom_channel = Arc::new(crate::Channel {
            id: u16::MAX,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: None,
        });
        writer
            .write(&crate::Message {
                channel: custom_channel.clone(),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Cow::Owned(Vec::new()),
            })
            .expect("could not write initial channel");
        for i in 1..65535u16 {
            let id = writer
                .add_channel(0, &format!("{i}"), "json", &BTreeMap::new())
                .expect("could not add channel");
            assert_eq!(i, id);
        }
        let Err(too_many) = writer.add_channel(0, "last", "json", &BTreeMap::new()) else {
            panic!("should not be able to add another channel");
        };
        assert!(matches!(too_many, McapError::TooManyChannels));
    }
    #[test]
    fn writes_all_schema_ids() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let custom_channel = Arc::new(crate::Channel {
            id: 0,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: Some(Arc::new(crate::Schema {
                id: u16::MAX,
                name: "int".into(),
                encoding: "jsonschema".into(),
                data: Cow::Owned(Vec::new()),
            })),
        });
        writer
            .write(&crate::Message {
                channel: custom_channel.clone(),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Cow::Owned(Vec::new()),
            })
            .expect("could not write initial channel");
        for i in 0..65534u16 {
            let id = writer
                .add_schema(&format!("{i}"), "jsonschema", &[])
                .expect("could not add schema");
            assert_eq!(id, i + 1);
        }
        let Err(too_many) = writer.add_schema("last", "jsonschema", &[]) else {
            panic!("should not be able to add another channel");
        };
        assert!(matches!(too_many, McapError::TooManySchemas));
    }

    #[test]
    fn add_schema_allocates_u16_max_without_overflow() {
        let mut writer = WriteOptions::new()
            .use_chunks(false)
            .create(Cursor::new(Vec::new()))
            .expect("failed to construct writer");
        for expected_id in 1..=u16::MAX {
            let id = writer
                .add_schema(&format!("s{expected_id}"), "jsonschema", &[])
                .expect("could not add schema");
            assert_eq!(id, expected_id);
        }
        let err = writer
            .add_schema("overflow", "jsonschema", &[])
            .expect_err("should not allocate past u16::MAX");
        assert_matches!(err, McapError::TooManySchemas);
    }

    #[test]
    fn add_channel_allocates_u16_max_without_overflow() {
        let mut writer = WriteOptions::new()
            .use_chunks(false)
            .create(Cursor::new(Vec::new()))
            .expect("failed to construct writer");
        let metadata = BTreeMap::new();
        for expected_id in 1..=u16::MAX {
            let id = writer
                .add_channel(0, &format!("t{expected_id}"), "json", &metadata)
                .expect("could not add channel");
            assert_eq!(id, expected_id);
        }
        let err = writer
            .add_channel(0, "overflow", "json", &metadata)
            .expect_err("should not allocate past u16::MAX");
        assert_matches!(err, McapError::TooManyChannels);
    }

    #[test]
    fn summary_contains_all_ids() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_a = Arc::new(crate::Schema {
            id: u16::MAX,
            name: "int".into(),
            encoding: "jsonschema".into(),
            data: Cow::Owned(Vec::new()),
        });
        let schema_b = Arc::new(crate::Schema {
            id: u16::MAX,
            name: "int".into(),
            encoding: "jsonschema".into(),
            data: Cow::Owned(Vec::new()),
        });
        let channel_a = Arc::new(crate::Channel {
            id: 0,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: Some(schema_a.clone()),
        });
        let channel_b = Arc::new(crate::Channel {
            id: 1,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: Some(schema_a.clone()),
        });
        let channel_c = Arc::new(crate::Channel {
            id: 2,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: Some(schema_b.clone()),
        });

        let data: &[u8] = &[0, 1, 2, 3];

        writer
            .write(&Message {
                channel: channel_a.clone(),
                sequence: 1,
                log_time: 1,
                publish_time: 1,
                data: Cow::Borrowed(data),
            })
            .expect("failed write 1");
        writer
            .write(&Message {
                channel: channel_b.clone(),
                sequence: 2,
                log_time: 2,
                publish_time: 2,
                data: Cow::Borrowed(data),
            })
            .expect("failed write 2");
        writer
            .write(&Message {
                channel: channel_c.clone(),
                sequence: 3,
                log_time: 3,
                publish_time: 3,
                data: Cow::Borrowed(data),
            })
            .expect("failed write 3");
        let summary = writer.finish().expect("failed to finish");
        let statistics = summary.stats.unwrap();
        assert_eq!(statistics.channel_message_counts.get(&0), Some(&1));
        assert_eq!(statistics.channel_message_counts.get(&1), Some(&1));
        assert_eq!(statistics.channel_message_counts.get(&2), Some(&1));
        assert_eq!(statistics.message_count, 3);
        assert_eq!(statistics.metadata_count, 0);
        assert_eq!(statistics.attachment_count, 0);
        assert_eq!(statistics.chunk_count, 1);
        assert!(summary.attachment_indexes.is_empty());
        assert!(summary.metadata_indexes.is_empty());
        assert_eq!(summary.chunk_indexes.len(), 1);
    }

    #[test]
    fn summary_schemas_and_channels_are_sorted_by_id() {
        let file = Cursor::new(Vec::new());
        let mut writer = WriteOptions::new()
            .use_chunks(false)
            .create(file)
            .expect("failed to construct writer");

        for id in [8, 3, 13, 1, 5, 2, 11, 6, 4, 12, 7, 10, 9] {
            writer
                .add_schema_with_id(id, &format!("schema {id}"), "jsonschema", &[])
                .expect("failed to add schema");
            writer
                .add_channel_with_id(id, id, &format!("topic {id}"), "json", &BTreeMap::new())
                .expect("failed to add channel");
        }

        writer.finish().expect("failed to finish writer");
        let data = writer.into_inner().into_inner();
        let mut in_summary = false;
        let mut schema_ids = Vec::new();
        let mut channel_ids = Vec::new();

        for record in LinearReader::new(&data).expect("failed to construct reader") {
            match record.expect("failed to read record") {
                Record::DataEnd(_) => in_summary = true,
                Record::Schema { header, .. } if in_summary => schema_ids.push(header.id),
                Record::Channel(channel) if in_summary => channel_ids.push(channel.id),
                _ => {}
            }
        }

        let expected_ids: Vec<_> = (1..=13).collect();
        assert_eq!(schema_ids, expected_ids);
        assert_eq!(channel_ids, expected_ids);
    }

    #[test]
    #[should_panic(expected = "Trying to write a record on a finished MCAP")]
    fn panics_if_write_called_after_finish() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        writer.finish().expect("failed to finish writer");

        let custom_channel = Arc::new(crate::Channel {
            id: 1,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: None,
        });

        writer
            .write(&crate::Message {
                channel: custom_channel.clone(),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Cow::Owned(Vec::new()),
            })
            .expect("could not write message");
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn writes_message_and_checks_stream_length() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        let custom_channel = Arc::new(crate::Channel {
            id: 1,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: None,
        });

        writer
            .write(&crate::Message {
                channel: custom_channel.clone(),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Cow::Owned(Vec::new()),
            })
            .expect("could not write message");

        writer.finish().expect("failed to finish writer");

        let output_len = writer
            .into_inner()
            .stream_position()
            .expect("failed to get stream position");
        assert_eq!(output_len, 473 + DEFAULT_LIBRARY_LENGTH);
    }

    #[test]
    fn preserves_written_channel_ids_in_write() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema = Arc::new(crate::Schema {
            id: 1,
            name: "schema".into(),
            encoding: "ros1msg".into(),
            data: Vec::new().into(),
        });
        let first_channel = crate::Channel {
            id: 1,
            topic: "chat".into(),
            schema: Some(schema.clone()),
            message_encoding: "ros1".into(),
            metadata: Default::default(),
        };
        let second_channel = crate::Channel {
            id: 2,
            schema: Some(schema.clone()),
            ..first_channel.clone()
        };
        let third_channel = crate::Channel {
            id: 3,
            schema: Some(schema.clone()),
            ..first_channel.clone()
        };
        writer
            .write(&crate::Message {
                channel: Arc::new(first_channel),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Vec::new().into(),
            })
            .expect("failed to write first message");
        writer
            .write(&crate::Message {
                channel: Arc::new(second_channel),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Vec::new().into(),
            })
            .expect("failed to write first message");
        writer
            .write(&crate::Message {
                channel: Arc::new(third_channel),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Vec::new().into(),
            })
            .expect("failed to write first message");

        writer.finish().expect("failed in finish");
        let buf = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&buf)
            .expect("failed to parse summary")
            .expect("expected a summary");
        assert_eq!(summary.channels.len(), 3);
        assert_eq!(summary.schemas.len(), 1);
    }

    #[test]
    fn deduplicated_ids_in_add_schema_channel() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let first_schema_id = writer
            .add_schema("first", "ros1msg", &[1, 2, 3])
            .expect("failed to write schema");
        assert_eq!(
            writer
                .add_schema("first", "ros1msg", &[1, 2, 3])
                .expect("failed to write schema"),
            first_schema_id
        );
        let second_schema_id = writer
            .add_schema("second", "ros1msg", &[1, 2, 3])
            .expect("failed to write schema");
        assert_ne!(first_schema_id, second_schema_id);

        let first_channel_id = writer
            .add_channel(first_schema_id, "a", "enc", &BTreeMap::new())
            .expect("failed to write channel");
        assert_eq!(
            writer
                .add_channel(first_schema_id, "a", "enc", &BTreeMap::new())
                .expect("failed to write channel"),
            first_channel_id
        );
        let second_channel_id = writer
            .add_channel(first_schema_id, "b", "enc", &BTreeMap::new())
            .expect("failed to write channel");

        writer
            .write_to_known_channel(
                &MessageHeader {
                    channel_id: first_channel_id,
                    sequence: 0,
                    log_time: 0,
                    publish_time: 0,
                },
                &[1, 2, 3],
            )
            .expect("failed to write message");
        writer
            .write_to_known_channel(
                &MessageHeader {
                    channel_id: second_channel_id,
                    sequence: 1,
                    log_time: 1,
                    publish_time: 1,
                },
                &[1, 2, 3],
            )
            .expect("failed to write message");

        writer.finish().expect("failed to finish");
        let mcap = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&mcap)
            .expect("failed to read summary")
            .expect("summary should be present");
        assert_eq!(summary.channels.len(), 2);
        assert_eq!(summary.schemas.len(), 2);
    }

    #[test]
    fn add_schema_with_id_preserves_duplicate_content_schemas() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        let schema_one = writer
            .add_schema_with_id(10, "schema", "jsonschema", br#"{}"#)
            .expect("failed to add first schema");
        let schema_two = writer
            .add_schema_with_id(20, "schema", "jsonschema", br#"{}"#)
            .expect("failed to add second schema");

        assert_eq!(schema_one, 10);
        assert_eq!(schema_two, 20);
        assert_ne!(schema_one, schema_two);

        writer.finish().expect("failed to finish");
        let mcap = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&mcap)
            .expect("failed to read summary")
            .expect("summary should be present");
        assert_eq!(summary.schemas.len(), 2);
    }

    #[test]
    fn add_schema_with_id_rejects_conflicting_existing_id() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        writer
            .add_schema_with_id(7, "schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        let err = writer
            .add_schema_with_id(7, "schema", "jsonschema", br#"{"type":"object"}"#)
            .expect_err("conflicting schema id should fail");
        assert_matches!(err, McapError::ConflictingSchemas(_));
    }

    #[test]
    fn add_schema_with_id_is_idempotent_for_same_id_and_content() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        let first = writer
            .add_schema_with_id(7, "schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");
        let second = writer
            .add_schema_with_id(7, "schema", "jsonschema", br#"{}"#)
            .expect("failed to re-add identical schema");
        assert_eq!(first, second);

        writer.finish().expect("failed to finish");
        let mcap = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&mcap)
            .expect("failed to read summary")
            .expect("summary should be present");
        assert_eq!(summary.schemas.len(), 1);
    }

    #[test]
    fn add_schema_with_id_rejects_zero_schema_id() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        let err = writer
            .add_schema_with_id(0, "schema", "jsonschema", br#"{}"#)
            .expect_err("schema id 0 should fail");
        assert_matches!(err, McapError::InvalidSchemaId);
    }

    #[test]
    fn add_schema_with_id_sets_canonical_id_for_add_schema() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        let explicit = writer
            .add_schema_with_id(9000, "schema", "jsonschema", br#"{}"#)
            .expect("failed to add explicit schema");
        let auto = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add automatic schema");

        assert_eq!(explicit, 9000);
        assert_eq!(auto, 9000);
    }

    #[test]
    fn add_schema_with_id_does_not_advance_allocator() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        let explicit_id = writer
            .add_schema_with_id(9000, "explicit", "jsonschema", br#"{}"#)
            .expect("failed to add explicit schema");
        assert_eq!(explicit_id, 9000);

        let first_auto = writer
            .add_schema("auto1", "jsonschema", br#"{}"#)
            .expect("failed to add first automatic schema");
        let second_auto = writer
            .add_schema("auto2", "jsonschema", br#"{}"#)
            .expect("failed to add second automatic schema");

        assert_eq!(first_auto, 1);
        assert_eq!(second_auto, 2);
    }

    #[test]
    fn add_schema_with_id_keeps_allocator_at_lowest_free_id_with_interleaving() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        let auto_1 = writer
            .add_schema("auto1", "jsonschema", br#"{}"#)
            .expect("failed to add first auto schema");
        let auto_2 = writer
            .add_schema("auto2", "jsonschema", br#"{}"#)
            .expect("failed to add second auto schema");
        let explicit_9000 = writer
            .add_schema_with_id(9000, "explicit9000", "jsonschema", br#"{}"#)
            .expect("failed to add explicit 9000 schema");
        let auto_3 = writer
            .add_schema("auto3", "jsonschema", br#"{}"#)
            .expect("failed to add third auto schema");
        let explicit_5 = writer
            .add_schema_with_id(5, "explicit5", "jsonschema", br#"{}"#)
            .expect("failed to add explicit 5 schema");
        let auto_4 = writer
            .add_schema("auto4", "jsonschema", br#"{}"#)
            .expect("failed to add fourth auto schema");
        let auto_6 = writer
            .add_schema("auto6", "jsonschema", br#"{}"#)
            .expect("failed to add fifth auto schema");

        assert_eq!(auto_1, 1);
        assert_eq!(auto_2, 2);
        assert_eq!(explicit_9000, 9000);
        assert_eq!(auto_3, 3);
        assert_eq!(explicit_5, 5);
        assert_eq!(auto_4, 4);
        assert_eq!(auto_6, 6);
    }

    #[test]
    fn add_schema_with_id_max_keeps_allocator_progress() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");

        writer
            .add_schema_with_id(u16::MAX, "max", "jsonschema", br#"{}"#)
            .expect("failed to add max-id schema");
        let auto_id = writer
            .add_schema("auto", "jsonschema", br#"{}"#)
            .expect("failed to add automatic schema after max-id schema");
        assert_eq!(auto_id, 1);
    }

    #[test]
    fn add_channel_with_id_preserves_duplicate_content_channels() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        let channel_one = writer
            .add_channel_with_id(10, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add channel one");
        let channel_two = writer
            .add_channel_with_id(20, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add channel two");

        assert_eq!(channel_one, 10);
        assert_eq!(channel_two, 20);
        assert_ne!(channel_one, channel_two);

        writer
            .write_to_known_channel(
                &MessageHeader {
                    channel_id: channel_one,
                    sequence: 0,
                    log_time: 1,
                    publish_time: 1,
                },
                &[1],
            )
            .expect("failed to write first message");
        writer
            .write_to_known_channel(
                &MessageHeader {
                    channel_id: channel_two,
                    sequence: 0,
                    log_time: 2,
                    publish_time: 2,
                },
                &[2],
            )
            .expect("failed to write second message");

        writer.finish().expect("failed to finish");
        let mcap = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&mcap)
            .expect("failed to read summary")
            .expect("summary should be present");
        assert_eq!(summary.channels.len(), 2);
    }

    #[test]
    fn add_channel_with_id_rejects_conflicting_existing_id() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        writer
            .add_channel_with_id(7, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add channel");

        let err = writer
            .add_channel_with_id(7, schema_id, "/other", "json", &BTreeMap::new())
            .expect_err("conflicting channel id should fail");
        assert_matches!(err, McapError::ConflictingChannels(_));
    }

    #[test]
    fn add_channel_with_id_is_idempotent_for_same_id_and_content() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        let first = writer
            .add_channel_with_id(7, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add channel");
        let second = writer
            .add_channel_with_id(7, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to re-add identical channel");
        assert_eq!(first, second);

        writer.finish().expect("failed to finish");
        let mcap = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&mcap)
            .expect("failed to read summary")
            .expect("summary should be present");
        assert_eq!(summary.channels.len(), 1);
    }

    #[test]
    fn add_channel_with_id_allows_zero_channel_id() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        let explicit = writer
            .add_channel_with_id(0, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add explicit channel 0");
        assert_eq!(explicit, 0);

        let first_auto = writer
            .add_channel(schema_id, "/auto", "json", &BTreeMap::new())
            .expect("failed to add automatic channel");
        assert_eq!(first_auto, 1);
    }

    #[test]
    fn add_channel_with_id_sets_canonical_id_for_add_channel() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        let explicit = writer
            .add_channel_with_id(9000, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add explicit channel");
        let auto = writer
            .add_channel(schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add automatic channel");

        assert_eq!(explicit, 9000);
        assert_eq!(auto, 9000);
    }

    #[test]
    fn add_channel_with_id_does_not_advance_allocator() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        let explicit_id = writer
            .add_channel_with_id(9000, schema_id, "/explicit", "json", &BTreeMap::new())
            .expect("failed to add explicit channel");
        assert_eq!(explicit_id, 9000);

        let first_auto = writer
            .add_channel(schema_id, "/auto1", "json", &BTreeMap::new())
            .expect("failed to add first automatic channel");
        let second_auto = writer
            .add_channel(schema_id, "/auto2", "json", &BTreeMap::new())
            .expect("failed to add second automatic channel");

        assert_eq!(first_auto, 1);
        assert_eq!(second_auto, 2);
    }

    #[test]
    fn add_channel_with_id_keeps_allocator_at_lowest_free_id_with_interleaving() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        let auto_1 = writer
            .add_channel(schema_id, "/auto1", "json", &BTreeMap::new())
            .expect("failed to add first auto channel");
        let auto_2 = writer
            .add_channel(schema_id, "/auto2", "json", &BTreeMap::new())
            .expect("failed to add second auto channel");
        let explicit_9000 = writer
            .add_channel_with_id(9000, schema_id, "/explicit9000", "json", &BTreeMap::new())
            .expect("failed to add explicit 9000 channel");
        let auto_3 = writer
            .add_channel(schema_id, "/auto3", "json", &BTreeMap::new())
            .expect("failed to add third auto channel");
        let explicit_5 = writer
            .add_channel_with_id(5, schema_id, "/explicit5", "json", &BTreeMap::new())
            .expect("failed to add explicit 5 channel");
        let auto_4 = writer
            .add_channel(schema_id, "/auto4", "json", &BTreeMap::new())
            .expect("failed to add fourth auto channel");
        let auto_6 = writer
            .add_channel(schema_id, "/auto6", "json", &BTreeMap::new())
            .expect("failed to add fifth auto channel");

        assert_eq!(auto_1, 1);
        assert_eq!(auto_2, 2);
        assert_eq!(explicit_9000, 9000);
        assert_eq!(auto_3, 3);
        assert_eq!(explicit_5, 5);
        assert_eq!(auto_4, 4);
        assert_eq!(auto_6, 6);
    }

    #[test]
    fn add_channel_with_id_max_keeps_allocator_progress() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        writer
            .add_channel_with_id(u16::MAX, schema_id, "/max", "json", &BTreeMap::new())
            .expect("failed to add max-id channel");
        let auto_id = writer
            .add_channel(schema_id, "/auto", "json", &BTreeMap::new())
            .expect("failed to add automatic channel after max-id channel");
        assert_eq!(auto_id, 1);
    }

    #[test]
    fn add_channel_with_id_is_idempotent_for_matching_existing_id() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        let first = writer
            .add_channel_with_id(7, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add channel");
        let second = writer
            .add_channel_with_id(7, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("re-adding same id/content should be ok");

        assert_eq!(first, 7);
        assert_eq!(second, 7);

        writer.finish().expect("failed to finish");
        let mcap = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&mcap)
            .expect("failed to read summary")
            .expect("summary should be present");
        assert_eq!(summary.channels.len(), 1);
    }

    #[test]
    fn add_channel_with_id_keeps_auto_allocator_at_lowest_free_id() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema_id = writer
            .add_schema("schema", "jsonschema", br#"{}"#)
            .expect("failed to add schema");

        writer
            .add_channel_with_id(9000, schema_id, "/topic", "json", &BTreeMap::new())
            .expect("failed to add explicit channel");
        let auto_id = writer
            .add_channel(schema_id, "/auto", "json", &BTreeMap::new())
            .expect("failed to add auto channel");
        assert_eq!(auto_id, 1);

        writer
            .add_channel_with_id(u16::MAX, schema_id, "/max", "json", &BTreeMap::new())
            .expect("failed to add explicit max id");
        let next_auto_id = writer
            .add_channel(schema_id, "/next-auto", "json", &BTreeMap::new())
            .expect("failed to add next auto channel");
        assert_eq!(next_auto_id, 2);
    }

    #[test]
    fn preserves_written_schema_ids_in_write() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let first_schema = crate::Schema {
            id: 1,
            name: "schema".into(),
            encoding: "ros1msg".into(),
            data: Vec::new().into(),
        };
        let second_schema = crate::Schema {
            id: 2,
            ..first_schema.clone()
        };
        let first_channel = crate::Channel {
            id: 1,
            topic: "chat".into(),
            schema: Some(Arc::new(first_schema)),
            message_encoding: "ros1".into(),
            metadata: Default::default(),
        };
        let second_channel = crate::Channel {
            id: 2,
            schema: Some(Arc::new(second_schema)),
            ..first_channel.clone()
        };
        writer
            .write(&crate::Message {
                channel: Arc::new(first_channel),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Vec::new().into(),
            })
            .expect("failed to write first message");
        writer
            .write(&crate::Message {
                channel: Arc::new(second_channel),
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Vec::new().into(),
            })
            .expect("failed to write first message");

        writer.finish().expect("failed in finish");
        let buf = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&buf)
            .expect("failed to parse summary")
            .expect("expected a summary");
        assert_eq!(summary.channels.len(), 2);
        assert_eq!(summary.schemas.len(), 2);
    }

    fn message_on(channel: crate::Channel<'static>, sequence: u32) -> crate::Message<'static> {
        crate::Message {
            channel: Arc::new(channel),
            sequence,
            log_time: sequence.into(),
            publish_time: sequence.into(),
            data: Vec::new().into(),
        }
    }

    #[test]
    fn write_skips_content_checks_for_known_channel_id() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema = Arc::new(crate::Schema {
            id: 1,
            name: "schema".into(),
            encoding: "jsonschema".into(),
            data: br#"{}"#.to_vec().into(),
        });
        let channel = crate::Channel {
            id: 1,
            topic: "/a".into(),
            schema: Some(schema),
            message_encoding: "json".into(),
            metadata: Default::default(),
        };
        let conflicting_channel = crate::Channel {
            topic: "/b".into(),
            schema: Some(Arc::new(crate::Schema {
                id: 2,
                name: "other".into(),
                encoding: "jsonschema".into(),
                data: br#"{"type":"object"}"#.to_vec().into(),
            })),
            ..channel.clone()
        };
        writer
            .write(&message_on(channel, 0))
            .expect("failed to write first message");
        writer
            .write(&message_on(conflicting_channel, 1))
            .expect("a known channel ID should be written as-is");

        writer.finish().expect("failed in finish");
        let buf = writer.into_inner().into_inner();
        let summary = crate::Summary::read(&buf)
            .expect("failed to parse summary")
            .expect("expected a summary");
        assert_eq!(summary.channels.len(), 1);
        assert_eq!(summary.channels[&1].topic, "/a");
        assert_eq!(summary.schemas.len(), 1);
        let topics: Vec<String> = crate::MessageStream::new(&buf)
            .expect("failed to read messages")
            .map(|message| message.expect("message").channel.topic.clone())
            .collect();
        assert_eq!(topics, vec!["/a", "/a"]);
    }

    #[test]
    fn write_rejects_new_channel_with_conflicting_schema_id() {
        let file = std::io::Cursor::new(Vec::new());
        let mut writer = Writer::new(file).expect("failed to construct writer");
        let schema = |data: &[u8]| {
            Some(Arc::new(crate::Schema {
                id: 1,
                name: "schema".into(),
                encoding: "jsonschema".into(),
                data: data.to_vec().into(),
            }))
        };
        let first_channel = crate::Channel {
            id: 1,
            topic: "/a".into(),
            schema: schema(br#"{}"#),
            message_encoding: "json".into(),
            metadata: Default::default(),
        };
        let second_channel = crate::Channel {
            id: 2,
            schema: schema(br#"{"type":"object"}"#),
            ..first_channel.clone()
        };
        writer
            .write(&message_on(first_channel, 0))
            .expect("failed to write first message");
        let err = writer
            .write(&message_on(second_channel, 1))
            .expect_err("a new channel reusing a schema ID with different content should fail");
        assert_matches!(err, McapError::ConflictingSchemas(_));
    }

    #[test]
    fn test_writes_private_record_to_chunk() {
        let mut file = vec![];

        let mut writer = WriteOptions::new()
            .use_chunks(true)
            .compression(None)
            .create(Cursor::new(&mut file))
            .expect("failed to construct writer");

        writer
            .write_private_record(
                0x81,
                b"this is in a chunk",
                PrivateRecordOptions::IncludeInChunks.into(),
            )
            .expect("failed to write");

        writer
            .write_private_record(0x82, b"this is not in a chunk", Default::default())
            .expect("failed to write");

        drop(writer);

        let mut reader = LinearReader::new(&file[..]).expect("failed to construct reader");

        let Record::Header(_) = reader.next().unwrap().unwrap() else {
            panic!("expected header for first record");
        };

        let Record::Chunk { data, .. } = reader.next().unwrap().unwrap() else {
            panic!("expected chunk for next record");
        };

        let mut chunk_reader = LinearReader::sans_magic(&data[..]);

        let Record::Unknown { opcode, data } = chunk_reader.next().unwrap().unwrap() else {
            panic!("expected chunk to contain unknown record");
        };

        assert_eq!(opcode, 0x81);
        assert_eq!(String::from_utf8_lossy(&data[..]), "this is in a chunk");

        let Record::Unknown { opcode, data } = reader.next().unwrap().unwrap() else {
            panic!("expected chunk for next record");
        };

        assert_eq!(opcode, 0x82);
        assert_eq!(String::from_utf8_lossy(&data[..]), "this is not in a chunk");
    }

    #[test]
    fn test_invalid_private_record_opcode_fails() {
        let mut file = vec![];

        let mut writer = WriteOptions::new()
            .use_chunks(true)
            .compression(None)
            .create(Cursor::new(&mut file))
            .expect("failed to construct writer");

        let e = writer
            .write_private_record(
                0x1,
                &[1, 2, 3, 4],
                PrivateRecordOptions::IncludeInChunks.into(),
            )
            .expect_err("should return err");

        assert_eq!(
            e.to_string(),
            "Private records must have an opcode >= 0x80, got 0x01"
        );
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn changing_compression_starts_a_new_chunk() -> McapResult<()> {
        let mut writer = Writer::new(Cursor::new(Vec::new()))?;
        let zstd = Some(Compression::Zstd);
        for (compression, value) in [(zstd, 1), (None, 2), (None, 3), (zstd, 4)] {
            writer.set_compression(compression)?;
            writer.write(&message(&[value]))?;
        }

        let summary = writer.finish()?;
        let file = writer.into_inner().into_inner();
        assert_eq!(summary.chunk_indexes.len(), 3);
        let mut messages = Vec::new();
        for index in &summary.chunk_indexes {
            for message in summary.stream_chunk(&file, index)? {
                messages.push((index.compression.as_str(), message?.data[0]));
            }
        }
        assert_eq!(messages, [("zstd", 1), ("", 2), ("", 3), ("zstd", 4)]);
        Ok(())
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_reused_zstd_encoder_across_chunks_roundtrips_correctly() {
        // A small chunk_size forces many small chunks from few messages, so this test
        // exercises the *reused*-encoder path (chunk 2 onward reinits a held-over
        // Encoder via Operation::reinit()) and not just the fresh-encoder path a single
        // chunk would only ever take. compression_threads(2) also exercises NbWorkers
        // staying set across the reinit, on targets where it's honored at all.
        //
        // Note on what this does and doesn't prove: this is a correctness test, not a
        // reuse-detection test. It would still pass unchanged if the encoder hand-back
        // were removed entirely, or if ChunkWriter::new() went back to always
        // constructing a fresh encoder -- multi-chunk output is correct either way. I
        // confirmed this directly by temporarily deleting the reinit() call and rerunning:
        // still green, because libzstd already resets a CCtx for a fresh frame after a
        // clean ZSTD_e_end completion, independent of an explicit ZSTD_reset_session_only
        // call. What this test does verify, and would catch a regression in, is multi-chunk
        // correctness under the new implementation: `mem::take` on `reusable_zstd_encoder`,
        // `ChunkWriter::finish()`'s encoder hand-back, and the byte layout staying correct
        // under a multithreaded zstd context. That reuse is actually *happening* is a
        // separate claim, backed by the before/after clone3 thread-spawn count in the PR
        // description, not by this test.
        let mut file = vec![];
        let mut writer = WriteOptions::new()
            .compression(Some(Compression::Zstd))
            .chunk_size(Some(64))
            .compression_threads(2)
            .create(Cursor::new(&mut file))
            .expect("failed to construct writer");

        let channel = Arc::new(crate::Channel {
            id: 0,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: None,
        });

        const NUM_MESSAGES: u32 = 60;
        for i in 0..NUM_MESSAGES {
            let payload = format!("{{\"seq\":{i}}}").into_bytes();
            writer
                .write(&crate::Message {
                    channel: channel.clone(),
                    sequence: i,
                    log_time: i as u64,
                    publish_time: i as u64,
                    data: Cow::Owned(payload),
                })
                .expect("failed to write message");
        }

        writer.finish().expect("failed to finish");
        let buf = writer.into_inner().into_inner();

        let summary = crate::Summary::read(buf)
            .expect("failed to parse summary")
            .expect("expected a summary");

        // If this ever drops to 1, the rest of the test only proves the fresh-encoder
        // path works and says nothing about reuse across chunk boundaries.
        assert!(
            summary.chunk_indexes.len() >= 3,
            "expected at least 3 chunks to exercise the reused encoder, got {}",
            summary.chunk_indexes.len()
        );

        let messages: Vec<_> = crate::MessageStream::new(buf)
            .expect("failed to construct message stream")
            .collect::<McapResult<Vec<_>>>()
            .expect("failed to read back messages");

        assert_eq!(messages.len(), NUM_MESSAGES as usize);
        for (i, msg) in messages.iter().enumerate() {
            let expected = format!("{{\"seq\":{i}}}").into_bytes();
            assert_eq!(msg.sequence, i as u32, "message {i} has wrong sequence");
            assert_eq!(
                &msg.data[..],
                &expected[..],
                "message {i} payload corrupted -- reused zstd encoder leaked frame state \
                 across a chunk boundary"
            );
        }
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_finish_releases_the_reused_zstd_encoder() {
        // finish_chunk() hands the just-finished chunk's zstd encoder (and its worker
        // thread pool, if compression_threads > 1) into reusable_zstd_encoder so the
        // *next* chunk can reinit it instead of building a fresh one. write() immediately
        // takes it back out again -- via open_chunk()'s mem::take() -- the moment a new
        // chunk opens, in the same call, so the field is only observably populated in the
        // gap between a chunk closing and (if any) the next one opening. finish() calls
        // finish_chunk() too, but by definition no next chunk can ever start after
        // finish() -- so retaining the encoder past this point would just keep its thread
        // pool and buffers alive for as long as the caller holds onto the now-finished
        // Writer, for no reason. Calls the private finish_chunk() directly (this test is
        // in write.rs's own module) instead of write()ing past chunk_size, so the "some
        // chunk did leave an encoder behind" check isn't racing write()'s own immediate
        // re-take on the next message.
        let mut file = vec![];
        let mut writer = WriteOptions::new()
            .compression(Some(Compression::Zstd))
            .compression_threads(2)
            .create(Cursor::new(&mut file))
            .expect("failed to construct writer");

        let channel = Arc::new(crate::Channel {
            id: 0,
            topic: "chat".into(),
            message_encoding: "json".into(),
            metadata: BTreeMap::new(),
            schema: None,
        });
        writer
            .write(&crate::Message {
                channel,
                sequence: 0,
                log_time: 0,
                publish_time: 0,
                data: Cow::Owned(b"hello".to_vec()),
            })
            .expect("failed to write message");

        writer.finish_chunk().expect("failed to finish chunk");
        assert!(
            writer.reusable_zstd_encoder.is_some(),
            "expected the just-closed chunk to leave a reusable encoder behind"
        );

        writer.finish().expect("failed to finish");

        let msg = "finish() left the last chunk's zstd encoder (and its worker thread pool) retained on a Writer that can never start another chunk";
        assert!(writer.reusable_zstd_encoder.is_none(), "{}", msg);
    }

    #[test]
    fn test_write_failure_does_not_cause_panic() {
        #[derive(Default)]
        struct FailingWriter {
            write_count: i32,
        }

        impl std::io::Write for FailingWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if self.write_count > 5 {
                    return Err(std::io::Error::other("writes now fail"));
                }
                self.write_count += 1;
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut writer = WriteOptions::new()
            .disable_seeking(true)
            .use_chunks(true)
            .chunk_size(Some(10))
            .create(NoSeek::new(FailingWriter::default()))
            .expect("writer should construct");

        let message = Message {
            channel: Arc::new(Channel {
                id: 0,
                topic: "chat".into(),
                schema: None,
                message_encoding: "json".into(),
                metadata: Default::default(),
            }),
            sequence: 0,
            log_time: 0,
            publish_time: 0,
            data: Cow::Borrowed(b"hello"),
        };
        writer.write(&message).expect("first should not fail");
        assert_matches!(writer.write(&message), Err(McapError::Io(_)));
        assert_matches!(
            writer.write(&message),
            Err(McapError::AttemptedWriteAfterFailure)
        );
    }

    #[test]
    fn unseekable_writer_round_trips_a_small_chunk_after_a_large_one() {
        // Without seeking, each chunk is built in a reused in-memory buffer. A small chunk
        // written after a large one must not carry the large chunk's leftover bytes.
        let mut writer = WriteOptions::new()
            .disable_seeking(true)
            .compression(None)
            .chunk_size(None)
            .create(NoSeek::new(Cursor::new(Vec::new())))
            .expect("writer should construct");

        let large = vec![b'x'; 1024];
        writer.write(&message(&large)).unwrap();
        writer.flush().unwrap();
        writer.write(&message(b"small")).unwrap();
        writer.finish().unwrap();
        let file = writer.into_inner().into_inner().into_inner();

        let messages = crate::MessageStream::new(&file)
            .unwrap()
            .collect::<McapResult<Vec<_>>>()
            .expect("file written without seeking should read back");
        let data: Vec<&[u8]> = messages.iter().map(|m| &m.data[..]).collect();
        assert_eq!(data, [&large[..], b"small"]);
    }

    /// How many bytes a new writer plus `f` write; a budget of that size fails the next write.
    fn bytes_written_by(f: impl FnOnce(&mut Writer<Cursor<Vec<u8>>>)) -> u64 {
        bytes_written_with(WriteOptions::new(), f)
    }

    fn bytes_written_with(
        options: WriteOptions,
        f: impl FnOnce(&mut Writer<Cursor<Vec<u8>>>),
    ) -> u64 {
        let mut writer = options.create(Cursor::new(Vec::new())).unwrap();
        f(&mut writer);
        writer.into_inner().get_ref().len() as u64
    }

    fn message<'a>(data: &'a [u8]) -> Message<'a> {
        Message {
            channel: Arc::new(Channel {
                id: 0,
                topic: "/chat".into(),
                schema: None,
                message_encoding: "json".into(),
                metadata: Default::default(),
            }),
            sequence: 0,
            log_time: 0,
            publish_time: 0,
            data: Cow::Borrowed(data),
        }
    }

    fn attachment_header() -> AttachmentHeader {
        AttachmentHeader {
            log_time: 0,
            create_time: 0,
            name: "notes.txt".into(),
            media_type: "text/plain".into(),
        }
    }

    /// After a failed write, later calls must report the failure rather than panic.
    fn assert_failed(writer: &mut Writer<FullDisk>) {
        assert_matches!(
            writer.add_channel(0, "/after", "json", &BTreeMap::new()),
            Err(McapError::AttemptedWriteAfterFailure)
        );
        assert_matches!(writer.finish(), Err(McapError::AttemptedWriteAfterFailure));
    }

    #[test]
    fn io_error_starting_a_chunk_does_not_panic() {
        // Chunking is on by default, so adding a channel opens the first chunk.
        let budget = bytes_written_by(|_| {});
        let mut writer = Writer::new(FullDisk::new(budget)).unwrap();
        assert_matches!(
            writer.add_channel(0, "/chat", "json", &BTreeMap::new()),
            Err(McapError::Io(_))
        );
        assert_failed(&mut writer);
        assert_eq!(writer.into_inner().inner.get_ref().len() as u64, budget);
    }

    #[test]
    fn io_error_starting_an_attachment_does_not_panic() {
        let budget = bytes_written_by(|_| {});
        let mut writer = Writer::new(FullDisk::new(budget)).unwrap();
        assert_matches!(
            writer.start_attachment(4, attachment_header()),
            Err(McapError::Io(_))
        );
        assert_failed(&mut writer);
        // Drop calls finish(); a panic there aborts the process during an unwind.
        drop(writer);
    }

    #[test]
    fn io_error_finishing_an_attachment_does_not_panic() {
        let budget = bytes_written_by(|w| {
            w.start_attachment(4, attachment_header()).unwrap();
            w.put_attachment_bytes(b"1234").unwrap();
        });
        let mut writer = Writer::new(FullDisk::new(budget)).unwrap();
        writer.start_attachment(4, attachment_header()).unwrap();
        writer.put_attachment_bytes(b"1234").unwrap();
        // No room left for the CRC.
        assert_matches!(writer.finish_attachment(), Err(McapError::Io(_)));
        assert_failed(&mut writer);
        writer.into_inner();
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn io_error_on_the_lz4_frame_header_does_not_lose_the_stream() {
        // The budget fits the placeholder chunk header (opcode, length, and the header with an
        // "lz4" name) but not the lz4 frame header that the chunk sink holds back.
        let budget = bytes_written_by(|_| {}) + 9 + 8 + 8 + 8 + 4 + (4 + 3) + 8;
        let mut writer = WriteOptions::new()
            .compression(Some(Compression::Lz4))
            .create(FullDisk::new(budget))
            .unwrap();
        writer
            .add_channel(0, "/chat", "json", &BTreeMap::new())
            .unwrap();
        assert_matches!(writer.finish(), Err(McapError::Io(_)));
        assert_failed(&mut writer);
        assert_eq!(writer.into_inner().inner.get_ref().len() as u64, budget);
    }

    #[test]
    fn io_error_writing_the_footer_is_reported_by_every_finish() {
        // One byte short of a complete file, so the end magic (written in one go) is rejected
        // and the file ends after the footer.
        let complete = bytes_written_by(|w| w.finish().map(drop).unwrap());
        let budget = complete - 1;
        let mut writer = Writer::new(FullDisk::new(budget)).unwrap();
        assert_matches!(writer.finish(), Err(McapError::Io(_)));
        // The summary was computed, but the file is not a complete MCAP, so a second finish()
        // (including the one Drop makes) must not hand the summary back as if it were, and a
        // write must report the failure rather than panic because the file is "finished".
        assert_failed(&mut writer);
        let written = writer.into_inner().inner.into_inner();
        assert_eq!(written.len() as u64, complete - MAGIC.len() as u64);
        assert!(!written.ends_with(MAGIC));
    }

    #[test]
    fn io_error_inside_a_chunk_fails_the_writer() {
        // Without compression the message goes straight to the stream, so the error surfaces on
        // the write itself rather than when the chunk is finished.
        let options = WriteOptions::new().compression(None);
        let budget = bytes_written_with(options.clone(), |w| {
            w.add_channel(0, "/chat", "json", &BTreeMap::new()).unwrap();
        });
        let mut writer = options.create(FullDisk::new(budget)).unwrap();
        writer
            .add_channel(0, "/chat", "json", &BTreeMap::new())
            .unwrap();
        assert_matches!(writer.write(&message(b"hello")), Err(McapError::Io(_)));
        assert_failed(&mut writer);
        writer.into_inner();
    }

    #[test]
    fn io_error_outside_a_chunk_fails_the_writer() {
        let options = WriteOptions::new().use_chunks(false);
        let budget = bytes_written_with(options.clone(), |w| {
            w.add_channel(0, "/chat", "json", &BTreeMap::new()).unwrap();
        });
        let mut writer = options.create(FullDisk::new(budget)).unwrap();
        writer
            .add_channel(0, "/chat", "json", &BTreeMap::new())
            .unwrap();
        assert_matches!(writer.write(&message(b"hello")), Err(McapError::Io(_)));
        assert_failed(&mut writer);
        writer.into_inner();
    }

    #[test]
    fn io_error_writing_attachment_bytes_fails_the_writer() {
        let budget = bytes_written_by(|w| w.start_attachment(4, attachment_header()).unwrap());
        let mut writer = Writer::new(FullDisk::new(budget)).unwrap();
        writer.start_attachment(4, attachment_header()).unwrap();
        assert_matches!(writer.put_attachment_bytes(b"1234"), Err(McapError::Io(_)));
        // The attachment calls report the failure like every other write, not a missing
        // attachment, which would send the caller back to start_attachment.
        assert_matches!(
            writer.put_attachment_bytes(b"1234"),
            Err(McapError::AttemptedWriteAfterFailure)
        );
        assert_matches!(
            writer.finish_attachment(),
            Err(McapError::AttemptedWriteAfterFailure)
        );
        assert_failed(&mut writer);
        writer.into_inner();
    }

    #[test]
    fn incomplete_attachment_can_be_completed() {
        let mut writer = Writer::new(Cursor::new(Vec::new())).unwrap();
        writer.start_attachment(4, attachment_header()).unwrap();
        writer.put_attachment_bytes(b"12").unwrap();
        assert_matches!(
            writer.finish_attachment(),
            Err(McapError::AttachmentIncomplete {
                expected: 4,
                current: 2
            })
        );
        writer.put_attachment_bytes(b"34").unwrap();
        writer.finish_attachment().unwrap();
        let summary = writer.finish().unwrap();
        assert_eq!(summary.attachment_indexes[0].data_size, 4);
    }
}

#pragma once

#include "types.hpp"
#include "visibility.hpp"
#include <cstdio>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

// Forward declaration
#ifndef MCAP_COMPRESSION_NO_ZSTD
struct ZSTD_CCtx_s;
#endif

namespace mcap {

/**
 * @brief Configuration options for McapWriter.
 */
struct MCAP_PUBLIC McapWriterOptions {
  /**
   * @brief Disable CRC calculations for Chunks.
   */
  bool noChunkCRC = false;
  /**
   * @brief Disable CRC calculations for Attachments.
   */
  bool noAttachmentCRC = false;
  /**
   * @brief Enable the CRC of the whole data section. Set to false to disable it.
   */
  bool enableDataCRC = true;
  /**
   * @brief Disable CRC calculations for the summary section.
   */
  bool noSummaryCRC = false;
  /**
   * @brief Do not write Chunks to the file, instead writing Schema, Channel,
   * and Message records directly into the Data section.
   */
  bool noChunking = false;
  /**
   * @brief Do not write Message Index records to the file. If
   * `noMessageIndex=true` and `noChunkIndex=false`, Chunk Index records will
   * still be written to the Summary section, providing a coarse message index.
   */
  bool noMessageIndex = false;
  /**
   * @brief Do not write Summary or Summary Offset sections to the file, placing
   * the Footer record immediately after DataEnd. This can provide some speed
   * boost to file writing and produce smaller files, at the expense of
   * requiring a conversion process later if fast summarization or indexed
   * access is desired.
   */
  bool noSummary = false;
  /**
   * @brief Target uncompressed Chunk payload size in bytes. Once a Chunk's
   * uncompressed data meets or exceeds this size, the Chunk will be
   * compressed (if enabled) and written to disk. Note that this is a
   * threshold rather than a ceiling: a Chunk grows until the record that
   * meets or exceeds this size has been written to it, so Chunks may exceed
   * this size by up to one record. This matches the behavior of the other
   * MCAP writer implementations (Go, Rust, Python, TypeScript).
   * This option is ignored if `noChunking=true`.
   */
  uint64_t chunkSize = DefaultChunkSize;
  /**
   * @brief Compression algorithm to use when writing Chunks. This option is
   * ignored if `noChunking=true`.
   */
  Compression compression = Compression::Zstd;
  /**
   * @brief Compression level to use when writing Chunks. Slower generally
   * produces smaller files, at the expense of more CPU time. These levels map
   * to different internal settings for each compression algorithm.
   */
  CompressionLevel compressionLevel = CompressionLevel::Default;
  /**
   * @brief Number of worker threads to use for compressing each Zstd Chunk. 0
   * (the default) compresses on the calling thread. Writing still waits for
   * each Chunk to be compressed, so 1 is slower than 0. Each Chunk is split
   * into about one job per thread, but a job is at least 512 KiB, and about
   * 8 MiB at `CompressionLevel::Slowest`. Raise `chunkSize` to several MiB to
   * benefit from more than two threads. Splitting a Chunk makes it slightly
   * larger. This option has no effect with other compression algorithms, or if
   * libzstd was built without multithreading support.
   */
  uint32_t compressionThreads = 0;
  /**
   * @brief By default, Chunks that do not benefit from compression will be
   * written uncompressed. This option can be used to force compression on all
   * Chunks. This option is ignored if `noChunking=true`.
   */
  bool forceCompression = false;
  /**
   * @brief The recording profile. See
   * https://mcap.dev/spec/registry#well-known-profiles
   * for more information on well-known profiles.
   */
  std::string profile;
  /**
   * @brief A freeform string written by recording libraries. For this library,
   * the default is "mcap-cpp/{Major}.{Minor}.{Patch}".
   */
  std::string library = "mcap-cpp/" MCAP_LIBRARY_VERSION;

  // The following options are less commonly used, providing more fine-grained
  // control of index records and the Summary section

  bool noRepeatedSchemas = false;
  bool noRepeatedChannels = false;
  bool noAttachmentIndex = false;
  bool noMetadataIndex = false;
  bool noChunkIndex = false;
  bool noStatistics = false;
  bool noSummaryOffsets = false;

  McapWriterOptions(const std::string_view _profile)
      : profile(_profile) {}
};

/**
 * @brief An abstract interface for writing MCAP data.
 */
class MCAP_PUBLIC IWritable {
public:
  bool crcEnabled = false;

  IWritable() noexcept;
  virtual ~IWritable() = default;

  /**
   * @brief Called whenever the writer needs to write data to the output MCAP
   * file.
   *
   * @param data A pointer to the data to write.
   * @param size Size of the data in bytes.
   */
  void write(const std::byte* data, uint64_t size);
  /**
   * @brief Called when the writer is finished writing data to the output MCAP
   * file.
   */
  virtual void end() = 0;
  /**
   * @brief Returns the current size of the file in bytes. This must be equal to
   * the sum of all `size` parameters passed to `write()`.
   */
  virtual uint64_t size() const = 0;
  /**
   * @brief Returns the CRC32 of the uncompressed data.
   */
  uint32_t crc();
  /**
   * @brief Resets the CRC32 calculation.
   */
  void resetCrc();

  /**
   * @brief flushes any buffered data to the output. This is called by McapWriter after every
   * completed chunk. Callers may also retain a reference to the writer and call flush() at their
   * own cadence. Defaults to a no-op.
   */
  virtual void flush() {}

protected:
  virtual void handleWrite(const std::byte* data, uint64_t size) = 0;

private:
  uint32_t crc_;
};

/**
 * @brief Implements the IWritable interface used by McapWriter by wrapping a
 * FILE* pointer created by fopen().
 */
class MCAP_PUBLIC FileWriter final : public IWritable {
public:
  ~FileWriter() override;

  Status open(std::string_view filename);

  void handleWrite(const std::byte* data, uint64_t size) override;
  void end() override;
  void flush() override;
  uint64_t size() const override;

private:
  std::FILE* file_ = nullptr;
  uint64_t size_ = 0;
};

/**
 * @brief Implements the IWritable interface used by McapWriter by wrapping a
 * std::ostream stream.
 */
class MCAP_PUBLIC StreamWriter final : public IWritable {
public:
  StreamWriter(std::ostream& stream);

  void handleWrite(const std::byte* data, uint64_t size) override;
  void end() override;
  void flush() override;
  uint64_t size() const override;

private:
  std::ostream& stream_;
  uint64_t size_ = 0;
  // Once a write fails, stream_ is not used again. The caller may destroy it before the writer.
  bool failed_ = false;
};

namespace internal {

#ifndef MCAP_COMPRESSION_NO_ZSTD
struct MCAP_PUBLIC ZStdContextDeleter {
  void operator()(ZSTD_CCtx_s* context) const;
};
#endif

/**
 * @brief A growable byte buffer for building chunks.
 */
class MCAP_PUBLIC ByteBuffer {
public:
  ByteBuffer() = default;

  ByteBuffer(const ByteBuffer&) = default;
  ByteBuffer& operator=(const ByteBuffer&) = default;

  ByteBuffer(ByteBuffer&& other) noexcept;
  ByteBuffer& operator=(ByteBuffer&& other) noexcept;

  void append(const std::byte* data, size_t n);
  // Adds n bytes at the end and returns a pointer to them. Their contents are
  // unspecified, and the caller must write all of them.
  std::byte* extend(size_t n);
  void reserve(size_t n);
  void clear();

  std::byte* data();
  const std::byte* data() const;

  size_t size() const;
  bool empty() const;

private:
  MCAP_NOINLINE void grow(size_t n);
  MCAP_NOINLINE void growAndAppend(const std::byte* data, size_t n);

  // Bytes past size_ are allocated but unused, so append() only resizes data_
  // when it runs out of room.
  std::vector<std::byte> data_;
  size_t size_ = 0;
};

}  // namespace internal

/**
 * @brief An abstract interface for writing Chunk data. Chunk data is buffered
 * in memory and written to disk as a single record, to support optimal
 * compression and calculating the final Chunk data size.
 */
class MCAP_PUBLIC IChunkWriter : public IWritable {
public:
  virtual ~IChunkWriter() override = default;

  /**
   * @brief Called when the writer wants to close the current output Chunk.
   * After this call, `compressedData()` and `compressedSize()` should return
   * the data and size of the compressed data. `data()` and `size()` must
   * continue to return the uncompressed data, which must remain valid.
   */
  virtual void end() override = 0;
  /**
   * @brief Returns the size in bytes of the uncompressed data.
   */
  virtual uint64_t size() const override = 0;

  /**
   * @brief Returns the size in bytes of the compressed data. This will only be
   * called after `end()`.
   */
  virtual uint64_t compressedSize() const = 0;
  /**
   * @brief Returns true if `write()` has never been called since initialization
   * or the last call to `clear()`.
   */
  virtual bool empty() const = 0;
  /**
   * @brief Clear the internal state of the writer, discarding any input or
   * output buffers.
   */
  void clear();
  /**
   * @brief Returns a pointer to the uncompressed data.
   */
  virtual const std::byte* data() const = 0;
  /**
   * @brief Returns a pointer to the compressed data. This will only be called
   * after `end()`.
   */
  virtual const std::byte* compressedData() const = 0;

protected:
  virtual void handleClear() = 0;
};

/**
 * @brief An in-memory IChunkWriter implementation backed by a
 * growable buffer.
 */
class MCAP_PUBLIC BufferWriter final : public IChunkWriter {
public:
  explicit BufferWriter(uint64_t chunkSize = 0);

  void handleWrite(const std::byte* data, uint64_t size) override;
  void end() override;
  uint64_t size() const override;
  uint64_t compressedSize() const override;
  bool empty() const override;
  void handleClear() override;
  const std::byte* data() const override;
  const std::byte* compressedData() const override;

private:
  internal::ByteBuffer buffer_;
};

#ifndef MCAP_COMPRESSION_NO_LZ4
/**
 * @brief An in-memory IChunkWriter implementation that holds data in a
 * temporary buffer before flushing to an LZ4-compressed buffer.
 */
class MCAP_PUBLIC LZ4Writer final : public IChunkWriter {
public:
  LZ4Writer(CompressionLevel compressionLevel, uint64_t chunkSize);

  void handleWrite(const std::byte* data, uint64_t size) override;
  void end() override;
  uint64_t size() const override;
  uint64_t compressedSize() const override;
  bool empty() const override;
  void handleClear() override;
  const std::byte* data() const override;
  const std::byte* compressedData() const override;

private:
  internal::ByteBuffer uncompressedBuffer_;
  std::vector<std::byte> compressedBuffer_;
  CompressionLevel compressionLevel_;
};
#endif

#ifndef MCAP_COMPRESSION_NO_ZSTD
/**
 * @brief An in-memory IChunkWriter implementation that holds data in a
 * temporary buffer before flushing to an ZStandard-compressed buffer.
 */
class MCAP_PUBLIC ZStdWriter final : public IChunkWriter {
public:
  ZStdWriter(CompressionLevel compressionLevel, uint64_t chunkSize);
  ~ZStdWriter() override;

  void handleWrite(const std::byte* data, uint64_t size) override;
  void end() override;
  uint64_t size() const override;
  uint64_t compressedSize() const override;
  bool empty() const override;
  void handleClear() override;
  const std::byte* data() const override;
  const std::byte* compressedData() const override;

private:
  internal::ByteBuffer uncompressedBuffer_;
  std::vector<std::byte> compressedBuffer_;
  ZSTD_CCtx_s* zstdContext_ = nullptr;
};
#endif

/**
 * @brief Provides a write interface to an MCAP file.
 */
class MCAP_PUBLIC McapWriter final {
public:
  ~McapWriter();

  /**
   * @brief Open a new MCAP file for writing and write the header.
   *
   * If the writer was already opened, this calls `close`() first to reset the state.
   * A writer may be re-used after being reset via `close`() or `terminate`().
   * After a failed write, call `terminate`() first, because `close`() reports the failure again.
   *
   * @param filename Filename of the MCAP file to write.
   * @param options Options for MCAP writing. `profile` is required.
   * @return A non-success status if the file could not be opened for writing.
   * @throws std::system_error if writing to a file or std::ostream fails.
   */
  Status open(std::string_view filename, const McapWriterOptions& options);

  /**
   * @brief Open a new MCAP file for writing and write the header.
   *
   * If the writer was already opened, this calls `close`() first to reset the state.
   * A writer may be re-used after being reset via `close`() or `terminate`().
   * After a failed write, call `terminate`() first, because `close`() reports the failure again.
   *
   * @param writer An implementation of the IWritable interface. Output bytes
   *   will be written to this object.
   * @param options Options for MCAP writing. `profile` is required.
   * @throws std::system_error if writing to a file or std::ostream fails.
   */
  void open(IWritable& writer, const McapWriterOptions& options);

  /**
   * @brief Open a new MCAP file for writing and write the header.
   *
   * If the writer was already opened, this calls `close`() first to reset the state.
   * A writer may be re-used after being reset via `close`() or `terminate`().
   * After a failed write, call `terminate`() first, because `close`() reports the failure again.
   *
   * @param stream Output stream to write to.
   * @param options Options for MCAP writing. `profile` is required.
   * @throws std::system_error if writing to a file or std::ostream fails.
   */
  void open(std::ostream& stream, const McapWriterOptions& options);

  /**
   * @brief Write the MCAP footer, flush pending writes to the output stream,
   * and reset internal state. The writer may be re-used with another call to open afterwards.
   *
   * Call this before destroying the writer to find out whether every write succeeded, because the
   * destructor ignores errors.
   *
   * @throws std::system_error if this or an earlier write to a file or std::ostream failed.
   */
  void close();

  /**
   * @brief Reset internal state without writing the MCAP footer or flushing
   * pending writes. This should only be used in error cases as the output MCAP
   * file will be truncated. The writer may be re-used with another call to open afterwards.
   */
  void terminate();

  /**
   * @brief Add a new schema to the MCAP file and set `schema.id` to a generated
   * schema id. The schema id is used when adding channels to the file.
   *
   * Schemas are not cleared when the state is reset via `close`() or `terminate`().
   * If you're re-using a writer for multiple files in a row, the schemas only need
   * to be added once, before first use.
   *
   * This method does not de-duplicate schemas.
   *
   * @param schema Description of the schema to register. The `id` field is
   *   ignored and will be set to a generated schema id.
   */
  void addSchema(Schema& schema);

  /**
   * @brief Add a new channel to the MCAP file and set `channel.id` to a
   * generated channel id. The channel id is used when adding messages to the
   * file.
   *
   * Channels are not cleared when the state is reset via `close`() or `terminate`().
   * If you're re-using a writer for multiple files in a row, the channels only need
   * to be added once, before first use.
   *
   * This method does not de-duplicate channels.
   *
   * @param channel Description of the channel to register. The `id` value is
   *   ignored and will be set to a generated channel id.
   */
  void addChannel(Channel& channel);

  /**
   * @brief Write a message to the output stream.
   *
   * @param msg Message to add.
   * @return A non-zero error code on failure.
   * @throws std::system_error if writing to a file or std::ostream fails. All messages in
   *   the current chunk are then lost.
   */
  Status write(const Message& message);

  /**
   * @brief Write a message to the output stream, gathering its payload from a
   * list of buffers.
   *
   * The payload written is the concatenation of the spans in `payload`, in
   * the given order.
   *
   * @param header Message header fields to add.
   * @param payload Pointer to an array of spans making up the message
   *   payload.
   * @param payloadCount Number of spans in `payload`.
   * @return A non-zero error code on failure.
   * @throws std::system_error if writing to a file or std::ostream fails. All messages in
   *   the current chunk are then lost.
   */
  Status write(const MessageHeader& header, const ByteSpan* payload, std::size_t payloadCount);

  /**
   * @brief Write an attachment to the output stream.
   *
   * @param attachment Attachment to add. The `attachment.crc` will be
   * calculated and set if configuration options allow CRC calculation.
   * @return A non-zero error code on failure.
   * @throws std::system_error if writing to a file or std::ostream fails.
   */
  Status write(Attachment& attachment);

  /**
   * @brief Write an attachment to the output stream, gathering its payload
   * from a list of buffers.
   *
   * The payload written is the concatenation of the spans in `payload`, in
   * the given order. A CRC covering `header` and `payload` is calculated
   * and written to the output if configuration options allow CRC
   * calculation.
   *
   * @param header Attachment header fields to add.
   * @param payload Pointer to an array of spans making up the attachment
   *   payload.
   * @param payloadCount Number of spans in `payload`.
   * @return A non-zero error code on failure.
   * @throws std::system_error if writing to a file or std::ostream fails.
   */
  Status write(const AttachmentHeader& header, const ByteSpan* payload, std::size_t payloadCount);

  /**
   * @brief Write a metadata record to the output stream.
   *
   * @param metadata Named group of key/value string pairs to add.
   * @return A non-zero error code on failure.
   * @throws std::system_error if writing to a file or std::ostream fails.
   */
  Status write(const Metadata& metadata);

  /**
   * @brief Current MCAP file-level statistics. This is written as a Statistics
   * record in the Summary section of the MCAP file.
   */
  const Statistics& statistics() const;

  /**
   * @brief Returns a pointer to the IWritable data destination backing this
   * writer. Will return nullptr if the writer is not open.
   */
  IWritable* dataSink();

  /**
   * @brief finishes the current chunk in progress and writes it to the file, if a chunk
   * is in progress.
   * @throws std::system_error if writing to a file or std::ostream fails. All messages in
   *   the current chunk are then lost.
   */
  void closeLastChunk();

  // The following static methods are used for serialization of records and
  // primitives to an output stream. They are not intended to be used directly
  // unless you are implementing a lower level writer or tests

  static void writeMagic(IWritable& output);

  static uint64_t write(IWritable& output, const Header& header);
  static uint64_t write(IWritable& output, const Footer& footer, bool crcEnabled);
  static uint64_t write(IWritable& output, const Schema& schema);
  static uint64_t write(IWritable& output, const Channel& channel);
  static uint64_t getRecordSize(const Message& message);
  static uint64_t write(IWritable& output, const Message& message);
  static uint64_t write(IWritable& output, const MessageHeader& header, const ByteSpan* payload,
                        std::size_t payloadCount);
  static uint64_t write(IWritable& output, const Attachment& attachment);
  static uint64_t write(IWritable& output, const AttachmentHeader& header, const ByteSpan* payload,
                        std::size_t payloadCount, uint32_t crc);
  static uint64_t write(IWritable& output, const Metadata& metadata);
  static uint64_t write(IWritable& output, const Chunk& chunk);
  static uint64_t write(IWritable& output, const MessageIndex& index);
  static uint64_t write(IWritable& output, const ChunkIndex& index);
  static uint64_t write(IWritable& output, const AttachmentIndex& index);
  static uint64_t write(IWritable& output, const MetadataIndex& index);
  static uint64_t write(IWritable& output, const Statistics& stats);
  static uint64_t write(IWritable& output, const SummaryOffset& summaryOffset);
  static uint64_t write(IWritable& output, const DataEnd& dataEnd);
  static uint64_t write(IWritable& output, const Record& record);

  static void write(IWritable& output, const std::string_view str);
  static void write(IWritable& output, const ByteArray bytes);
  static void write(IWritable& output, OpCode value);
  static void write(IWritable& output, uint16_t value);
  static void write(IWritable& output, uint32_t value);
  static void write(IWritable& output, uint64_t value);
  static void write(IWritable& output, const std::byte* data, uint64_t size);
  static void write(IWritable& output, const KeyValueMap& map, uint32_t size = 0);

private:
  McapWriterOptions options_{""};
  uint64_t chunkSize_ = DefaultChunkSize;
  IWritable* output_ = nullptr;
  std::unique_ptr<FileWriter> fileOutput_;
  std::unique_ptr<StreamWriter> streamOutput_;
  internal::ByteBuffer uncompressedChunk_;
  std::vector<std::byte> compressedChunk_;
#ifndef MCAP_COMPRESSION_NO_ZSTD
  std::unique_ptr<ZSTD_CCtx_s, internal::ZStdContextDeleter> zstdContext_;
#endif
  std::vector<Schema> schemas_;
  std::vector<Channel> channels_;
  std::vector<AttachmentIndex> attachmentIndex_;
  std::vector<MetadataIndex> metadataIndex_;
  std::vector<ChunkIndex> chunkIndex_;
  Statistics statistics_{};
  std::unordered_set<SchemaId> writtenSchemas_;
  std::vector<MessageIndex> currentMessageIndex_;
  Timestamp currentChunkStart_ = MaxTime;
  Timestamp currentChunkEnd_ = 0;
  Compression compression_ = Compression::None;
  uint64_t uncompressedSize_ = 0;
  bool opened_ = false;

  bool compressChunk();
  void writeChunk(IWritable& output);
  void writeChunkRecords(IWritable& output);
  void writeEndOfFile();
  void resetChunk();
  Status writeAttachment(const AttachmentHeader& header, const ByteSpan* payload,
                         std::size_t payloadCount, uint32_t& crc);
};

}  // namespace mcap

#ifdef MCAP_IMPLEMENTATION
#  include "writer.inl"
#endif

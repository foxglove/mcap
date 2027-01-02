#pragma once

#include "read_job_queue.hpp"
#include "types.hpp"
#include "visibility.hpp"
#include <algorithm>
#include <cassert>
#include <cstdio>
#include <fstream>
#include <iostream>  // Not used here, but programs may rely on this header to include it.
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <variant>  // Not used here either.
#include <vector>

namespace mcap {

namespace internal {
struct ChunkPrefetcher;
}  // namespace internal

enum struct ReadSummaryMethod {
  /**
   * @brief Parse the Summary section to produce seeking indexes and summary
   * statistics. If the Summary section is not present or corrupt, a failure
   * Status is returned and the seeking indexes and summary statistics are not
   * populated. If the Summary section omits channels or schemas, later reads can
   * stop at a message that needs them. ForceScan finds them.
   */
  NoFallbackScan,
  /**
   * @brief If the Summary section is missing or incomplete, allow falling back
   * to reading the file sequentially to produce seeking indexes and summary
   * statistics. A Summary section with chunk indexes is incomplete if it does not
   * contain the channels and schemas of their messages. In that case, the indexes
   * and statistics still come from the Summary section.
   */
  AllowFallbackScan,
  /**
   * @brief Read the file sequentially from Header to DataEnd to produce seeking
   * indexes and summary statistics.
   */
  ForceScan,
};

/**
 * @brief An abstract interface for reading MCAP data.
 */
struct MCAP_PUBLIC IReadable {
  virtual ~IReadable() = default;

  /**
   * @brief Returns the size of the file in bytes.
   *
   * @return uint64_t The total number of bytes in the MCAP file.
   */
  virtual uint64_t size() const = 0;
  /**
   * @brief This method is called by MCAP reader classes when they need to read
   * a portion of the file.
   *
   * @param output A pointer to a pointer to the buffer to write to. This method
   *   is expected to either maintain an internal buffer, read data into it, and
   *   update this pointer to point at the internal buffer, or update this
   *   pointer to point directly at the source data if possible. The pointer and
   *   data must remain valid and unmodified until the next call to read().
   * @param offset The offset in bytes from the beginning of the file to read.
   * @param size The number of bytes to read.
   * @return uint64_t Number of bytes actually read. This may be less than the
   *   requested size if the end of the file is reached. The output pointer must
   *   be readable from `output` to `output + size`. If the read fails, this
   *   method should return 0.
   */
  virtual uint64_t read(std::byte** output, uint64_t offset, uint64_t size) = 0;
  /**
   * @brief Whether several threads can call `readInto()` at the same time, also while another
   * thread is in `read()`. If they can, the threads that decompress chunks also read them, which is
   * faster for files that are in memory or on a fast drive. See
   * `ReadMessageOptions::decompressionThreads`.
   *
   * The default `readInto()` calls `read()`, which usually uses one buffer for all threads.
   * Override `readInto()` before returning true here, unless `read()` itself is safe to call from
   * several threads, for example because it returns pointers into memory.
   */
  virtual bool supportsConcurrentRead() const {
    return false;
  }
  /**
   * @brief Like `read()`, but copies the data into the caller's buffer. The default implementation
   * calls `read()`.
   *
   * @param output The buffer to write to, with space for `size` bytes.
   * @param offset The offset in bytes from the beginning of the file to read.
   * @param size The number of bytes to read.
   * @return uint64_t Number of bytes actually read, or 0 if the read fails.
   */
  virtual uint64_t readInto(std::byte* output, uint64_t offset, uint64_t size) {
    std::byte* data = nullptr;
    const uint64_t bytesRead = read(&data, offset, size);
    std::copy_n(data, bytesRead, output);
    return bytesRead;
  }
};

/**
 * @brief IReadable implementation wrapping a FILE* pointer created by fopen()
 * and a read buffer.
 */
class MCAP_PUBLIC FileReader final : public IReadable {
public:
  FileReader(std::FILE* file);

  uint64_t size() const override;
  uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override;
  /**
   * @brief True if the FILE* supports positional reads. Always false on Windows and if the library
   * was compiled with `MCAP_NO_THREADS`.
   */
  bool supportsConcurrentRead() const override;
  uint64_t readInto(std::byte* output, uint64_t offset, uint64_t size) override;

private:
  // Numeric type returned by the tell/seek operations. Necessary because long on Windows is 32
  // bits so the standard C library interfaces don't work for files larger than 2GiB.
#if defined _WIN32 || defined __CYGWIN__
  typedef __int64 offset_type;
#else
  typedef long offset_type;
#endif

  static_assert((offset_type)(uint64_t)std::numeric_limits<offset_type>::max() ==
                  std::numeric_limits<offset_type>::max(),
                "offset_type should fit in uint64_t");

  std::FILE* file_;
  std::vector<std::byte> buffer_;
  uint64_t size_;
  uint64_t position_;
};

/**
 * @brief IReadable implementation wrapping a std::ifstream input file stream.
 */
class MCAP_PUBLIC FileStreamReader final : public IReadable {
public:
  FileStreamReader(std::ifstream& stream);

  uint64_t size() const override;
  uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override;

private:
  std::ifstream& stream_;
  std::vector<std::byte> buffer_;
  uint64_t size_;
  uint64_t position_;
};

/**
 * @brief An abstract interface for compressed readers.
 */
class MCAP_PUBLIC ICompressedReader : public IReadable {
public:
  virtual ~ICompressedReader() override = default;

  /**
   * @brief Reset the reader state, clearing any internal buffers and state, and
   * initialize with new compressed data.
   *
   * @param data Compressed data to read from.
   * @param size Size of the compressed data in bytes.
   * @param uncompressedSize Size of the data in bytes after decompression. A
   *   buffer of this size will be allocated for the uncompressed data.
   */
  virtual void reset(const std::byte* data, uint64_t size, uint64_t uncompressedSize) = 0;
  /**
   * @brief Report the current status of decompression. A StatusCode other than
   * `StatusCode::Success` after `reset()` is called indicates the decompression
   * was not successful and the reader is in an invalid state.
   */
  virtual Status status() const = 0;
};

/**
 * @brief A "null" compressed reader that directly passes through uncompressed
 * data. No internal buffers are allocated.
 */
class MCAP_PUBLIC BufferReader final : public ICompressedReader {
public:
  void reset(const std::byte* data, uint64_t size, uint64_t uncompressedSize) override;
  uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override;
  uint64_t size() const override;
  Status status() const override;

  BufferReader() = default;
  BufferReader(const BufferReader&) = delete;
  BufferReader& operator=(const BufferReader&) = delete;
  BufferReader(BufferReader&&) = delete;
  BufferReader& operator=(BufferReader&&) = delete;

private:
  const std::byte* data_;
  uint64_t size_;
};

#ifndef MCAP_COMPRESSION_NO_ZSTD
/**
 * @brief ICompressedReader implementation that decompresses Zstandard
 * (https://facebook.github.io/zstd/) data.
 */
class MCAP_PUBLIC ZStdReader final : public ICompressedReader {
public:
  void reset(const std::byte* data, uint64_t size, uint64_t uncompressedSize) override;
  uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override;
  uint64_t size() const override;
  Status status() const override;

  /**
   * @brief Decompresses an entire Zstd-compressed chunk into `output`.
   *
   * @param data The Zstd-compressed input chunk.
   * @param compressedSize The size of the Zstd-compressed input.
   * @param uncompressedSize The size of the data once uncompressed.
   * @param output The output vector. This will be resized to `uncompressedSize` to fit the data,
   * or 0 if the decompression encountered an error.
   * @return Status
   */
  static Status DecompressAll(const std::byte* data, uint64_t compressedSize,
                              uint64_t uncompressedSize, ByteArray* output);
  ZStdReader() = default;
  ZStdReader(const ZStdReader&) = delete;
  ZStdReader& operator=(const ZStdReader&) = delete;
  ZStdReader(ZStdReader&&) = delete;
  ZStdReader& operator=(ZStdReader&&) = delete;
  ~ZStdReader() override;

private:
  friend struct IndexedMessageReader;

  // Like DecompressAll(), but re-uses the decompression context.
  Status decompress_(const std::byte* data, uint64_t compressedSize, uint64_t uncompressedSize,
                     ByteArray* output);

  void* decompressionContext_ = nullptr;  // ZSTD_DCtx*
  Status status_;
  ByteArray uncompressedData_;
};
#endif

#ifndef MCAP_COMPRESSION_NO_LZ4
/**
 * @brief ICompressedReader implementation that decompresses LZ4
 * (https://lz4.github.io/lz4/) data.
 */
class MCAP_PUBLIC LZ4Reader final : public ICompressedReader {
public:
  void reset(const std::byte* data, uint64_t size, uint64_t uncompressedSize) override;
  uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override;
  uint64_t size() const override;
  Status status() const override;

  /**
   * @brief Decompresses an entire LZ4-encoded chunk into `output`.
   *
   * @param data The LZ4-compressed input chunk.
   * @param size The size of the LZ4-compressed input.
   * @param uncompressedSize The size of the data once uncompressed.
   * @param output The output vector. This will be resized to `uncompressedSize` to fit the data,
   * or 0 if the decompression encountered an error.
   * @return Status
   */
  Status decompressAll(const std::byte* data, uint64_t size, uint64_t uncompressedSize,
                       ByteArray* output);
  LZ4Reader();
  LZ4Reader(const LZ4Reader&) = delete;
  LZ4Reader& operator=(const LZ4Reader&) = delete;
  LZ4Reader(LZ4Reader&&) = delete;
  LZ4Reader& operator=(LZ4Reader&&) = delete;
  ~LZ4Reader() override;

private:
  void* decompressionContext_ = nullptr;  // LZ4F_dctx*
  Status status_;
  const std::byte* compressedData_;
  ByteArray uncompressedData_;
  uint64_t compressedSize_;
  uint64_t uncompressedSize_;
};
#endif

struct LinearMessageView;
struct IndexedMessageReader;

/**
 * @brief Options for reading messages out of an MCAP file.
 */
struct MCAP_PUBLIC ReadMessageOptions {
public:
  /**
   * @brief Only messages with log timestamps greater or equal to startTime will be included.
   *
   * @deprecated Use `startingAt()` (same behavior) or `startingAfter()`. An explicit bound takes
   * precedence over this field.
   */
  [[deprecated(
    "use the startingAt() setter (same inclusive behavior) or startingAfter() instead")]]  //
  Timestamp startTime = 0;
  /**
   * @brief Only messages with log timestamps less than endTime will be included.
   *
   * @deprecated Use `endingBefore()` (same behavior) or `endingAt()`. An explicit bound takes
   * precedence over this field.
   */
  [[deprecated(
    "use the endingBefore() setter (same exclusive behavior) or endingAt() instead")]]  //
  Timestamp endTime = MaxTime;
  /**
   * @brief Limit reading to messages with log timestamps at or after this time (inclusive
   * lower bound). Replaces any previously-set lower bound.
   */
  ReadMessageOptions& startingAt(Timestamp time) {
    startAt_ = time;
    startAfter_ = std::nullopt;
    return *this;
  }
  /**
   * @brief Limit reading to messages with log timestamps strictly after this time (exclusive
   * lower bound). `startingAfter(MaxTime)` matches nothing: a valid empty query on its own or
   * with `endingAt(MaxTime)`, a crossed range with any other upper bound. Replaces any
   * previously-set lower bound.
   */
  ReadMessageOptions& startingAfter(Timestamp time) {
    startAfter_ = time;
    startAt_ = std::nullopt;
    return *this;
  }
  /**
   * @brief Limit reading to messages with log timestamps at or before this time (inclusive
   * upper bound). `endingAt(MaxTime)` means no upper bound. Replaces any previously-set upper
   * bound.
   */
  ReadMessageOptions& endingAt(Timestamp time) {
    endAt_ = time;
    endBefore_ = std::nullopt;
    return *this;
  }
  /**
   * @brief Limit reading to messages with log timestamps strictly before this time (exclusive
   * upper bound). Replaces any previously-set upper bound.
   */
  ReadMessageOptions& endingBefore(Timestamp time) {
    endBefore_ = time;
    endAt_ = std::nullopt;
    return *this;
  }
  /**
   * @brief Whether a message logged at `logTime` falls inside the requested time range.
   */
  bool includesLogTime(Timestamp logTime) const {
    return lowerBoundIncludes_(logTime) && upperBoundIncludes_(logTime);
  }
  /**
   * @brief Whether any log time in the closed interval [`first`, `last`] falls inside the
   * requested time range. Readers use it to skip chunks.
   */
  bool overlapsLogTimes(Timestamp first, Timestamp last) const {
    return lowerBoundIncludes_(last) && upperBoundIncludes_(first);
  }
  /**
   * @brief If provided, `topicFilter` is called on all topics found in the MCAP file. If
   * `topicFilter` returns true for a given channel, messages from that channel will be included.
   * if not provided, messages from all channels are provided.
   */
  std::function<bool(std::string_view)> topicFilter;
  enum struct ReadOrder { FileOrder, LogTimeOrder, ReverseLogTimeOrder };
  /**
   * @brief Set the expected order that messages should be returned in.
   * if readOrder == FileOrder, messages will be returned in the order they appear in the MCAP file.
   * if readOrder == LogTimeOrder, messages will be returned in ascending log time order.
   * if readOrder == ReverseLogTimeOrder, messages will be returned in descending log time order.
   *
   * LogTimeOrder and ReverseLogTimeOrder keep each chunk decompressed in memory from its first
   * message to its last, so memory use grows with the number of chunks whose time ranges overlap.
   * For a file written far out of log time order, that can be close to the uncompressed size of
   * the whole file. The memory stays allocated at its peak until the iteration reaches the end or
   * the iterator is destroyed. FileOrder keeps one chunk in memory at a time. To read such a file
   * in time order more than once, rewrite it once with `mcap sort`, which needs at least as much
   * memory.
   */
  ReadOrder readOrder = ReadOrder::FileOrder;
  /**
   * @brief Number of threads that decompress chunks ahead of the message being read, for reads in
   * LogTimeOrder and ReverseLogTimeOrder. 0 decompresses each chunk on the calling thread when it
   * is needed. Reads in FileOrder do not use threads.
   *
   * Messages and problems are the same for any number of threads, and all callbacks stay on the
   * calling thread. The threads also read the chunks if the data source supports it, see
   * `IReadable::supportsConcurrentRead()`. Otherwise, all reads stay on the calling thread.
   *
   * Up to this many chunks are held in memory, both as they are in the file and decompressed, in
   * addition to those being read. If chunks are small, it is as many as hold 64 KiB per thread.
   *
   * The threads stop when the iterator is destroyed and when the McapReader is closed or opens
   * another file. Until then, the data source passed to `McapReader::open()` has to stay valid,
   * also between messages.
   *
   * This helps most with zstd and with chunks of 100 KB or more, and can also help with large
   * uncompressed chunks. With smaller chunks, it can be slower than 0.
   *
   * This has no effect if the library is compiled with `MCAP_NO_THREADS`. Otherwise, link with the
   * platform's thread library.
   */
  uint32_t decompressionThreads = 0;
  /**
   * @brief Check the CRC of each chunk before returning its messages. A chunk that does not match
   * stops the iteration with `StatusCode::InvalidCRC`, and none of its messages are returned.
   * Chunks without a CRC are not checked.
   *
   * If the Summary section is missing or incomplete, the log time orders first scan the file, and
   * that scan checks CRCs too. If one does not match, no messages are returned. Channels and
   * schemas already loaded by `readSummary()` or an earlier read are not checked again.
   */
  bool validateChunkCRCs = false;

  // Constructors and special members are declared inside this suppression region: their
  // implicit initialization of the deprecated members counts as a use.
  MCAP_DIAGNOSTIC_PUSH
  MCAP_IGNORE_DEPRECATED
  /**
   * @brief Equivalent to `startingAt(startingAtTime).endingBefore(endingBeforeTime)`.
   *
   * @deprecated Use the `startingAt()`/`endingBefore()` setters, which name the kind of bound.
   */
  [[deprecated("use the startingAt()/endingBefore() setters instead")]]  //
  ReadMessageOptions(Timestamp startingAtTime, Timestamp endingBeforeTime)
      : startAt_(startingAtTime)
      , endBefore_(endingBeforeTime) {}

  ReadMessageOptions() = default;
  ReadMessageOptions(const ReadMessageOptions&) = default;
  ReadMessageOptions(ReadMessageOptions&&) = default;
  ReadMessageOptions& operator=(const ReadMessageOptions&) = default;
  ReadMessageOptions& operator=(ReadMessageOptions&&) = default;
  ~ReadMessageOptions() = default;
  MCAP_DIAGNOSTIC_POP

  /**
   * @brief Validate the configuration. A crossed time range is an error; an empty one is not.
   */
  Status validate() const;

private:
  bool lowerBoundIncludes_(Timestamp logTime) const;
  bool upperBoundIncludes_(Timestamp logTime) const;

  // At most one of each pair is set; both empty means no bound was provided on that side.
  std::optional<Timestamp> startAt_;
  std::optional<Timestamp> startAfter_;
  std::optional<Timestamp> endAt_;
  std::optional<Timestamp> endBefore_;
};

/**
 * @brief Provides a read interface to an MCAP file.
 */
class MCAP_PUBLIC McapReader final {
public:
  ~McapReader();

  /**
   * @brief Opens an MCAP file for reading from an already constructed IReadable
   * implementation.
   *
   * @param reader An implementation of the IReader interface that provides raw
   *   MCAP data.
   * @return Status StatusCode::Success on success. If a non-success Status is
   *   returned, the data source is not considered open and McapReader is not
   *   usable until `open()` is called and a success response is returned.
   */
  Status open(IReadable& reader);
  /**
   * @brief Opens an MCAP file for reading from a given filename.
   *
   * @param filename Filename to open.
   * @return Status StatusCode::Success on success. If a non-success Status is
   *   returned, the data source is not considered open and McapReader is not
   *   usable until `open()` is called and a success response is returned.
   */
  Status open(std::string_view filename);
  /**
   * @brief Opens an MCAP file for reading from a std::ifstream input file
   * stream.
   *
   * @param stream Input file stream to read MCAP data from.
   * @return Status StatusCode::Success on success. If a non-success Status is
   *   returned, the file is not considered open and McapReader is not usable
   *   until `open()` is called and a success response is returned.
   */
  Status open(std::ifstream& stream);

  /**
   * @brief Closes the MCAP file, clearing any internal data structures and
   * state and dropping the data source reference.
   *
   */
  void close();

  /**
   * @brief Read and parse the Summary section at the end of the MCAP file, if
   * available. This will populate internal indexes to allow for efficient
   * summarization and random access. This method will automatically be called
   * upon requesting summary data or first seek if Summary section parsing is
   * allowed by the configuration options.
   *
   * If the file ends before a scan reaches a DataEnd record, for example because the file is
   * truncated, this still returns Success with what the scan found. The problem is passed to
   * `onProblem`. Views from `readMessages()` also report it after their messages, unless another
   * problem ended them. A scan that finds a record it cannot parse fails, unless it was only
   * looking for channels and schemas missing from the Summary section. That is reported in the same
   * way.
   */
  Status readSummary(
    ReadSummaryMethod method, const ProblemCallback& onProblem = [](const Status&) {});

  /**
   * @brief Returns an iterable view with `begin()` and `end()` methods for
   * iterating all Messages in the MCAP file.
   * If the reader has not been opened, the returned view is empty and its
   * `status()` reports `NotOpen`. Problems encountered while iterating are
   * also recorded on the view, so `status()` can be checked after iteration
   * to find out whether the read completed without problems. The first problem
   * stops the iteration, in every read order; messages after it are not
   * returned. To recover messages from a damaged file, use `mcap recover`.
   */
  LinearMessageView readMessages();
  /**
   * @brief Returns an iterable view with `begin()` and `end()` methods for
   * iterating all Messages in the MCAP file.
   * If the reader has not been opened, the returned view is empty and its
   * `status()` reports `NotOpen`. Problems encountered while iterating are
   * delivered to `onProblem` and also recorded on the view, so `status()` can
   * be checked after iteration to find out whether the read completed without
   * problems. The first problem stops the iteration, in every read order;
   * messages after it are not returned. To recover messages from a damaged
   * file, use `mcap recover`.
   *
   * @param onProblem A callback that will be called with the problem that
   *   stopped the iteration, if there was one. See `LinearMessageView` for
   *   what is reported at the end of the input.
   */
  LinearMessageView readMessages(const ProblemCallback& onProblem);
  /**
   * @brief Returns an iterable view with `begin()` and `end()` methods for
   * iterating Messages in the MCAP file.
   * Uses the options from `options` to select the messages that are yielded.
   * The first problem stops the iteration. Check `status()` on the view to find
   * out about it, or use readMessages(onProblem, options) to be notified.
   * Invalid `options` (see ReadMessageOptions::validate()) yield an empty view.
   *
   * @param options Options controlling which messages are yielded and in what
   *   order.
   */
  LinearMessageView readMessages(const ReadMessageOptions& options);
  /**
   * @brief Returns an iterable view with `begin()` and `end()` methods for
   * iterating Messages in the MCAP file. If a non-zero `startingAt` is
   * provided, this will first parse the Summary section (by calling
   * `readSummary()`) if allowed by the configuration options and it has not
   * been parsed yet.
   *
   * @param startingAt Start time in nanoseconds (inclusive). Messages before
   *   this time will not be returned.
   * @param endingBefore Optional end time in nanoseconds (exclusive). Messages
   *   equal to or after this time will not be returned.
   *
   * @deprecated Use readMessages(const ReadMessageOptions&) with `startingAt()`/`endingBefore()`.
   */
  [[deprecated(
    "use readMessages(ReadMessageOptions) with startingAt()/endingBefore() instead")]]  //
  LinearMessageView
  readMessages(Timestamp startingAt, Timestamp endingBefore = MaxTime);
  /**
   * @brief Returns an iterable view with `begin()` and `end()` methods for
   * iterating Messages in the MCAP file. If a non-zero `startingAt` is
   * provided, this will first parse the Summary section (by calling
   * `readSummary()`) if allowed by the configuration options and it has not
   * been parsed yet.
   *
   * @param onProblem A callback that will be called with the problem that
   *   stopped the iteration, if there was one.
   * @param startingAt Start time in nanoseconds (inclusive). Messages before
   *   this time will not be returned.
   * @param endingBefore Optional end time in nanoseconds (exclusive). Messages
   *   equal to or after this time will not be returned.
   *
   * @deprecated Use readMessages(onProblem, const ReadMessageOptions&) with
   * `startingAt()`/`endingBefore()`.
   */
  [[deprecated(
    "use readMessages(onProblem, ReadMessageOptions) with startingAt()/endingBefore() "
    "instead")]]  //
  LinearMessageView
  readMessages(const ProblemCallback& onProblem, Timestamp startingAt,
               Timestamp endingBefore = MaxTime);

  /**
   * @brief Returns an iterable view with `begin()` and `end()` methods for
   * iterating Messages in the MCAP file.
   * Uses the options from `options` to select the messages that are yielded.
   * If the reader has not been opened, the returned view is empty and its
   * `status()` reports `NotOpen`. If `options` is not valid, such as a time
   * range whose end is before its start, the returned view is empty and its
   * `status()` reports `InvalidMessageReadOptions`; `onProblem` receives the
   * same status. Problems encountered while iterating are delivered to
   * `onProblem` and also recorded on the view, so `status()` can be checked
   * after iteration to find out whether the read completed without problems.
   * The first problem stops the iteration, in every read order; messages after
   * it are not returned. To recover messages from a damaged file, use
   * `mcap recover`.
   *
   * @param onProblem A callback that will be called with the problem that
   *   stopped the iteration, if there was one.
   * @param options Options controlling which messages are yielded and in what
   *   order.
   */
  LinearMessageView readMessages(const ProblemCallback& onProblem,
                                 const ReadMessageOptions& options);

  /**
   * @brief Returns starting and ending byte offsets that must be read to
   * iterate all messages in the given time range. If `readSummary()` has been
   * successfully called and the recording contains Chunk records, this range
   * will be narrowed to Chunk records that contain messages in the given time
   * range, unless a scan of the file found messages outside of chunks. Otherwise,
   * this range will be the entire Data section if the Data End record has been
   * found or the entire file otherwise.
   *
   * This method is automatically used by `readMessages()`, and only needs to be
   * called directly if the caller is manually constructing an iterator.
   *
   * @param startingAt Start time in nanoseconds (inclusive).
   * @param endingBefore Optional end time in nanoseconds (exclusive).
   * @return Start and end byte offsets, or `{0, 0}` if the reader is not open.
   */
  std::pair<ByteOffset, ByteOffset> byteRange(Timestamp startingAt,
                                              Timestamp endingBefore = MaxTime) const;

  /**
   * @brief Returns a pointer to the IReadable data source backing this reader.
   * Will return nullptr if the reader is not open.
   */
  IReadable* dataSource();

  /**
   * @brief Returns the parsed Header record, if it has been encountered.
   */
  const std::optional<Header>& header() const;
  /**
   * @brief Returns the parsed Footer record, if it has been encountered.
   */
  const std::optional<Footer>& footer() const;
  /**
   * @brief Returns the parsed Statistics record, if it has been encountered.
   */
  const std::optional<Statistics>& statistics() const;

  /**
   * @brief Returns all of the parsed Channel records. Call `readSummary()`
   * first to fully populate this data structure.
   */
  const std::unordered_map<ChannelId, ChannelPtr> channels() const;
  /**
   * @brief Returns all of the parsed Schema records. Call `readSummary()`
   * first to fully populate this data structure.
   */
  const std::unordered_map<SchemaId, SchemaPtr> schemas() const;

  /**
   * @brief Look up a Channel record by channel ID. If the Channel has not been
   * encountered yet or does not exist in the file, this will return nullptr.
   *
   * @param channelId Channel ID to search for
   * @return ChannelPtr A shared pointer to a Channel record, or nullptr
   */
  ChannelPtr channel(ChannelId channelId) const;
  /**
   * @brief Look up a Schema record by schema ID. If the Schema has not been
   * encountered yet or does not exist in the file, this will return nullptr.
   *
   * @param schemaId Schema ID to search for
   * @return SchemaPtr A shared pointer to a Schema record, or nullptr
   */
  SchemaPtr schema(SchemaId schemaId) const;

  /**
   * @brief Returns all of the parsed ChunkIndex records. Call `readSummary()`
   * first to fully populate this data structure.
   */
  const std::vector<ChunkIndex>& chunkIndexes() const;

  /**
   * @brief Returns all of the parsed MetadataIndex records. Call `readSummary()`
   * first to fully populate this data structure.
   * The multimap's keys are the `name` field from each indexed Metadata.
   */
  const std::multimap<std::string, MetadataIndex>& metadataIndexes() const;

  /**
   * @brief Returns all of the parsed AttachmentIndex records. Call `readSummary()`
   * first to fully populate this data structure.
   * The multimap's keys are the `name` field from each indexed Attachment.
   */
  const std::multimap<std::string, AttachmentIndex>& attachmentIndexes() const;

  // The following static methods are used internally for parsing MCAP records
  // and do not need to be called directly unless you are implementing your own
  // reader functionality or tests.

  static Status ReadRecord(IReadable& reader, uint64_t offset, Record* record);
  static Status ReadFooter(IReadable& reader, uint64_t offset, Footer* footer);
  /**
   * @brief Checks that the trailing magic bytes are at `offset`, which should be the end of the
   * Footer record, and that nothing follows them before `endOffset`.
   */
  static Status CheckTrailingMagic(IReadable& reader, uint64_t offset, uint64_t endOffset);

  static Status ParseHeader(const Record& record, Header* header);
  static Status ParseFooter(const Record& record, Footer* footer);
  static Status ParseSchema(const Record& record, Schema* schema);
  static Status ParseChannel(const Record& record, Channel* channel);
  static Status ParseMessage(const Record& record, Message* message);
  static Status ParseChunk(const Record& record, Chunk* chunk);
  static Status ParseMessageIndex(const Record& record, MessageIndex* messageIndex);
  static Status ParseChunkIndex(const Record& record, ChunkIndex* chunkIndex);
  static Status ParseAttachment(const Record& record, Attachment* attachment);
  static Status ParseAttachmentIndex(const Record& record, AttachmentIndex* attachmentIndex);
  static Status ParseStatistics(const Record& record, Statistics* statistics);
  static Status ParseMetadata(const Record& record, Metadata* metadata);
  static Status ParseMetadataIndex(const Record& record, MetadataIndex* metadataIndex);
  static Status ParseSummaryOffset(const Record& record, SummaryOffset* summaryOffset);
  static Status ParseDataEnd(const Record& record, DataEnd* dataEnd);

  /**
   * @brief Converts a compression string ("", "zstd", "lz4") to the Compression enum.
   */
  static std::optional<Compression> ParseCompression(const std::string_view compression);

private:
  friend LinearMessageView;
  friend IndexedMessageReader;

  IReadable* input_ = nullptr;
  std::FILE* file_ = nullptr;
  std::unique_ptr<FileReader> fileInput_;
  std::unique_ptr<FileStreamReader> fileStreamInput_;
  std::optional<Header> header_;
  std::optional<Footer> footer_;
  std::optional<Statistics> statistics_;
  std::vector<ChunkIndex> chunkIndexes_;
  std::multimap<std::string, AttachmentIndex> attachmentIndexes_;
  std::multimap<std::string, MetadataIndex> metadataIndexes_;
  std::unordered_map<SchemaId, SchemaPtr> schemas_;
  std::unordered_map<ChannelId, ChannelPtr> channels_;
  ByteOffset dataStart_ = 0;
  ByteOffset dataEnd_ = EndOffset;
  bool parsedSummary_ = false;
  // Set when a scan for the summary finds a message outside of a chunk.
  bool hasUnchunkedMessages_ = false;
  // Set if the Summary section has a Channel record. `channels_` can also have channels from
  // elsewhere.
  bool summaryHasChannels_ = false;
  // Channels that an indexed chunk has or may have messages on, but whose Channel or Schema record
  // is not in the Summary section.
  std::unordered_set<ChannelId> missingChannels_;
  // Why the scan for the summary stopped before the end of the data section, if it did.
  Status scanStatus_;
  // For IndexedMessageReaders that load chunks on other threads.
  std::vector<std::weak_ptr<internal::ChunkPrefetcher>> prefetchers_;

  void reset_();
  void stopPrefetchers_();
  // The span of the indexed chunks overlapping `options`' time range, or the whole data
  // section without a summary or when a scan found messages outside of chunks.
  std::pair<ByteOffset, ByteOffset> byteRange_(const ReadMessageOptions& options) const;
  template <typename Overlaps>
  std::pair<ByteOffset, ByteOffset> chunkRange_(const Overlaps& overlaps) const;
  Status readSummarySection_(IReadable& reader);
  Status readSummary_(ReadSummaryMethod method, const ProblemCallback& onProblem,
                      bool validateChunkCRCs);
  Status readSummaryFromScan_(IReadable& reader, bool validateChunkCRCs);
  void findMissingChannels_();
};

/**
 * @brief A low-level interface for parsing MCAP-style TLV records from a data
 * source.
 */
struct MCAP_PUBLIC RecordReader {
  ByteOffset offset;
  ByteOffset endOffset;

  RecordReader(IReadable& dataSource, ByteOffset startOffset, ByteOffset endOffset = EndOffset);

  void reset(IReadable& dataSource, ByteOffset startOffset, ByteOffset endOffset);

  std::optional<Record> next();

  const Status& status() const;

  ByteOffset curRecordOffset() const;

private:
  IReadable* dataSource_ = nullptr;
  Status status_;
  Record curRecord_;
};

struct MCAP_PUBLIC TypedChunkReader {
  std::function<void(const SchemaPtr, ByteOffset)> onSchema;
  std::function<void(const ChannelPtr, ByteOffset)> onChannel;
  std::function<void(const Message&, ByteOffset)> onMessage;
  std::function<void(const Record&, ByteOffset)> onUnknownRecord;
  /**
   * @brief Check the chunk's CRC in `reset()`. If it does not match, `status()` is `InvalidCRC`
   * until `next()` is called, which returns no records. Chunks without a CRC are not checked.
   */
  bool validateCRC = false;

  TypedChunkReader();
  TypedChunkReader(const TypedChunkReader&) = delete;
  TypedChunkReader& operator=(const TypedChunkReader&) = delete;
  TypedChunkReader(TypedChunkReader&&) = delete;
  TypedChunkReader& operator=(TypedChunkReader&&) = delete;

  void reset(const Chunk& chunk, Compression compression);

  bool next();

  ByteOffset offset() const;

  const Status& status() const;

private:
  RecordReader reader_;
  Status status_;
  BufferReader uncompressedReader_;
#ifndef MCAP_COMPRESSION_NO_LZ4
  LZ4Reader lz4Reader_;
#endif
#ifndef MCAP_COMPRESSION_NO_ZSTD
  ZStdReader zstdReader_;
#endif
};

/**
 * @brief A mid-level interface for parsing and validating MCAP records from a
 * data source. See `expectedEnd` for what it expects at the end of its range.
 */
struct MCAP_PUBLIC TypedRecordReader {
  /**
   * @brief What the reader expects at the end of its range.
   */
  enum class ExpectedEnd {
    /**
     * `FooterAndMagic` when the range runs to the end of the input, as it does
     * with the default `endOffset`, and `AnyRecordBoundary` otherwise.
     */
    Default,
    /**
     * A whole file: the range must end with a Footer record followed by the
     * trailing magic bytes, and nothing after them. Otherwise `status()`
     * reports `MagicMismatch` for missing or wrong magic bytes, or
     * `InvalidFile` for bytes after them or a range that ends at a record
     * boundary without a Footer.
     */
    FooterAndMagic,
    /**
     * A fragment of a file: the range may end at any record boundary, and
     * the trailing magic bytes are not expected.
     */
    AnyRecordBoundary,
  };
  ExpectedEnd expectedEnd = ExpectedEnd::Default;
  /**
   * @brief Check the CRC of each chunk before reading the records in it. If it does not match,
   * `status()` reports `InvalidCRC`, and `next()` continues after the chunk. Chunks without a CRC
   * are not checked.
   */
  bool validateChunkCRCs = false;

  std::function<void(const Header&, ByteOffset)> onHeader;
  std::function<void(const Footer&, ByteOffset)> onFooter;
  std::function<void(const SchemaPtr, ByteOffset, std::optional<ByteOffset>)> onSchema;
  std::function<void(const ChannelPtr, ByteOffset, std::optional<ByteOffset>)> onChannel;
  std::function<void(const Message&, ByteOffset, std::optional<ByteOffset>)> onMessage;
  std::function<void(const Chunk&, ByteOffset)> onChunk;
  std::function<void(const MessageIndex&, ByteOffset)> onMessageIndex;
  std::function<void(const ChunkIndex&, ByteOffset)> onChunkIndex;
  std::function<void(const Attachment&, ByteOffset)> onAttachment;
  std::function<void(const AttachmentIndex&, ByteOffset)> onAttachmentIndex;
  std::function<void(const Statistics&, ByteOffset)> onStatistics;
  std::function<void(const Metadata&, ByteOffset)> onMetadata;
  std::function<void(const MetadataIndex&, ByteOffset)> onMetadataIndex;
  std::function<void(const SummaryOffset&, ByteOffset)> onSummaryOffset;
  std::function<void(const DataEnd&, ByteOffset)> onDataEnd;
  std::function<void(const Record&, ByteOffset, std::optional<ByteOffset>)> onUnknownRecord;
  std::function<void(ByteOffset)> onChunkEnd;

  TypedRecordReader(IReadable& dataSource, ByteOffset startOffset,
                    ByteOffset endOffset = EndOffset);

  TypedRecordReader(const TypedRecordReader&) = delete;
  TypedRecordReader& operator=(const TypedRecordReader&) = delete;
  TypedRecordReader(TypedRecordReader&&) = delete;
  TypedRecordReader& operator=(TypedRecordReader&&) = delete;

  bool next();

  ByteOffset offset() const;

  const Status& status() const;

private:
  IReadable* dataSource_;
  RecordReader reader_;
  TypedChunkReader chunkReader_;
  Status status_;
  bool parsingChunk_;
  bool readsToEndOfInput_;

  bool expectsFooterAndMagic() const;
};

namespace internal {

/**
 * @brief What an IndexedMessageReader does with messages on channels that the
 * McapReader has no Channel record for when the IndexedMessageReader is
 * constructed, for example because the Summary section omits it.
 */
enum class UnknownChannels {
  Skip,
  /**
   * Pass the messages to `onMessage`, whatever the topic filter.
   * `McapReader::channel()` can return nullptr for them.
   */
  Include,
};

}  // namespace internal

/**
 * @brief Reads messages out of an MCAP in log time order.
 * All messages must be in chunks. A summary section, if the file has one, must hold the chunk
 * indexes; a file with no summary section is scanned to find its chunks. Each chunk is scanned
 * for its messages, so message indexes are not needed.
 * The required McapWriterOptions are:
 *  - noChunking: false
 *  - noChunkIndex: false, unless noSummary is true
 */
struct MCAP_PUBLIC IndexedMessageReader {
public:
  /**
   * @brief Creates a reader that passes messages to `onMessage`. It skips messages on channels
   * that `reader` has no Channel record for at this point, for example because the Summary section
   * omits it.
   */
  IndexedMessageReader(McapReader& reader, const ReadMessageOptions& options,
                       const std::function<void(const Message&, RecordOffset)> onMessage);

  // For internal use by LinearMessageView, which reports messages on unknown channels.
  IndexedMessageReader(McapReader& reader, const ReadMessageOptions& options,
                       const std::function<void(const Message&, RecordOffset)> onMessage,
                       internal::UnknownChannels unknownChannels);
  IndexedMessageReader(const IndexedMessageReader&) = delete;
  IndexedMessageReader& operator=(const IndexedMessageReader&) = delete;

  /**
   * @brief reads the next message out of the MCAP.
   *
   * @return true if a message was found.
   * @return false if no more messages are to be read. If there was some error reading the MCAP,
   * `status()` will return a non-Success status.
   */
  bool next();

  /**
   * @brief gets the status of the reader.
   *
   * @return Status
   */
  Status status() const;

private:
  friend internal::ChunkPrefetcher;

  struct ChunkSlot {
    ByteArray buffer;
    // Where the decompressed records are in `buffer`.
    size_t recordsOffset = 0;
    uint64_t recordsSize = 0;
    ByteOffset chunkStartOffset;
    // Log time and offset of each selected message, in ascending order.
    std::vector<std::pair<Timestamp, ByteOffset>> messages;
    size_t unreadMessages = 0;
  };
  // Each thread has its own.
  struct ChunkDecompressor {
#ifndef MCAP_COMPRESSION_NO_LZ4
    LZ4Reader lz4;
#endif
#ifndef MCAP_COMPRESSION_NO_ZSTD
    ZStdReader zstd;
#endif
  };
  size_t findFreeChunkSlot();
  Status readChunk(const internal::DecompressChunkJob& job, Chunk* chunk);
  // These three run on decompression threads, so they only read members that are set once by the
  // constructor.
  Status loadChunk(const Chunk& chunk, ChunkDecompressor& decompressor, ChunkSlot& slot) const;
  Status scanChunk(const Chunk& chunk, ChunkSlot& slot) const;
  Status scanChunkForMessages(ChunkSlot& slot) const;
  std::optional<internal::ReadMessageJob> nextMessageJob(size_t chunkReaderIndex) const;
  Status status_;
  McapReader& mcapReader_;
  RecordReader recordReader_;
  ChunkDecompressor decompressor_;
  ReadMessageOptions options_;
  std::unordered_set<ChannelId> selectedChannels_;
  // Known channels that the topic filter excludes.
  std::unordered_set<ChannelId> unselectedChannels_;
  bool includeUnknownChannels_;
  std::function<void(const Message&, RecordOffset)> onMessage_;
  internal::ReadJobQueue queue_;
  std::vector<ChunkSlot> chunkSlots_;
  // Declared last so that its threads finish before the members they read are destroyed.
  std::shared_ptr<internal::ChunkPrefetcher> prefetcher_;
};

/**
 * @brief An iterable view of Messages in an MCAP file.
 *
 * Every `McapReader::readMessages()` overload returns one of these. A file
 * order read made before the summary has been read runs to the end of the
 * input, through the Footer record and the trailing magic bytes, and reports
 * a problem to the `ProblemCallback` if the input ends before them or they
 * are wrong, so a truncated file is reported after its last message. A read that
 * uses a summary made by scanning the file also reports that the scan did not
 * reach a DataEnd record.
 */
struct MCAP_PUBLIC LinearMessageView {
  struct MCAP_PUBLIC Iterator {
    using iterator_category = std::input_iterator_tag;
    using difference_type = int64_t;
    using value_type = MessageView;
    using pointer = const MessageView*;
    using reference = const MessageView&;

    reference operator*() const;
    pointer operator->() const;
    Iterator& operator++();
    void operator++(int);
    MCAP_PUBLIC friend bool operator==(const Iterator& a, const Iterator& b);
    MCAP_PUBLIC friend bool operator!=(const Iterator& a, const Iterator& b);

  private:
    friend LinearMessageView;

    Iterator() = default;
    Iterator(LinearMessageView& view);

    class Impl {
    public:
      Impl(LinearMessageView& view);

      Impl(const Impl&) = delete;
      Impl& operator=(const Impl&) = delete;
      Impl(Impl&&) = delete;
      Impl& operator=(Impl&&) = delete;

      void increment();
      reference dereference() const;
      bool has_value() const;

      LinearMessageView& view_;

      std::optional<TypedRecordReader> recordReader_;
      std::optional<IndexedMessageReader> indexedMessageReader_;
      Message curMessage_;
      std::optional<MessageView> curMessageView_;

    private:
      // Set when a problem ends the iteration.
      bool stopped_ = false;

      void onMessage(const Message& message, RecordOffset offset);
    };

    bool begun_ = false;
    std::unique_ptr<Impl> impl_;
  };

  LinearMessageView(McapReader& mcapReader, const ProblemCallback& onProblem);
  LinearMessageView(McapReader& mcapReader, ByteOffset dataStart, ByteOffset dataEnd,
                    Timestamp startingAt, Timestamp endingBefore, const ProblemCallback& onProblem);
  LinearMessageView(McapReader& mcapReader, const ReadMessageOptions& options, ByteOffset dataStart,
                    ByteOffset dataEnd, const ProblemCallback& onProblem);

  LinearMessageView(const LinearMessageView&) = delete;
  LinearMessageView& operator=(const LinearMessageView&) = delete;
  LinearMessageView(LinearMessageView&&) = default;
  LinearMessageView& operator=(LinearMessageView&&) = delete;

  Iterator begin();
  Iterator end();

  /**
   * @brief The first problem encountered by this view, or Success if there have been none.
   *
   * This is `NotOpen` if readMessages() was called on a reader that was not open, or
   * `InvalidMessageReadOptions` if the ReadMessageOptions were not valid. Otherwise it
   * records the first problem encountered while iterating, such as a corrupt record or a message
   * referencing a missing channel. The same problems are also delivered to the ProblemCallback,
   * if one was supplied to readMessages(). Check this after iteration finishes to find out
   * whether every message in the view was read successfully.
   */
  const Status& status() const;

private:
  // readMessages() reports problems found before iteration begins, such as invalid options, on
  // the empty view it returns.
  friend McapReader;

  /// Records `status` as the view status if no problem has been recorded yet, then invokes the
  /// ProblemCallback.
  void reportProblem(const Status& status);

  /// Reports the problem that stopped the scan for the summary early, if there was one. The
  /// messages after that point, if any, are missing from the view.
  void reportScanProblem();

  McapReader& mcapReader_;
  ByteOffset dataStart_;
  ByteOffset dataEnd_;
  ReadMessageOptions readMessageOptions_;
  const ProblemCallback onProblem_;
  Status status_;
};

}  // namespace mcap

#ifdef MCAP_IMPLEMENTATION
#  include "reader.inl"
#endif

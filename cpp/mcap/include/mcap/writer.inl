#include "crc32.hpp"
#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <utility>
#ifndef MCAP_COMPRESSION_NO_LZ4
#  include <lz4frame.h>
#  include <lz4hc.h>
#endif
#ifndef MCAP_COMPRESSION_NO_ZSTD
#  include <zstd.h>
#  include <zstd_errors.h>
#endif

namespace mcap {

// IWritable ///////////////////////////////////////////////////////////////////

IWritable::IWritable() noexcept
    : crc_(internal::CRC32_INIT) {}

void IWritable::write(const std::byte* data, uint64_t size) {
  if (crcEnabled) {
    crc_ = internal::crc32Update(crc_, data, size);
  }
  handleWrite(data, size);
}

uint32_t IWritable::crc() {
  uint32_t crc32 = 0;
  if (crcEnabled) {
    crc32 = internal::crc32Final(crc_);
  }
  return crc32;
}

void IWritable::resetCrc() {
  crc_ = internal::CRC32_INIT;
}

// FileWriter //////////////////////////////////////////////////////////////////

namespace internal {

[[noreturn]] void ThrowWriteError(int error, const std::string& message) {
  throw std::system_error(error == 0 ? std::make_error_code(std::errc::io_error)
                                     : std::error_code(error, std::generic_category()),
                          message);
}

}  // namespace internal

FileWriter::~FileWriter() {
  // Destructors must not throw. Call end() to find out whether closing the file failed.
  if (file_) {
    std::fclose(file_);
  }
}

Status FileWriter::open(std::string_view filename) {
  end();
  file_ = std::fopen(std::string(filename).c_str(), "wb");
  if (!file_) {
    const auto msg = internal::StrCat("failed to open file \"", filename, "\" for writing");
    return Status(StatusCode::OpenFailed, msg);
  }
  return StatusCode::Success;
}

void FileWriter::handleWrite(const std::byte* data, uint64_t size) {
  assert(file_);
  errno = 0;
  // file_ is owned exclusively by FileWriter rather than a handle shared with
  // the caller, so fwrite()'s internal per-call lock protects nothing real here.
#if defined(__GLIBC__) && defined(__USE_MISC)
  const size_t written = fwrite_unlocked(data, 1, size, file_);
#elif defined(_MSC_VER)
  const size_t written = _fwrite_nolock(data, 1, size, file_);
#else
  const size_t written = std::fwrite(data, 1, size, file_);
#endif
  if (written != size) {
    const int error = errno;
    internal::ThrowWriteError(
      error, internal::StrCat("failed to write ", size, " bytes (", written, " bytes written)"));
  }
  size_ += size;
}

void FileWriter::flush() {
  errno = 0;
  if (file_ && std::fflush(file_) != 0) {
    internal::ThrowWriteError(errno, "failed to flush file");
  }
}

void FileWriter::end() {
  size_ = 0;
  if (!file_) {
    return;
  }
  const bool writeFailed = std::ferror(file_) != 0;
  errno = 0;
  const bool closeFailed = std::fclose(std::exchange(file_, nullptr)) != 0;
  const int error = errno;
  if (closeFailed) {
    internal::ThrowWriteError(error, "failed to close file");
  }
  if (writeFailed) {
    internal::ThrowWriteError(0, "an earlier write to the file failed");
  }
}

uint64_t FileWriter::size() const {
  return size_;
}

// StreamWriter ////////////////////////////////////////////////////////////////

StreamWriter::StreamWriter(std::ostream& stream)
    : stream_(stream)
    , size_(0) {}

void StreamWriter::handleWrite(const std::byte* data, uint64_t size) {
  errno = 0;
  if (std::exchange(failed_, true) ||
      !stream_.write(reinterpret_cast<const char*>(data), std::streamsize(size)).good()) {
    const int error = errno;
    internal::ThrowWriteError(error,
                              internal::StrCat("failed to write ", size, " bytes to stream"));
  }
  failed_ = false;
  size_ += size;
}

void StreamWriter::flush() {
  errno = 0;
  if (std::exchange(failed_, true) || !stream_.flush().good()) {
    internal::ThrowWriteError(errno, "failed to flush stream");
  }
  failed_ = false;
}

void StreamWriter::end() {
  flush();
}

uint64_t StreamWriter::size() const {
  return size_;
}

// IChunkWriter ////////////////////////////////////////////////////////////////

void IChunkWriter::clear() {
  handleClear();
  resetCrc();
}

// ByteBuffer //////////////////////////////////////////////////////////////////

namespace internal {

ByteBuffer::ByteBuffer(ByteBuffer&& other) noexcept
    : data_(std::move(other.data_))
    , size_(std::exchange(other.size_, 0)) {
  other.data_.clear();
}

ByteBuffer& ByteBuffer::operator=(ByteBuffer&& other) noexcept {
  if (this != &other) {
    data_ = std::move(other.data_);
    size_ = std::exchange(other.size_, 0);
    other.data_.clear();
  }
  return *this;
}

void ByteBuffer::append(const std::byte* data, size_t n) {
  // memcpy() does not accept nullptr, which data may be when n is 0.
  if (n == 0) {
    return;
  }
  if (n > data_.size() - size_) {
    growAndAppend(data, n);
    return;
  }
  std::byte* dst = data_.data() + size_;
  size_ += n;
  std::memcpy(dst, data, n);
}

std::byte* ByteBuffer::extend(size_t n) {
  if (n > data_.size() - size_) {
    grow(n);
  }
  std::byte* dst = data_.data() + size_;
  size_ += n;
  return dst;
}

void ByteBuffer::reserve(size_t n) {
  data_.reserve(n);
}

void ByteBuffer::clear() {
  size_ = 0;
}

std::byte* ByteBuffer::data() {
  return data_.data();
}

const std::byte* ByteBuffer::data() const {
  return data_.data();
}

size_t ByteBuffer::size() const {
  return size_;
}

bool ByteBuffer::empty() const {
  return size_ == 0;
}

void ByteBuffer::grow(size_t n) {
  if (n > data_.max_size() - size_) {
    throw std::length_error("mcap::internal::ByteBuffer");
  }
  // Use reserved capacity first, then grow geometrically.
  data_.resize(std::max({size_ + n, 2 * data_.size(), data_.capacity()}));
}

void ByteBuffer::growAndAppend(const std::byte* data, size_t n) {
  grow(n);
  std::memcpy(data_.data() + size_, data, n);
  size_ += n;
}

}  // namespace internal

// BufferWriter //////////////////////////////////////////////////////////////

BufferWriter::BufferWriter(uint64_t chunkSize) {
  buffer_.reserve(chunkSize);
}

void BufferWriter::handleWrite(const std::byte* data, uint64_t size) {
  buffer_.append(data, size);
}

void BufferWriter::end() {
  // no-op
}

uint64_t BufferWriter::size() const {
  return buffer_.size();
}

uint64_t BufferWriter::compressedSize() const {
  return buffer_.size();
}

bool BufferWriter::empty() const {
  return buffer_.empty();
}

void BufferWriter::handleClear() {
  buffer_.clear();
}

const std::byte* BufferWriter::data() const {
  return buffer_.data();
}

const std::byte* BufferWriter::compressedData() const {
  return buffer_.data();
}

// LZ4Writer ///////////////////////////////////////////////////////////////////

#ifndef MCAP_COMPRESSION_NO_LZ4
namespace internal {

int LZ4CompressionLevel(CompressionLevel level) {
  switch (level) {
    case CompressionLevel::Fastest:
      return -1;  // "fast acceleration"
    case CompressionLevel::Fast:
    case CompressionLevel::Default:
    default:
      // Fast mode, matching the default of the other MCAP writer implementations (Go, Rust,
      // Python). LZ4HC remains available through Slow/Slowest for callers that prefer ratio
      // over the speed that makes LZ4 worth choosing.
      return 0;  // "fast mode"
    case CompressionLevel::Slow:
      return LZ4HC_CLEVEL_OPT_MIN;
    case CompressionLevel::Slowest:
      return LZ4HC_CLEVEL_MAX;
  }
}

void LZ4Compress(CompressionLevel level, const std::byte* data, size_t size,
                 std::vector<std::byte>& compressed) {
  LZ4F_preferences_t preferences = LZ4F_INIT_PREFERENCES;
  preferences.compressionLevel = LZ4CompressionLevel(level);
  const auto dstCapacity = LZ4F_compressFrameBound(size, &preferences);
  compressed.resize(dstCapacity);
  const auto dstSize = LZ4F_compressFrame(compressed.data(), dstCapacity, data, size, &preferences);
  if (LZ4F_isError(dstSize)) {
    std::cerr << "LZ4F_compressFrame failed: " << LZ4F_getErrorName(dstSize) << "\n";
    std::abort();
  }
  compressed.resize(dstSize);
}

}  // namespace internal

LZ4Writer::LZ4Writer(CompressionLevel compressionLevel, uint64_t chunkSize)
    : compressionLevel_(compressionLevel) {
  uncompressedBuffer_.reserve(chunkSize);
}

void LZ4Writer::handleWrite(const std::byte* data, uint64_t size) {
  uncompressedBuffer_.append(data, size);
}

void LZ4Writer::end() {
  internal::LZ4Compress(compressionLevel_, uncompressedBuffer_.data(), uncompressedBuffer_.size(),
                        compressedBuffer_);
}

uint64_t LZ4Writer::size() const {
  return uncompressedBuffer_.size();
}

uint64_t LZ4Writer::compressedSize() const {
  return compressedBuffer_.size();
}

bool LZ4Writer::empty() const {
  return compressedBuffer_.empty() && uncompressedBuffer_.empty();
}

void LZ4Writer::handleClear() {
  uncompressedBuffer_.clear();
  compressedBuffer_.clear();
}

const std::byte* LZ4Writer::data() const {
  return uncompressedBuffer_.data();
}

const std::byte* LZ4Writer::compressedData() const {
  return compressedBuffer_.data();
}
#endif

// ZStdWriter //////////////////////////////////////////////////////////////////

#ifndef MCAP_COMPRESSION_NO_ZSTD
namespace internal {

int ZStdCompressionLevel(CompressionLevel level) {
  switch (level) {
    case CompressionLevel::Fastest:
      return -5;
    case CompressionLevel::Fast:
      return -3;
    case CompressionLevel::Default:
    default:
      return 3;
    case CompressionLevel::Slow:
      return 5;
    case CompressionLevel::Slowest:
      return 19;
  }
}

void ZStdContextDeleter::operator()(ZSTD_CCtx_s* context) const {
  ZSTD_freeCCtx(context);
}

ZSTD_CCtx_s* ZStdCreateContext(CompressionLevel level) {
  ZSTD_CCtx_s* context = ZSTD_createCCtx();
  ZSTD_CCtx_setParameter(context, ZSTD_c_compressionLevel, ZStdCompressionLevel(level));
  return context;
}

void ZStdSetThreads(ZSTD_CCtx_s* context, uint32_t threads, uint64_t chunkSize) {
  if (threads == 0) {
    return;
  }
  // zstd raises smaller jobs to this size (ZSTDMT_JOBSIZE_MIN). It also starts every worker up
  // front, so ask for no more workers than a chunk can have jobs.
  constexpr uint64_t minJobSize = 512 * 1024;
  constexpr uint64_t maxParam = std::numeric_limits<int>::max();
  const uint64_t workers = std::min<uint64_t>({threads, chunkSize / minJobSize + 1, maxParam});
  ZSTD_CCtx_setParameter(context, ZSTD_c_nbWorkers, static_cast<int>(workers));
  // zstd's default job size is at least 1 MiB, which would compress a default-sized chunk as a
  // single job on one thread. Split the chunk into one job per worker instead. A job size of 0
  // would mean "use the default".
  const uint64_t jobSize = std::clamp<uint64_t>(chunkSize / workers, 1, maxParam);
  ZSTD_CCtx_setParameter(context, ZSTD_c_jobSize, static_cast<int>(jobSize));
}

void ZStdCompress(ZSTD_CCtx_s* context, const std::byte* data, size_t size,
                  std::vector<std::byte>& compressed) {
  const auto dstCapacity = ZSTD_compressBound(size);
  compressed.resize(dstCapacity);
  const size_t dstSize = ZSTD_compress2(context, compressed.data(), dstCapacity, data, size);
  if (ZSTD_isError(dstSize)) {
    const auto errCode = ZSTD_getErrorCode(dstSize);
    std::cerr << "ZSTD_compress2 failed: " << ZSTD_getErrorName(dstSize) << " ("
              << ZSTD_getErrorString(errCode) << ")\n";
    std::abort();
  }
  ZSTD_CCtx_reset(context, ZSTD_reset_session_only);
  compressed.resize(dstSize);
}

}  // namespace internal

// ZStdWriter //////////////////////////////////////////////////////////////////

ZStdWriter::ZStdWriter(CompressionLevel compressionLevel, uint64_t chunkSize) {
  zstdContext_ = internal::ZStdCreateContext(compressionLevel);
  uncompressedBuffer_.reserve(chunkSize);
}

ZStdWriter::~ZStdWriter() {
  ZSTD_freeCCtx(zstdContext_);
}

void ZStdWriter::handleWrite(const std::byte* data, uint64_t size) {
  uncompressedBuffer_.append(data, size);
}

void ZStdWriter::end() {
  internal::ZStdCompress(zstdContext_, uncompressedBuffer_.data(), uncompressedBuffer_.size(),
                         compressedBuffer_);
}

uint64_t ZStdWriter::size() const {
  return uncompressedBuffer_.size();
}

uint64_t ZStdWriter::compressedSize() const {
  return compressedBuffer_.size();
}

bool ZStdWriter::empty() const {
  return compressedBuffer_.empty() && uncompressedBuffer_.empty();
}

void ZStdWriter::handleClear() {
  uncompressedBuffer_.clear();
  compressedBuffer_.clear();
}

const std::byte* ZStdWriter::data() const {
  return uncompressedBuffer_.data();
}

const std::byte* ZStdWriter::compressedData() const {
  return compressedBuffer_.data();
}
#endif

// ChunkBufferWriter ///////////////////////////////////////////////////////////

namespace internal {

// Lets the IWritable record serializers append to McapWriter's chunk buffer.
class ChunkBufferWriter final : public IWritable {
public:
  explicit ChunkBufferWriter(ByteBuffer& buffer)
      : buffer_(buffer) {}

  void handleWrite(const std::byte* data, uint64_t size) override {
    buffer_.append(data, size);
  }

  void end() override {}

  uint64_t size() const override {
    return buffer_.size();
  }

private:
  ByteBuffer& buffer_;
};

}  // namespace internal

// Message serialization ///////////////////////////////////////////////////////

namespace internal {

constexpr size_t MessageHeaderSize = /* opcode */ 1 + /* record length */ 8 + /* channel id */ 2 +
                                     /* sequence */ 4 + /* log time */ 8 + /* publish time */ 8;

// Serializes the fixed-size part of a Message record into dst, which must hold
// MessageHeaderSize bytes.
inline void SerializeMessageHeader(std::byte* dst, const MessageHeader& header,
                                   uint64_t recordSize) {
  static_assert(sizeof(OpCode) + sizeof(recordSize) + sizeof(header.channelId) +
                    sizeof(header.sequence) + sizeof(header.logTime) + sizeof(header.publishTime) ==
                  MessageHeaderSize,
                "Message header layout does not match MessageHeaderSize");
  size_t offset = 0;
  const auto put = [dst, &offset](const auto& value) {
    std::memcpy(dst + offset, &value, sizeof(value));
    offset += sizeof(value);
  };
  put(OpCode::Message);
  put(recordSize);
  put(header.channelId);
  put(header.sequence);
  put(header.logTime);
  put(header.publishTime);
  assert(offset == MessageHeaderSize);
}

// Appends a serialized Message record to buffer and returns its size in bytes.
inline uint64_t AppendMessage(ByteBuffer& buffer, const MessageHeader& header,
                              const ByteSpan* payload, std::size_t payloadCount) {
  const uint64_t payloadSize = ByteSpanArraySize(payload, payloadCount);
  // The record length does not count the opcode or the length itself.
  const uint64_t recordSize = MessageHeaderSize - 9 + payloadSize;

  if constexpr (sizeof(size_t) < sizeof(uint64_t)) {
    // The payload size would not fit the size_t passed to extend().
    if (payloadSize > std::numeric_limits<size_t>::max() - MessageHeaderSize) {
      throw std::length_error("mcap::internal::AppendMessage");
    }
  }
  std::byte* dst = buffer.extend(MessageHeaderSize + static_cast<size_t>(payloadSize));
  SerializeMessageHeader(dst, header, recordSize);
  dst += MessageHeaderSize;
  for (std::size_t i = 0; i < payloadCount; ++i) {
    // memcpy() does not accept nullptr, which a span's data may be when its size is 0.
    if (payload[i].size > 0) {
      std::memcpy(dst, payload[i].data, payload[i].size);
      dst += payload[i].size;
    }
  }

  return 9 + recordSize;
}

}  // namespace internal

// McapWriter //////////////////////////////////////////////////////////////////

McapWriter::~McapWriter() {
  try {
    close();
  } catch (...) {
    // Destructors must not throw. Call close() to find out whether the last writes failed.
  }
}

void McapWriter::open(IWritable& writer, const McapWriterOptions& options) {
  // If the writer was opened, close it first
  close();
  options_ = options;
  opened_ = true;
  chunkSize_ = options.noChunking ? 0 : options.chunkSize;
  compression_ = chunkSize_ > 0 ? options.compression : Compression::None;
  uncompressedChunk_.reserve(chunkSize_);
#ifndef MCAP_COMPRESSION_NO_ZSTD
  if (compression_ == Compression::Zstd) {
    zstdContext_.reset(internal::ZStdCreateContext(options.compressionLevel));
    internal::ZStdSetThreads(zstdContext_.get(), options.compressionThreads, chunkSize_);
  }
#endif
  writer.crcEnabled = options.enableDataCRC;
  // The output may have been used for an earlier file.
  writer.resetCrc();
  output_ = &writer;
  try {
    writeMagic(writer);
    write(writer, Header{options.profile, options.library});
  } catch (...) {
    terminate();
    throw;
  }
}

Status McapWriter::open(const std::string_view filename, const McapWriterOptions& options) {
  // If the writer was opened, close it first
  close();
  fileOutput_ = std::make_unique<FileWriter>();
  const auto status = fileOutput_->open(filename);
  if (!status.ok()) {
    fileOutput_.reset();
    return status;
  }
  open(*fileOutput_, options);
  return StatusCode::Success;
}

void McapWriter::open(std::ostream& stream, const McapWriterOptions& options) {
  // If the writer was opened, close it first
  close();
  streamOutput_ = std::make_unique<StreamWriter>(stream);
  open(*streamOutput_, options);
}

void McapWriter::closeLastChunk() {
  if (!opened_ || !output_) {
    return;
  }
  auto& fileOutput = *output_;
  if (chunkSize_ > 0 && !uncompressedChunk_.empty()) {
    writeChunk(fileOutput);
  }
}

void McapWriter::close() {
  if (!opened_ || !output_) {
    return;
  }
  // Reset the writer even if writing the end of the file throws.
  try {
    writeEndOfFile();
  } catch (...) {
    terminate();
    throw;
  }
  terminate();
}

void McapWriter::writeEndOfFile() {
  closeLastChunk();

  auto& fileOutput = *output_;

  // Write the Data End record
  write(fileOutput, DataEnd{fileOutput.crc()});
  if (!options_.noSummaryCRC) {
    output_->crcEnabled = true;
    output_->resetCrc();
  }

  ByteOffset summaryStart = 0;
  ByteOffset summaryOffsetStart = 0;

  if (!options_.noSummary) {
    // Get the offset of the End Of File section
    summaryStart = fileOutput.size();

    ByteOffset schemaStart = fileOutput.size();
    if (!options_.noRepeatedSchemas) {
      // Write all schema records
      for (const auto& schema : schemas_) {
        write(fileOutput, schema);
      }
    }

    ByteOffset channelStart = fileOutput.size();
    if (!options_.noRepeatedChannels) {
      // Write all channel records
      for (const auto& channel : channels_) {
        write(fileOutput, channel);
      }
    }

    ByteOffset statisticsStart = fileOutput.size();
    if (!options_.noStatistics) {
      // Write the statistics record
      write(fileOutput, statistics_);
    }

    ByteOffset chunkIndexStart = fileOutput.size();
    if (!options_.noChunkIndex) {
      // Write chunk index records
      for (const auto& chunkIndexRecord : chunkIndex_) {
        write(fileOutput, chunkIndexRecord);
      }
    }

    ByteOffset attachmentIndexStart = fileOutput.size();
    if (!options_.noAttachmentIndex) {
      // Write attachment index records
      for (const auto& attachmentIndexRecord : attachmentIndex_) {
        write(fileOutput, attachmentIndexRecord);
      }
    }

    ByteOffset metadataIndexStart = fileOutput.size();
    if (!options_.noMetadataIndex) {
      // Write metadata index records
      for (const auto& metadataIndexRecord : metadataIndex_) {
        write(fileOutput, metadataIndexRecord);
      }
    }

    if (summaryStart == fileOutput.size()) {
      // No summary records were written
      summaryStart = 0;
    } else if (!options_.noSummaryOffsets) {
      // Write summary offset records
      summaryOffsetStart = fileOutput.size();
      if (!options_.noRepeatedSchemas && !schemas_.empty()) {
        write(fileOutput, SummaryOffset{OpCode::Schema, schemaStart, channelStart - schemaStart});
      }
      if (!options_.noRepeatedChannels && !channels_.empty()) {
        write(fileOutput,
              SummaryOffset{OpCode::Channel, channelStart, statisticsStart - channelStart});
      }
      if (!options_.noStatistics) {
        write(fileOutput, SummaryOffset{OpCode::Statistics, statisticsStart,
                                        chunkIndexStart - statisticsStart});
      }
      if (!options_.noChunkIndex && !chunkIndex_.empty()) {
        write(fileOutput, SummaryOffset{OpCode::ChunkIndex, chunkIndexStart,
                                        attachmentIndexStart - chunkIndexStart});
      }
      if (!options_.noAttachmentIndex && !attachmentIndex_.empty()) {
        write(fileOutput, SummaryOffset{OpCode::AttachmentIndex, attachmentIndexStart,
                                        metadataIndexStart - attachmentIndexStart});
      }
      if (!options_.noMetadataIndex && !metadataIndex_.empty()) {
        write(fileOutput, SummaryOffset{OpCode::MetadataIndex, metadataIndexStart,
                                        summaryOffsetStart - metadataIndexStart});
      }
    }
  }

  // Write the footer and trailing magic
  write(fileOutput, Footer{summaryStart, summaryOffsetStart}, !options_.noSummaryCRC);
  writeMagic(fileOutput);

  // Flush output
  fileOutput.end();
}

void McapWriter::terminate() {
  output_ = nullptr;
  fileOutput_.reset();
  streamOutput_.reset();
  uncompressedChunk_ = internal::ByteBuffer{};
  compressedChunk_ = std::vector<std::byte>{};
#ifndef MCAP_COMPRESSION_NO_ZSTD
  zstdContext_.reset();
#endif

  attachmentIndex_.clear();
  metadataIndex_.clear();
  chunkIndex_.clear();
  statistics_.messageCount = 0;
  statistics_.chunkCount = 0;
  statistics_.channelMessageCounts.clear();
  statistics_.metadataCount = 0;
  statistics_.attachmentCount = 0;
  statistics_.messageStartTime = 0;
  statistics_.messageEndTime = 0;
  writtenSchemas_.clear();
  // Clear records: Keep currentMessageIndex_ sized to channels_
  for (auto& messageIndex : currentMessageIndex_) {
    messageIndex.records.clear();
  }
  currentChunkStart_ = MaxTime;
  currentChunkEnd_ = 0;
  compression_ = Compression::None;
  uncompressedSize_ = 0;

  // Don't clear schemas or channels, those can be re-used between files
  // Only the channels and schemas actually referenced in the file will be written to it.

  opened_ = false;
}

void McapWriter::addSchema(Schema& schema) {
  schema.id = uint16_t(schemas_.size() + 1);
  schemas_.push_back(schema);
  ++statistics_.schemaCount;
}

void McapWriter::addChannel(Channel& channel) {
  channel.id = uint16_t(channels_.size() + 1);
  channels_.push_back(channel);
  currentMessageIndex_.push_back(MessageIndex{channel.id, {}});
  ++statistics_.channelCount;
}

Status McapWriter::write(const MessageHeader& header, const ByteSpan* payload,
                         std::size_t payloadCount) {
  if (!output_) {
    return StatusCode::NotOpen;
  }
  const bool chunked = chunkSize_ > 0;
  auto& channelMessageCounts = statistics_.channelMessageCounts;

  // Write out Channel if we have not yet done so
  auto channelMessageCountIt = channelMessageCounts.find(header.channelId);
  if (channelMessageCountIt == channelMessageCounts.end()) {
    const size_t channelIndex = header.channelId - 1;
    if (channelIndex >= channels_.size()) {
      const auto msg = internal::StrCat("invalid channel id ", header.channelId);
      return Status{StatusCode::InvalidChannelId, msg};
    }

    const auto& channel = channels_[channelIndex];
    internal::ChunkBufferWriter chunkOutput(uncompressedChunk_);
    IWritable& output = chunked ? chunkOutput : *output_;

    // Check if the Schema record needs to be written
    if ((channel.schemaId != 0) &&
        (writtenSchemas_.find(channel.schemaId) == writtenSchemas_.end())) {
      const size_t schemaIndex = channel.schemaId - 1;
      if (schemaIndex >= schemas_.size()) {
        const auto msg = internal::StrCat("invalid schema id ", channel.schemaId);
        return Status{StatusCode::InvalidSchemaId, msg};
      }

      // Write the Schema record
      uncompressedSize_ += write(output, schemas_[schemaIndex]);
      writtenSchemas_.insert(channel.schemaId);
    }

    // Write the Channel record
    uncompressedSize_ += write(output, channel);

    // Update channel statistics
    channelMessageCountIt = channelMessageCounts.emplace(header.channelId, 0).first;
  }

  // For the chunk-local message index.
  const uint64_t messageOffset = uncompressedSize_;

  // Write the message. When chunking, serialize it straight into the chunk buffer.
  uncompressedSize_ +=
    chunked ? internal::AppendMessage(uncompressedChunk_, header, payload, payloadCount)
            : write(*output_, header, payload, payloadCount);

  // Update message statistics
  if (!options_.noSummary) {
    if (statistics_.messageCount == 0) {
      statistics_.messageStartTime = header.logTime;
      statistics_.messageEndTime = header.logTime;
    } else {
      statistics_.messageStartTime = std::min(statistics_.messageStartTime, header.logTime);
      statistics_.messageEndTime = std::max(statistics_.messageEndTime, header.logTime);
    }
    ++statistics_.messageCount;
    ++channelMessageCountIt->second;
  }

  if (chunked) {
    if (!options_.noMessageIndex) {
      // Update the message index
      auto& messageIndex = currentMessageIndex_[header.channelId - 1];
      messageIndex.channelId = header.channelId;
      messageIndex.records.emplace_back(header.logTime, messageOffset);
    }

    // Update the chunk index start/end times
    currentChunkStart_ = std::min(currentChunkStart_, header.logTime);
    currentChunkEnd_ = std::max(currentChunkEnd_, header.logTime);

    // Check if the current chunk is ready to close
    if (uncompressedSize_ >= chunkSize_) {
      writeChunk(*output_);
    }
  }

  return StatusCode::Success;
}

Status McapWriter::write(const Message& message) {
  const MessageHeader header{message.channelId, message.sequence, message.logTime,
                             message.publishTime};
  const ByteSpan payload{message.data, size_t(message.dataSize)};
  return write(header, &payload, 1);
}

Status McapWriter::writeAttachment(const AttachmentHeader& header, const ByteSpan* payload,
                                   std::size_t payloadCount, uint32_t& crc) {
  if (!output_) {
    return StatusCode::NotOpen;
  }
  auto& fileOutput = *output_;

  // Check if we have an open chunk that needs to be closed
  if (chunkSize_ > 0 && !uncompressedChunk_.empty()) {
    writeChunk(fileOutput);
  }

  const uint64_t dataSize = internal::ByteSpanArraySize(payload, payloadCount);

  crc = 0;
  if (!options_.noAttachmentCRC) {
    // Calculate the CRC32 of the attachment
    uint32_t sizePrefix = 0;
    uint32_t c = internal::CRC32_INIT;
    c = internal::crc32Update(c, reinterpret_cast<const std::byte*>(&header.logTime), 8);
    c = internal::crc32Update(c, reinterpret_cast<const std::byte*>(&header.createTime), 8);
    sizePrefix = uint32_t(header.name.size());
    c = internal::crc32Update(c, reinterpret_cast<const std::byte*>(&sizePrefix), 4);
    c =
      internal::crc32Update(c, reinterpret_cast<const std::byte*>(header.name.data()), sizePrefix);
    sizePrefix = uint32_t(header.mediaType.size());
    c = internal::crc32Update(c, reinterpret_cast<const std::byte*>(&sizePrefix), 4);
    c = internal::crc32Update(c, reinterpret_cast<const std::byte*>(header.mediaType.data()),
                              sizePrefix);
    c = internal::crc32Update(c, reinterpret_cast<const std::byte*>(&dataSize), 8);
    for (std::size_t i = 0; i < payloadCount; ++i) {
      c = internal::crc32Update(c, payload[i].data, payload[i].size);
    }
    crc = internal::crc32Final(c);
  }

  const uint64_t fileOffset = fileOutput.size();

  // Write the attachment
  write(fileOutput, header, payload, payloadCount, crc);

  // Update statistics and attachment index
  if (!options_.noSummary) {
    ++statistics_.attachmentCount;
    if (!options_.noAttachmentIndex) {
      attachmentIndex_.emplace_back(header, dataSize, fileOffset);
    }
  }

  return StatusCode::Success;
}

Status McapWriter::write(Attachment& attachment) {
  const AttachmentHeader header{attachment.logTime, attachment.createTime, attachment.name,
                                attachment.mediaType};
  const ByteSpan payload{attachment.data, size_t(attachment.dataSize)};
  return writeAttachment(header, &payload, 1, attachment.crc);
}

Status McapWriter::write(const AttachmentHeader& header, const ByteSpan* payload,
                         std::size_t payloadCount) {
  uint32_t crc = 0;
  return writeAttachment(header, payload, payloadCount, crc);
}

Status McapWriter::write(const Metadata& metadata) {
  if (!output_) {
    return StatusCode::NotOpen;
  }
  auto& fileOutput = *output_;

  // Check if we have an open chunk that needs to be closed
  if (chunkSize_ > 0 && !uncompressedChunk_.empty()) {
    writeChunk(fileOutput);
  }

  const uint64_t fileOffset = fileOutput.size();

  // Write the metadata
  write(fileOutput, metadata);

  // Update statistics and metadata index
  if (!options_.noSummary) {
    ++statistics_.metadataCount;
    if (!options_.noMetadataIndex) {
      metadataIndex_.emplace_back(metadata, fileOffset);
    }
  }

  return StatusCode::Success;
}

const Statistics& McapWriter::statistics() const {
  return statistics_;
}

IWritable* McapWriter::dataSink() {
  return output_;
}

// Private methods /////////////////////////////////////////////////////////////

bool McapWriter::compressChunk() {
  switch (compression_) {
#ifndef MCAP_COMPRESSION_NO_LZ4
    case Compression::Lz4:
      internal::LZ4Compress(options_.compressionLevel, uncompressedChunk_.data(),
                            uncompressedChunk_.size(), compressedChunk_);
      return true;
#endif
#ifndef MCAP_COMPRESSION_NO_ZSTD
    case Compression::Zstd:
      internal::ZStdCompress(zstdContext_.get(), uncompressedChunk_.data(),
                             uncompressedChunk_.size(), compressedChunk_);
      return true;
#endif
    case Compression::None:
    default:
      return false;
  }
}

void McapWriter::writeChunk(IWritable& output) {
  // Start a new chunk even if writing this one throws. Otherwise it would keep growing if the
  // caller goes on writing messages. Don't do this in a destructor. GCC 13 and 14 drop assignments
  // there when they optimize, if they come before a loop and the destructor runs because of an
  // exception.
  try {
    writeChunkRecords(output);
  } catch (...) {
    resetChunk();
    // Later messages still need the schemas and channels that may have been in the lost chunk.
    internal::ChunkBufferWriter chunkOutput(uncompressedChunk_);
    for (const SchemaId schemaId : writtenSchemas_) {
      uncompressedSize_ += write(chunkOutput, schemas_[schemaId - 1]);
    }
    for (const auto& [channelId, messageCount] : statistics_.channelMessageCounts) {
      (void)messageCount;
      uncompressedSize_ += write(chunkOutput, channels_[channelId - 1]);
    }
    throw;
  }
  resetChunk();
}

void McapWriter::resetChunk() {
  uncompressedSize_ = 0;
  currentChunkStart_ = MaxTime;
  currentChunkEnd_ = 0;
  uncompressedChunk_.clear();
  compressedChunk_.clear();
  // Clear the records instead of the message indexes, to re-use their allocations.
  for (auto& messageIndex : currentMessageIndex_) {
    messageIndex.records.clear();
  }
}

void McapWriter::writeChunkRecords(IWritable& output) {
  // Both LZ4 and ZSTD recommend ~1KB as the minimum size for compressed data
  constexpr uint64_t MIN_COMPRESSION_SIZE = 1024;
  // Throw away any compression results that save less than 2% of the original size
  constexpr double MIN_COMPRESSION_RATIO = 1.02;

  Compression compression = Compression::None;
  const uint64_t uncompressedSize = uncompressedSize_;
  uint64_t compressedSize = uncompressedSize;
  const std::byte* compressedData = uncompressedChunk_.data();

  // One pass over the full buffer is roughly 2x faster than updating the CRC
  // on each write, which is dominated by small (1-8 byte) record fields.
  const uint32_t uncompressedCrc =
    options_.noChunkCRC
      ? 0
      : internal::crc32Final(internal::crc32Update(internal::CRC32_INIT, uncompressedChunk_.data(),
                                                   uncompressedChunk_.size()));

  if ((options_.forceCompression || uncompressedSize >= MIN_COMPRESSION_SIZE) && compressChunk()) {
    // Only use the compressed data if it is materially smaller than the
    // uncompressed data
    const double compressionRatio = double(uncompressedSize) / double(compressedChunk_.size());
    if (options_.forceCompression || compressionRatio >= MIN_COMPRESSION_RATIO) {
      compression = compression_;
      compressedSize = compressedChunk_.size();
      compressedData = compressedChunk_.data();
    }
  }

  const auto compressionStr = internal::CompressionString(compression);

  // The start time is still after the end time if this chunk does not contain any messages.
  const Timestamp messageStartTime = currentChunkStart_ > currentChunkEnd_ ? 0 : currentChunkStart_;

  // Write the chunk
  const uint64_t chunkStartOffset = output.size();
  write(output, Chunk{messageStartTime, currentChunkEnd_, uncompressedSize, uncompressedCrc,
                      compressionStr, compressedSize, compressedData});

  const uint64_t chunkLength = output.size() - chunkStartOffset;

  if (!options_.noChunkIndex) {
    // Create a chunk index record
    ChunkIndex chunkIndexRecord;

    const uint64_t messageIndexOffset = output.size();
    if (!options_.noMessageIndex) {
      // Write the message index records
      for (auto& messageIndex : currentMessageIndex_) {
        // currentMessageIndex_ contains entries for every channel ever seen, not just in this
        // chunk. Only write message index records for channels with messages in this chunk.
        if (messageIndex.records.size() > 0) {
          chunkIndexRecord.messageIndexOffsets.emplace(messageIndex.channelId, output.size());
          write(output, messageIndex);
        }
      }
    }
    const uint64_t messageIndexLength = output.size() - messageIndexOffset;

    // Fill in the newly created chunk index record. This will be written into
    // the summary section when close() is called.
    chunkIndexRecord.messageStartTime = messageStartTime;
    chunkIndexRecord.messageEndTime = currentChunkEnd_;
    chunkIndexRecord.chunkStartOffset = chunkStartOffset;
    chunkIndexRecord.chunkLength = chunkLength;
    chunkIndexRecord.messageIndexLength = messageIndexLength;
    chunkIndexRecord.compression = compressionStr;
    chunkIndexRecord.compressedSize = compressedSize;
    chunkIndexRecord.uncompressedSize = uncompressedSize;
    chunkIndex_.push_back(std::move(chunkIndexRecord));
  } else if (!options_.noMessageIndex) {
    // Write the message index records
    for (auto& messageIndex : currentMessageIndex_) {
      // currentMessageIndex_ contains entries for every channel ever seen, not just in this
      // chunk. Only write message index records for channels with messages in this chunk.
      if (messageIndex.records.size() > 0) {
        write(output, messageIndex);
      }
    }
  }

  // Update statistics
  ++statistics_.chunkCount;
}

void McapWriter::writeMagic(IWritable& output) {
  write(output, reinterpret_cast<const std::byte*>(Magic), sizeof(Magic));
}

uint64_t McapWriter::write(IWritable& output, const Header& header) {
  const uint64_t recordSize = 4 + header.profile.size() + 4 + header.library.size();

  write(output, OpCode::Header);
  write(output, recordSize);
  write(output, header.profile);
  write(output, header.library);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const Footer& footer, const bool crcEnabled) {
  const uint64_t recordSize = /* summary_start */ 8 +
                              /* summary_offset_start */ 8 +
                              /* summary_crc */ 4;

  write(output, OpCode::Footer);
  write(output, recordSize);
  write(output, footer.summaryStart);
  write(output, footer.summaryOffsetStart);
  uint32_t summaryCrc = 0;
  if (crcEnabled) {
    summaryCrc = output.crc();
  }
  write(output, summaryCrc);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const Schema& schema) {
  const uint64_t recordSize = /* id */ 2 +
                              /* name */ 4 + schema.name.size() +
                              /* encoding */ 4 + schema.encoding.size() +
                              /* data */ 4 + schema.data.size();

  write(output, OpCode::Schema);
  write(output, recordSize);
  write(output, schema.id);
  write(output, schema.name);
  write(output, schema.encoding);
  write(output, schema.data);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const Channel& channel) {
  const uint32_t metadataSize = internal::KeyValueMapSize(channel.metadata);
  const uint64_t recordSize = /* id */ 2 +
                              /* topic */ 4 + channel.topic.size() +
                              /* message_encoding */ 4 + channel.messageEncoding.size() +
                              /* schema_id */ 2 +
                              /* metadata */ 4 + metadataSize;

  write(output, OpCode::Channel);
  write(output, recordSize);
  write(output, channel.id);
  write(output, channel.schemaId);
  write(output, channel.topic);
  write(output, channel.messageEncoding);
  write(output, channel.metadata, metadataSize);

  return 9 + recordSize;
}

uint64_t McapWriter::getRecordSize(const Message& message) {
  return 2 + 4 + 8 + 8 + message.dataSize;
}

uint64_t McapWriter::write(IWritable& output, const Message& message) {
  const MessageHeader header{message.channelId, message.sequence, message.logTime,
                             message.publishTime};
  const ByteSpan payload{message.data, size_t(message.dataSize)};
  return write(output, header, &payload, 1);
}

uint64_t McapWriter::write(IWritable& output, const MessageHeader& header, const ByteSpan* payload,
                           std::size_t payloadCount) {
  static const uint64_t emptyMessageRecordSize = getRecordSize(Message{});
  const uint64_t recordSize =
    emptyMessageRecordSize + internal::ByteSpanArraySize(payload, payloadCount);

  // Stage the fixed-size record header in one buffer so that the output
  // receives one write for the header plus one write per payload span. Each
  // IWritable::write call updates the CRC when enabled and, for unchunked
  // files, reaches the FileWriter/StreamWriter and its error check.
  std::array<std::byte, internal::MessageHeaderSize> headerBytes;
  internal::SerializeMessageHeader(headerBytes.data(), header, recordSize);
  output.write(headerBytes.data(), headerBytes.size());
  for (std::size_t i = 0; i < payloadCount; ++i) {
    output.write(payload[i].data, payload[i].size);
  }

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const Attachment& attachment) {
  const AttachmentHeader header{attachment.logTime, attachment.createTime, attachment.name,
                                attachment.mediaType};
  const ByteSpan payload{attachment.data, size_t(attachment.dataSize)};
  return write(output, header, &payload, 1, attachment.crc);
}

uint64_t McapWriter::write(IWritable& output, const AttachmentHeader& header,
                           const ByteSpan* payload, std::size_t payloadCount, uint32_t crc) {
  const uint64_t dataSize = internal::ByteSpanArraySize(payload, payloadCount);
  const uint64_t recordSize =
    4 + header.name.size() + 8 + 8 + 4 + header.mediaType.size() + 8 + dataSize + 4;

  write(output, OpCode::Attachment);
  write(output, recordSize);
  write(output, header.logTime);
  write(output, header.createTime);
  write(output, header.name);
  write(output, header.mediaType);
  write(output, dataSize);
  for (std::size_t i = 0; i < payloadCount; ++i) {
    write(output, payload[i].data, payload[i].size);
  }
  write(output, crc);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const Metadata& metadata) {
  const uint32_t metadataSize = internal::KeyValueMapSize(metadata.metadata);
  const uint64_t recordSize = 4 + metadata.name.size() + 4 + metadataSize;

  write(output, OpCode::Metadata);
  write(output, recordSize);
  write(output, metadata.name);
  write(output, metadata.metadata, metadataSize);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const Chunk& chunk) {
  const uint64_t recordSize =
    8 + 8 + 8 + 4 + 4 + chunk.compression.size() + 8 + chunk.compressedSize;

  write(output, OpCode::Chunk);
  write(output, recordSize);
  write(output, chunk.messageStartTime);
  write(output, chunk.messageEndTime);
  write(output, chunk.uncompressedSize);
  write(output, chunk.uncompressedCrc);
  write(output, chunk.compression);
  write(output, chunk.compressedSize);
  write(output, chunk.records, chunk.compressedSize);
  output.flush();

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const MessageIndex& index) {
  using Entry = decltype(index.records)::value_type;
  static_assert(std::is_same_v<Entry, std::pair<Timestamp, ByteOffset>>);
  constexpr uint32_t entrySize = sizeof(Timestamp) + sizeof(ByteOffset);
  const uint32_t recordsSize = (uint32_t)(index.records.size()) * entrySize;
  const uint64_t recordSize = 2 + 4 + recordsSize;

  write(output, OpCode::MessageIndex);
  write(output, recordSize);
  write(output, index.channelId);

  write(output, recordsSize);

  // Write index.records all at once if each entry occupies exactly the same bytes in memory as
  // on the wire. This relies on the host being little-endian, as do the scalar write() overloads.
  if constexpr (internal::isPackedPair<Entry>()) {
    if (!index.records.empty()) {
      output.write(reinterpret_cast<const std::byte*>(index.records.data()), recordsSize);
    }
  } else {
    for (const auto& [timestamp, offset] : index.records) {
      write(output, timestamp);
      write(output, offset);
    }
  }

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const ChunkIndex& index) {
  const uint32_t messageIndexOffsetsSize = (uint32_t)(index.messageIndexOffsets.size()) * 10;
  const uint64_t recordSize = /* start_time */ 8 +
                              /* end_time */ 8 +
                              /* chunk_start_offset */ 8 +
                              /* chunk_length */ 8 +
                              /* message_index_offsets */ 4 + messageIndexOffsetsSize +
                              /* message_index_length */ 8 +
                              /* compression */ 4 + index.compression.size() +
                              /* compressed_size */ 8 +
                              /* uncompressed_size */ 8;

  write(output, OpCode::ChunkIndex);
  write(output, recordSize);
  write(output, index.messageStartTime);
  write(output, index.messageEndTime);
  write(output, index.chunkStartOffset);
  write(output, index.chunkLength);

  write(output, messageIndexOffsetsSize);
  for (const auto& [channelId, offset] : index.messageIndexOffsets) {
    write(output, channelId);
    write(output, offset);
  }

  write(output, index.messageIndexLength);
  write(output, index.compression);
  write(output, index.compressedSize);
  write(output, index.uncompressedSize);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const AttachmentIndex& index) {
  const uint64_t recordSize = /* offset */ 8 +
                              /* length */ 8 +
                              /* log_time */ 8 +
                              /* create_time */ 8 +
                              /* data_size */ 8 +
                              /* name */ 4 + index.name.size() +
                              /* media_type */ 4 + index.mediaType.size();

  write(output, OpCode::AttachmentIndex);
  write(output, recordSize);
  write(output, index.offset);
  write(output, index.length);
  write(output, index.logTime);
  write(output, index.createTime);
  write(output, index.dataSize);
  write(output, index.name);
  write(output, index.mediaType);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const MetadataIndex& index) {
  const uint64_t recordSize = /* offset */ 8 +
                              /* length */ 8 +
                              /* name */ 4 + index.name.size();

  write(output, OpCode::MetadataIndex);
  write(output, recordSize);
  write(output, index.offset);
  write(output, index.length);
  write(output, index.name);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const Statistics& stats) {
  const uint32_t channelMessageCountsSize = (uint32_t)(stats.channelMessageCounts.size()) * 10;
  const uint64_t recordSize = /* message_count */ 8 +
                              /* schema_count */ 2 +
                              /* channel_count */ 4 +
                              /* attachment_count */ 4 +
                              /* metadata_count */ 4 +
                              /* chunk_count */ 4 +
                              /* message_start_time */ 8 +
                              /* message_end_time */ 8 +
                              /* channel_message_counts */ 4 + channelMessageCountsSize;

  write(output, OpCode::Statistics);
  write(output, recordSize);
  write(output, stats.messageCount);
  write(output, stats.schemaCount);
  write(output, stats.channelCount);
  write(output, stats.attachmentCount);
  write(output, stats.metadataCount);
  write(output, stats.chunkCount);
  write(output, stats.messageStartTime);
  write(output, stats.messageEndTime);

  write(output, channelMessageCountsSize);
  for (const auto& [channelId, messageCount] : stats.channelMessageCounts) {
    write(output, channelId);
    write(output, messageCount);
  }

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const SummaryOffset& summaryOffset) {
  const uint64_t recordSize = /* group_opcode */ 1 +
                              /* group_start */ 8 +
                              /* group_length */ 8;

  write(output, OpCode::SummaryOffset);
  write(output, recordSize);
  write(output, summaryOffset.groupOpCode);
  write(output, summaryOffset.groupStart);
  write(output, summaryOffset.groupLength);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const DataEnd& dataEnd) {
  const uint64_t recordSize = /* data_section_crc */ 4;

  write(output, OpCode::DataEnd);
  write(output, recordSize);
  write(output, dataEnd.dataSectionCrc);

  return 9 + recordSize;
}

uint64_t McapWriter::write(IWritable& output, const Record& record) {
  write(output, OpCode(record.opcode));
  write(output, record.dataSize);
  write(output, record.data, record.dataSize);

  return 9 + record.dataSize;
}

void McapWriter::write(IWritable& output, const std::string_view str) {
  write(output, uint32_t(str.size()));
  output.write(reinterpret_cast<const std::byte*>(str.data()), str.size());
}

void McapWriter::write(IWritable& output, const ByteArray bytes) {
  write(output, uint32_t(bytes.size()));
  output.write(bytes.data(), bytes.size());
}

void McapWriter::write(IWritable& output, OpCode value) {
  output.write(reinterpret_cast<const std::byte*>(&value), sizeof(value));
}

void McapWriter::write(IWritable& output, uint16_t value) {
  output.write(reinterpret_cast<const std::byte*>(&value), sizeof(value));
}

void McapWriter::write(IWritable& output, uint32_t value) {
  output.write(reinterpret_cast<const std::byte*>(&value), sizeof(value));
}

void McapWriter::write(IWritable& output, uint64_t value) {
  output.write(reinterpret_cast<const std::byte*>(&value), sizeof(value));
}

void McapWriter::write(IWritable& output, const std::byte* data, uint64_t size) {
  output.write(reinterpret_cast<const std::byte*>(data), size);
}

void McapWriter::write(IWritable& output, const KeyValueMap& map, uint32_t size) {
  // Create a vector of key-value pairs so we can lexicographically sort by key
  std::vector<std::pair<std::string, std::string>> pairs;
  pairs.reserve(map.size());
  for (const auto& [key, value] : map) {
    pairs.emplace_back(key, value);
  }
  std::sort(pairs.begin(), pairs.end());

  write(output, size > 0 ? size : internal::KeyValueMapSize(map));
  for (const auto& [key, value] : pairs) {
    write(output, key);
    write(output, value);
  }
}

}  // namespace mcap

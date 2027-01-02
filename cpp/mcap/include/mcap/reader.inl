#include "crc32.hpp"
#include "internal.hpp"
#include <algorithm>
#include <cassert>
#include <cerrno>
#ifndef MCAP_NO_THREADS
#  include <array>
#  include <condition_variable>
#  include <deque>
#  include <mutex>
#  include <thread>
#  ifndef _WIN32
#    include <unistd.h>
#  endif
#endif
#include <limits>
#ifndef MCAP_COMPRESSION_NO_LZ4
#  include <lz4frame.h>
#endif
#ifndef MCAP_COMPRESSION_NO_ZSTD
#  include <zstd.h>
#  include <zstd_errors.h>
#endif

namespace mcap {

bool CompareChunkIndexes(const ChunkIndex& a, const ChunkIndex& b) {
  return a.chunkStartOffset < b.chunkStartOffset;
}

namespace internal {

// A chunk's uncompressed size comes from the file, so this checks that the format could produce it
// from `compressedSize` bytes before a buffer of that size is allocated. `maxRatio` is the most
// bytes that one compressed byte can decompress to.
inline Status CheckUncompressedSize(const std::string_view compression, uint64_t compressedSize,
                                    uint64_t uncompressedSize, uint64_t maxRatio) {
  if (uncompressedSize / maxRatio > compressedSize) {
    return Status{StatusCode::DecompressionSizeMismatch,
                  StrCat(compressedSize, " bytes of ", compression, " data cannot decompress to ",
                         uncompressedSize, " bytes")};
  }
  return Status();
}

// Checks the decompressed records of a chunk. A CRC of zero means that there is none to check.
inline Status CheckChunkCRC(const Chunk& chunk, const std::byte* records, uint64_t size) {
  if (chunk.uncompressedCrc == 0) {
    return Status();
  }
  const uint32_t crc = crc32Final(crc32Update(CRC32_INIT, records, size));
  if (crc != chunk.uncompressedCrc) {
    return Status{StatusCode::InvalidCRC, StrCat("invalid CRC ", crc, ", expected ",
                                                 chunk.uncompressedCrc)};
  }
  return Status();
}

}  // namespace internal

// BufferReader ////////////////////////////////////////////////////////////////

void BufferReader::reset(const std::byte* data, uint64_t size, uint64_t uncompressedSize) {
  (void)uncompressedSize;
  assert(size == uncompressedSize);
  data_ = data;
  size_ = size;
}

uint64_t BufferReader::read(std::byte** output, uint64_t offset, uint64_t size) {
  if (!data_ || offset >= size_) {
    return 0;
  }

  const auto available = size_ - offset;
  *output = const_cast<std::byte*>(data_) + offset;
  return std::min(size, available);
}

uint64_t BufferReader::size() const {
  return size_;
}

Status BufferReader::status() const {
  return StatusCode::Success;
}

// FileReader //////////////////////////////////////////////////////////////////

FileReader::FileReader(std::FILE* file)
    : file_(file)
    , size_(0)
    , position_(0) {
  assert(file_);

  // Determine the size of the file
  if (std::fseek(file_, 0, SEEK_END) != 0) {
    throw std::system_error(errno, std::generic_category());
  }
#if defined _WIN32 || defined __CYGWIN__
  offset_type s = _ftelli64(file_);
#else
  offset_type s = std::ftell(file_);
#endif
  if (s < 0) {
    throw std::system_error(errno, std::generic_category());
  }
  size_ = s;
  if (std::fseek(file_, 0, SEEK_SET) != 0) {
    throw std::system_error(errno, std::generic_category());
  }
}

uint64_t FileReader::size() const {
  return size_;
}

uint64_t FileReader::read(std::byte** output, uint64_t offset, uint64_t size) {
  if (offset >= size_) {
    return 0;
  }
  // Clamp read size to SIZE_MAX. This should only be relevant on 32-bit platforms. If clamping
  // does happen, allocation will fail, but this ensures the error is surfaced sooner. Otherwise,
  // wraparound will produce the wrong read size, e.g. a read of 2^32 becomes a read of 0.
  // We should really be taking a size_t instead and shifting the responsibility to the caller.
  const std::size_t read_size = size <= (uint64_t)SIZE_MAX ? size : SIZE_MAX;

  if (offset != position_) {
    std::fflush(file_);
    // offset <= size_ and size_ fits into offset_type by definition so these conversions are
    // lossless.
#if defined _WIN32 || defined __CYGWIN__
    int status = _fseeki64(file_, (offset_type)offset, SEEK_SET);
#else
    int status = std::fseek(file_, (offset_type)offset, SEEK_SET);
#endif
    if (status < 0) {
      throw std::system_error(errno, std::generic_category());
    }
    position_ = offset;
  }

  if (read_size > buffer_.size()) {
    buffer_.resize(read_size);
  }

  const uint64_t bytesRead = uint64_t(std::fread(buffer_.data(), 1, read_size, file_));
  *output = buffer_.data();

  // This should not overflow unless the file size exceeds 2^64 - 1 bytes, which should be
  // impossible even if the file grows while we're reading it.
  position_ += bytesRead;
  return bytesRead;
}

bool FileReader::supportsConcurrentRead() const {
#if !defined MCAP_NO_THREADS && !defined _WIN32
  return sizeof(off_t) >= sizeof(offset_type) && fileno(file_) >= 0;
#else
  return false;
#endif
}

uint64_t FileReader::readInto(std::byte* output, uint64_t offset, uint64_t size) {
#if !defined MCAP_NO_THREADS && !defined _WIN32
  if (supportsConcurrentRead()) {
    uint64_t bytesRead = 0;
    size = offset < size_ ? std::min(size, size_ - offset) : 0;
    while (bytesRead < size) {
      // macOS fails reads of 2 GiB or more.
      const size_t readSize = size_t(std::min<uint64_t>(size - bytesRead, 1 << 30));
      const auto result =
        pread(fileno(file_), output + bytesRead, readSize, off_t(offset + bytesRead));
      if (result > 0) {
        bytesRead += uint64_t(result);
      } else if (result == 0 || errno != EINTR) {
        break;
      }
    }
    return bytesRead;
  }
#endif
  return IReadable::readInto(output, offset, size);
}

// FileStreamReader ////////////////////////////////////////////////////////////

FileStreamReader::FileStreamReader(std::ifstream& stream)
    : stream_(stream)
    , position_(0) {
  assert(stream.is_open());

  // Determine the size of the file
  stream_.seekg(0, stream.end);
  size_ = stream_.tellg();
  stream_.seekg(0, stream.beg);
}

uint64_t FileStreamReader::size() const {
  return size_;
}

uint64_t FileStreamReader::read(std::byte** output, uint64_t offset, uint64_t size) {
  if (offset >= size_) {
    return 0;
  }

  if (offset != position_) {
    stream_.seekg(offset);
    position_ = offset;
  }

  if (size > buffer_.size()) {
    buffer_.resize(size);
  }

  stream_.read(reinterpret_cast<char*>(buffer_.data()), size);
  *output = buffer_.data();

  const uint64_t bytesRead = stream_.gcount();
  position_ += bytesRead;
  return bytesRead;
}

// LZ4Reader ///////////////////////////////////////////////////////////////////

#ifndef MCAP_COMPRESSION_NO_LZ4
LZ4Reader::LZ4Reader() {
  const LZ4F_errorCode_t err =
    LZ4F_createDecompressionContext((LZ4F_dctx**)&decompressionContext_, LZ4F_VERSION);
  if (LZ4F_isError(err)) {
    const auto msg =
      internal::StrCat("failed to create lz4 decompression context: ", LZ4F_getErrorName(err));
    status_ = Status{StatusCode::DecompressionFailed, msg};
    decompressionContext_ = nullptr;
  }
}

LZ4Reader::~LZ4Reader() {
  if (decompressionContext_) {
    LZ4F_freeDecompressionContext((LZ4F_dctx*)decompressionContext_);
  }
}

void LZ4Reader::reset(const std::byte* data, uint64_t size, uint64_t uncompressedSize) {
  if (!decompressionContext_) {
    return;
  }
  compressedData_ = data;
  compressedSize_ = size;
  status_ = decompressAll(data, size, uncompressedSize, &uncompressedData_);
  uncompressedSize_ = uncompressedData_.size();
}

uint64_t LZ4Reader::read(std::byte** output, uint64_t offset, uint64_t size) {
  if (offset >= uncompressedSize_) {
    return 0;
  }

  const auto available = uncompressedSize_ - offset;
  *output = uncompressedData_.data() + offset;
  return std::min(size, available);
}

uint64_t LZ4Reader::size() const {
  return uncompressedSize_;
}

Status LZ4Reader::status() const {
  return status_;
}
Status LZ4Reader::decompressAll(const std::byte* data, uint64_t compressedSize,
                                uint64_t uncompressedSize, ByteArray* output) {
  if (!decompressionContext_) {
    return status_;
  }
  // Each byte of a match length adds at most 255 bytes.
  auto result = internal::CheckUncompressedSize("lz4", compressedSize, uncompressedSize, 255);
  if (!result.ok()) {
    output->clear();
    return result;
  }
  // Allocate space for the uncompressed data
  output->resize(uncompressedSize);

  size_t dstSize = uncompressedSize;
  size_t srcSize = compressedSize;
  LZ4F_resetDecompressionContext((LZ4F_dctx*)decompressionContext_);
  const auto status = LZ4F_decompress((LZ4F_dctx*)decompressionContext_, output->data(), &dstSize,
                                      data, &srcSize, nullptr);
  if (status != 0) {
    if (LZ4F_isError(status)) {
      const auto msg = internal::StrCat("lz4 decompression of ", compressedSize, " bytes into ",
                                        uncompressedSize, " output bytes failed with error ",
                                        (int)status, " (", LZ4F_getErrorName(status), ")");
      result = Status{StatusCode::DecompressionFailed, msg};
    } else {
      const auto msg =
        internal::StrCat("lz4 decompression of ", compressedSize, " bytes into ", uncompressedSize,
                         " incomplete: consumed ", srcSize, " and produced ", dstSize,
                         " bytes so far, expect ", status, " more input bytes");
      result = Status{StatusCode::DecompressionSizeMismatch, msg};
    }
    output->clear();
  } else if (srcSize != compressedSize) {
    const auto msg =
      internal::StrCat("lz4 decompression of ", compressedSize, " bytes into ", uncompressedSize,
                       " output bytes only consumed ", srcSize, " bytes");
    result = Status{StatusCode::DecompressionSizeMismatch, msg};
    output->clear();
  } else if (dstSize != uncompressedSize) {
    const auto msg =
      internal::StrCat("lz4 decompression of ", compressedSize, " bytes into ", uncompressedSize,
                       " output bytes only produced ", dstSize, " bytes");
    result = Status{StatusCode::DecompressionSizeMismatch, msg};
    output->clear();
  }
  return result;
}
#endif

// ZStdReader //////////////////////////////////////////////////////////////////

#ifndef MCAP_COMPRESSION_NO_ZSTD
ZStdReader::~ZStdReader() {
  ZSTD_freeDCtx(static_cast<ZSTD_DCtx*>(decompressionContext_));
}

void ZStdReader::reset(const std::byte* data, uint64_t size, uint64_t uncompressedSize) {
  status_ = decompress_(data, size, uncompressedSize, &uncompressedData_);
}

uint64_t ZStdReader::read(std::byte** output, uint64_t offset, uint64_t size) {
  if (offset >= uncompressedData_.size()) {
    return 0;
  }

  const auto available = uncompressedData_.size() - offset;
  *output = uncompressedData_.data() + offset;
  return std::min(size, available);
}

uint64_t ZStdReader::size() const {
  return uncompressedData_.size();
}

Status ZStdReader::status() const {
  return status_;
}

Status ZStdReader::DecompressAll(const std::byte* data, uint64_t compressedSize,
                                 uint64_t uncompressedSize, ByteArray* output) {
  return ZStdReader().decompress_(data, compressedSize, uncompressedSize, output);
}

Status ZStdReader::decompress_(const std::byte* data, uint64_t compressedSize,
                               uint64_t uncompressedSize, ByteArray* output) {
  // A non-empty block takes at least 4 bytes and holds at most 128 KiB.
  auto result =
    internal::CheckUncompressedSize("zstd", compressedSize, uncompressedSize, 128 * 1024 / 4);
  if (!result.ok()) {
    output->clear();
    return result;
  }

  if (!decompressionContext_) {
    decompressionContext_ = ZSTD_createDCtx();
    if (!decompressionContext_) {
      output->clear();
      return Status{StatusCode::DecompressionFailed, "failed to create zstd decompression context"};
    }
  }

  // Allocate space for the decompressed data
  output->resize(uncompressedSize);

  const auto status = ZSTD_decompressDCtx(static_cast<ZSTD_DCtx*>(decompressionContext_),
                                          output->data(), uncompressedSize, data, compressedSize);
  if (status != uncompressedSize) {
    if (ZSTD_isError(status)) {
      const auto msg =
        internal::StrCat("zstd decompression of ", compressedSize, " bytes into ", uncompressedSize,
                         " output bytes failed with error ", ZSTD_getErrorName(status));
      result = Status{StatusCode::DecompressionFailed, msg};
    } else {
      const auto msg =
        internal::StrCat("zstd decompression of ", compressedSize, " bytes into ", uncompressedSize,
                         " output bytes only produced ", status, " bytes");
      result = Status{StatusCode::DecompressionSizeMismatch, msg};
    }
    output->clear();
  }
  return result;
}
#endif

// McapReader //////////////////////////////////////////////////////////////////

McapReader::~McapReader() {
  close();
}

Status McapReader::open(IReadable& reader) {
  reset_();

  const uint64_t fileSize = reader.size();

  if (fileSize < internal::MinHeaderLength + internal::FooterLength) {
    return StatusCode::FileTooSmall;
  }

  std::byte* data = nullptr;
  uint64_t bytesRead;

  // Read the magic bytes and header up to the first variable length string
  bytesRead = reader.read(&data, 0, sizeof(Magic) + 1 + 8 + 4);
  if (bytesRead != sizeof(Magic) + 1 + 8 + 4) {
    return StatusCode::ReadFailed;
  }

  // Check the header magic bytes
  if (auto status = internal::CheckMagic(data, "in Header"); !status.ok()) {
    return status;
  }

  // Read the Header record
  Record record;
  if (auto status = ReadRecord(reader, sizeof(Magic), &record); !status.ok()) {
    return status;
  }
  if (record.opcode != OpCode::Header) {
    const auto msg = internal::StrCat("invalid opcode, expected Header: 0x",
                                      internal::ToHex(uint8_t(record.opcode)));
    return Status{StatusCode::InvalidFile, msg};
  }
  Header header;
  if (auto status = ParseHeader(record, &header); !status.ok()) {
    return status;
  }
  header_ = header;

  // The Data section starts after the magic bytes and Header record
  dataStart_ = sizeof(Magic) + record.recordSize();
  // Set dataEnd_ to just before the Footer for now. This will be updated when
  // the Data End record is encountered and/or the summary section is parsed
  dataEnd_ = fileSize - internal::FooterLength;

  input_ = &reader;

  return StatusCode::Success;
}

Status McapReader::open(std::string_view filename) {
  // Fully close any previous file first, so that a failed fopen() leaves the reader closed
  // rather than pointing at a FILE* that has already been closed.
  close();
  file_ = std::fopen(std::string(filename).c_str(), "rb");
  if (!file_) {
    const auto msg = internal::StrCat("failed to open \"", filename, "\"");
    return Status{StatusCode::OpenFailed, msg};
  }

  fileInput_ = std::make_unique<FileReader>(file_);
  return open(*fileInput_);
}

Status McapReader::open(std::ifstream& stream) {
  fileStreamInput_ = std::make_unique<FileStreamReader>(stream);
  return open(*fileStreamInput_);
}

void McapReader::close() {
  // Before closing the file, because the threads read from it.
  stopPrefetchers_();
  input_ = nullptr;
  if (file_) {
    std::fclose(file_);
    file_ = nullptr;
  }
  fileInput_.reset();
  fileStreamInput_.reset();
  reset_();
}

void McapReader::reset_() {
  stopPrefetchers_();
  // Clear the data source as well, so that a failed re-open leaves the reader fully closed
  // rather than pointing at the previous file with the rest of the state reset.
  input_ = nullptr;
  header_ = std::nullopt;
  footer_ = std::nullopt;
  statistics_ = std::nullopt;
  chunkIndexes_.clear();
  attachmentIndexes_.clear();
  metadataIndexes_.clear();
  schemas_.clear();
  channels_.clear();
  dataStart_ = 0;
  dataEnd_ = EndOffset;
  parsedSummary_ = false;
  hasUnchunkedMessages_ = false;
  missingChannels_.clear();
  scanStatus_ = Status();
}

Status McapReader::readSummary(ReadSummaryMethod method, const ProblemCallback& onProblem) {
  return readSummary_(method, onProblem, false);
}

Status McapReader::readSummary_(ReadSummaryMethod method, const ProblemCallback& onProblem,
                                bool validateChunkCRCs) {
  if (!input_) {
    const Status status{StatusCode::NotOpen};
    onProblem(status);
    return status;
  }

  auto& reader = *input_;
  bool parsed = false;
  // Set if the Summary section is readable, but is missing channels or schemas.
  bool incomplete = false;

  if (method != ReadSummaryMethod::ForceScan) {
    // Build indexes and read stats from the Summary section
    const auto status = readSummarySection_(reader);
    if (status.ok()) {
      // Summary section parsing was successful
      incomplete = !missingChannels_.empty() || (!summaryHasChannels_ && !chunkIndexes_.empty());
      parsed = !incomplete || method == ReadSummaryMethod::NoFallbackScan;
      scanStatus_ = Status();
    } else if (method == ReadSummaryMethod::NoFallbackScan) {
      // No fallback allowed, fail immediately
      onProblem(status);
      return status;
    }
  }

  if (!parsed) {
    auto status = readSummaryFromScan_(reader, validateChunkCRCs);
    if (status.code == StatusCode::InvalidCRC) {
      // Drop what the scan found, so that later reads scan again.
      channels_.clear();
      schemas_.clear();
    } else if (incomplete) {
      // Keep the channels and schemas that the scan found, but use the indexes in the Summary
      // section. They include message indexes, and cover the whole file if the scan stopped early.
      if (!status.ok()) {
        scanStatus_ = status;
      }
      status = readSummarySection_(reader);
    }
    if (!status.ok()) {
      // Scanning failed, fail immediately
      onProblem(status);
      return status;
    }
    if (!scanStatus_.ok()) {
      // The scan stopped early, e.g. because the file is truncated. What it found is still usable.
      onProblem(scanStatus_);
    }
  }

  parsedSummary_ = true;
  return StatusCode::Success;
}

namespace internal {

/**
 * @brief Reads the range [start, end) of `source` with a single request and serves later reads
 * from it. Passes reads through to `source` if the range is too large to hold in memory, if
 * `source` did not return all of it, or if they go beyond it.
 */
class PrefetchReader final : public IReadable {
public:
  static constexpr uint64_t MaxLength = 32 * 1024 * 1024;

  PrefetchReader(IReadable& source, ByteOffset start, ByteOffset end)
      : source_(source)
      , start_(start) {
    const uint64_t length = end - start;
    // The range comes from the file, so check it first: a large read makes the source allocate
    // memory, and a read past the end can make a stream fail every read after it
    if (length > 0 && length <= MaxLength && end <= source.size() &&
        source.read(&data_, start, length) == length) {
      length_ = length;
    }
  }

  uint64_t size() const override {
    return source_.size();
  }

  uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override {
    if (offset >= start_ && offset - start_ < length_ && size <= length_ - (offset - start_)) {
      *output = data_ + (offset - start_);
      return size;
    }
    // This read may invalidate data_
    length_ = 0;
    return source_.read(output, offset, size);
  }

private:
  IReadable& source_;
  ByteOffset start_;
  std::byte* data_ = nullptr;
  uint64_t length_ = 0;
};

}  // namespace internal

Status McapReader::readSummarySection_(IReadable& reader) {
  const uint64_t fileSize = reader.size();

  // Read the footer
  auto footer = Footer{};
  if (auto status = ReadFooter(reader, fileSize - internal::FooterLength, &footer); !status.ok()) {
    return status;
  }
  footer_ = footer;

  // Get summaryStart and summaryOffsetStart, allowing for zeroed values
  const ByteOffset summaryStart =
    footer.summaryStart != 0 ? footer.summaryStart : fileSize - internal::FooterLength;
  const ByteOffset summaryOffsetStart =
    footer.summaryOffsetStart != 0 ? footer.summaryOffsetStart : fileSize - internal::FooterLength;
  // Sanity check the ordering
  if (summaryOffsetStart < summaryStart) {
    const auto msg = internal::StrCat("summary_offset_start ", summaryOffsetStart,
                                      " < summary_start ", summaryStart);
    return Status{StatusCode::InvalidFooter, msg};
  }

  attachmentIndexes_.clear();
  metadataIndexes_.clear();
  chunkIndexes_.clear();

  // Read the Summary section
  bool readStatistics = false;
  summaryHasChannels_ = false;
  internal::PrefetchReader summaryReader{reader, summaryStart, summaryOffsetStart};
  TypedRecordReader typedReader{summaryReader, summaryStart, summaryOffsetStart};
  typedReader.onSchema = [&](SchemaPtr schemaPtr, ByteOffset, std::optional<ByteOffset>) {
    schemas_.try_emplace(schemaPtr->id, schemaPtr);
  };
  typedReader.onChannel = [&](ChannelPtr channelPtr, ByteOffset, std::optional<ByteOffset>) {
    channels_.try_emplace(channelPtr->id, channelPtr);
    summaryHasChannels_ = true;
  };
  typedReader.onAttachmentIndex = [&](const AttachmentIndex& attachmentIndex, ByteOffset) {
    attachmentIndexes_.emplace(attachmentIndex.name, attachmentIndex);
  };
  typedReader.onMetadataIndex = [&](const MetadataIndex& metadataIndex, ByteOffset) {
    metadataIndexes_.emplace(metadataIndex.name, metadataIndex);
  };
  typedReader.onChunkIndex = [&](const ChunkIndex chunkIndex, ByteOffset) {
    // Check if this chunk index is a duplicate
    if (std::binary_search(chunkIndexes_.begin(), chunkIndexes_.end(), chunkIndex,
                           CompareChunkIndexes)) {
      return;
    }

    // Check if this chunk index is out of order
    const bool needsSorting =
      !chunkIndexes_.empty() && chunkIndexes_.back().chunkStartOffset > chunkIndex.chunkStartOffset;
    // Add the new chunk index interval
    chunkIndexes_.push_back(chunkIndex);
    // Sort if the new chunk index is out of order
    if (needsSorting) {
      std::sort(chunkIndexes_.begin(), chunkIndexes_.end(), CompareChunkIndexes);
    }
  };
  typedReader.onStatistics = [&](const Statistics& statistics, ByteOffset) {
    statistics_ = statistics;
    readStatistics = true;
  };

  while (typedReader.next() && typedReader.status().ok()) {
  }
  // next() also returns false for a record that cannot be read
  if (!typedReader.status().ok()) {
    // An incomplete index would hide messages from later reads
    chunkIndexes_.clear();
    return typedReader.status();
  }

  dataEnd_ = summaryStart;
  findMissingChannels_();
  return readStatistics ? StatusCode::Success : StatusCode::MissingStatistics;
}

void McapReader::findMissingChannels_() {
  missingChannels_.clear();
  const auto hasSchema = [&](const Channel& channel) {
    return channel.schemaId == 0 || schemas_.count(channel.schemaId) > 0;
  };
  // A vector keeps this fast for files with many chunks and channels.
  std::vector<bool> found(size_t(std::numeric_limits<ChannelId>::max()) + 1);
  for (const auto& [channelId, channel] : channels_) {
    found[channelId] = hasSchema(*channel);
  }
  bool hasUnknownContent = false;
  for (const auto& chunkIndex : chunkIndexes_) {
    hasUnknownContent |= chunkIndex.messageIndexOffsets.empty();
    for (const auto& entry : chunkIndex.messageIndexOffsets) {
      if (!found[entry.first]) {
        missingChannels_.insert(entry.first);
      }
    }
  }
  if (hasUnknownContent) {
    // A chunk without message indexes can have messages on any channel.
    for (const auto& [channelId, channel] : channels_) {
      if (!hasSchema(*channel)) {
        missingChannels_.insert(channelId);
      }
    }
  }
}

Status McapReader::readSummaryFromScan_(IReadable& reader, bool validateChunkCRCs) {
  bool done = false;
  Statistics statistics{};
  statistics.messageStartTime = EndOffset;

  schemas_.clear();
  channels_.clear();
  attachmentIndexes_.clear();
  metadataIndexes_.clear();
  chunkIndexes_.clear();
  missingChannels_.clear();
  hasUnchunkedMessages_ = false;

  // An earlier summary may have moved this
  dataEnd_ = reader.size() - internal::FooterLength;
  TypedRecordReader typedReader{reader, dataStart_, dataEnd_};
  typedReader.validateChunkCRCs = validateChunkCRCs;
  typedReader.onSchema = [&](SchemaPtr schemaPtr, ByteOffset, std::optional<ByteOffset>) {
    schemas_.try_emplace(schemaPtr->id, schemaPtr);
  };
  typedReader.onChannel = [&](ChannelPtr channelPtr, ByteOffset, std::optional<ByteOffset>) {
    channels_.try_emplace(channelPtr->id, channelPtr);
  };
  typedReader.onAttachment = [&](const Attachment& attachment, ByteOffset fileOffset) {
    AttachmentIndex attachmentIndex{attachment, fileOffset};
    attachmentIndexes_.emplace(attachment.name, attachmentIndex);
  };
  typedReader.onMetadata = [&](const Metadata& metadata, ByteOffset fileOffset) {
    MetadataIndex metadataIndex{metadata, fileOffset};
    metadataIndexes_.emplace(metadata.name, metadataIndex);
  };
  typedReader.onChunk = [&](const Chunk& chunk, ByteOffset fileOffset) {
    ChunkIndex chunkIndex{};
    chunkIndex.messageStartTime = chunk.messageStartTime;
    chunkIndex.messageEndTime = chunk.messageEndTime;
    chunkIndex.chunkStartOffset = fileOffset;
    chunkIndex.chunkLength =
      9 + 8 + 8 + 8 + 4 + 4 + chunk.compression.size() + 8 + chunk.compressedSize;
    chunkIndex.messageIndexLength = 0;
    chunkIndex.compression = chunk.compression;
    chunkIndex.compressedSize = chunk.compressedSize;
    chunkIndex.uncompressedSize = chunk.uncompressedSize;

    chunkIndexes_.emplace_back(std::move(chunkIndex));
  };
  typedReader.onMessage = [&](const Message& message, ByteOffset,
                              std::optional<ByteOffset> chunkStartOffset) {
    if (!chunkStartOffset.has_value()) {
      hasUnchunkedMessages_ = true;
    }
    if (message.logTime < statistics.messageStartTime) {
      statistics.messageStartTime = message.logTime;
    }
    if (message.logTime > statistics.messageEndTime) {
      statistics.messageEndTime = message.logTime;
    }
    statistics.messageCount++;
    statistics.channelMessageCounts[message.channelId]++;
  };
  typedReader.onDataEnd = [&](const DataEnd&, ByteOffset fileOffset) {
    dataEnd_ = fileOffset;
    done = true;
  };

  while (!done && typedReader.next()) {
    const auto& status = typedReader.status();
    if (!status.ok()) {
      // An incomplete index would hide messages from later reads
      chunkIndexes_.clear();
      return status;
    }
  }
  scanStatus_ = typedReader.status();
  if (!done && scanStatus_.ok()) {
    scanStatus_ = Status{StatusCode::InvalidFile, "scan did not reach a DataEnd record"};
  }

  if (statistics.messageStartTime == EndOffset) {
    statistics.messageStartTime = 0;
  }
  statistics.schemaCount = (uint16_t)(schemas_.size());
  statistics.channelCount = (uint32_t)(channels_.size());
  statistics.attachmentCount = (uint32_t)(attachmentIndexes_.size());
  statistics.metadataCount = (uint32_t)(metadataIndexes_.size());
  statistics.chunkCount = (uint32_t)(chunkIndexes_.size());
  statistics_ = std::move(statistics);

  return StatusCode::Success;
}

bool ReadMessageOptions::lowerBoundIncludes_(Timestamp logTime) const {
  if (startAt_.has_value()) {
    return logTime >= *startAt_;
  }
  if (startAfter_.has_value()) {
    return logTime > *startAfter_;
  }
  MCAP_DIAGNOSTIC_PUSH
  MCAP_IGNORE_DEPRECATED
  const Timestamp deprecatedStart = startTime;
  MCAP_DIAGNOSTIC_POP
  return logTime >= deprecatedStart;
}

bool ReadMessageOptions::upperBoundIncludes_(Timestamp logTime) const {
  if (endBefore_.has_value()) {
    return logTime < *endBefore_;
  }
  if (endAt_.has_value()) {
    return logTime <= *endAt_;
  }
  MCAP_DIAGNOSTIC_PUSH
  MCAP_IGNORE_DEPRECATED
  const Timestamp deprecatedEnd = endTime;
  MCAP_DIAGNOSTIC_POP
  return logTime < deprecatedEnd;
}

LinearMessageView McapReader::readMessages() {
  const auto onProblem = [](const Status&) {};
  return readMessages(onProblem);
}

LinearMessageView McapReader::readMessages(const ProblemCallback& onProblem) {
  return readMessages(onProblem, ReadMessageOptions{});
}

LinearMessageView McapReader::readMessages(const ReadMessageOptions& options) {
  const auto onProblem = [](const Status&) {};
  return readMessages(onProblem, options);
}

LinearMessageView McapReader::readMessages(Timestamp startingAt, Timestamp endingBefore) {
  const auto onProblem = [](const Status&) {};
  ReadMessageOptions options;
  options.startingAt(startingAt).endingBefore(endingBefore);
  return readMessages(onProblem, options);
}

LinearMessageView McapReader::readMessages(const ProblemCallback& onProblem, Timestamp startingAt,
                                           Timestamp endingBefore) {
  ReadMessageOptions options;
  options.startingAt(startingAt).endingBefore(endingBefore);
  return readMessages(onProblem, options);
}

LinearMessageView McapReader::readMessages(const ProblemCallback& onProblem,
                                           const ReadMessageOptions& options) {
  // Check that open() has been successfully called. The empty view reports NotOpen itself.
  if (!dataSource()) {
    return LinearMessageView{*this, onProblem};
  }

  // Invalid options yield an empty view that reports the problem, both through the callback and
  // through its status().
  const auto boundsStatus = options.validate();
  if (!boundsStatus.ok()) {
    LinearMessageView view{*this, onProblem};
    view.reportProblem(boundsStatus);
    return view;
  }
  const auto [startOffset, endOffset] = byteRange_(options);
  return LinearMessageView{*this, options, startOffset, endOffset, onProblem};
}

std::pair<ByteOffset, ByteOffset> McapReader::byteRange_(const ReadMessageOptions& options) const {
  return chunkRange_([&](const ChunkIndex& chunkIndex) {
    return options.overlapsLogTimes(chunkIndex.messageStartTime, chunkIndex.messageEndTime);
  });
}

std::pair<ByteOffset, ByteOffset> McapReader::byteRange(Timestamp startingAt,
                                                        Timestamp endingBefore) const {
  if (!input_) {
    return {0, 0};
  }
  return chunkRange_([&](const ChunkIndex& chunkIndex) {
    return chunkIndex.messageEndTime >= startingAt && chunkIndex.messageStartTime <= endingBefore;
  });
}

template <typename Overlaps>
std::pair<ByteOffset, ByteOffset> McapReader::chunkRange_(const Overlaps& overlaps) const {
  if (!parsedSummary_) {
    // Nothing has validated the end of the file yet, so read to the end of the input, through the
    // Footer record and the trailing magic bytes, as a streamed read does.
    return {dataStart_, input_->size()};
  }
  if (chunkIndexes_.empty() || hasUnchunkedMessages_) {
    return {dataStart_, dataEnd_};
  }

  ByteOffset dataStart = dataEnd_;
  ByteOffset dataEnd = dataStart_;
  for (const auto& chunkIndex : chunkIndexes_) {
    if (overlaps(chunkIndex)) {
      dataStart = std::min(dataStart, chunkIndex.chunkStartOffset);
      dataEnd = std::max(dataEnd, chunkIndex.chunkStartOffset + chunkIndex.chunkLength);
    }
  }
  if (dataStart >= dataEnd) {
    return {0, 0};
  }
  return {dataStart, dataEnd};
}

IReadable* McapReader::dataSource() {
  return input_;
}

const std::optional<Header>& McapReader::header() const {
  return header_;
}

const std::optional<Footer>& McapReader::footer() const {
  return footer_;
}

const std::optional<Statistics>& McapReader::statistics() const {
  return statistics_;
}

const std::unordered_map<ChannelId, ChannelPtr> McapReader::channels() const {
  return channels_;
}

const std::unordered_map<SchemaId, SchemaPtr> McapReader::schemas() const {
  return schemas_;
}

ChannelPtr McapReader::channel(ChannelId channelId) const {
  const auto& maybeChannel = channels_.find(channelId);
  return (maybeChannel == channels_.end()) ? nullptr : maybeChannel->second;
}

SchemaPtr McapReader::schema(SchemaId schemaId) const {
  const auto& maybeSchema = schemas_.find(schemaId);
  return (maybeSchema == schemas_.end()) ? nullptr : maybeSchema->second;
}

const std::vector<ChunkIndex>& McapReader::chunkIndexes() const {
  return chunkIndexes_;
}

const std::multimap<std::string, MetadataIndex>& McapReader::metadataIndexes() const {
  return metadataIndexes_;
}

const std::multimap<std::string, AttachmentIndex>& McapReader::attachmentIndexes() const {
  return attachmentIndexes_;
}

Status McapReader::ReadRecord(IReadable& reader, uint64_t offset, Record* record) {
  // Check that we can read at least 9 bytes (opcode + length)
  auto maxSize = reader.size() - offset;
  if (maxSize < 9) {
    const auto msg =
      internal::StrCat("cannot read record at offset ", offset, ", ", maxSize, " bytes remaining");
    return Status{StatusCode::InvalidFile, msg};
  }

  // Read opcode and length
  std::byte* data;
  uint64_t bytesRead = reader.read(&data, offset, 9);
  if (bytesRead != 9) {
    return StatusCode::ReadFailed;
  }

  // Parse opcode and length
  record->opcode = OpCode(data[0]);
  record->dataSize = internal::ParseUint64(data + 1);

  // Read payload
  maxSize -= 9;
  if (maxSize < record->dataSize) {
    const auto msg = internal::StrCat("record type 0x", internal::ToHex(uint8_t(record->opcode)),
                                      " at offset ", offset, " has length ", record->dataSize,
                                      " but only ", maxSize, " bytes remaining");
    return Status{StatusCode::InvalidRecord, msg};
  }
  bytesRead = reader.read(&record->data, offset + 9, record->dataSize);
  if (bytesRead != record->dataSize) {
    const auto msg =
      internal::StrCat("attempted to read ", record->dataSize, " bytes for record type 0x",
                       internal::ToHex(uint8_t(record->opcode)), " at offset ", offset,
                       " but only read ", bytesRead, " bytes");
    return Status{StatusCode::ReadFailed, msg};
  }

  return StatusCode::Success;
}

Status McapReader::CheckTrailingMagic(IReadable& reader, uint64_t offset, uint64_t endOffset) {
  if (endOffset < offset + sizeof(Magic)) {
    const auto msg = internal::StrCat("missing magic bytes at end of file: input ends ",
                                      endOffset - offset, " bytes after the Footer record");
    return Status{StatusCode::MagicMismatch, msg};
  }
  std::byte* data = nullptr;
  if (reader.read(&data, offset, sizeof(Magic)) != sizeof(Magic)) {
    return StatusCode::ReadFailed;
  }
  if (auto status = internal::CheckMagic(data, "at end of file"); !status.ok()) {
    return status;
  }
  if (endOffset != offset + sizeof(Magic)) {
    const auto msg = internal::StrCat(endOffset - offset - sizeof(Magic),
                                      " bytes after the trailing magic bytes");
    return Status{StatusCode::InvalidFile, msg};
  }
  return StatusCode::Success;
}

Status McapReader::ReadFooter(IReadable& reader, uint64_t offset, Footer* footer) {
  std::byte* data;
  uint64_t bytesRead = reader.read(&data, offset, internal::FooterLength);
  if (bytesRead != internal::FooterLength) {
    return StatusCode::ReadFailed;
  }

  // Check the footer magic bytes
  const std::byte* magic = data + internal::FooterLength - sizeof(Magic);
  if (auto status = internal::CheckMagic(magic, "in Footer"); !status.ok()) {
    return status;
  }

  if (OpCode(data[0]) != OpCode::Footer) {
    const auto msg =
      internal::StrCat("invalid opcode, expected Footer: 0x", internal::ToHex(data[0]));
    return Status{StatusCode::InvalidFile, msg};
  }

  // Sanity check the record length. This is just an additional safeguard, since the footer has a
  // fixed length
  const uint64_t length = internal::ParseUint64(data + 1);
  if (length != 8 + 8 + 4) {
    const auto msg = internal::StrCat("invalid Footer length: ", length);
    return Status{StatusCode::InvalidRecord, msg};
  }

  footer->summaryStart = internal::ParseUint64(data + 1 + 8);
  footer->summaryOffsetStart = internal::ParseUint64(data + 1 + 8 + 8);
  footer->summaryCrc = internal::ParseUint32(data + 1 + 8 + 8 + 8);
  return StatusCode::Success;
}

Status McapReader::ParseHeader(const Record& record, Header* header) {
  constexpr uint64_t MinSize = 4 + 4;

  assert(record.opcode == OpCode::Header);
  if (record.dataSize < MinSize) {
    const auto msg = internal::StrCat("invalid Header length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  if (auto status = internal::ParseString(record.data, record.dataSize, &header->profile);
      !status.ok()) {
    return status;
  }
  const size_t libraryOffset = 4 + header->profile.size();
  const std::byte* libraryData = &(record.data[libraryOffset]);
  const size_t maxSize = record.dataSize - libraryOffset;
  auto status = internal::ParseString(libraryData, maxSize, &header->library);
  if (!status.ok()) {
    return status;
  }
  return StatusCode::Success;
}

Status McapReader::ParseFooter(const Record& record, Footer* footer) {
  constexpr uint64_t FooterSize = 8 + 8 + 4;

  assert(record.opcode == OpCode::Footer);
  if (record.dataSize != FooterSize) {
    const auto msg = internal::StrCat("invalid Footer length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  footer->summaryStart = internal::ParseUint64(record.data);
  footer->summaryOffsetStart = internal::ParseUint64(record.data + 8);
  footer->summaryCrc = internal::ParseUint32(record.data + 8 + 8);

  return StatusCode::Success;
}

Status McapReader::ParseSchema(const Record& record, Schema* schema) {
  constexpr uint64_t MinSize = 2 + 4 + 4 + 4;

  assert(record.opcode == OpCode::Schema);
  if (record.dataSize < MinSize) {
    const auto msg = internal::StrCat("invalid Schema length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  size_t offset = 0;

  // id
  schema->id = internal::ParseUint16(record.data);
  offset += 2;
  // name
  if (auto status =
        internal::ParseString(record.data + offset, record.dataSize - offset, &schema->name);
      !status.ok()) {
    return status;
  }
  offset += 4 + schema->name.size();
  // encoding
  if (auto status =
        internal::ParseString(record.data + offset, record.dataSize - offset, &schema->encoding);
      !status.ok()) {
    return status;
  }
  offset += 4 + schema->encoding.size();
  // data
  if (auto status =
        internal::ParseByteArray(record.data + offset, record.dataSize - offset, &schema->data);
      !status.ok()) {
    return status;
  }

  return StatusCode::Success;
}

Status McapReader::ParseChannel(const Record& record, Channel* channel) {
  constexpr uint64_t MinSize = 2 + 4 + 4 + 2 + 4;

  assert(record.opcode == OpCode::Channel);
  if (record.dataSize < MinSize) {
    const auto msg = internal::StrCat("invalid Channel length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  size_t offset = 0;

  // id
  channel->id = internal::ParseUint16(record.data);
  offset += 2;
  // schema_id
  channel->schemaId = internal::ParseUint16(record.data + offset);
  offset += 2;
  // topic
  if (auto status =
        internal::ParseString(record.data + offset, record.dataSize - offset, &channel->topic);
      !status.ok()) {
    return status;
  }
  offset += 4 + channel->topic.size();
  // message_encoding
  if (auto status = internal::ParseString(record.data + offset, record.dataSize - offset,
                                          &channel->messageEncoding);
      !status.ok()) {
    return status;
  }
  offset += 4 + channel->messageEncoding.size();
  // metadata
  if (auto status = internal::ParseKeyValueMap(record.data + offset, record.dataSize - offset,
                                               &channel->metadata);
      !status.ok()) {
    return status;
  }
  return StatusCode::Success;
}

Status McapReader::ParseMessage(const Record& record, Message* message) {
  constexpr uint64_t MessagePreambleSize = 2 + 4 + 8 + 8;

  assert(record.opcode == OpCode::Message);
  if (record.dataSize < MessagePreambleSize) {
    const auto msg = internal::StrCat("invalid Message length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  message->channelId = internal::ParseUint16(record.data);
  message->sequence = internal::ParseUint32(record.data + 2);
  message->logTime = internal::ParseUint64(record.data + 2 + 4);
  message->publishTime = internal::ParseUint64(record.data + 2 + 4 + 8);
  message->dataSize = record.dataSize - MessagePreambleSize;
  message->data = record.data + MessagePreambleSize;
  return StatusCode::Success;
}

Status McapReader::ParseChunk(const Record& record, Chunk* chunk) {
  constexpr uint64_t ChunkPreambleSize = 8 + 8 + 8 + 4 + 4;

  assert(record.opcode == OpCode::Chunk);
  if (record.dataSize < ChunkPreambleSize) {
    const auto msg = internal::StrCat("invalid Chunk length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  chunk->messageStartTime = internal::ParseUint64(record.data);
  chunk->messageEndTime = internal::ParseUint64(record.data + 8);
  chunk->uncompressedSize = internal::ParseUint64(record.data + 8 + 8);
  chunk->uncompressedCrc = internal::ParseUint32(record.data + 8 + 8 + 8);

  size_t offset = 8 + 8 + 8 + 4;

  // compression
  if (auto status =
        internal::ParseString(record.data + offset, record.dataSize - offset, &chunk->compression);
      !status.ok()) {
    return status;
  }
  offset += 4 + chunk->compression.size();
  // compressed_size
  if (auto status = internal::ParseUint64(record.data + offset, record.dataSize - offset,
                                          &chunk->compressedSize);
      !status.ok()) {
    return status;
  }
  offset += 8;
  if (chunk->compressedSize > record.dataSize - offset) {
    const auto msg = internal::StrCat("invalid Chunk.records length: ", chunk->compressedSize);
    return Status{StatusCode::InvalidRecord, msg};
  }
  // An uncompressed chunk stores its records verbatim, so the declared uncompressed size must
  // match the compressed size. Without this check, loadChunk() would trust uncompressedSize
  // to bound a copy out of a buffer only compressedSize bytes long, reading out of bounds.
  if (chunk->compression.empty() && chunk->uncompressedSize != chunk->compressedSize) {
    const auto msg = internal::StrCat("uncompressed chunk declares uncompressed size ",
                                      chunk->uncompressedSize, " but carries ",
                                      chunk->compressedSize, " bytes");
    return Status{StatusCode::DecompressionSizeMismatch, msg};
  }
  // records
  chunk->records = record.data + offset;

  return StatusCode::Success;
}

Status McapReader::ParseMessageIndex(const Record& record, MessageIndex* messageIndex) {
  constexpr uint64_t PreambleSize = 2 + 4;

  assert(record.opcode == OpCode::MessageIndex);
  if (record.dataSize < PreambleSize) {
    const auto msg = internal::StrCat("invalid MessageIndex length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  messageIndex->channelId = internal::ParseUint16(record.data);
  const uint32_t recordsSize = internal::ParseUint32(record.data + 2);

  if (recordsSize % 16 != 0 || recordsSize > record.dataSize - PreambleSize) {
    const auto msg = internal::StrCat("invalid MessageIndex.records length: ", recordsSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  const size_t recordsCount = size_t(recordsSize / 16);
  messageIndex->records.reserve(recordsCount);
  for (size_t i = 0; i < recordsCount; ++i) {
    const auto timestamp = internal::ParseUint64(record.data + PreambleSize + i * 16);
    const auto offset = internal::ParseUint64(record.data + PreambleSize + i * 16 + 8);
    messageIndex->records.emplace_back(timestamp, offset);
  }
  return StatusCode::Success;
}

Status McapReader::ParseChunkIndex(const Record& record, ChunkIndex* chunkIndex) {
  constexpr uint64_t PreambleSize = 8 + 8 + 8 + 8 + 4;

  assert(record.opcode == OpCode::ChunkIndex);
  if (record.dataSize < PreambleSize) {
    const auto msg = internal::StrCat("invalid ChunkIndex length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  chunkIndex->messageStartTime = internal::ParseUint64(record.data);
  chunkIndex->messageEndTime = internal::ParseUint64(record.data + 8);
  chunkIndex->chunkStartOffset = internal::ParseUint64(record.data + 8 + 8);
  chunkIndex->chunkLength = internal::ParseUint64(record.data + 8 + 8 + 8);
  const uint32_t messageIndexOffsetsSize = internal::ParseUint32(record.data + 8 + 8 + 8 + 8);

  if (messageIndexOffsetsSize % 10 != 0 ||
      messageIndexOffsetsSize > record.dataSize - PreambleSize) {
    const auto msg =
      internal::StrCat("invalid ChunkIndex.message_index_offsets length:", messageIndexOffsetsSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  const size_t messageIndexOffsetsCount = size_t(messageIndexOffsetsSize / 10);
  chunkIndex->messageIndexOffsets.reserve(messageIndexOffsetsCount);
  for (size_t i = 0; i < messageIndexOffsetsCount; ++i) {
    const auto channelId = internal::ParseUint16(record.data + PreambleSize + i * 10);
    const auto offset = internal::ParseUint64(record.data + PreambleSize + i * 10 + 2);
    chunkIndex->messageIndexOffsets.emplace(channelId, offset);
  }

  uint64_t offset = PreambleSize + messageIndexOffsetsSize;
  // message_index_length
  if (auto status = internal::ParseUint64(record.data + offset, record.dataSize - offset,
                                          &chunkIndex->messageIndexLength);
      !status.ok()) {
    return status;
  }
  offset += 8;
  // compression
  if (auto status = internal::ParseString(record.data + offset, record.dataSize - offset,
                                          &chunkIndex->compression);
      !status.ok()) {
    return status;
  }
  offset += 4 + chunkIndex->compression.size();
  // compressed_size
  if (auto status = internal::ParseUint64(record.data + offset, record.dataSize - offset,
                                          &chunkIndex->compressedSize);
      !status.ok()) {
    return status;
  }
  offset += 8;
  // uncompressed_size
  if (auto status = internal::ParseUint64(record.data + offset, record.dataSize - offset,
                                          &chunkIndex->uncompressedSize);
      !status.ok()) {
    return status;
  }

  return StatusCode::Success;
}

Status McapReader::ParseAttachment(const Record& record, Attachment* attachment) {
  constexpr uint64_t MinSize = /* log_time */ 8 +
                               /* create_time */ 8 +
                               /* name */ 4 +
                               /* media_type */ 4 +
                               /* data_size */ 8 +
                               /* crc */ 4;

  assert(record.opcode == OpCode::Attachment);
  if (record.dataSize < MinSize) {
    const auto msg = internal::StrCat("invalid Attachment length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  uint64_t offset = 0;
  // log_time
  if (auto status =
        internal::ParseUint64(record.data + offset, record.dataSize - offset, &attachment->logTime);
      !status.ok()) {
    return status;
  }
  offset += 8;
  // create_time
  if (auto status = internal::ParseUint64(record.data + offset, record.dataSize - offset,
                                          &attachment->createTime);
      !status.ok()) {
    return status;
  }
  offset += 8;
  // name
  if (auto status =
        internal::ParseString(record.data + offset, record.dataSize - offset, &attachment->name);
      !status.ok()) {
    return status;
  }
  offset += 4ULL + attachment->name.size();
  // media_type
  if (auto status = internal::ParseString(record.data + offset, record.dataSize - offset,
                                          &attachment->mediaType);
      !status.ok()) {
    return status;
  }
  offset += 4ULL + attachment->mediaType.size();
  // data_size
  if (auto status = internal::ParseUint64(record.data + offset, record.dataSize - offset,
                                          &attachment->dataSize);
      !status.ok()) {
    return status;
  }
  offset += 8;
  // data
  if (attachment->dataSize > record.dataSize - offset) {
    const auto msg = internal::StrCat("invalid Attachment.data length: ", attachment->dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }
  attachment->data = record.data + offset;
  offset += attachment->dataSize;
  // crc
  if (auto status =
        internal::ParseUint32(record.data + offset, record.dataSize - offset, &attachment->crc);
      !status.ok()) {
    return status;
  }

  return StatusCode::Success;
}

Status McapReader::ParseAttachmentIndex(const Record& record, AttachmentIndex* attachmentIndex) {
  constexpr uint64_t PreambleSize = 8 + 8 + 8 + 8 + 8 + 4;

  assert(record.opcode == OpCode::AttachmentIndex);
  if (record.dataSize < PreambleSize) {
    const auto msg = internal::StrCat("invalid AttachmentIndex length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  attachmentIndex->offset = internal::ParseUint64(record.data);
  attachmentIndex->length = internal::ParseUint64(record.data + 8);
  attachmentIndex->logTime = internal::ParseUint64(record.data + 8 + 8);
  attachmentIndex->createTime = internal::ParseUint64(record.data + 8 + 8 + 8);
  attachmentIndex->dataSize = internal::ParseUint64(record.data + 8 + 8 + 8 + 8);

  uint32_t offset = 8 + 8 + 8 + 8 + 8;

  // name
  if (auto status = internal::ParseString(record.data + offset, record.dataSize - offset,
                                          &attachmentIndex->name);
      !status.ok()) {
    return status;
  }
  offset += 4 + (uint32_t)(attachmentIndex->name.size());
  // media_type
  if (auto status = internal::ParseString(record.data + offset, record.dataSize - offset,
                                          &attachmentIndex->mediaType);
      !status.ok()) {
    return status;
  }

  return StatusCode::Success;
}

Status McapReader::ParseStatistics(const Record& record, Statistics* statistics) {
  constexpr uint64_t PreambleSize = 8 + 2 + 4 + 4 + 4 + 4 + 8 + 8 + 4;

  assert(record.opcode == OpCode::Statistics);
  if (record.dataSize < PreambleSize) {
    const auto msg = internal::StrCat("invalid Statistics length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  statistics->messageCount = internal::ParseUint64(record.data);
  statistics->schemaCount = internal::ParseUint16(record.data + 8);
  statistics->channelCount = internal::ParseUint32(record.data + 8 + 2);
  statistics->attachmentCount = internal::ParseUint32(record.data + 8 + 2 + 4);
  statistics->metadataCount = internal::ParseUint32(record.data + 8 + 2 + 4 + 4);
  statistics->chunkCount = internal::ParseUint32(record.data + 8 + 2 + 4 + 4 + 4);
  statistics->messageStartTime = internal::ParseUint64(record.data + 8 + 2 + 4 + 4 + 4 + 4);
  statistics->messageEndTime = internal::ParseUint64(record.data + 8 + 2 + 4 + 4 + 4 + 4 + 8);

  const uint32_t channelMessageCountsSize =
    internal::ParseUint32(record.data + 8 + 2 + 4 + 4 + 4 + 4 + 8 + 8);
  if (channelMessageCountsSize % 10 != 0 ||
      channelMessageCountsSize > record.dataSize - PreambleSize) {
    const auto msg =
      internal::StrCat("invalid Statistics.channelMessageCounts length:", channelMessageCountsSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  const size_t channelMessageCountsCount = size_t(channelMessageCountsSize / 10);
  statistics->channelMessageCounts.reserve(channelMessageCountsCount);
  for (size_t i = 0; i < channelMessageCountsCount; ++i) {
    const auto channelId = internal::ParseUint16(record.data + PreambleSize + i * 10);
    const auto messageCount = internal::ParseUint64(record.data + PreambleSize + i * 10 + 2);
    statistics->channelMessageCounts.emplace(channelId, messageCount);
  }

  return StatusCode::Success;
}

Status McapReader::ParseMetadata(const Record& record, Metadata* metadata) {
  constexpr uint64_t MinSize = 4 + 4;

  assert(record.opcode == OpCode::Metadata);
  if (record.dataSize < MinSize) {
    const auto msg = internal::StrCat("invalid Metadata length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  // name
  if (auto status = internal::ParseString(record.data, record.dataSize, &metadata->name);
      !status.ok()) {
    return status;
  }
  uint64_t offset = 4 + metadata->name.size();
  // metadata
  if (auto status = internal::ParseKeyValueMap(record.data + offset, record.dataSize - offset,
                                               &metadata->metadata);
      !status.ok()) {
    return status;
  }

  return StatusCode::Success;
}

Status McapReader::ParseMetadataIndex(const Record& record, MetadataIndex* metadataIndex) {
  constexpr uint64_t PreambleSize = 8 + 8 + 4;

  assert(record.opcode == OpCode::MetadataIndex);
  if (record.dataSize < PreambleSize) {
    const auto msg = internal::StrCat("invalid MetadataIndex length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  metadataIndex->offset = internal::ParseUint64(record.data);
  metadataIndex->length = internal::ParseUint64(record.data + 8);
  uint64_t offset = 8 + 8;
  if (auto status =
        internal::ParseString(record.data + offset, record.dataSize - offset, &metadataIndex->name);
      !status.ok()) {
    return status;
  }

  return StatusCode::Success;
}

Status McapReader::ParseSummaryOffset(const Record& record, SummaryOffset* summaryOffset) {
  constexpr uint64_t MinSize = 1 + 8 + 8;

  assert(record.opcode == OpCode::SummaryOffset);
  if (record.dataSize < MinSize) {
    const auto msg = internal::StrCat("invalid SummaryOffset length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  summaryOffset->groupOpCode = OpCode(record.data[0]);
  summaryOffset->groupStart = internal::ParseUint64(record.data + 1);
  summaryOffset->groupLength = internal::ParseUint64(record.data + 1 + 8);

  return StatusCode::Success;
}

Status McapReader::ParseDataEnd(const Record& record, DataEnd* dataEnd) {
  constexpr uint64_t MinSize = 4;

  assert(record.opcode == OpCode::DataEnd);
  if (record.dataSize < MinSize) {
    const auto msg = internal::StrCat("invalid DataEnd length: ", record.dataSize);
    return Status{StatusCode::InvalidRecord, msg};
  }

  dataEnd->dataSectionCrc = internal::ParseUint32(record.data);
  return StatusCode::Success;
}

std::optional<Compression> McapReader::ParseCompression(const std::string_view compression) {
  if (compression == "") {
    return Compression::None;
  } else if (compression == "lz4") {
    return Compression::Lz4;
  } else if (compression == "zstd") {
    return Compression::Zstd;
  } else {
    return std::nullopt;
  }
}

// RecordReader ////////////////////////////////////////////////////////////////

RecordReader::RecordReader(IReadable& dataSource, ByteOffset startOffset, ByteOffset _endOffset)
    : offset(startOffset)
    , endOffset(_endOffset)
    , dataSource_(&dataSource)
    , status_(StatusCode::Success)
    , curRecord_{} {}

void RecordReader::reset(IReadable& dataSource, ByteOffset startOffset, ByteOffset _endOffset) {
  dataSource_ = &dataSource;
  this->offset = startOffset;
  this->endOffset = _endOffset;
  status_ = StatusCode::Success;
  curRecord_ = {};
}

std::optional<Record> RecordReader::next() {
  if (!dataSource_ || offset >= endOffset) {
    return std::nullopt;
  }
  status_ = McapReader::ReadRecord(*dataSource_, offset, &curRecord_);
  if (!status_.ok()) {
    offset = EndOffset;
    return std::nullopt;
  }
  offset += curRecord_.recordSize();
  return curRecord_;
}

const Status& RecordReader::status() const {
  return status_;
}

ByteOffset RecordReader::curRecordOffset() const {
  return offset - curRecord_.recordSize();
}

// TypedChunkReader ////////////////////////////////////////////////////////////

TypedChunkReader::TypedChunkReader()
    : reader_{uncompressedReader_, 0, 0}
    , status_{StatusCode::Success} {}

void TypedChunkReader::reset(const Chunk& chunk, Compression compression) {
  ICompressedReader* decompressor;

  switch (compression) {
#ifndef MCAP_COMPRESSION_NO_LZ4
    case Compression::Lz4:
      decompressor = static_cast<ICompressedReader*>(&lz4Reader_);
      break;
#endif
#ifndef MCAP_COMPRESSION_NO_ZSTD
    case Compression::Zstd:
      decompressor = static_cast<ICompressedReader*>(&zstdReader_);
      break;
#endif
    case Compression::None:
      decompressor = static_cast<ICompressedReader*>(&uncompressedReader_);
      break;
    default:
      status_ = Status(StatusCode::UnsupportedCompression,
                       internal::StrCat("unsupported compression: ", chunk.compression));
      return;
  }
  decompressor->reset(chunk.records, chunk.compressedSize, chunk.uncompressedSize);
  reader_.reset(*decompressor, 0, decompressor->size());
  status_ = decompressor->status();
  if (validateCRC && status_.ok()) {
    std::byte* records = nullptr;
    const uint64_t size = decompressor->read(&records, 0, decompressor->size());
    status_ = internal::CheckChunkCRC(chunk, records, size);
    if (!status_.ok()) {
      reader_.reset(*decompressor, 0, 0);
    }
  }
}

bool TypedChunkReader::next() {
  const auto maybeRecord = reader_.next();
  status_ = reader_.status();
  if (!maybeRecord.has_value()) {
    return false;
  }
  const Record& record = maybeRecord.value();
  switch (record.opcode) {
    case OpCode::Schema: {
      if (onSchema) {
        SchemaPtr schemaPtr = std::make_shared<Schema>();
        status_ = McapReader::ParseSchema(record, schemaPtr.get());
        if (status_.ok()) {
          onSchema(schemaPtr, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::Channel: {
      if (onChannel) {
        ChannelPtr channelPtr = std::make_shared<Channel>();
        status_ = McapReader::ParseChannel(record, channelPtr.get());
        if (status_.ok()) {
          onChannel(channelPtr, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::Message: {
      if (onMessage) {
        Message message;
        status_ = McapReader::ParseMessage(record, &message);
        if (status_.ok()) {
          onMessage(message, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::Header:
    case OpCode::Footer:
    case OpCode::Chunk:
    case OpCode::MessageIndex:
    case OpCode::ChunkIndex:
    case OpCode::Attachment:
    case OpCode::AttachmentIndex:
    case OpCode::Statistics:
    case OpCode::Metadata:
    case OpCode::MetadataIndex:
    case OpCode::SummaryOffset:
    case OpCode::DataEnd: {
      // These opcodes should not appear inside chunks
      const auto msg =
        internal::StrCat("record type ", uint8_t(record.opcode), " cannot appear in Chunk");
      status_ = Status{StatusCode::InvalidOpCode, msg};
      break;
    }
    default: {
      // Unknown opcode
      if (onUnknownRecord) {
        onUnknownRecord(record, reader_.curRecordOffset());
      }
      break;
    }
  }

  return true;
}

ByteOffset TypedChunkReader::offset() const {
  return reader_.offset;
}

const Status& TypedChunkReader::status() const {
  return status_;
}

// TypedRecordReader ///////////////////////////////////////////////////////////

TypedRecordReader::TypedRecordReader(IReadable& dataSource, ByteOffset startOffset,
                                     ByteOffset endOffset)
    : dataSource_(&dataSource)
    , reader_(dataSource, startOffset, std::min(endOffset, dataSource.size()))
    , status_(StatusCode::Success)
    , parsingChunk_(false)
    , readsToEndOfInput_(endOffset >= dataSource.size()) {
  chunkReader_.onSchema = [&](const SchemaPtr schema, ByteOffset chunkOffset) {
    if (onSchema) {
      onSchema(schema, reader_.curRecordOffset(), chunkOffset);
    }
  };
  chunkReader_.onChannel = [&](const ChannelPtr channel, ByteOffset chunkOffset) {
    if (onChannel) {
      onChannel(channel, reader_.curRecordOffset(), chunkOffset);
    }
  };
  chunkReader_.onMessage = [&](const Message& message, ByteOffset chunkOffset) {
    if (onMessage) {
      onMessage(message, reader_.curRecordOffset(), chunkOffset);
    }
  };
  chunkReader_.onUnknownRecord = [&](const Record& record, ByteOffset chunkOffset) {
    if (onUnknownRecord) {
      onUnknownRecord(record, reader_.curRecordOffset(), chunkOffset);
    }
  };
}

bool TypedRecordReader::next() {
  if (parsingChunk_) {
    const bool chunkInProgress = chunkReader_.next();
    status_ = chunkReader_.status();
    if (!chunkInProgress) {
      parsingChunk_ = false;
      if (onChunkEnd) {
        onChunkEnd(reader_.offset);
      }
    }
    return true;
  }

  const auto maybeRecord = reader_.next();
  status_ = reader_.status();
  if (!maybeRecord.has_value()) {
    // reader_ sets its offset to EndOffset once it has read the Footer or failed, so any other
    // way of running out of input means the input ended at a record boundary without a Footer.
    if (status_.ok() && expectsFooterAndMagic() && reader_.offset != EndOffset) {
      const auto msg =
        internal::StrCat("input ends at offset ", reader_.offset, " without a Footer record");
      status_ = Status{StatusCode::InvalidFile, msg};
      reader_.offset = EndOffset;
    }
    return false;
  }
  const Record& record = maybeRecord.value();

  switch (record.opcode) {
    case OpCode::Header: {
      if (onHeader) {
        Header header;
        if (status_ = McapReader::ParseHeader(record, &header); status_.ok()) {
          onHeader(header, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::Footer: {
      if (onFooter) {
        Footer footer;
        if (status_ = McapReader::ParseFooter(record, &footer); status_.ok()) {
          onFooter(footer, reader_.curRecordOffset());
        }
      }
      if (status_.ok() && expectsFooterAndMagic()) {
        // The Footer is the last record: the trailing magic bytes must follow it and end the range.
        status_ = McapReader::CheckTrailingMagic(*dataSource_, reader_.offset, reader_.endOffset);
      }
      reader_.offset = EndOffset;
      break;
    }
    case OpCode::Schema: {
      if (onSchema) {
        SchemaPtr schemaPtr = std::make_shared<Schema>();
        if (status_ = McapReader::ParseSchema(record, schemaPtr.get()); status_.ok()) {
          onSchema(schemaPtr, reader_.curRecordOffset(), std::nullopt);
        }
      }
      break;
    }
    case OpCode::Channel: {
      if (onChannel) {
        ChannelPtr channelPtr = std::make_shared<Channel>();
        if (status_ = McapReader::ParseChannel(record, channelPtr.get()); status_.ok()) {
          onChannel(channelPtr, reader_.curRecordOffset(), std::nullopt);
        }
      }
      break;
    }
    case OpCode::Message: {
      if (onMessage) {
        Message message;
        if (status_ = McapReader::ParseMessage(record, &message); status_.ok()) {
          onMessage(message, reader_.curRecordOffset(), std::nullopt);
        }
      }
      break;
    }
    case OpCode::Chunk: {
      if (onMessage || onChunk || onSchema || onChannel) {
        Chunk chunk;
        status_ = McapReader::ParseChunk(record, &chunk);
        if (!status_.ok()) {
          return true;
        }
        if (onChunk) {
          onChunk(chunk, reader_.curRecordOffset());
        }
        if (onMessage || onSchema || onChannel) {
          const auto maybeCompression = McapReader::ParseCompression(chunk.compression);
          if (!maybeCompression.has_value()) {
            const auto msg =
              internal::StrCat("unrecognized compression \"", chunk.compression, "\"");
            status_ = Status{StatusCode::UnrecognizedCompression, msg};
            return true;
          }

          // Start iterating through this chunk
          chunkReader_.validateCRC = validateChunkCRCs;
          chunkReader_.reset(chunk, maybeCompression.value());
          status_ = chunkReader_.status();
          if (status_.code == StatusCode::InvalidCRC) {
            status_.message += internal::StrCat(" in chunk at offset ", reader_.curRecordOffset());
          }
          parsingChunk_ = true;
        }
      }
      break;
    }
    case OpCode::MessageIndex: {
      if (onMessageIndex) {
        MessageIndex messageIndex;
        if (status_ = McapReader::ParseMessageIndex(record, &messageIndex); status_.ok()) {
          onMessageIndex(messageIndex, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::ChunkIndex: {
      if (onChunkIndex) {
        ChunkIndex chunkIndex;
        if (status_ = McapReader::ParseChunkIndex(record, &chunkIndex); status_.ok()) {
          onChunkIndex(chunkIndex, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::Attachment: {
      if (onAttachment) {
        Attachment attachment;
        if (status_ = McapReader::ParseAttachment(record, &attachment); status_.ok()) {
          onAttachment(attachment, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::AttachmentIndex: {
      if (onAttachmentIndex) {
        AttachmentIndex attachmentIndex;
        if (status_ = McapReader::ParseAttachmentIndex(record, &attachmentIndex); status_.ok()) {
          onAttachmentIndex(attachmentIndex, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::Statistics: {
      if (onStatistics) {
        Statistics statistics;
        if (status_ = McapReader::ParseStatistics(record, &statistics); status_.ok()) {
          onStatistics(statistics, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::Metadata: {
      if (onMetadata) {
        Metadata metadata;
        if (status_ = McapReader::ParseMetadata(record, &metadata); status_.ok()) {
          onMetadata(metadata, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::MetadataIndex: {
      if (onMetadataIndex) {
        MetadataIndex metadataIndex;
        if (status_ = McapReader::ParseMetadataIndex(record, &metadataIndex); status_.ok()) {
          onMetadataIndex(metadataIndex, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::SummaryOffset: {
      if (onSummaryOffset) {
        SummaryOffset summaryOffset;
        if (status_ = McapReader::ParseSummaryOffset(record, &summaryOffset); status_.ok()) {
          onSummaryOffset(summaryOffset, reader_.curRecordOffset());
        }
      }
      break;
    }
    case OpCode::DataEnd: {
      if (onDataEnd) {
        DataEnd dataEnd;
        if (status_ = McapReader::ParseDataEnd(record, &dataEnd); status_.ok()) {
          onDataEnd(dataEnd, reader_.curRecordOffset());
        }
      }
      break;
    }
    default:
      if (onUnknownRecord) {
        onUnknownRecord(record, reader_.curRecordOffset(), std::nullopt);
      }
      break;
  }

  return true;
}

bool TypedRecordReader::expectsFooterAndMagic() const {
  switch (expectedEnd) {
    case ExpectedEnd::FooterAndMagic:
      return true;
    case ExpectedEnd::AnyRecordBoundary:
      return false;
    case ExpectedEnd::Default:
    default:
      return readsToEndOfInput_;
  }
}

ByteOffset TypedRecordReader::offset() const {
  return reader_.offset + (parsingChunk_ ? chunkReader_.offset() : 0);
}

const Status& TypedRecordReader::status() const {
  return status_;
}

// LinearMessageView ///////////////////////////////////////////////////////////

LinearMessageView::LinearMessageView(McapReader& mcapReader, const ProblemCallback& onProblem)
    : mcapReader_(mcapReader)
    , dataStart_(0)
    , dataEnd_(0)
    , onProblem_(onProblem) {
  if (!mcapReader_.dataSource()) {
    reportProblem(StatusCode::NotOpen);
  }
}

LinearMessageView::LinearMessageView(McapReader& mcapReader, ByteOffset dataStart,
                                     ByteOffset dataEnd, Timestamp startingAt,
                                     Timestamp endingBefore, const ProblemCallback& onProblem)
    : mcapReader_(mcapReader)
    , dataStart_(dataStart)
    , dataEnd_(dataEnd)
    , readMessageOptions_(ReadMessageOptions().startingAt(startingAt).endingBefore(endingBefore))
    , onProblem_(onProblem) {}

LinearMessageView::LinearMessageView(McapReader& mcapReader, const ReadMessageOptions& options,
                                     ByteOffset dataStart, ByteOffset dataEnd,
                                     const ProblemCallback& onProblem)
    : mcapReader_(mcapReader)
    , dataStart_(dataStart)
    , dataEnd_(dataEnd)
    , readMessageOptions_(options)
    , onProblem_(onProblem) {}

const Status& LinearMessageView::status() const {
  return status_;
}

void LinearMessageView::reportProblem(const Status& status) {
  if (status_.ok()) {
    status_ = status;
  }
  onProblem_(status);
}

void LinearMessageView::reportScanProblem() {
  if (!mcapReader_.scanStatus_.ok()) {
    reportProblem(mcapReader_.scanStatus_);
  }
}

LinearMessageView::Iterator LinearMessageView::begin() {
  if (dataStart_ == dataEnd_ || !mcapReader_.dataSource()) {
    if (status_.ok()) {
      reportScanProblem();
    }
    return end();
  }
  return LinearMessageView::Iterator{*this};
}

LinearMessageView::Iterator LinearMessageView::end() {
  return LinearMessageView::Iterator();
}

// LinearMessageView::Iterator /////////////////////////////////////////////////

LinearMessageView::Iterator::Iterator(LinearMessageView& view)
    : impl_(std::make_unique<Impl>(view)) {
  if (!impl_->has_value()) {
    impl_ = nullptr;
  }
}

LinearMessageView::Iterator::Impl::Impl(LinearMessageView& view)
    : view_(view) {
  auto dataStart = view.dataStart_;
  auto dataEnd = view.dataEnd_;
  auto readMessageOptions = view.readMessageOptions_;
  if (readMessageOptions.readOrder == ReadMessageOptions::ReadOrder::FileOrder) {
    recordReader_.emplace(*(view_.mcapReader_.dataSource()), dataStart, dataEnd);
    recordReader_->validateChunkCRCs = readMessageOptions.validateChunkCRCs;

    recordReader_->onSchema = [this](const SchemaPtr schema, ByteOffset,
                                     std::optional<ByteOffset>) {
      view_.mcapReader_.schemas_.insert_or_assign(schema->id, schema);
    };
    recordReader_->onChannel = [this](const ChannelPtr channel, ByteOffset,
                                      std::optional<ByteOffset>) {
      view_.mcapReader_.channels_.insert_or_assign(channel->id, channel);
    };
    recordReader_->onMessage = [this](const Message& message, ByteOffset fileOffset,
                                      std::optional<ByteOffset> offsetInChunk) {
      // For a message inside a chunk, fileOffset is the position of the chunk record.
      onMessage(message, offsetInChunk.has_value() ? RecordOffset(*offsetInChunk, fileOffset)
                                                   : RecordOffset(fileOffset));
    };
  } else {
    indexedMessageReader_.emplace(view_.mcapReader_, readMessageOptions,
                                  std::bind(&LinearMessageView::Iterator::Impl::onMessage, this,
                                            std::placeholders::_1, std::placeholders::_2),
                                  // onMessage reports messages on unknown channels
                                  internal::UnknownChannels::Include);
  }

  increment();
}

/**
 * @brief Receives a message from either the linear TypedRecordReader or IndexedMessageReader.
 * Sets `curMessageView` with the message along with its associated Channel and Schema.
 */
void LinearMessageView::Iterator::Impl::onMessage(const Message& message, RecordOffset offset) {
  // make sure the message is within the expected time range
  if (!view_.readMessageOptions_.includesLogTime(message.logTime)) {
    return;
  }
  // Refer to the channel and schema pointers in place, because copying a shared_ptr is an atomic
  // operation in programs with more than one thread.
  const auto& channels = view_.mcapReader_.channels_;
  const auto channelIt = channels.find(message.channelId);
  if (channelIt == channels.end()) {
    view_.reportProblem(
      Status{StatusCode::InvalidChannelId,
             internal::StrCat("message at log_time ", message.logTime, " (seq ", message.sequence,
                              ") references missing channel id ", message.channelId)});
    stopped_ = true;
    return;
  }

  const auto& channel = *channelIt->second;
  // make sure the message is on the right topic
  if (view_.readMessageOptions_.topicFilter &&
      !view_.readMessageOptions_.topicFilter(channel.topic)) {
    return;
  }
  const SchemaPtr noSchema;
  const SchemaPtr* schema = &noSchema;
  if (channel.schemaId != 0) {
    const auto& schemas = view_.mcapReader_.schemas_;
    const auto schemaIt = schemas.find(channel.schemaId);
    if (schemaIt == schemas.end()) {
      view_.reportProblem(
        Status{StatusCode::InvalidSchemaId,
               internal::StrCat("channel ", channel.id, " (", channel.topic,
                                ") references missing schema id ", channel.schemaId)});
      stopped_ = true;
      return;
    }
    schema = &schemaIt->second;
  }

  curMessage_ = message;  // copy message, which may be a reference to a temporary
  curMessageView_.emplace(curMessage_, channelIt->second, *schema, offset);
}

void LinearMessageView::Iterator::Impl::increment() {
  curMessageView_ = std::nullopt;

  if (recordReader_.has_value()) {
    while (!curMessageView_.has_value()) {
      // Iterate through records until curMessageView_ gets filled with a value.
      const bool found = recordReader_->next();

      // Stop at the first problem, although TypedRecordReader can often continue after it.
      const auto& status = recordReader_->status();
      if (!status.ok()) {
        view_.reportProblem(status);
        stopped_ = true;
      } else if (!found) {
        view_.reportScanProblem();
      }

      if (!found || stopped_) {
        recordReader_ = std::nullopt;
        return;
      }
    }
  } else if (indexedMessageReader_.has_value()) {
    while (!curMessageView_.has_value()) {
      // Iterate through records until curMessageView_ gets filled with a value.
      if (!indexedMessageReader_->next()) {
        // No message was found on last iteration - if this was because of an error,
        // record it on the view and alert with onProblem_.
        auto status = indexedMessageReader_->status();
        if (!status.ok()) {
          view_.reportProblem(status);
        }
        indexedMessageReader_ = std::nullopt;
        return;
      }
      if (stopped_) {
        indexedMessageReader_ = std::nullopt;
        return;
      }
    }
  }
}

LinearMessageView::Iterator::reference LinearMessageView::Iterator::Impl::dereference() const {
  return *curMessageView_;
}

bool LinearMessageView::Iterator::Impl::has_value() const {
  return curMessageView_.has_value();
}

LinearMessageView::Iterator::reference LinearMessageView::Iterator::operator*() const {
  return impl_->dereference();
}

LinearMessageView::Iterator::pointer LinearMessageView::Iterator::operator->() const {
  return &impl_->dereference();
}

LinearMessageView::Iterator& LinearMessageView::Iterator::operator++() {
  begun_ = true;
  impl_->increment();
  if (!impl_->has_value()) {
    impl_ = nullptr;
  }
  return *this;
}

void LinearMessageView::Iterator::operator++(int) {
  ++*this;
}

bool operator==(const LinearMessageView::Iterator& a, const LinearMessageView::Iterator& b) {
  if (a.impl_ == nullptr || b.impl_ == nullptr) {
    // special case for Iterator::end() == Iterator::end()
    return a.impl_ == b.impl_;
  }
  if (!a.begun_ && !b.begun_) {
    // special case for Iterator::begin() == Iterator::begin()
    // comparing iterators to the beginning of the same view should return true.
    return &(a.impl_->view_) == &(b.impl_->view_);
  }
  // In all other cases, compare by object identity.
  return &(a) == &(b);
}

bool operator!=(const LinearMessageView::Iterator& a, const LinearMessageView::Iterator& b) {
  return !(a == b);
}

Status ReadMessageOptions::validate() const {
  // Only a strictly crossed range is an error; an empty range is valid. Compare the first log
  // time the lower bound admits with the first one the upper bound rejects, as if one more
  // timestamp existed past MaxTime: a lower bound that admits nothing sits there, and so does
  // an upper bound that rejects nothing.
  MCAP_DIAGNOSTIC_PUSH
  MCAP_IGNORE_DEPRECATED
  bool lowerPastEnd = false;
  Timestamp firstIncluded = startTime;
  if (startAt_.has_value()) {
    firstIncluded = *startAt_;
  } else if (startAfter_.has_value()) {
    lowerPastEnd = *startAfter_ == MaxTime;
    firstIncluded = lowerPastEnd ? MaxTime : *startAfter_ + 1;
  }
  // The deprecated endTime default, an exclusive MaxTime, is the historical "no upper bound".
  bool upperPastEnd = endTime == MaxTime;
  Timestamp firstExcluded = endTime;
  if (endBefore_.has_value()) {
    upperPastEnd = false;
    firstExcluded = *endBefore_;
  } else if (endAt_.has_value()) {
    upperPastEnd = *endAt_ == MaxTime;
    firstExcluded = upperPastEnd ? MaxTime : *endAt_ + 1;
  }
  MCAP_DIAGNOSTIC_POP
  if (upperPastEnd) {
    return Status();
  }
  if (lowerPastEnd || firstIncluded > firstExcluded) {
    return Status(StatusCode::InvalidMessageReadOptions, "start time must be before end time");
  }
  return Status();
}

// IndexedMessageReader ///////////////////////////////////////////////////////////
IndexedMessageReader::IndexedMessageReader(
  McapReader& reader, const ReadMessageOptions& options,
  const std::function<void(const Message&, RecordOffset)> onMessage)
    : IndexedMessageReader(reader, options, onMessage, internal::UnknownChannels::Skip) {}

IndexedMessageReader::IndexedMessageReader(
  McapReader& reader, const ReadMessageOptions& options,
  const std::function<void(const Message&, RecordOffset)> onMessage,
  internal::UnknownChannels unknownChannels)
    : mcapReader_(reader)
    , recordReader_(*mcapReader_.dataSource(), 0, 0)
    , options_(options)
    , includeUnknownChannels_(unknownChannels == internal::UnknownChannels::Include)
    , onMessage_(onMessage)
    , queue_(options_.readOrder == ReadMessageOptions::ReadOrder::ReverseLogTimeOrder) {
  const auto& chunkIndexes = mcapReader_.chunkIndexes();
  if (chunkIndexes.empty()) {
    status_ = mcapReader_.readSummary_(
      ReadSummaryMethod::AllowFallbackScan, [](const Status&) {}, options_.validateChunkCRCs);
    if (!status_.ok()) {
      return;
    }
  }
  if (chunkIndexes.empty()) {
    status_ = Status(StatusCode::NoMessageIndexesAvailable,
                     "cannot read MCAP in time order with no chunk indexes");
    return;
  }
  if (mcapReader_.hasUnchunkedMessages_) {
    status_ = Status(StatusCode::NoMessageIndexesAvailable,
                     "cannot read MCAP in time order with messages outside of chunks");
    return;
  }
  for (const auto& [channelId, channel] : mcapReader_.channels()) {
    if (!options_.topicFilter || options_.topicFilter(channel->topic)) {
      selectedChannels_.insert(channelId);
    } else {
      unselectedChannels_.insert(channelId);
    }
  }
  if (includeUnknownChannels_) {
    for (const ChannelId channelId : mcapReader_.missingChannels_) {
      if (!mcapReader_.channel(channelId)) {
        selectedChannels_.insert(channelId);
      }
    }
  }
  if (selectedChannels_.empty() && (options_.topicFilter || !includeUnknownChannels_)) {
    return;
  }
  // Initialize the read job queue by finding all of the chunks that need to be read from.
  for (const auto& chunkIndex : chunkIndexes) {
    if (!options_.overlapsLogTimes(chunkIndex.messageStartTime, chunkIndex.messageEndTime)) {
      // chunk lies entirely outside the requested time range, skip it.
      continue;
    }
    // Without message indexes, the channels in a chunk are unknown until it is scanned.
    const auto& indexedChannels = chunkIndex.messageIndexOffsets;
    const bool selected =
      indexedChannels.empty() ||
      std::any_of(selectedChannels_.begin(), selectedChannels_.end(), [&](ChannelId channelId) {
        return indexedChannels.find(channelId) != indexedChannels.end();
      });
    if (selected) {
      internal::DecompressChunkJob job;
      job.chunkStartOffset = chunkIndex.chunkStartOffset;
      job.messageIndexEndOffset =
        chunkIndex.chunkStartOffset + chunkIndex.chunkLength + chunkIndex.messageIndexLength;
      job.messageStartTime = chunkIndex.messageStartTime;
      job.messageEndTime = chunkIndex.messageEndTime;
      job.chunkLength = chunkIndex.chunkLength;
      job.uncompressedSize = chunkIndex.uncompressedSize;
      queue_.push(job);
    }
  }
}

size_t IndexedMessageReader::findFreeChunkSlot() {
  for (size_t chunkReaderIndex = 0; chunkReaderIndex < chunkSlots_.size(); chunkReaderIndex++) {
    if (chunkSlots_[chunkReaderIndex].unreadMessages == 0) {
      return chunkReaderIndex;
    }
  }
  chunkSlots_.emplace_back();
  return chunkSlots_.size() - 1;
}

Status IndexedMessageReader::readChunk(const internal::DecompressChunkJob& job, Chunk* chunk) {
  if (!mcapReader_.dataSource()) {
    return Status(StatusCode::NotOpen);
  }
  // Read the chunk record. The message indices after it are not read.
  recordReader_.reset(*mcapReader_.dataSource(), job.chunkStartOffset, job.messageIndexEndOffset);
  const auto record = recordReader_.next();
  if (!recordReader_.status().ok()) {
    return recordReader_.status();
  }
  if (!record.has_value() || record->opcode != OpCode::Chunk) {
    return Status(StatusCode::InvalidRecord,
                  internal::StrCat("expected a chunk record at offset ", job.chunkStartOffset));
  }
  return McapReader::ParseChunk(*record, chunk);
}

Status IndexedMessageReader::loadChunk(const Chunk& chunk, ChunkDecompressor& decompressor,
                                       ChunkSlot& slot) const {
  (void)decompressor;  // Not used if both compressions are disabled.
  const auto compression = McapReader::ParseCompression(chunk.compression);
  if (!compression.has_value()) {
    return Status(StatusCode::UnrecognizedCompression,
                  internal::StrCat("unrecognized compression: ", chunk.compression));
  }
  Status status;
  if (*compression == Compression::None) {
    slot.buffer.assign(chunk.records, chunk.records + chunk.uncompressedSize);
  }
#ifndef MCAP_COMPRESSION_NO_LZ4
  else if (*compression == Compression::Lz4) {
    status = decompressor.lz4.decompressAll(chunk.records, chunk.compressedSize,
                                            chunk.uncompressedSize, &slot.buffer);
  }
#endif
#ifndef MCAP_COMPRESSION_NO_ZSTD
  else if (*compression == Compression::Zstd) {
    status = decompressor.zstd.decompress_(chunk.records, chunk.compressedSize,
                                           chunk.uncompressedSize, &slot.buffer);
  }
#endif
  else {
    status = Status(StatusCode::UnsupportedCompression,
                    internal::StrCat("unhandled compression: ", chunk.compression));
  }
  slot.recordsOffset = 0;
  slot.recordsSize = slot.buffer.size();
  return status.ok() ? scanChunk(chunk, slot) : status;
}

Status IndexedMessageReader::scanChunk(const Chunk& chunk, ChunkSlot& slot) const {
  Status status;
  if (options_.validateChunkCRCs) {
    status =
      internal::CheckChunkCRC(chunk, slot.buffer.data() + slot.recordsOffset, slot.recordsSize);
    if (!status.ok()) {
      status.message += internal::StrCat(" in chunk at offset ", slot.chunkStartOffset);
    }
  }
  return status.ok() ? scanChunkForMessages(slot) : status;
}

Status IndexedMessageReader::scanChunkForMessages(ChunkSlot& chunkSlot) const {
  const ByteOffset chunkStartOffset = chunkSlot.chunkStartOffset;
  const std::byte* data = chunkSlot.buffer.data() + chunkSlot.recordsOffset;
  const uint64_t size = chunkSlot.recordsSize;
  chunkSlot.messages.clear();
  constexpr uint64_t RecordHeaderSize = 1 + 8;
  // Message fields before the data: channel id, sequence, log time and publish time.
  constexpr uint64_t MessageFieldsSize = 2 + 4 + 8 + 8;
  Status status;
  uint64_t offset = 0;
  while (offset < size) {
    if (size - offset < RecordHeaderSize) {
      status = Status(StatusCode::InvalidRecord,
                      internal::StrCat("truncated record header at offset ", offset,
                                       " in chunk at offset ", chunkStartOffset));
      break;
    }
    const auto opcode = OpCode(data[offset]);
    const uint64_t recordSize = internal::ParseUint64(data + offset + 1);
    const uint64_t recordStart = offset + RecordHeaderSize;
    if (recordSize > size - recordStart) {
      status =
        Status(StatusCode::InvalidRecord,
               internal::StrCat("record at offset ", offset, " with size ", recordSize,
                                " extends past the end of chunk at offset ", chunkStartOffset));
      break;
    }
    if (opcode == OpCode::Message) {
      if (recordSize < MessageFieldsSize) {
        status = Status(StatusCode::InvalidRecord,
                        internal::StrCat("invalid Message length: ", recordSize));
        break;
      }
      const ChannelId channelId = internal::ParseUint16(data + recordStart);
      const Timestamp logTime = internal::ParseUint64(data + recordStart + 2 + 4);
      const bool selected = includeUnknownChannels_ ? unselectedChannels_.count(channelId) == 0
                                                    : selectedChannels_.count(channelId) > 0;
      if (selected && options_.includesLogTime(logTime)) {
        chunkSlot.messages.emplace_back(logTime, offset);
      }
    }
    offset = recordStart + recordSize;
  }
  // Keep the messages before a damaged record, for callers that go on after the problem.
  // Most chunks are already in log time order.
  if (!std::is_sorted(chunkSlot.messages.begin(), chunkSlot.messages.end())) {
    std::sort(chunkSlot.messages.begin(), chunkSlot.messages.end());
  }
  chunkSlot.unreadMessages = chunkSlot.messages.size();
  return status;
}

#ifndef MCAP_NO_THREADS
// Loads the next chunks of an IndexedMessageReader on other threads. The public methods are called
// on the thread that uses the reader.
struct internal::ChunkPrefetcher {
  explicit ChunkPrefetcher(IndexedMessageReader& reader)
      : reader_(reader)
      , source_(*reader.mcapReader_.dataSource())
      , sourceSize_(source_.size())
      , concurrentRead_(source_.supportsConcurrentRead()) {}

  ~ChunkPrefetcher() {
    stop();
  }

  // Stops the threads. After this, the data source is not used.
  void stop() {
    {
      const std::lock_guard<std::mutex> lock(mutex_);
      stopped_ = true;
    }
    itemAdded_.notify_all();
    for (auto& thread : threads_) {
      thread.join();
    }
    threads_.clear();
  }

  // Gives the threads more chunks to load, in the order of the queue.
  void start() {
    // A chunk that is not prefetched is loaded when it is needed, so ignore failures.
    try {
      addItems();
    } catch (...) {
    }
  }

  // Moves the next chunk into `slot`. Returns false if it was not loaded.
  bool take(IndexedMessageReader::ChunkSlot& slot) {
    spares_.emplace_back();
    std::unique_lock<std::mutex> lock(mutex_);
    if (stopped_ || items_.empty()) {
      spares_.pop_back();
      return false;
    }
    auto& item = *items_.front();
    if (unstartedItems_ < items_.size()) {
      itemFinished_.wait(lock, [&] {
        return item.finished;
      });
    } else {
      // No thread has started it yet, so load it here instead of waiting.
      --unstartedItems_;
      lock.unlock();
      load(item, reader_.decompressor_);
      lock.lock();
    }
    itemsSize_ -= countedSize(item);
    spares_.back() = std::move(items_.front());
    items_.pop_front();
    if (item.loaded) {
      // Keep the buffers of the slot's previous chunk for another one.
      std::swap(slot, item.slot);
    }
    const bool loaded = item.loaded;
    // There are more items than threads for small chunks. Do not keep large buffers in all of them.
    if (items_.size() + spares_.size() > reader_.options_.decompressionThreads &&
        std::max(item.input.capacity(), item.slot.buffer.capacity()) >
          2 * std::max(item.size, TaskSize / MaxTaskItems)) {
      spares_.pop_back();
    }
    return loaded;
  }

private:
  struct Item {
    DecompressChunkJob job;
    uint64_t size = 0;
    // The Chunk record if load() reads it, or the `records` of `chunk` if it has been read before.
    ByteArray input;
    bool readInLoad = false;
    Chunk chunk;
    IndexedMessageReader::ChunkSlot slot;
    // If a chunk cannot be loaded, the reader loads it again to find out why.
    bool loaded = false;
    bool finished = false;  // Guarded by `mutex_`.
  };

  // A thread takes small chunks until it has this many bytes or chunks.
  static constexpr uint64_t TaskSize = 64 * 1024;
  static constexpr size_t MaxTaskItems = 32;
  static constexpr uint64_t RecordHeaderSize = 1 + 8;

  // A chunk of TaskSize or more fills a task. The size comes from the file, so adding it up as it is
  // could overflow.
  static uint64_t countedSize(const Item& item) {
    return std::min(item.size, TaskSize);
  }

  void addItems() {
    const size_t threadCount = reader_.options_.decompressionThreads;
    std::vector<std::unique_ptr<Item>> added;
    uint64_t addedSize = 0;
    // True if each thread has at least one chunk, and small chunks for `fraction` of a task.
    const auto hasItems = [&](double fraction) {
      const size_t count = items_.size() + added.size();
      const double tasks = fraction * double(threadCount);
      return count >= threadCount && (double(itemsSize_ + addedSize) >= tasks * double(TaskSize) ||
                                      double(count) >= tasks * double(MaxTaskItems));
    };
    // Add small chunks many at a time, because waking up a thread takes longer than loading one.
    if (stopped_ || hasItems(0.5)) {
      return;
    }
    while (!hasItems(1)) {
      const auto* job = reader_.queue_.peekChunk(items_.size() + added.size());
      if (!job) {
        break;
      }
      std::unique_ptr<Item> item;
      if (spares_.empty()) {
        item = std::make_unique<Item>();
      } else {
        item = std::move(spares_.back());
        spares_.pop_back();
      }
      prepare(*item, *job);
      addedSize += countedSize(*item);
      added.push_back(std::move(item));
    }
    {
      const std::lock_guard<std::mutex> lock(mutex_);
      for (auto& item : added) {
        const uint64_t size = countedSize(*item);
        items_.push_back(std::move(item));
        itemsSize_ += size;
        ++unstartedItems_;
      }
    }
    for (size_t i = 0; i < added.size(); ++i) {
      itemAdded_.notify_one();
    }
    while (threads_.size() < std::min(threadCount, items_.size())) {
      // If this fails, or the thread runs out of memory when it starts, take() loads the chunks that
      // no thread has started.
      threads_.emplace_back([this] {
        try {
          run();
        } catch (...) {
        }
      });
    }
  }

  void prepare(Item& item, const DecompressChunkJob& job) {
    item.job = job;
    // Either size can be wrong in a damaged file. A chunk that is larger than this is not
    // prefetched, so that this limits the memory.
    item.size = std::max(job.chunkLength, job.uncompressedSize);
    item.loaded = false;
    item.finished = false;
    item.slot.chunkStartOffset = job.chunkStartOffset;
    item.chunk.records = nullptr;
    // Anything unusual is left to readChunk().
    item.readInLoad = concurrentRead_ && job.chunkStartOffset <= sourceSize_ &&
                      job.chunkLength <= sourceSize_ - job.chunkStartOffset &&
                      job.chunkLength > RecordHeaderSize &&
                      job.chunkLength == size_t(job.chunkLength) &&
                      job.messageIndexEndOffset > job.chunkStartOffset;
    if (item.readInLoad) {
      return;
    }
    // The data source's buffer is only valid until the next read, so copy the records.
    try {
      Chunk chunk;
      if (reader_.readChunk(job, &chunk).ok() &&
          std::max(chunk.compressedSize, chunk.uncompressedSize) <= item.size) {
        item.input.assign(chunk.records, chunk.records + chunk.compressedSize);
        item.chunk = chunk;
        item.chunk.records = item.input.data();
      }
    } catch (...) {
    }
  }

  void run() {
    IndexedMessageReader::ChunkDecompressor decompressor;
    std::array<Item*, MaxTaskItems> task{};
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
      itemAdded_.wait(lock, [this] {
        return stopped_ || unstartedItems_ > 0;
      });
      if (stopped_) {
        return;
      }
      size_t count = 0;
      uint64_t taskSize = 0;
      while (unstartedItems_ > 0 && taskSize < TaskSize && count < task.size()) {
        task[count] = items_[items_.size() - unstartedItems_].get();
        taskSize += countedSize(*task[count]);
        ++count;
        --unstartedItems_;
      }
      lock.unlock();
      for (size_t i = 0; i < count; ++i) {
        load(*task[i], decompressor);
      }
      lock.lock();
      for (size_t i = 0; i < count; ++i) {
        task[i]->finished = true;
      }
      itemFinished_.notify_one();
    }
  }

  // Runs on any thread.
  void load(Item& item, IndexedMessageReader::ChunkDecompressor& decompressor) const {
    try {
      auto& chunk = item.chunk;
      if (item.readInLoad && !readRecord(item)) {
        return;
      }
      if (!chunk.records) {
        return;
      }
      if (chunk.compression.empty()) {
        // Use the records where they are instead of copying them.
        item.slot.recordsOffset = size_t(chunk.records - item.input.data());
        item.slot.recordsSize = chunk.uncompressedSize;
        item.slot.buffer.swap(item.input);
        item.loaded = reader_.scanChunk(chunk, item.slot).ok();
      } else {
        item.loaded = reader_.loadChunk(chunk, decompressor, item.slot).ok();
      }
    } catch (...) {
    }
  }

  // Reads the chunk into `item.input` and parses it.
  bool readRecord(Item& item) const {
    const uint64_t offset = item.job.chunkStartOffset;
    const uint64_t size = item.job.chunkLength;
    // Check the size before allocating memory for it.
    std::array<std::byte, RecordHeaderSize> header{};
    if (source_.readInto(header.data(), offset, header.size()) != header.size() ||
        OpCode(header[0]) != OpCode::Chunk ||
        ParseUint64(header.data() + 1) != size - header.size()) {
      return false;
    }
    if (item.input.size() < size) {
      item.input.resize(size_t(size));
    }
    Record record;
    record.opcode = OpCode::Chunk;
    record.dataSize = size - header.size();
    record.data = item.input.data();
    return source_.readInto(record.data, offset + header.size(), record.dataSize) ==
             record.dataSize &&
           McapReader::ParseChunk(record, &item.chunk).ok() &&
           item.chunk.uncompressedSize <= item.size;
  }

  IndexedMessageReader& reader_;
  IReadable& source_;
  const uint64_t sourceSize_;
  const bool concurrentRead_;
  std::vector<std::thread> threads_;
  std::vector<std::unique_ptr<Item>> spares_;
  // The sum of the sizes in `items_`.
  uint64_t itemsSize_ = 0;
  std::mutex mutex_;
  std::condition_variable itemAdded_;
  std::condition_variable itemFinished_;
  // The next chunks of the queue, in order. Only the thread that uses the reader changes this, with
  // `mutex_` locked.
  std::deque<std::unique_ptr<Item>> items_;
  // How many items at the end of `items_` no thread has started. Guarded by `mutex_`.
  size_t unstartedItems_ = 0;
  bool stopped_ = false;  // Guarded by `mutex_`.
};
#endif

void McapReader::stopPrefetchers_() {
#ifndef MCAP_NO_THREADS
  for (const auto& weak : prefetchers_) {
    if (const auto prefetcher = weak.lock()) {
      prefetcher->stop();
    }
  }
#endif
  prefetchers_.clear();
}

std::optional<internal::ReadMessageJob> IndexedMessageReader::nextMessageJob(
  size_t chunkReaderIndex) const {
  const auto& chunkSlot = chunkSlots_[chunkReaderIndex];
  if (chunkSlot.unreadMessages == 0) {
    return std::nullopt;
  }
  const bool reverse = options_.readOrder == ReadMessageOptions::ReadOrder::ReverseLogTimeOrder;
  const auto& [logTime, offset] =
    chunkSlot.messages[reverse ? chunkSlot.unreadMessages - 1
                               : chunkSlot.messages.size() - chunkSlot.unreadMessages];
  internal::ReadMessageJob job;
  job.chunkReaderIndex = chunkReaderIndex;
  job.offset.offset = offset;
  job.offset.chunkOffset = chunkSlot.chunkStartOffset;
  job.timestamp = logTime;
  return job;
}

bool IndexedMessageReader::next() {
  while (queue_.len() != 0) {
    if (const auto* next = queue_.nextMessage()) {
      // Read the message out of the already-decompressed chunk.
      const auto readMessageJob = *next;
      auto& chunkSlot = chunkSlots_[readMessageJob.chunkReaderIndex];
      assert(chunkSlot.unreadMessages > 0);
      chunkSlot.unreadMessages--;
      if (const auto job = nextMessageJob(readMessageJob.chunkReaderIndex)) {
        queue_.replaceMessage(*job);
      } else {
        queue_.popMessage();
      }
      // scanChunkForMessages() has checked that there is a Message record at this offset.
      std::byte* data =
        chunkSlot.buffer.data() + chunkSlot.recordsOffset + readMessageJob.offset.offset;
      const Record record{OpCode(data[0]), internal::ParseUint64(data + 1), data + 9};
      Message message;
      status_ = McapReader::ParseMessage(record, &message);
      if (!status_.ok()) {
        return false;
      }
      onMessage_(message, readMessageJob.offset);
      return true;
    }

    // The next job is to decompress a chunk into a free slot and to find the messages in it that
    // need to be read. The queue holds only the next message of each open chunk.
    const size_t chunkReaderIndex = findFreeChunkSlot();
    auto& chunkSlot = chunkSlots_[chunkReaderIndex];
    bool loaded = false;
#ifndef MCAP_NO_THREADS
    // There is no data source after McapReader::close().
    if (options_.decompressionThreads > 0 && mcapReader_.dataSource()) {
      if (!prefetcher_) {
        auto prefetcher = std::make_shared<internal::ChunkPrefetcher>(*this);
        // McapReader::close() stops the threads. Forget those of earlier reads.
        auto& prefetchers = mcapReader_.prefetchers_;
        prefetchers.erase(std::remove_if(prefetchers.begin(), prefetchers.end(),
                                         [](const auto& other) {
                                           return other.expired();
                                         }),
                          prefetchers.end());
        prefetchers.push_back(prefetcher);
        prefetcher_ = std::move(prefetcher);
        prefetcher_->start();
      }
      loaded = prefetcher_->take(chunkSlot);
    }
#endif
    const auto decompressChunkJob = queue_.popChunk();
#ifndef MCAP_NO_THREADS
    if (prefetcher_) {
      prefetcher_->start();
    }
#endif
    if (loaded) {
      status_ = StatusCode::Success;
    } else {
      chunkSlot.chunkStartOffset = decompressChunkJob.chunkStartOffset;
      Chunk chunk;
      status_ = readChunk(decompressChunkJob, &chunk);
      if (status_.ok()) {
        status_ = loadChunk(chunk, decompressor_, chunkSlot);
      }
    }
    if (const auto job = nextMessageJob(chunkReaderIndex)) {
      queue_.push(*job);
    }
    if (!status_.ok()) {
      return false;
    }
  }
  if (status_.ok()) {
    // If the scan for the summary stopped early, messages after that point may be missing.
    status_ = mcapReader_.scanStatus_;
  }
  return false;
}

Status IndexedMessageReader::status() const {
  return status_;
}

}  // namespace mcap

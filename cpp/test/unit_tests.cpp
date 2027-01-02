#define MCAP_IMPLEMENTATION
#include <mcap/mcap.hpp>

#define CATCH_CONFIG_RUNNER
#include <catch2/catch.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <limits>
#include <numeric>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#if defined _WIN32 || defined __CYGWIN__
#  include <io.h>
#  include <ioapiset.h>
#  include <winioctl.h>
#endif
#if defined _MSC_VER
#  include <crtdbg.h>
#  include <stdlib.h>
#endif

int main(int argc, char* argv[]) {
#if defined _MSC_VER
  // In Debug builds the Microsoft CRT reports failed assertions (including the STL's own
  // "invalid comparator" checks) through a modal dialog, which hangs an unattended CI run until
  // the job times out. Send those reports to stderr and abort instead.
  _set_abort_behavior(0, _WRITE_ABORT_MSG);
  _set_error_mode(_OUT_TO_STDERR);
  _CrtSetReportMode(_CRT_ASSERT, _CRTDBG_MODE_FILE);
  _CrtSetReportFile(_CRT_ASSERT, _CRTDBG_FILE_STDERR);
  _CrtSetReportMode(_CRT_ERROR, _CRTDBG_MODE_FILE);
  _CrtSetReportFile(_CRT_ERROR, _CRTDBG_FILE_STDERR);
#endif
  return Catch::Session().run(argc, argv);
}

std::string_view StringView(const std::byte* data, size_t size) {
  return std::string_view{reinterpret_cast<const char*>(data), size};
}

struct Buffer : mcap::IReadable, mcap::IWritable {
  std::vector<std::byte> buffer;

  virtual uint64_t size() const {
    return buffer.size();
  }

  // IWritable
  virtual void end() {}
  virtual void handleWrite(const std::byte* data, uint64_t size) {
    buffer.insert(buffer.end(), data, data + size);
  }

  // IReadable
  virtual uint64_t read(std::byte** output, uint64_t offset, uint64_t size) {
    if (offset + size > buffer.size()) {
      return 0;
    }
    *output = buffer.data() + offset;
    return size;
  }
};

void requireOk(const mcap::Status& status) {
  CAPTURE(status.code);
  CAPTURE(status.message);
  REQUIRE(status.ok());
}

static void WriteMsg(mcap::McapWriter& writer, mcap::ChannelId channelId, uint32_t sequence,
                     mcap::Timestamp logTime, mcap::Timestamp publishTime,
                     const std::vector<std::byte>& data) {
  mcap::Message msg;
  msg.channelId = channelId;
  msg.sequence = sequence;
  msg.logTime = logTime;
  msg.publishTime = publishTime;
  msg.data = data.data();
  msg.dataSize = data.size();
  requireOk(writer.write(msg));
}

// Writes a file without chunks or a summary, so the records sit directly in the file:
// magic, header, schema, channel, message, data end, footer, magic.
static void WriteFlatFile(Buffer& out) {
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.noChunking = true;
  opts.noSummary = true;
  writer.open(out, opts);
  mcap::Schema schema("schema", "schemaEncoding", "ab");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "messageEncoding", schema.id);
  writer.addChannel(channel);
  std::vector<std::byte> data(100, std::byte(7));
  WriteMsg(writer, channel.id, 0, 2, 1, data);
  writer.close();
}

// Returns the offset of the first top-level record with the given opcode.
static uint64_t FindRecord(const Buffer& file, mcap::OpCode opcode) {
  uint64_t offset = sizeof(mcap::Magic);
  while (file.buffer[offset] != std::byte(opcode)) {
    offset += 9 + mcap::internal::ParseUint64(&file.buffer[offset + 1]);
  }
  return offset;
}

static void writeExampleFile(Buffer& buffer) {
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("");
  opts.library = "";
  opts.noRepeatedChannels = true;
  opts.noRepeatedSchemas = true;
  opts.noStatistics = true;
  opts.noSummaryOffsets = true;
  opts.compression = mcap::Compression::None;
  writer.open(buffer, opts);
  mcap::Schema schema("Example", "c", "\x04\x05\x06");
  writer.addSchema(schema);
  mcap::Channel channel("example", "a", schema.id, {{"foo", "bar"}});
  writer.addChannel(channel);
  std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
  WriteMsg(writer, channel.id, 10, 2, 1, data);
  writer.close();
}

TEST_CASE("internal::crc32", "[writer]") {
  const auto crc32 = [](const uint8_t* data, size_t len) {
    return mcap::internal::crc32Final(mcap::internal::crc32Update(
      mcap::internal::CRC32_INIT, reinterpret_cast<const std::byte*>(data), len));
  };

  std::array<uint8_t, 32> data;
  std::iota(data.begin(), data.end(), (uint8_t)(1));

  REQUIRE(crc32(data.data(), 0) == 0);
  REQUIRE(crc32(data.data(), 1) == 2768625435);

  for (size_t split = 0; split <= data.size(); split++) {
    CAPTURE(split);
    uint32_t crc = mcap::internal::CRC32_INIT;
    crc = mcap::internal::crc32Update(crc, reinterpret_cast<const std::byte*>(data.data()), split);
    crc = mcap::internal::crc32Update(crc, reinterpret_cast<const std::byte*>(data.data() + split),
                                      data.size() - split);
    REQUIRE(mcap::internal::crc32Final(crc) == 2280057893);
  }
}

TEST_CASE("McapWriter data section CRC", "[writer]") {
  const auto crcOf = [](const std::byte* data, size_t size) {
    return mcap::internal::crc32Final(
      mcap::internal::crc32Update(mcap::internal::CRC32_INIT, data, size));
  };
  const auto write = [](mcap::IWritable& output, const mcap::McapWriterOptions& options) {
    mcap::McapWriter writer;
    writer.open(output, options);
    mcap::Channel channel("topic", "messageEncoding", 0);
    writer.addChannel(channel);
    WriteMsg(writer, channel.id, 0, 2, 1, std::vector<std::byte>(100, std::byte(7)));
    writer.close();
  };
  const auto storedCrc = [](const Buffer& file) {
    return mcap::internal::ParseUint32(&file.buffer[FindRecord(file, mcap::OpCode::DataEnd) + 9]);
  };

  mcap::McapWriterOptions options("test");
  options.noChunking = GENERATE(false, true);

  SECTION("is written by default") {
    Buffer file;
    write(file, options);
    REQUIRE(storedCrc(file) == crcOf(file.buffer.data(), FindRecord(file, mcap::OpCode::DataEnd)));
  }
  SECTION("can be turned off") {
    options.enableDataCRC = false;
    Buffer file;
    write(file, options);
    REQUIRE(storedCrc(file) == 0);
  }
  SECTION("starts again when an output is reused") {
    Buffer file;
    write(file, options);
    const uint32_t first = storedCrc(file);
    file.buffer.clear();
    write(file, options);
    REQUIRE(storedCrc(file) == first);
  }
}

TEST_CASE("internal::crc32 bulk paths match byte-at-a-time reference", "[writer]") {
  // Byte-at-a-time reference using only the first 256 table entries, so it
  // exercises none of the 8-byte tabular or SIMD bulk code under test.
  const auto reference = [](uint32_t crc, const std::byte* data, size_t len) {
    for (size_t i = 0; i < len; i++) {
      crc = mcap::internal::CRC32_TABLE[(crc ^ uint8_t(data[i])) & 0xff] ^ (crc >> 8);
    }
    return crc;
  };

  // Deterministic pseudo-random fill.
  std::vector<std::byte> buf(8 + 4093);
  uint32_t seed = 12345;
  for (auto& b : buf) {
    seed = seed * 1664525u + 1013904223u;
    b = std::byte(seed >> 24);
  }

  // Lengths straddling the dispatch thresholds of crc32Update (<= 8
  // byte-at-a-time, < 64 8-byte tabular, >= 64 SIMD where available), at
  // several alignments since the SIMD path uses 16-byte loads.
  const size_t lengths[] = {0, 1, 7, 8, 9, 15, 16, 63, 64, 65, 79, 80, 127, 128, 129, 1024, 4093};
  for (size_t align = 0; align < 8; align++) {
    for (size_t length : lengths) {
      CAPTURE(align, length);
      const std::byte* data = buf.data() + align;
      const uint32_t expected =
        mcap::internal::crc32Final(reference(mcap::internal::CRC32_INIT, data, length));
      REQUIRE(mcap::internal::crc32Final(
                mcap::internal::crc32Update(mcap::internal::CRC32_INIT, data, length)) == expected);

      // Streaming across a split must match the one-shot result.
      const size_t split = length / 3;
      uint32_t crc = mcap::internal::CRC32_INIT;
      crc = mcap::internal::crc32Update(crc, data, split);
      crc = mcap::internal::crc32Update(crc, data + split, length - split);
      REQUIRE(mcap::internal::crc32Final(crc) == expected);
    }
  }

  // Known-answer test long enough for the bulk paths: eight copies of the
  // classic "123456789" input.
  std::array<std::byte, 72> kat;
  for (size_t i = 0; i < kat.size(); i++) {
    kat[i] = std::byte("123456789"[i % 9]);
  }
  REQUIRE(mcap::internal::crc32Final(mcap::internal::crc32Update(
            mcap::internal::CRC32_INIT, kat.data(), kat.size())) == 0x8811a440);
}

TEST_CASE("internal::ByteBuffer", "[writer]") {
  const std::array<std::byte, 3> bytes = {std::byte{1}, std::byte{2}, std::byte{3}};
  const auto contents = [](const mcap::internal::ByteBuffer& buffer) {
    return std::vector<std::byte>(buffer.data(), buffer.data() + buffer.size());
  };

  mcap::internal::ByteBuffer buffer;
  REQUIRE(buffer.empty());
  buffer.append(nullptr, 0);
  REQUIRE(buffer.empty());
  for (int i = 0; i < 100; i++) {
    buffer.append(bytes.data(), bytes.size());
  }
  REQUIRE(buffer.size() == 300);
  REQUIRE(buffer.data()[299] == std::byte{3});

  SECTION("clear") {
    buffer.clear();
    REQUIRE(buffer.empty());
    buffer.append(bytes.data(), bytes.size());
    REQUIRE(contents(buffer) == std::vector<std::byte>(bytes.begin(), bytes.end()));
  }

  SECTION("copy") {
    mcap::internal::ByteBuffer copy(buffer);
    REQUIRE(contents(copy) == contents(buffer));
    copy.append(bytes.data(), bytes.size());
    REQUIRE(copy.size() == 303);
    REQUIRE(buffer.size() == 300);
  }

  SECTION("move construction leaves the source empty and usable") {
    mcap::internal::ByteBuffer moved(std::move(buffer));
    REQUIRE(moved.size() == 300);
    REQUIRE(buffer.empty());
    buffer.append(bytes.data(), bytes.size());
    REQUIRE(contents(buffer) == std::vector<std::byte>(bytes.begin(), bytes.end()));
  }

  SECTION("move assignment leaves the source empty and usable") {
    mcap::internal::ByteBuffer moved;
    moved.append(bytes.data(), 1);
    moved = std::move(buffer);
    REQUIRE(moved.size() == 300);
    REQUIRE(buffer.empty());
    buffer.append(bytes.data(), bytes.size());
    REQUIRE(contents(buffer) == std::vector<std::byte>(bytes.begin(), bytes.end()));
  }

  SECTION("append beyond max_size() throws") {
    REQUIRE_THROWS_AS(buffer.append(bytes.data(), std::numeric_limits<size_t>::max()),
                      std::length_error);
    REQUIRE(buffer.size() == 300);
  }

  SECTION("extend returns the new bytes at the end") {
    const auto before = contents(buffer);
    std::byte* dst = buffer.extend(1000);
    REQUIRE(buffer.size() == 1300);
    REQUIRE(dst == buffer.data() + 300);
    for (size_t i = 0; i < 1000; i++) {
      dst[i] = std::byte(i);
    }
    REQUIRE(std::equal(before.begin(), before.end(), buffer.data()));
    REQUIRE(buffer.data()[1299] == std::byte(999 % 256));

    REQUIRE(buffer.extend(0) == buffer.data() + 1300);
    REQUIRE(buffer.size() == 1300);
  }

  SECTION("extend beyond max_size() throws") {
    REQUIRE_THROWS_AS(buffer.extend(std::numeric_limits<size_t>::max()), std::length_error);
    REQUIRE(buffer.size() == 300);
  }
}

#if defined(__linux__)
TEST_CASE("Failed writes to a full disk are reported", "[writer]") {
  // /dev/full accepts data into the FILE* buffer, then fails when the buffer is flushed.
  if (!std::filesystem::exists("/dev/full")) {
    return;
  }

  SECTION("FileWriter::flush()") {
    mcap::FileWriter file;
    requireOk(file.open("/dev/full"));
    file.write(std::array<std::byte, 1>{}.data(), 1);
    REQUIRE_THROWS_AS(file.flush(), std::system_error);
  }
  SECTION("FileWriter::end()") {
    mcap::FileWriter file;
    requireOk(file.open("/dev/full"));
    file.write(std::array<std::byte, 1>{}.data(), 1);
    REQUIRE_THROWS_AS(file.end(), std::system_error);
  }
  SECTION("McapWriter::close()") {
    mcap::McapWriter writer;
    requireOk(writer.open("/dev/full", mcap::McapWriterOptions("")));
    REQUIRE_THROWS_AS(writer.close(), std::system_error);
    // The writer can be used again.
    Buffer buffer;
    writer.open(buffer, mcap::McapWriterOptions(""));
    writer.close();
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
  }
  SECTION("~McapWriter() does not throw") {
    mcap::McapWriter writer;
    mcap::McapWriterOptions options("");
    options.compression = mcap::Compression::None;
    options.chunkSize = 2 * 1024 * 1024;
    requireOk(writer.open("/dev/full", options));
    mcap::Channel channel("topic", "encoding", 0);
    writer.addChannel(channel);
    // This stays in the open chunk until the destructor writes it.
    WriteMsg(writer, channel.id, 0, 0, 0, std::vector<std::byte>(1024 * 1024));
  }
}

TEST_CASE("FileWriter reports filesystem write errors", "[writer]") {
  mcap::FileWriter writer;
  requireOk(writer.open("/dev/full"));

  // Use a payload larger than the stdio buffer so fwrite reaches the device immediately.
  const std::vector<std::byte> data(1024 * 1024);
  try {
    writer.write(data.data(), data.size());
    FAIL("Expected writing to /dev/full to fail");
  } catch (const std::system_error& error) {
    REQUIRE(error.code() == std::errc::no_space_on_device);
  }
  // The file is incomplete, so closing it fails too.
  REQUIRE_THROWS_AS(writer.end(), std::system_error);
}
#endif

TEST_CASE("Failed writes to a std::ostream are reported", "[writer]") {
  std::ostringstream stream;
  mcap::McapWriter writer;
  writer.open(stream, mcap::McapWriterOptions(""));
  stream.setstate(std::ios::badbit);
  REQUIRE_THROWS_AS(writer.close(), std::system_error);
}

TEST_CASE("A std::ostream is not used again after a failed write", "[writer]") {
  auto stream = std::make_unique<std::stringstream>();
  mcap::McapWriter writer;
  writer.open(*stream, mcap::McapWriterOptions(""));
  // With only eofbit set, write() stores nothing and does not set failbit.
  stream->setstate(std::ios::eofbit);
  REQUIRE_THROWS_AS(writer.write(mcap::Metadata{}), std::system_error);
  stream.reset();
  REQUIRE_THROWS_AS(writer.close(), std::system_error);
}

TEST_CASE("McapWriter can be opened again after open() fails", "[writer]") {
  std::ostringstream stream;
  stream.setstate(std::ios::badbit);
  mcap::McapWriter writer;
  REQUIRE_THROWS_AS(writer.open(stream, mcap::McapWriterOptions("")), std::system_error);

  Buffer buffer;
  writer.open(buffer, mcap::McapWriterOptions(""));
  writer.close();
  mcap::McapReader reader;
  requireOk(reader.open(buffer));
}

TEST_CASE("File names do not need to be null terminated", "[reader][writer]") {
  const auto path = (std::filesystem::temp_directory_path() / "mcap_file_name_test.mcap").string();
  const auto longer = path + "x";
  const auto name = std::string_view(longer).substr(0, path.size());

  mcap::McapWriter writer;
  requireOk(writer.open(name, mcap::McapWriterOptions("")));
  writer.close();
  CHECK(std::filesystem::exists(path));
  CHECK_FALSE(std::filesystem::exists(longer));

  mcap::McapReader reader;
  CHECK(reader.open(name).ok());
  reader.close();
  std::filesystem::remove(path);
  std::filesystem::remove(longer);
}

TEST_CASE("McapReader::byteRange() is empty when the reader is not open", "[reader]") {
  const mcap::McapReader reader;
  const auto [start, end] = reader.byteRange(0);
  REQUIRE(start == 0);
  REQUIRE(end == 0);
}

TEST_CASE("A chunk that could not be written does not keep growing", "[writer]") {
  struct FullDisk final : mcap::IWritable {
    uint64_t largestWrite = 0;
    void handleWrite(const std::byte*, uint64_t size) override {
      largestWrite = std::max(largestWrite, size);
      if (size >= 1000) {
        throw std::runtime_error("disk full");
      }
    }
    void end() override {}
    uint64_t size() const override {
      return 0;
    }
  } output;
  mcap::McapWriterOptions options("");
  options.compression = mcap::Compression::None;
  options.chunkSize = 1000;
  mcap::McapWriter writer;
  writer.open(output, options);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  const std::vector<std::byte> data(1000);
  for (uint32_t i = 0; i < 10; ++i) {
    REQUIRE_THROWS(WriteMsg(writer, channel.id, i, 0, 0, data));
  }
  REQUIRE(output.largestWrite < 2000);
}

TEST_CASE("Messages can be written after a chunk was lost", "[writer]") {
  struct Output final : mcap::IWritable {
    Buffer buffer;
    bool fail = false;
    void handleWrite(const std::byte* data, uint64_t size) override {
      if (fail) {
        throw std::runtime_error("disk full");
      }
      buffer.write(data, size);
    }
    void end() override {}
    uint64_t size() const override {
      return buffer.size();
    }
  } output;
  mcap::McapWriterOptions options("");
  options.chunkSize = 1000;
  options.noSummary = true;
  mcap::McapWriter writer;
  writer.open(output, options);
  mcap::Schema schema("schema", "encoding", "data");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "encoding", schema.id);
  writer.addChannel(channel);
  const std::vector<std::byte> data(1000);
  output.fail = true;
  REQUIRE_THROWS(WriteMsg(writer, channel.id, 0, 0, 0, data));
  output.fail = false;

  SECTION("no more messages") {
    writer.close();
    mcap::McapReader reader;
    requireOk(reader.open(output.buffer));
    size_t chunkCount = 0;
    mcap::TypedRecordReader records(output.buffer, sizeof(mcap::Magic));
    records.onChunk = [&](const mcap::Chunk& chunk, mcap::ByteOffset) {
      REQUIRE(chunk.messageStartTime == 0);
      REQUIRE(chunk.messageEndTime == 0);
      ++chunkCount;
    };
    while (records.next()) {
      requireOk(records.status());
    }
    REQUIRE(chunkCount == 1);
  }

  SECTION("more messages") {
    WriteMsg(writer, channel.id, 1, 1, 1, data);
    writer.close();

    // The schema and channel were first written in the lost chunk.
    mcap::McapReader reader;
    requireOk(reader.open(output.buffer));
    size_t messageCount = 0;
    for (const auto& view : reader.readMessages([](const mcap::Status& status) {
           FAIL(status.message);
         })) {
      REQUIRE(view.message.sequence == 1);
      REQUIRE(view.schema->name == "schema");
      ++messageCount;
    }
    REQUIRE(messageCount == 1);
  }
}

TEST_CASE("Chunks with the largest log time keep their start time", "[writer]") {
  Buffer buffer;
  mcap::McapWriter writer;
  writer.open(buffer, mcap::McapWriterOptions(""));
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, mcap::MaxTime, mcap::MaxTime, {});
  writer.close();

  size_t recordCount = 0;
  mcap::TypedRecordReader records(buffer, sizeof(mcap::Magic));
  records.onChunk = [&](const mcap::Chunk& chunk, mcap::ByteOffset) {
    REQUIRE(chunk.messageStartTime == mcap::MaxTime);
    ++recordCount;
  };
  records.onChunkIndex = [&](const mcap::ChunkIndex& chunkIndex, mcap::ByteOffset) {
    REQUIRE(chunkIndex.messageStartTime == mcap::MaxTime);
    ++recordCount;
  };
  while (records.next()) {
    requireOk(records.status());
  }
  REQUIRE(recordCount == 2);
}

TEST_CASE("internal::Parse*()", "[reader]") {
  SECTION("uint64_t") {
    const std::array<std::byte, 8> input = {std::byte(0xef), std::byte(0xcd), std::byte(0xab),
                                            std::byte(0x90), std::byte(0x78), std::byte(0x56),
                                            std::byte(0x34), std::byte(0x12)};
    REQUIRE(mcap::internal::ParseUint64(input.data()) == 0x1234567890abcdefull);
  }
}

TEST_CASE("McapReader::ParseChunk()", "[reader]") {
  // Builds the body of a Chunk record (the bytes after opcode + record length).
  const auto makeUncompressedChunk = [](uint64_t uncompressedSize,
                                        const std::vector<std::byte>& records) {
    std::vector<std::byte> data;
    const auto putU32 = [&](uint32_t v) {
      for (int i = 0; i < 4; ++i) {
        data.push_back(std::byte((v >> (8 * i)) & 0xff));
      }
    };
    const auto putU64 = [&](uint64_t v) {
      for (int i = 0; i < 8; ++i) {
        data.push_back(std::byte((v >> (8 * i)) & 0xff));
      }
    };
    putU64(0);                         // messageStartTime
    putU64(0);                         // messageEndTime
    putU64(uncompressedSize);          // uncompressedSize
    putU32(0);                         // uncompressedCrc
    putU32(0);                         // compression string length (empty == uncompressed)
    putU64(uint64_t(records.size()));  // compressedSize
    data.insert(data.end(), records.begin(), records.end());
    return data;
  };
  const std::vector<std::byte> records = {std::byte(1), std::byte(2), std::byte(3)};

  SECTION("rejects an uncompressed chunk whose declared sizes disagree") {
    auto data = makeUncompressedChunk(999, records);
    mcap::Record record{mcap::OpCode::Chunk, data.size(), data.data()};
    mcap::Chunk chunk;
    const auto status = mcap::McapReader::ParseChunk(record, &chunk);
    REQUIRE(status.code == mcap::StatusCode::DecompressionSizeMismatch);
  }

  SECTION("accepts an uncompressed chunk whose declared sizes agree") {
    auto data = makeUncompressedChunk(records.size(), records);
    mcap::Record record{mcap::OpCode::Chunk, data.size(), data.data()};
    mcap::Chunk chunk;
    const auto status = mcap::McapReader::ParseChunk(record, &chunk);
    REQUIRE(status.ok());
    REQUIRE(chunk.uncompressedSize == records.size());
    REQUIRE(chunk.compressedSize == records.size());
  }
}

TEST_CASE("McapWriter::write()", "[writer]") {
  SECTION("uint8_t") {
    mcap::BufferWriter output;
    mcap::McapWriter::write(output, mcap::OpCode::DataEnd);
    REQUIRE(output.size() == 1);
    REQUIRE(uint8_t(output.data()[0]) == uint8_t(mcap::OpCode::DataEnd));
  }

  SECTION("uint16_t") {
    mcap::BufferWriter output;
    mcap::McapWriter::write(output, uint16_t(0x1234));
    REQUIRE(output.size() == 2);
    REQUIRE(uint8_t(output.data()[0]) == 0x34);
    REQUIRE(uint8_t(output.data()[1]) == 0x12);
  }

  SECTION("uint32_t") {
    mcap::BufferWriter output;
    mcap::McapWriter::write(output, uint32_t(0x12345678));
    REQUIRE(output.size() == 4);
    REQUIRE(uint8_t(output.data()[0]) == 0x78);
    REQUIRE(uint8_t(output.data()[1]) == 0x56);
    REQUIRE(uint8_t(output.data()[2]) == 0x34);
    REQUIRE(uint8_t(output.data()[3]) == 0x12);
  }

  SECTION("uint64_t") {
    mcap::BufferWriter output;
    mcap::McapWriter::write(output, uint64_t(0x1234567890abcdef));
    REQUIRE(output.size() == 8);
    REQUIRE(uint8_t(output.data()[0]) == 0xef);
    REQUIRE(uint8_t(output.data()[1]) == 0xcd);
    REQUIRE(uint8_t(output.data()[2]) == 0xab);
    REQUIRE(uint8_t(output.data()[3]) == 0x90);
    REQUIRE(uint8_t(output.data()[4]) == 0x78);
    REQUIRE(uint8_t(output.data()[5]) == 0x56);
    REQUIRE(uint8_t(output.data()[6]) == 0x34);
    REQUIRE(uint8_t(output.data()[7]) == 0x12);
  }

  SECTION("byte*") {
    std::array<std::byte, 5> input = {std::byte(0x12), std::byte(0x34), std::byte(0x56),
                                      std::byte(0x78), std::byte(0x9a)};
    mcap::BufferWriter output;
    mcap::McapWriter::write(output, input.data(), input.size());
    REQUIRE(output.size() == 5);
    REQUIRE(uint8_t(output.data()[0]) == 0x12);
    REQUIRE(uint8_t(output.data()[1]) == 0x34);
    REQUIRE(uint8_t(output.data()[2]) == 0x56);
    REQUIRE(uint8_t(output.data()[3]) == 0x78);
    REQUIRE(uint8_t(output.data()[4]) == 0x9a);
  }

  SECTION("string_view") {
    std::string_view input = "Hello, world!";
    mcap::BufferWriter output;
    mcap::McapWriter::write(output, input);
    REQUIRE(output.size() == 17);
    REQUIRE(uint8_t(output.data()[0]) == 0x0d);
    REQUIRE(uint8_t(output.data()[1]) == 0x00);
    REQUIRE(uint8_t(output.data()[2]) == 0x00);
    REQUIRE(uint8_t(output.data()[3]) == 0x00);

    const std::string_view outputString =
      std::string_view{reinterpret_cast<const char*>(output.data() + 4), 13};
    REQUIRE(outputString.size() == input.size());
    REQUIRE(outputString == input);
  }

  SECTION("ByteArray") {
    mcap::ByteArray input = {std::byte(0x12), std::byte(0x34), std::byte(0x56), std::byte(0x78),
                             std::byte(0x9a)};
    mcap::BufferWriter output;
    mcap::McapWriter::write(output, input);
    REQUIRE(output.size() == 9);
    REQUIRE(uint8_t(output.data()[0]) == 0x05);
    REQUIRE(uint8_t(output.data()[1]) == 0x00);
    REQUIRE(uint8_t(output.data()[2]) == 0x00);
    REQUIRE(uint8_t(output.data()[3]) == 0x00);
    REQUIRE(uint8_t(output.data()[4]) == 0x12);
    REQUIRE(uint8_t(output.data()[5]) == 0x34);
    REQUIRE(uint8_t(output.data()[6]) == 0x56);
    REQUIRE(uint8_t(output.data()[7]) == 0x78);
    REQUIRE(uint8_t(output.data()[8]) == 0x9a);
  }

  SECTION("KeyValueMap") {
    mcap::KeyValueMap input = {{"key", "value"}, {"key2", "value2"}};
    mcap::BufferWriter output;
    mcap::McapWriter::write(output, input);
    REQUIRE(output.size() == 4 + 4 + 3 + 4 + 5 + 4 + 4 + 4 + 6);
    // Total byte length of the map
    REQUIRE(uint8_t(output.data()[0]) == 34);
    REQUIRE(uint8_t(output.data()[1]) == 0x00);
    REQUIRE(uint8_t(output.data()[2]) == 0x00);
    REQUIRE(uint8_t(output.data()[3]) == 0x00);
    // Length of "key"
    REQUIRE(uint8_t(output.data()[4]) == 0x03);
    REQUIRE(uint8_t(output.data()[5]) == 0x00);
    REQUIRE(uint8_t(output.data()[6]) == 0x00);
    REQUIRE(uint8_t(output.data()[7]) == 0x00);
    // "key"
    REQUIRE(StringView(output.data() + 8, 3) == "key");
    // Length of "value"
    REQUIRE(uint8_t(output.data()[11]) == 0x05);
    REQUIRE(uint8_t(output.data()[12]) == 0x00);
    REQUIRE(uint8_t(output.data()[13]) == 0x00);
    REQUIRE(uint8_t(output.data()[14]) == 0x00);
    // "value"
    REQUIRE(StringView(output.data() + 15, 5) == "value");
    // Length of "key2"
    REQUIRE(uint8_t(output.data()[20]) == 0x04);
    REQUIRE(uint8_t(output.data()[21]) == 0x00);
    REQUIRE(uint8_t(output.data()[22]) == 0x00);
    REQUIRE(uint8_t(output.data()[23]) == 0x00);
    // "key2"
    REQUIRE(StringView(output.data() + 24, 4) == "key2");
    // Length of "value2"
    REQUIRE(uint8_t(output.data()[28]) == 0x06);
    REQUIRE(uint8_t(output.data()[29]) == 0x00);
    REQUIRE(uint8_t(output.data()[30]) == 0x00);
    REQUIRE(uint8_t(output.data()[31]) == 0x00);
    // "value2"
    REQUIRE(StringView(output.data() + 32, 6) == "value2");
  }
}

#if !defined(MCAP_COMPRESSION_NO_LZ4) && !defined(MCAP_COMPRESSION_NO_ZSTD)
TEST_CASE("An impossible uncompressed size is rejected before it is allocated", "[reader]") {
  const std::vector<std::byte> compressed(100);
  const uint64_t size = GENERATE(uint64_t(1) << 40, std::numeric_limits<uint64_t>::max());
  mcap::ByteArray output;
  mcap::LZ4Reader lz4;
  REQUIRE(lz4.decompressAll(compressed.data(), compressed.size(), size, &output).code ==
          mcap::StatusCode::DecompressionSizeMismatch);
  REQUIRE(
    mcap::ZStdReader::DecompressAll(compressed.data(), compressed.size(), size, &output).code ==
    mcap::StatusCode::DecompressionSizeMismatch);
}

TEST_CASE("The most compressible chunks still decompress", "[reader]") {
  // Zeros come close to the highest ratio that each format allows.
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = GENERATE(mcap::Compression::Lz4, mcap::Compression::Zstd);
  opts.compressionLevel = mcap::CompressionLevel::Slowest;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  const std::vector<std::byte> data(32 * 1024 * 1024);
  WriteMsg(writer, channel.id, 0, 1, 1, data);
  writer.close();

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  auto view = reader.readMessages();
  int messages = 0;
  for (const auto& message : view) {
    REQUIRE(message.message.dataSize == data.size());
    ++messages;
  }
  requireOk(view.status());
  REQUIRE(messages == 1);
}
#endif

TEST_CASE("A truncated file is reported after its messages", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  writer.open(buffer, opts);
  mcap::Schema schema("schema", "encoding", "data");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "encoding", schema.id);
  writer.addChannel(channel);
  const std::vector<std::byte> data(10);
  WriteMsg(writer, channel.id, 0, 1, 1, data);
  writer.closeLastChunk();
  const size_t secondChunkStart = buffer.buffer.size();
  WriteMsg(writer, channel.id, 1, 2, 2, data);
  writer.close();
  auto complete = buffer;
  // End the file either between records or inside the second chunk.
  buffer.buffer.resize(secondChunkStart + GENERATE(0, 20));

  using ReadOrder = mcap::ReadMessageOptions::ReadOrder;
  mcap::ReadMessageOptions options;
  options.readOrder = GENERATE(ReadOrder::FileOrder, ReadOrder::LogTimeOrder);
  const bool readSummaryFirst = GENERATE(false, true);
  const bool matchNothing = GENERATE(false, true);
  if (matchNothing) {
    options.startingAt(100);
  }
  CAPTURE(options.readOrder, readSummaryFirst, matchNothing, buffer.buffer.size());

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  int problems = 0;
  const auto onProblem = [&](const mcap::Status&) {
    ++problems;
  };
  if (readSummaryFirst) {
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan, onProblem));
    REQUIRE(problems == 1);
    problems = 0;
  }

  auto view = reader.readMessages(onProblem, options);
  int messages = 0;
  for (const auto& message : view) {
    (void)message;
    REQUIRE(problems == 0);
    ++messages;
  }
  REQUIRE(messages == (matchNothing ? 0 : 1));
  REQUIRE(problems == 1);
  REQUIRE(!view.status().ok());

  // An IndexedMessageReader reports the problem through its status.
  mcap::IndexedMessageReader indexedReader(reader, options,
                                           [](const mcap::Message&, mcap::RecordOffset) {});
  while (indexedReader.next()) {
    requireOk(indexedReader.status());
  }
  REQUIRE(!indexedReader.status().ok());

  // A complete file opened by the same reader is not affected.
  requireOk(reader.open(complete));
  for (const auto& message : reader.readMessages(onProblem, options)) {
    (void)message;
  }
  REQUIRE(problems == 1);
}

TEST_CASE("A truncated file without chunks is reported once", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.noChunking = true;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(100));
  const size_t secondMessageStart = buffer.buffer.size();
  WriteMsg(writer, channel.id, 1, 2, 2, std::vector<std::byte>(100));
  writer.close();
  buffer.buffer.resize(secondMessageStart + 60);

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan));
  int problems = 0;
  const auto onProblem = [&](const mcap::Status&) {
    ++problems;
  };
  int messages = 0;
  for (const auto& message : reader.readMessages(onProblem)) {
    (void)message;
    ++messages;
  }
  REQUIRE(messages == 1);
  REQUIRE(problems == 1);
}

TEST_CASE("Chunk CRCs are checked when asked for", "[reader]") {
  using ReadOrder = mcap::ReadMessageOptions::ReadOrder;
  const std::vector<mcap::Compression> compressions{
    mcap::Compression::None,
#ifndef MCAP_COMPRESSION_NO_LZ4
    mcap::Compression::Lz4,
#endif
#ifndef MCAP_COMPRESSION_NO_ZSTD
    mcap::Compression::Zstd,
#endif
  };
  const auto compression = GENERATE_REF(from_range(compressions));
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = compression;
  opts.forceCompression = true;
  opts.chunkSize = 1;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  for (uint32_t i = 1; i <= 3; i++) {
    WriteMsg(writer, channel.id, i, i, i, std::vector<std::byte>(100, std::byte(i)));
  }
  writer.close();

  // The CRC of the second chunk: after the opcode, length, two times and uncompressed size.
  const uint64_t secondChunk = [&] {
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
    REQUIRE(reader.chunkIndexes().size() == 3);
    return reader.chunkIndexes()[1].chunkStartOffset;
  }();
  std::byte* crc = &buffer.buffer[secondChunk + 1 + 8 + 8 + 8 + 8];

  const auto read = [&](ReadOrder order, bool validate) {
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    mcap::ReadMessageOptions options;
    options.readOrder = order;
    options.validateChunkCRCs = validate;
    std::vector<mcap::StatusCode> problems;
    const auto onProblem = [&](const mcap::Status& status) {
      problems.push_back(status.code);
    };
    std::vector<uint32_t> sequences;
    for (const auto& view : reader.readMessages(onProblem, options)) {
      sequences.push_back(view.message.sequence);
    }
    return std::make_pair(sequences, problems);
  };
  using Sequences = std::vector<uint32_t>;
  using Problems = std::vector<mcap::StatusCode>;
  const Problems invalidCRC{mcap::StatusCode::InvalidCRC};

  SECTION("intact chunks are read") {
    REQUIRE(read(ReadOrder::FileOrder, true) == std::make_pair(Sequences{1, 2, 3}, Problems{}));
    REQUIRE(read(ReadOrder::LogTimeOrder, true) == std::make_pair(Sequences{1, 2, 3}, Problems{}));
  }
  SECTION("a damaged chunk is reported") {
    crc[0] ^= std::byte(1);
    REQUIRE(read(ReadOrder::FileOrder, true) == std::make_pair(Sequences{1}, invalidCRC));
    REQUIRE(read(ReadOrder::LogTimeOrder, true) == std::make_pair(Sequences{1}, invalidCRC));
    REQUIRE(read(ReadOrder::ReverseLogTimeOrder, true) == std::make_pair(Sequences{3}, invalidCRC));
    REQUIRE(read(ReadOrder::FileOrder, false) == std::make_pair(Sequences{1, 2, 3}, Problems{}));
    REQUIRE(read(ReadOrder::LogTimeOrder, false) == std::make_pair(Sequences{1, 2, 3}, Problems{}));
  }
  SECTION("a CRC of zero is not checked") {
    std::fill(crc, crc + 4, std::byte(0));
    REQUIRE(read(ReadOrder::FileOrder, true) == std::make_pair(Sequences{1, 2, 3}, Problems{}));
    REQUIRE(read(ReadOrder::LogTimeOrder, true) == std::make_pair(Sequences{1, 2, 3}, Problems{}));
  }
}

TEST_CASE("The first problem stops readMessages() in every read order", "[reader]") {
  using ReadOrder = mcap::ReadMessageOptions::ReadOrder;
  // Three chunks with one message each.
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.chunkSize = 1;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  for (uint32_t i = 1; i <= 3; i++) {
    WriteMsg(writer, channel.id, i, i, i, std::vector<std::byte>(100, std::byte(i)));
  }
  writer.close();

  const uint64_t secondChunk = [&] {
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
    REQUIRE(reader.chunkIndexes().size() == 3);
    return reader.chunkIndexes()[1].chunkStartOffset;
  }();
  // The records follow the opcode, length, two times, uncompressed size, CRC, empty compression
  // and compressed size. The only one is a Message.
  std::byte* chunkData = &buffer.buffer[secondChunk];
  std::byte* message = chunkData + 1 + 8 + 8 + 8 + 8 + 4 + 4 + 8;
  REQUIRE(mcap::OpCode(message[0]) == mcap::OpCode::Message);

  auto expected = mcap::StatusCode::InvalidRecord;
  SECTION("chunk that cannot be decompressed") {
    // The uncompressed size no longer matches.
    chunkData[1 + 8 + 8 + 8] ^= std::byte(1);
    expected = mcap::StatusCode::DecompressionSizeMismatch;
  }
  SECTION("record that runs past the end of its chunk") {
    message[1] ^= std::byte(0x80);
  }
  SECTION("message on a missing channel") {
    message[1 + 8] = std::byte(99);
    expected = mcap::StatusCode::InvalidChannelId;
  }

  const auto read = [&](ReadOrder order) {
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    mcap::ReadMessageOptions options;
    options.readOrder = order;
    std::vector<mcap::StatusCode> problems;
    const auto onProblem = [&](const mcap::Status& status) {
      problems.push_back(status.code);
    };
    auto view = reader.readMessages(onProblem, options);
    std::vector<uint32_t> sequences;
    for (const auto& messageView : view) {
      sequences.push_back(messageView.message.sequence);
    }
    REQUIRE(problems == std::vector{expected});
    REQUIRE(view.status().code == expected);
    return sequences;
  };
  REQUIRE(read(ReadOrder::FileOrder) == std::vector<uint32_t>{1});
  REQUIRE(read(ReadOrder::LogTimeOrder) == std::vector<uint32_t>{1});
  REQUIRE(read(ReadOrder::ReverseLogTimeOrder) == std::vector<uint32_t>{3});
}

TEST_CASE("A missing schema stops readMessages()", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  writer.open(buffer, opts);
  mcap::Schema schema("SchemaName", "encoding", "");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "encoding", schema.id);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  WriteMsg(writer, channel.id, 1, 2, 2, std::vector<std::byte>(10));
  writer.close();
  // Change the ID of every Schema record. The ID and the length of the name come before the name.
  const std::string name = schema.name;
  const auto matches = [](std::byte a, char b) {
    return a == std::byte(b);
  };
  auto& bytes = buffer.buffer;
  size_t changed = 0;
  for (auto it = bytes.begin();
       (it = std::search(it, bytes.end(), name.begin(), name.end(), matches)) != bytes.end();
       ++it) {
    *(it - 4 - 2) = std::byte(99);
    ++changed;
  }
  REQUIRE(changed == 2);

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  mcap::ReadMessageOptions options;
  options.readOrder = GENERATE(mcap::ReadMessageOptions::ReadOrder::FileOrder,
                               mcap::ReadMessageOptions::ReadOrder::LogTimeOrder);
  std::vector<mcap::StatusCode> problems;
  const auto onProblem = [&](const mcap::Status& status) {
    problems.push_back(status.code);
  };
  auto view = reader.readMessages(onProblem, options);
  REQUIRE(view.begin() == view.end());
  REQUIRE(problems == std::vector{mcap::StatusCode::InvalidSchemaId});
}

TEST_CASE("A scan for channels checks chunk CRCs when asked to", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  // Either way, the channel is only in the chunk.
  opts.noSummary = GENERATE(true, false);
  opts.noRepeatedChannels = true;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.close();
  const std::string topic = "topic";
  const auto damaged = std::search(buffer.buffer.begin(), buffer.buffer.end(), topic.begin(),
                                   topic.end(), [](std::byte a, char b) {
                                     return a == std::byte(b);
                                   });
  REQUIRE(damaged != buffer.buffer.end());
  *damaged = std::byte('T');

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  const auto read = [&](bool validate) {
    mcap::ReadMessageOptions options;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    options.validateChunkCRCs = validate;
    std::vector<mcap::StatusCode> problems;
    const auto onProblem = [&](const mcap::Status& status) {
      problems.push_back(status.code);
    };
    std::vector<std::string> topics;
    for (const auto& view : reader.readMessages(onProblem, options)) {
      topics.push_back(view.channel->topic);
    }
    return std::make_pair(topics, problems);
  };
  using Topics = std::vector<std::string>;
  using Problems = std::vector<mcap::StatusCode>;
  REQUIRE(read(true) == std::make_pair(Topics{}, Problems{mcap::StatusCode::InvalidCRC}));
  // The failed read does not affect one that does not check CRCs.
  REQUIRE(read(false) == std::make_pair(Topics{"Topic"}, Problems{}));
}

TEST_CASE("Repeated reads that check chunk CRCs give the same result", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.noRepeatedSchemas = true;
  writer.open(buffer, opts);
  mcap::Schema schema("schema", "encoding", "data");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "encoding", schema.id);
  writer.addChannel(channel);
  // The scan for the schema finds it in the first chunk, and then stops at the second.
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.closeLastChunk();
  const size_t secondChunk = buffer.buffer.size();
  WriteMsg(writer, channel.id, 1, 2, 2, std::vector<std::byte>(10));
  writer.close();
  // The CRC follows the opcode, length, two times and uncompressed size.
  buffer.buffer[secondChunk + 1 + 8 + 8 + 8 + 8] ^= std::byte(1);

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  mcap::ReadMessageOptions options;
  options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
  options.validateChunkCRCs = true;
  for (int i = 0; i < 2; i++) {
    std::vector<mcap::StatusCode> problems;
    const auto onProblem = [&](const mcap::Status& status) {
      problems.push_back(status.code);
    };
    int messages = 0;
    for (const auto& view : reader.readMessages(onProblem, options)) {
      (void)view;
      messages++;
    }
    REQUIRE(messages == 0);
    REQUIRE(problems == std::vector{mcap::StatusCode::InvalidCRC});
  }
}

TEST_CASE("Problems from a scan do not outlive it", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.close();

  int problems = 0;
  const auto onProblem = [&](const mcap::Status&) {
    ++problems;
  };
  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::ForceScan, onProblem));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::ForceScan, onProblem));
  REQUIRE(problems == 0);

  // Give DataEnd an unknown opcode, so that only a scan has a problem with the file.
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  const mcap::ByteOffset dataEnd = reader.footer()->summaryStart - 13;
  REQUIRE(mcap::OpCode(buffer.buffer[dataEnd]) == mcap::OpCode::DataEnd);
  buffer.buffer[dataEnd] = std::byte(0x80);
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::ForceScan, onProblem));
  REQUIRE(problems == 1);
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan, onProblem));
  for (const auto& message : reader.readMessages(onProblem)) {
    (void)message;
  }
  REQUIRE(problems == 1);
}

TEST_CASE("Messages on channels missing from the summary are not lost", "[reader]") {
  using ReadOrder = mcap::ReadMessageOptions::ReadOrder;
  const bool noRepeatedChannels = GENERATE(true, false);
  const bool noMessageIndex = GENERATE(true, false);
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.noRepeatedSchemas = true;
  opts.noRepeatedChannels = noRepeatedChannels;
  opts.noMessageIndex = noMessageIndex;
  writer.open(buffer, opts);
  mcap::Schema schema("schema", "encoding", "");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "encoding", schema.id);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.closeLastChunk();
  WriteMsg(writer, channel.id, 1, 2, 2, std::vector<std::byte>(10));
  writer.close();

  mcap::ReadMessageOptions options;
  options.readOrder =
    GENERATE(ReadOrder::FileOrder, ReadOrder::LogTimeOrder, ReadOrder::ReverseLogTimeOrder);
  // This skips the chunk with the schema and channel.
  options.startingAt(2);
  if (GENERATE(true, false)) {
    options.topicFilter = [](std::string_view topic) {
      return topic == "topic";
    };
  }
  const auto read = [&](mcap::ReadSummaryMethod method, std::vector<mcap::StatusCode>& problems) {
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    requireOk(reader.readSummary(method));
    int messages = 0;
    const auto onProblem = [&](const mcap::Status& problem) {
      problems.push_back(problem.code);
    };
    for (const auto& view : reader.readMessages(onProblem, options)) {
      REQUIRE(view.schema->name == "schema");
      REQUIRE(view.message.logTime == 2);
      ++messages;
    }
    return messages;
  };

  std::vector<mcap::StatusCode> problems;
  REQUIRE(read(mcap::ReadSummaryMethod::AllowFallbackScan, problems) == 1);
  REQUIRE(problems.empty());
  REQUIRE(read(mcap::ReadSummaryMethod::NoFallbackScan, problems) == 0);
  const auto expected =
    noRepeatedChannels ? mcap::StatusCode::InvalidChannelId : mcap::StatusCode::InvalidSchemaId;
  if (noRepeatedChannels && noMessageIndex && options.topicFilter &&
      options.readOrder != ReadOrder::FileOrder) {
    // No chunk is known to have a message on the topic, so none is read.
    REQUIRE(problems.empty());
  } else {
    REQUIRE(problems == std::vector{expected});
  }
}

TEST_CASE("IndexedMessageReader skips messages on unknown channels by default", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.noMessageIndex = GENERATE(true, false);
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  WriteMsg(writer, channel.id, 1, 2, 2, std::vector<std::byte>(10));
  writer.close();
  // Move the second message to a channel that is not in the file. This is the start of its record:
  // opcode, length, channel ID, sequence.
  std::array<std::byte, 1 + 8 + 2 + 4> start{};
  start[0] = std::byte(mcap::OpCode::Message);
  start[1] = std::byte(2 + 4 + 8 + 8 + 10);
  start[9] = std::byte(channel.id);
  start[11] = std::byte(1);
  const auto record =
    std::search(buffer.buffer.begin(), buffer.buffer.end(), start.begin(), start.end());
  REQUIRE(record != buffer.buffer.end());
  record[9] = std::byte(99);

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  const auto read = [&](auto... unknownChannels) {
    std::vector<mcap::ChannelId> channelIds;
    mcap::ReadMessageOptions options;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    mcap::IndexedMessageReader indexedReader(
      reader, options,
      [&](const mcap::Message& message, mcap::RecordOffset) {
        channelIds.push_back(message.channelId);
      },
      unknownChannels...);
    while (indexedReader.next()) {
    }
    requireOk(indexedReader.status());
    return channelIds;
  };
  REQUIRE(read() == std::vector<mcap::ChannelId>{channel.id});
  REQUIRE(read(mcap::internal::UnknownChannels::Include) ==
          std::vector<mcap::ChannelId>{channel.id, 99});
}

TEST_CASE("IndexedMessageReader can go on after a damaged chunk", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  for (uint32_t i = 0; i < 9; ++i) {
    WriteMsg(writer, channel.id, i, i, i, std::vector<std::byte>(10));
    if (i % 3 == 2) {
      writer.closeLastChunk();
    }
  }
  writer.close();
  // Make the last message of the second chunk extend past the end of the chunk. This is the start
  // of its record: opcode, length, channel ID, sequence.
  std::array<std::byte, 1 + 8 + 2 + 4> start{};
  start[0] = std::byte(mcap::OpCode::Message);
  start[1] = std::byte(2 + 4 + 8 + 8 + 10);
  start[9] = std::byte(channel.id);
  start[11] = std::byte(5);
  const auto record =
    std::search(buffer.buffer.begin(), buffer.buffer.end(), start.begin(), start.end());
  REQUIRE(record != buffer.buffer.end());
  record[1] = std::byte(0xff);

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  REQUIRE(reader.chunkIndexes().size() == 3);
  mcap::ReadMessageOptions options;
  options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
#ifndef MCAP_NO_THREADS
  options.decompressionThreads = GENERATE(0, 2);
#endif
  std::vector<uint32_t> sequences;
  mcap::IndexedMessageReader indexedReader(reader, options,
                                           [&](const mcap::Message& message, mcap::RecordOffset) {
                                             sequences.push_back(message.sequence);
                                           });
  while (indexedReader.next()) {
  }
  REQUIRE(indexedReader.status().code == mcap::StatusCode::InvalidRecord);
  REQUIRE(sequences == std::vector<uint32_t>{0, 1, 2});
  while (indexedReader.next()) {
  }
  REQUIRE(sequences == std::vector<uint32_t>{0, 1, 2, 3, 4, 6, 7, 8});
}

TEST_CASE("Channels from an earlier read do not make a summary complete", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.noRepeatedChannels = true;
  opts.noMessageIndex = true;
  writer.open(buffer, opts);
  for (mcap::Timestamp logTime = 1; logTime <= 2; ++logTime) {
    mcap::Channel channel("topic" + std::to_string(logTime), "encoding", 0);
    writer.addChannel(channel);
    WriteMsg(writer, channel.id, 0, logTime, logTime, std::vector<std::byte>(10));
    writer.closeLastChunk();
  }
  writer.close();

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  {
    auto messages = reader.readMessages();
    REQUIRE(messages.begin()->channel->topic == "topic1");
  }
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan));
  mcap::ReadMessageOptions options;
  options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
  options.topicFilter = [](std::string_view topic) {
    return topic == "topic2";
  };
  int count = 0;
  for (const auto& view : reader.readMessages(requireOk, options)) {
    REQUIRE(view.message.logTime == 2);
    ++count;
  }
  REQUIRE(count == 1);
}

TEST_CASE("A file with a complete summary is not scanned", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.noRepeatedSchemas = true;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  // No chunk has a message on this channel, so its schema is not needed.
  mcap::Schema schema("schema", "encoding", "");
  writer.addSchema(schema);
  mcap::Channel unused("unused", "encoding", schema.id);
  writer.addChannel(unused);
  const size_t chunkStart = buffer.buffer.size();
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.close();
  // Damage the compressed size, so that a scan would report a problem.
  buffer.buffer[chunkStart + 9 + 8 + 8 + 8 + 4 + 4 + 7] = std::byte(0x7f);

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan, requireOk));
  REQUIRE(reader.channels().size() == 2);
  REQUIRE(reader.schemas().empty());
}

TEST_CASE("An incomplete summary is used if the scan stops early", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.noRepeatedChannels = true;
  opts.noMessageIndex = true;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.closeLastChunk();
  const size_t secondChunkStart = buffer.buffer.size();
  WriteMsg(writer, channel.id, 1, 2, 2, std::vector<std::byte>(10));
  writer.close();
  // Damage the compressed size: opcode, length, two times, uncompressed size, CRC, empty string.
  buffer.buffer[secondChunkStart + 9 + 8 + 8 + 8 + 4 + 4 + 7] = std::byte(0x7f);

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  int problems = 0;
  requireOk(
    reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan, [&](const mcap::Status&) {
      ++problems;
    }));
  REQUIRE(problems == 1);
  REQUIRE(reader.chunkIndexes().size() == 2);
  REQUIRE(reader.statistics()->messageCount == 2);

  // The scan did not reach the definition of this topic, if there is one.
  mcap::ReadMessageOptions options;
  options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
  options.topicFilter = [](std::string_view topic) {
    return topic == "other";
  };
  const auto onProblem = [&](const mcap::Status&) {
    ++problems;
  };
  for (const auto& view : reader.readMessages(onProblem, options)) {
    FAIL("unexpected message on " << view.channel->topic);
  }
  REQUIRE(problems == 2);
}

TEST_CASE("A failed scan leaves no chunk indexes", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.noSummary = true;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.closeLastChunk();
  const size_t secondChunkStart = buffer.buffer.size();
  WriteMsg(writer, channel.id, 1, 2, 2, std::vector<std::byte>(10));
  writer.close();
  // Damage the compressed size: opcode, length, two times, uncompressed size, CRC, empty string.
  buffer.buffer[secondChunkStart + 9 + 8 + 8 + 8 + 4 + 4 + 7] = std::byte(0x7f);

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  REQUIRE(!reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan).ok());
  REQUIRE(reader.chunkIndexes().empty());
}

TEST_CASE("A scan keeps the messages of a file without DataEnd", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.noSummary = true;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.close();

  // The file ends with DataEnd (13 bytes), Footer (29 bytes) and the magic bytes (8 bytes).
  const auto dataEnd = buffer.buffer.end() - 50;
  REQUIRE(mcap::OpCode(*dataEnd) == mcap::OpCode::DataEnd);
  buffer.buffer.erase(dataEnd, dataEnd + 13);
  // Damage the length of the Footer, which the scan does not read.
  if (GENERATE(false, true)) {
    buffer.buffer[buffer.buffer.size() - 36] = std::byte(21);
  }

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan));
  mcap::ReadMessageOptions options;
  options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
  auto view = reader.readMessages(options);
  int messages = 0;
  for (const auto& message : view) {
    REQUIRE(message.message.dataSize == 10);
    ++messages;
  }
  REQUIRE(messages == 1);
  REQUIRE(!view.status().ok());
}

TEST_CASE("readSummary() fails on a summary record that cannot be read", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 1, 1, std::vector<std::byte>(10));
  writer.closeLastChunk();
  WriteMsg(writer, channel.id, 1, 2, 2, std::vector<std::byte>(10));
  writer.close();

  // The writer puts the chunk indexes after the statistics.
  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  const mcap::ByteOffset summaryStart = reader.footer()->summaryStart;
  mcap::RecordReader records(buffer, summaryStart, buffer.size());
  int chunkIndexes = 0;
  while (const auto record = records.next()) {
    if (record->opcode == mcap::OpCode::ChunkIndex && ++chunkIndexes == 2) {
      buffer.buffer[records.curRecordOffset() + 8] = std::byte(0x7f);
      break;
    }
  }
  REQUIRE(chunkIndexes == 2);

  requireOk(reader.open(buffer));
  REQUIRE(!reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan).ok());
  // Later reads do not use the part of the index that could be read.
  REQUIRE(reader.chunkIndexes().empty());
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan));
  REQUIRE(reader.chunkIndexes().size() == 2);
}

TEST_CASE("McapReader::readSummary()", "[reader]") {
  SECTION("Reads the summary in one request where possible") {
    struct CountingBuffer : Buffer {
      uint64_t reads = 0;
      uint64_t maxReadSize = std::numeric_limits<uint64_t>::max();
      bool failLargeReads = false;

      uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override {
        ++reads;
        if (size > maxReadSize) {
          return failLargeReads ? 0 : Buffer::read(output, offset, maxReadSize);
        }
        return Buffer::read(output, offset, size);
      }
    } buffer;
    enum class Case { OneRequest, ShortRead, FailedRead, LargeSummary };
    const auto testCase =
      GENERATE(Case::OneRequest, Case::ShortRead, Case::FailedRead, Case::LargeSummary);
    CAPTURE(int(testCase));

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("");
    opts.compression = mcap::Compression::None;
    writer.open(buffer, opts);
    const size_t schemaSize = testCase == Case::LargeSummary ? 32 * 1024 * 1024 : 10;
    mcap::Schema schema("schema", "encoding", std::string(schemaSize, 'x'));
    writer.addSchema(schema);
    mcap::Channel channel("topic", "raw", schema.id);
    writer.addChannel(channel);
    for (uint32_t i = 0; i < 10; ++i) {
      WriteMsg(writer, channel.id, i, i, i, {std::byte{1}});
      writer.closeLastChunk();
    }
    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    buffer.reads = 0;
    if (testCase == Case::ShortRead || testCase == Case::FailedRead) {
      buffer.maxReadSize = 200;
      buffer.failLargeReads = testCase == Case::FailedRead;
    }
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
    if (testCase == Case::OneRequest) {
      REQUIRE(buffer.reads == 2);  // Footer and summary.
    } else {
      REQUIRE(buffer.reads > 20);
    }
    REQUIRE(reader.chunkIndexes().size() == 10);
    REQUIRE(reader.channels().at(channel.id)->topic == "topic");
    REQUIRE(reader.schemas().at(schema.id)->data.size() == schemaSize);
    REQUIRE(reader.statistics()->messageCount == 10);
  }

  SECTION("Stays in bounds when the summary range is wrong") {
    struct BoundedBuffer : Buffer {
      uint64_t reads = 0;

      uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override {
        ++reads;
        REQUIRE(offset + size <= buffer.size());
        return Buffer::read(output, offset, size);
      }
    } buffer;
    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("");
    opts.noSummaryOffsets = true;
    opts.compression = mcap::Compression::None;
    writer.open(buffer, opts);
    mcap::Channel channel("topic", "raw", 0);
    writer.addChannel(channel);
    WriteMsg(writer, channel.id, 0, 0, 0, {std::byte{1}});
    writer.close();
    const size_t footerStart = buffer.buffer.size() - mcap::internal::FooterLength;
    uint64_t expectedReads = 0;

    SECTION("summary_offset_start is past the end of the file") {
      // Follows the opcode, the record length and summary_start.
      buffer.buffer[footerStart + 9 + 8 + 2] = std::byte{1};
      // Footer, then two for each of Channel, Statistics, ChunkIndex and Footer, and the magic.
      expectedReads = 1 + 2 * 4 + 1;
    }
    SECTION("The last record runs past the end of the summary") {
      mcap::McapReader reader;
      requireOk(reader.open(buffer));
      requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
      mcap::RecordReader records(buffer, reader.footer()->summaryStart, footerStart);
      while (records.next()) {
      }
      buffer.buffer[records.curRecordOffset() + 1] =
        std::byte(uint8_t(buffer.buffer[records.curRecordOffset() + 1]) + 1);
      expectedReads = 3;  // Footer, summary and the last record.
    }

    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    buffer.reads = 0;
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
    REQUIRE(buffer.reads == expectedReads);
    REQUIRE(reader.chunkIndexes().size() == 1);
    REQUIRE(reader.statistics()->messageCount == 1);
  }

  SECTION("NoFallbackScan") {
    mcap::McapReader reader;
    Buffer buffer;
    writeExampleFile(buffer);
    auto status = reader.open(buffer);
    requireOk(status);

    status = reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan);
    REQUIRE(status.code == mcap::StatusCode::MissingStatistics);

    const auto& chunkIndexes = reader.chunkIndexes();
    REQUIRE(chunkIndexes.size() == 1);
    const auto& chunkIndex = chunkIndexes.front();
    REQUIRE(chunkIndex.messageStartTime == 2);
    REQUIRE(chunkIndex.messageEndTime == 2);
    REQUIRE(chunkIndex.chunkStartOffset == 25);
    REQUIRE(chunkIndex.chunkLength == 164);
    REQUIRE(chunkIndex.messageIndexOffsets.size() == 1);
    REQUIRE(chunkIndex.messageIndexOffsets.at(1) == 189);
    REQUIRE(chunkIndex.messageIndexLength == 31);
    REQUIRE(chunkIndex.compression == "");
    REQUIRE(chunkIndex.compressedSize == 115);
    REQUIRE(chunkIndex.uncompressedSize == 115);

    REQUIRE(!reader.statistics().has_value());
  }

  SECTION("AllowFallbackScan") {
    mcap::McapReader reader;
    Buffer buffer;
    writeExampleFile(buffer);
    auto status = reader.open(buffer);
    requireOk(status);

    status = reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan);
    requireOk(status);

    const auto& chunkIndexes = reader.chunkIndexes();
    REQUIRE(chunkIndexes.size() == 1);
    const auto& chunkIndex = chunkIndexes.front();
    REQUIRE(chunkIndex.messageStartTime == 2);
    REQUIRE(chunkIndex.messageEndTime == 2);
    REQUIRE(chunkIndex.chunkStartOffset == 25);
    REQUIRE(chunkIndex.chunkLength == 164);
    REQUIRE(chunkIndex.messageIndexOffsets.size() == 0);
    REQUIRE(chunkIndex.messageIndexLength == 0);
    REQUIRE(chunkIndex.compression == "");
    REQUIRE(chunkIndex.compressedSize == 115);
    REQUIRE(chunkIndex.uncompressedSize == 115);

    const auto maybeStats = reader.statistics();
    REQUIRE(maybeStats.has_value());
    const auto& stats = *maybeStats;
    REQUIRE(stats.messageCount == 1);
    REQUIRE(stats.schemaCount == 1);
    REQUIRE(stats.channelCount == 1);
    REQUIRE(stats.attachmentCount == 0);
    REQUIRE(stats.metadataCount == 0);
    REQUIRE(stats.chunkCount == 1);
    REQUIRE(stats.messageStartTime == 2);
    REQUIRE(stats.messageEndTime == 2);
    REQUIRE(stats.channelMessageCounts.size() == 1);
    REQUIRE(stats.channelMessageCounts.at(1) == 1);
  }

  SECTION("ForceScan") {
    mcap::McapReader reader;
    Buffer buffer;
    writeExampleFile(buffer);
    auto status = reader.open(buffer);
    requireOk(status);

    status = reader.readSummary(mcap::ReadSummaryMethod::ForceScan);
    requireOk(status);

    const auto& chunkIndexes = reader.chunkIndexes();
    REQUIRE(chunkIndexes.size() == 1);
    const auto& chunkIndex = chunkIndexes.front();
    REQUIRE(chunkIndex.messageStartTime == 2);
    REQUIRE(chunkIndex.messageEndTime == 2);
    REQUIRE(chunkIndex.chunkStartOffset == 25);
    REQUIRE(chunkIndex.chunkLength == 164);
    REQUIRE(chunkIndex.messageIndexOffsets.size() == 0);
    REQUIRE(chunkIndex.messageIndexLength == 0);
    REQUIRE(chunkIndex.compression == "");
    REQUIRE(chunkIndex.compressedSize == 115);
    REQUIRE(chunkIndex.uncompressedSize == 115);

    const auto maybeStats = reader.statistics();
    REQUIRE(maybeStats.has_value());
    const auto& stats = *maybeStats;
    REQUIRE(stats.messageCount == 1);
    REQUIRE(stats.schemaCount == 1);
    REQUIRE(stats.channelCount == 1);
    REQUIRE(stats.attachmentCount == 0);
    REQUIRE(stats.metadataCount == 0);
    REQUIRE(stats.chunkCount == 1);
    REQUIRE(stats.messageStartTime == 2);
    REQUIRE(stats.messageEndTime == 2);
    REQUIRE(stats.channelMessageCounts.size() == 1);
    REQUIRE(stats.channelMessageCounts.at(1) == 1);
  }

  SECTION("close() forgets the metadata and attachment indexes") {
    Buffer buffer;
    {
      mcap::McapWriter writer;
      writer.open(buffer, mcap::McapWriterOptions("test"));
      mcap::Metadata metadata;
      metadata.name = "metadata";
      metadata.metadata = {{"key", "value"}};
      requireOk(writer.write(metadata));
      mcap::Attachment attachment{};
      attachment.name = "attachment";
      requireOk(writer.write(attachment));
      writer.close();
    }

    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
    REQUIRE(reader.metadataIndexes().size() == 1);
    REQUIRE(reader.attachmentIndexes().size() == 1);

    // A closed reader must not keep describing the file it had open.
    reader.close();
    REQUIRE(reader.metadataIndexes().empty());
    REQUIRE(reader.attachmentIndexes().empty());
  }
}

TEST_CASE("McapReader::byteRange()", "[reader]") {
  SECTION("After open()") {
    mcap::McapReader reader;
    Buffer buffer;
    writeExampleFile(buffer);
    requireOk(reader.open(buffer));

    // Before the summary is read, the range runs to the end of the file, through the footer and
    // trailing magic, so that a sequential read checks them.
    auto [startOffset, endOffset] = reader.byteRange(0);
    REQUIRE(startOffset == 25);
    REQUIRE(endOffset == buffer.size());
    REQUIRE(endOffset == 353);

    auto [startOffset2, endOffset2] = reader.byteRange(0, 0);
    REQUIRE(startOffset2 == 25);
    REQUIRE(endOffset2 == 353);

    reader.close();
  }

  SECTION("After readSummary()") {
    mcap::McapReader reader;
    Buffer buffer;
    writeExampleFile(buffer);
    auto status = reader.open(buffer);
    requireOk(status);

    status = reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan);
    requireOk(status);

    auto [startOffset, endOffset] = reader.byteRange(0);
    REQUIRE(startOffset == 25);
    REQUIRE(endOffset == 189);

    auto [startOffset2, endOffset2] = reader.byteRange(0, 0);
    REQUIRE(startOffset2 == 0);
    REQUIRE(endOffset2 == 0);

    auto [startOffset3, endOffset3] = reader.byteRange(1, 2);
    REQUIRE(startOffset3 == 25);
    REQUIRE(endOffset3 == 189);

    auto [startOffset4, endOffset4] = reader.byteRange(2, 3);
    REQUIRE(startOffset4 == 25);
    REQUIRE(endOffset4 == 189);

    auto [startOffset5, endOffset5] = reader.byteRange(3, 4);
    REQUIRE(startOffset5 == 0);
    REQUIRE(endOffset5 == 0);

    reader.close();
  }
}

TEST_CASE("LinearMessageView::status()", "[reader]") {
  // Writes an uncompressed file containing `messageCount` messages on a single channel.
  const auto writeFile = [](Buffer& buffer, size_t messageCount, bool noChunking) {
    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.compression = mcap::Compression::None;
    opts.noChunking = noChunking;
    writer.open(buffer, opts);
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);
    for (size_t i = 0; i < messageCount; ++i) {
      WriteMsg(writer, channel.id, uint32_t(i), i + 3, i + 3, std::vector<std::byte>(8));
    }
    writer.close();
  };

  // Overwrites the length of the first record in the data section with a value that runs past
  // the end of the file.
  const auto corruptFirstDataRecord = [](mcap::McapReader& reader, Buffer& buffer) {
    const auto [dataStart, dataEnd] = reader.byteRange(0);
    (void)dataEnd;
    for (size_t i = 1; i <= 8; ++i) {
      buffer.buffer[dataStart + i] = std::byte(0xff);
    }
  };

  const auto countMessages = [](mcap::LinearMessageView& view) {
    size_t messageCount = 0;
    for (const auto& msgView : view) {
      (void)msgView;
      ++messageCount;
    }
    return messageCount;
  };

  SECTION("Not open, no-callback overload") {
    mcap::McapReader reader;
    auto view = reader.readMessages();
    REQUIRE(view.status().code == mcap::StatusCode::NotOpen);
    REQUIRE(view.begin() == view.end());
  }

  SECTION("Not open, callback overload") {
    std::optional<mcap::Status> reported;
    const auto onProblem = [&reported](const mcap::Status& status) {
      reported = status;
    };
    mcap::McapReader reader;
    auto view = reader.readMessages(onProblem);
    REQUIRE(reported.has_value());
    REQUIRE(reported->code == mcap::StatusCode::NotOpen);
    REQUIRE(view.status().code == mcap::StatusCode::NotOpen);
    REQUIRE(view.begin() == view.end());
  }

  SECTION("Not open, options overload") {
    std::optional<mcap::Status> reported;
    const auto onProblem = [&reported](const mcap::Status& status) {
      reported = status;
    };
    mcap::McapReader reader;
    mcap::ReadMessageOptions options;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    auto view = reader.readMessages(onProblem, options);
    REQUIRE(reported.has_value());
    REQUIRE(reported->code == mcap::StatusCode::NotOpen);
    REQUIRE(view.status().code == mcap::StatusCode::NotOpen);
    REQUIRE(view.begin() == view.end());
  }

  SECTION("Not open after a failed re-open") {
    Buffer good;
    writeFile(good, 1, false);
    mcap::McapReader reader;
    requireOk(reader.open(good));

    // Large enough to pass the size check, but with the wrong magic bytes.
    Buffer bad;
    bad.buffer.resize(64);
    REQUIRE(reader.open(bad).code == mcap::StatusCode::MagicMismatch);
    REQUIRE(reader.dataSource() == nullptr);

    std::optional<mcap::Status> reported;
    const auto onProblem = [&reported](const mcap::Status& status) {
      reported = status;
    };
    auto view = reader.readMessages(onProblem);
    REQUIRE(reported.has_value());
    REQUIRE(reported->code == mcap::StatusCode::NotOpen);
    REQUIRE(view.status().code == mcap::StatusCode::NotOpen);
    REQUIRE(view.begin() == view.end());
  }

  SECTION("Not open after a failed re-open by filename") {
    Buffer buffer;
    writeFile(buffer, 1, false);
    // Use a random suffix so concurrent test runs on one machine do not collide.
    const auto suffix = std::to_string(std::random_device{}());
    const auto tempDir = std::filesystem::temp_directory_path();
    const auto goodPath =
      (tempDir / ("mcap_linear_message_view_status_good_" + suffix + ".mcap")).string();
    const auto missingPath =
      (tempDir / ("mcap_linear_message_view_status_missing_" + suffix + ".mcap")).string();

    // Remove both files when the section ends, including when a REQUIRE fails.
    struct RemoveOnExit {
      std::vector<std::string> paths;
      ~RemoveOnExit() {
        for (const auto& path : paths) {
          std::error_code ec;
          std::filesystem::remove(path, ec);
        }
      }
    } cleanup{{goodPath, missingPath}};
    {
      std::FILE* file = std::fopen(goodPath.c_str(), "wb");
      REQUIRE(file != nullptr);
      REQUIRE(std::fwrite(buffer.buffer.data(), 1, buffer.buffer.size(), file) ==
              buffer.buffer.size());
      REQUIRE(std::fclose(file) == 0);
    }

    mcap::McapReader reader;
    requireOk(reader.open(goodPath));
    REQUIRE(reader.open(missingPath).code == mcap::StatusCode::OpenFailed);
    REQUIRE(reader.dataSource() == nullptr);

    std::optional<mcap::Status> reported;
    const auto onProblem = [&reported](const mcap::Status& status) {
      reported = status;
    };
    auto view = reader.readMessages(onProblem);
    REQUIRE(reported.has_value());
    REQUIRE(reported->code == mcap::StatusCode::NotOpen);
    REQUIRE(view.status().code == mcap::StatusCode::NotOpen);
    REQUIRE(view.begin() == view.end());

    reader.close();
  }

  SECTION("Successful read") {
    Buffer buffer;
    writeFile(buffer, 1, false);
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    auto view = reader.readMessages();
    REQUIRE(view.status().ok());
    REQUIRE(countMessages(view) == 1);
    REQUIRE(view.status().ok());
  }

  SECTION("Crossed time range, no-op callback") {
    // Without a callback that records anything, status() is the only way to find out why the
    // view is empty.
    const auto onProblem = [](const mcap::Status&) {};
    Buffer buffer;
    writeFile(buffer, 1, false);
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    mcap::ReadMessageOptions options;
    options.startingAt(100).endingBefore(50);
    auto view = reader.readMessages(onProblem, options);
    REQUIRE(view.status().code == mcap::StatusCode::InvalidMessageReadOptions);
    REQUIRE(view.begin() == view.end());
  }

  SECTION("Crossed time range, callback overload") {
    std::vector<mcap::Status> reported;
    const auto onProblem = [&reported](const mcap::Status& status) {
      reported.push_back(status);
    };
    Buffer buffer;
    writeFile(buffer, 1, false);
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    mcap::ReadMessageOptions options;
    options.startingAt(100).endingBefore(50);
    auto view = reader.readMessages(onProblem, options);
    REQUIRE(reported.size() == 1);
    REQUIRE(reported[0].code == mcap::StatusCode::InvalidMessageReadOptions);
    REQUIRE(view.status().code == reported[0].code);
    REQUIRE(view.status().message == reported[0].message);
    REQUIRE(view.begin() == view.end());
  }

  SECTION("Corrupt record, no-callback overload") {
    Buffer buffer;
    writeFile(buffer, 1, false);
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    corruptFirstDataRecord(reader, buffer);

    auto view = reader.readMessages();
    REQUIRE(view.status().ok());
    REQUIRE(countMessages(view) == 0);
    REQUIRE(view.status().code == mcap::StatusCode::InvalidRecord);
  }

  SECTION("Corrupt record, options overload") {
    Buffer buffer;
    writeFile(buffer, 1, false);
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    corruptFirstDataRecord(reader, buffer);

    std::vector<mcap::Status> reported;
    const auto onProblem = [&reported](const mcap::Status& status) {
      reported.push_back(status);
    };
    // LogTimeOrder reads through the IndexedMessageReader rather than the TypedRecordReader.
    mcap::ReadMessageOptions options;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    auto view = reader.readMessages(onProblem, options);
    REQUIRE(view.status().ok());
    REQUIRE(countMessages(view) == 0);
    REQUIRE(!reported.empty());
    REQUIRE(view.status().code == mcap::StatusCode::InvalidRecord);
    REQUIRE(view.status().code == reported[0].code);
    REQUIRE(view.status().message == reported[0].message);
  }

  SECTION("Malformed message outside a chunk stops the read") {
    Buffer buffer;
    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.noChunking = true;
    writer.open(buffer, opts);
    mcap::Channel channel("topic", "encoding", 0);
    writer.addChannel(channel);
    WriteMsg(writer, channel.id, 1, 1, 1, std::vector<std::byte>(8));
    // Too short to hold the fields of a Message.
    const std::array<std::byte, 1 + 8 + 2> malformed{std::byte(mcap::OpCode::Message),
                                                     std::byte(2)};
    buffer.handleWrite(malformed.data(), malformed.size());
    WriteMsg(writer, channel.id, 2, 2, 2, std::vector<std::byte>(8));
    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    auto view = reader.readMessages();
    REQUIRE(countMessages(view) == 1);
    REQUIRE(view.status().code == mcap::StatusCode::InvalidRecord);
  }

  SECTION("Missing channel stops the read") {
    Buffer buffer;
    writeFile(buffer, 2, true);
    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    // Point both Message records at a channel that does not exist.
    const auto [dataStart, dataEnd] = reader.byteRange(0);
    mcap::RecordReader recordReader(buffer, dataStart, dataEnd);
    size_t corrupted = 0;
    while (const auto record = recordReader.next()) {
      if (record->opcode == mcap::OpCode::Message) {
        // channel_id is the first field of the Message record payload.
        const auto offset = recordReader.curRecordOffset();
        buffer.buffer[offset + 9] = std::byte(0x63);
        buffer.buffer[offset + 10] = std::byte(0x00);
        ++corrupted;
      }
    }
    REQUIRE(corrupted == 2);

    std::vector<mcap::Status> reported;
    const auto onProblem = [&reported](const mcap::Status& status) {
      reported.push_back(status);
    };
    auto view = reader.readMessages(onProblem);
    REQUIRE(countMessages(view) == 0);
    REQUIRE(reported.size() == 1);
    REQUIRE(reported[0].code == mcap::StatusCode::InvalidChannelId);
    REQUIRE(view.status().code == mcap::StatusCode::InvalidChannelId);
    REQUIRE(view.status().message == reported[0].message);
  }
}

TEST_CASE("McapReader::readMessages()", "[reader]") {
  SECTION("Empty file") {
    Buffer buffer;

    mcap::McapWriter writer;
    writer.open(buffer, mcap::McapWriterOptions("test"));
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);
    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    for (const auto& msg : reader.readMessages()) {
      FAIL("Shouldn't have gotten a message: topic " + msg.channel->topic + ", schema " +
           msg.schema->name);
    }

    reader.close();
  }

  SECTION("MovableIterators") {
    Buffer buffer;

    mcap::McapWriter writer;
    writer.open(buffer, mcap::McapWriterOptions("test"));
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);
    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    WriteMsg(writer, channel.id, 0, 2, 1, data);
    WriteMsg(writer, channel.id, 1, 4, 3, data);
    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    auto view = reader.readMessages();
    {
      auto it = view.begin();
      REQUIRE(it != view.end());
      auto* originalMsg = &it->message;
      REQUIRE(it->message.sequence == 0);
      REQUIRE(it->message.channelId == channel.id);
      REQUIRE(it->message.logTime == 2);
      REQUIRE(it->message.publishTime == 1);
      REQUIRE(it->message.dataSize == data.size());
      REQUIRE(std::vector(it->message.data, it->message.data + it->message.dataSize) == data);

      // ensure iterator still works after move
      mcap::LinearMessageView::Iterator other = std::move(it);
      REQUIRE(&other->message == originalMsg);

      REQUIRE(other->message.sequence == 0);
      REQUIRE(other->message.channelId == channel.id);
      REQUIRE(other->message.logTime == 2);
      REQUIRE(other->message.publishTime == 1);
      REQUIRE(other->message.dataSize == data.size());
      REQUIRE(std::vector(other->message.data, other->message.data + other->message.dataSize) ==
              data);
    }

    {
      auto it = view.begin();
      ++it;
      REQUIRE(it->message.sequence == 1);
      REQUIRE(it->message.channelId == channel.id);
      REQUIRE(it->message.logTime == 4);
      REQUIRE(it->message.publishTime == 3);
      REQUIRE(it->message.dataSize == data.size());
      REQUIRE(std::vector(it->message.data, it->message.data + it->message.dataSize) == data);
    }

    for (const auto& msg : view) {
      REQUIRE((msg.message.sequence == 0 || msg.message.sequence == 1));
      REQUIRE(msg.message.channelId == channel.id);
      REQUIRE((msg.message.logTime == 2 || msg.message.logTime == 4));
      REQUIRE((msg.message.publishTime == 1 || msg.message.publishTime == 3));
      REQUIRE(msg.message.dataSize == msg.message.dataSize);
      REQUIRE(std::vector(msg.message.data, msg.message.data + msg.message.dataSize) == data);
    }

    reader.close();
  }

  SECTION("IteratorComparison") {
    Buffer buffer;

    mcap::McapWriter writer;
    writer.open(buffer, mcap::McapWriterOptions("test"));
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);
    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    WriteMsg(writer, channel.id, 0, 2, 1, data);
    WriteMsg(writer, channel.id, 1, 4, 3, data);
    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    auto view = reader.readMessages();
    auto it = view.begin();
    REQUIRE(it != view.end());
    REQUIRE(it == view.begin());
    REQUIRE(it == it);
    ++it;
    REQUIRE(it != view.end());
    REQUIRE(it != view.begin());
    REQUIRE(it == it);
    ++it;
    REQUIRE(it == view.end());
    REQUIRE(it != view.begin());
    REQUIRE(it == it);

    reader.close();
  }
  SECTION("IteratorComparisonEmpty") {
    Buffer buffer;

    mcap::McapWriter writer;
    writer.open(buffer, mcap::McapWriterOptions("test"));
    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    auto view = reader.readMessages();
    auto it = view.begin();
    REQUIRE(it == view.begin());
    REQUIRE(it == view.end());
    reader.close();
  }
}

TEST_CASE("Footer offsets are zero without summary records", "[writer]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.noRepeatedSchemas = true;
  opts.noRepeatedChannels = true;
  opts.noStatistics = true;
  opts.noChunkIndex = true;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "messageEncoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 2, 1, {std::byte(1)});
  writer.close();

  mcap::Footer footer;
  const uint64_t footerOffset = buffer.size() - mcap::internal::FooterLength;
  requireOk(mcap::McapReader::ReadFooter(buffer, footerOffset, &footer));
  REQUIRE(footer.summaryStart == 0);
  REQUIRE(footer.summaryOffsetStart == 0);
}

/**
 * @brief ensures that message index records are only written for the channels present in the
 * previous chunk. This test writes two chunks with one message each in separate channels, with
 * each message being large enough to meet the chunk size threshold and close its chunk.
 * If the writer is working correctly, there will be one message index record after each chunk,
 * one for each message.
 */
TEST_CASE("Message index records", "[writer]") {
  Buffer buffer;

  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.chunkSize = 200;
  opts.compression = mcap::Compression::None;

  writer.open(buffer, opts);

  mcap::Schema schema("schema", "schemaEncoding", "ab");
  writer.addSchema(schema);
  mcap::Channel channel1("topic", "messageEncoding", schema.id);
  writer.addChannel(channel1);
  mcap::Channel channel2("topic", "messageEncoding", schema.id);
  writer.addChannel(channel2);

  // Each message meets the chunk size threshold, closing its chunk once written.
  WriteMsg(writer, channel1.id, 0, 100, 100, std::vector<std::byte>(400));
  WriteMsg(writer, channel2.id, 0, 200, 200, std::vector<std::byte>(400));

  writer.close();

  // read the records after the starting magic, stopping before the end magic.
  mcap::RecordReader reader(buffer, sizeof(mcap::Magic), buffer.size() - sizeof(mcap::Magic));

  std::vector<uint16_t> messageIndexChannelIds;
  uint32_t chunkCount = 0;

  for (std::optional<mcap::Record> rec = reader.next(); rec != std::nullopt; rec = reader.next()) {
    requireOk(reader.status());
    if (rec->opcode == mcap::OpCode::MessageIndex) {
      mcap::MessageIndex index;
      requireOk(mcap::McapReader::ParseMessageIndex(*rec, &index));
      REQUIRE(index.records.size() == 1);
      messageIndexChannelIds.push_back(index.channelId);
    }
    if (rec->opcode == mcap::OpCode::Chunk) {
      chunkCount++;
    }
  }
  requireOk(reader.status());

  REQUIRE(chunkCount == 2);
  REQUIRE(messageIndexChannelIds.size() == 2);
  REQUIRE(messageIndexChannelIds[0] == channel1.id);
  REQUIRE(messageIndexChannelIds[1] == channel2.id);
}

TEST_CASE("McapWriter::write(MessageHeader, ByteSpan*, size_t)", "[reader][writer]") {
  SECTION("Roundtrip") {
    Buffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");

    opts.compression = mcap::Compression::None;

    writer.open(buffer, opts);
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);

    std::vector<std::byte> part1 = {std::byte(1), std::byte(2)};
    std::vector<std::byte> part2 = {std::byte(3), std::byte(4), std::byte(5)};
    const std::array<mcap::ByteSpan, 3> spans = {
      mcap::ByteSpan{part1.data(), part1.size()},
      mcap::ByteSpan{nullptr, 0},
      mcap::ByteSpan{part2.data(), part2.size()},
    };

    mcap::MessageHeader header;
    header.channelId = channel.id;
    header.sequence = 0;
    header.logTime = 2;
    header.publishTime = 1;
    requireOk(writer.write(header, spans.data(), spans.size()));

    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    size_t messageCount = 0;
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    const std::vector<std::byte> expected = {std::byte(1), std::byte(2), std::byte(3), std::byte(4),
                                             std::byte(5)};
    for (const auto& msgView : reader.readMessages(onProblem)) {
      ++messageCount;
      REQUIRE(msgView.message.sequence == 0);
      REQUIRE(msgView.message.channelId == channel.id);
      REQUIRE(msgView.message.logTime == 2);
      REQUIRE(msgView.message.publishTime == 1);
      REQUIRE(msgView.message.dataSize == expected.size());
      REQUIRE(std::vector(msgView.message.data, msgView.message.data + msgView.message.dataSize) ==
              expected);
    }
    REQUIRE(messageCount == 1);

    reader.close();
  }

  SECTION("Matches a single contiguous write") {
    std::vector<std::byte> part1 = {std::byte(1), std::byte(2)};
    std::vector<std::byte> part2 = {std::byte(3), std::byte(4), std::byte(5)};
    const std::array<mcap::ByteSpan, 2> spans = {
      mcap::ByteSpan{part1.data(), part1.size()},
      mcap::ByteSpan{part2.data(), part2.size()},
    };

    mcap::MessageHeader header;
    header.channelId = 1;
    header.sequence = 7;
    header.logTime = 42;
    header.publishTime = 43;

    mcap::BufferWriter scattered;
    mcap::McapWriter::write(scattered, header, spans.data(), spans.size());

    std::vector<std::byte> contiguous;
    contiguous.insert(contiguous.end(), part1.begin(), part1.end());
    contiguous.insert(contiguous.end(), part2.begin(), part2.end());

    mcap::Message msg;
    msg.channelId = header.channelId;
    msg.sequence = header.sequence;
    msg.logTime = header.logTime;
    msg.publishTime = header.publishTime;
    msg.data = contiguous.data();
    msg.dataSize = contiguous.size();

    mcap::BufferWriter single;
    mcap::McapWriter::write(single, msg);

    REQUIRE(scattered.size() == single.size());
    REQUIRE(std::vector(scattered.data(), scattered.data() + scattered.size()) ==
            std::vector(single.data(), single.data() + single.size()));
  }
}

TEST_CASE("McapWriter::write(AttachmentHeader, ByteSpan*, size_t)", "[reader][writer]") {
  SECTION("Roundtrip") {
    Buffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");

    writer.open(buffer, opts);

    std::vector<std::byte> part1 = {std::byte(1), std::byte(2)};
    std::vector<std::byte> part2 = {std::byte(3), std::byte(4), std::byte(5)};
    const std::array<mcap::ByteSpan, 2> spans = {
      mcap::ByteSpan{part1.data(), part1.size()},
      mcap::ByteSpan{part2.data(), part2.size()},
    };

    mcap::AttachmentHeader header;
    header.logTime = 2;
    header.createTime = 1;
    header.name = "attachment";
    header.mediaType = "application/octet-stream";
    requireOk(writer.write(header, spans.data(), spans.size()));

    writer.close();

    mcap::RecordReader reader(buffer, sizeof(mcap::Magic), buffer.size() - sizeof(mcap::Magic));

    std::optional<mcap::Attachment> parsed;
    for (std::optional<mcap::Record> rec = reader.next(); rec != std::nullopt;
         rec = reader.next()) {
      requireOk(reader.status());
      if (rec->opcode == mcap::OpCode::Attachment) {
        mcap::Attachment parsedAttachment;
        requireOk(mcap::McapReader::ParseAttachment(*rec, &parsedAttachment));
        parsed = parsedAttachment;
      }
    }
    requireOk(reader.status());

    REQUIRE(parsed.has_value());
    REQUIRE(parsed->logTime == 2);
    REQUIRE(parsed->createTime == 1);
    REQUIRE(parsed->name == "attachment");
    REQUIRE(parsed->mediaType == "application/octet-stream");
    REQUIRE(parsed->dataSize == 5);
    const std::vector<std::byte> expected = {std::byte(1), std::byte(2), std::byte(3), std::byte(4),
                                             std::byte(5)};
    REQUIRE(std::vector(parsed->data, parsed->data + parsed->dataSize) == expected);

    // Independently recompute the CRC the same way McapWriter does, since
    // AttachmentHeader has no field to read the writer's computed CRC back from.
    uint32_t crc = mcap::internal::CRC32_INIT;
    crc = mcap::internal::crc32Update(crc, reinterpret_cast<const std::byte*>(&header.logTime), 8);
    crc =
      mcap::internal::crc32Update(crc, reinterpret_cast<const std::byte*>(&header.createTime), 8);
    uint32_t sizePrefix = uint32_t(header.name.size());
    crc = mcap::internal::crc32Update(crc, reinterpret_cast<const std::byte*>(&sizePrefix), 4);
    crc = mcap::internal::crc32Update(crc, reinterpret_cast<const std::byte*>(header.name.data()),
                                      sizePrefix);
    sizePrefix = uint32_t(header.mediaType.size());
    crc = mcap::internal::crc32Update(crc, reinterpret_cast<const std::byte*>(&sizePrefix), 4);
    crc = mcap::internal::crc32Update(
      crc, reinterpret_cast<const std::byte*>(header.mediaType.data()), sizePrefix);
    const uint64_t dataSize = expected.size();
    crc = mcap::internal::crc32Update(crc, reinterpret_cast<const std::byte*>(&dataSize), 8);
    crc = mcap::internal::crc32Update(crc, part1.data(), part1.size());
    crc = mcap::internal::crc32Update(crc, part2.data(), part2.size());
    REQUIRE(parsed->crc == mcap::internal::crc32Final(crc));
  }

  SECTION("Matches a single contiguous write") {
    std::vector<std::byte> part1 = {std::byte(1), std::byte(2)};
    std::vector<std::byte> part2 = {std::byte(3), std::byte(4), std::byte(5)};
    const std::array<mcap::ByteSpan, 2> spans = {
      mcap::ByteSpan{part1.data(), part1.size()},
      mcap::ByteSpan{part2.data(), part2.size()},
    };

    mcap::AttachmentHeader header;
    header.logTime = 2;
    header.createTime = 1;
    header.name = "attachment";
    header.mediaType = "application/octet-stream";

    mcap::BufferWriter scattered;
    mcap::McapWriter::write(scattered, header, spans.data(), spans.size(), 0);

    std::vector<std::byte> contiguous;
    contiguous.insert(contiguous.end(), part1.begin(), part1.end());
    contiguous.insert(contiguous.end(), part2.begin(), part2.end());

    mcap::Attachment attachment;
    attachment.logTime = header.logTime;
    attachment.createTime = header.createTime;
    attachment.name = header.name;
    attachment.mediaType = header.mediaType;
    attachment.data = contiguous.data();
    attachment.dataSize = contiguous.size();
    attachment.crc = 0;

    mcap::BufferWriter single;
    mcap::McapWriter::write(single, attachment);

    REQUIRE(scattered.size() == single.size());
    REQUIRE(std::vector(scattered.data(), scattered.data() + scattered.size()) ==
            std::vector(single.data(), single.data() + single.size()));
  }
}

TEST_CASE("explicit time range bounds", "[reader]") {
  Buffer buffer;

  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  writer.open(buffer, opts);
  mcap::Schema schema("schema", "schemaEncoding", "ab");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "messageEncoding", schema.id);
  writer.addChannel(channel);
  for (uint64_t t = 1; t <= 6; t++) {
    WriteMsg(writer, channel.id, 0, t, t, std::vector<std::byte>(8));
  }
  writer.close();

  auto logTimes = [&buffer](const mcap::ReadMessageOptions& options) {
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    std::vector<mcap::Timestamp> times;
    for (const auto& msgView : reader.readMessages(onProblem, options)) {
      times.push_back(msgView.message.logTime);
    }
    return times;
  };

  {
    // Inclusive and exclusive bounds on both sides, via the chained setters.
    mcap::ReadMessageOptions options;
    options.startingAt(3).endingBefore(5);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3, 4});
    options.endingAt(5);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3, 4, 5});
    options.startingAfter(3);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{4, 5});
  }
  {
    // Each setter replaces any previously-set bound on its side.
    mcap::ReadMessageOptions options;
    options.startingAfter(5).endingAt(6);
    options.startingAt(3);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3, 4, 5, 6});
    options.endingBefore(5);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3, 4});
  }
  {
    // Equal inclusive bounds select the single matching log time.
    mcap::ReadMessageOptions options;
    options.startingAt(3).endingAt(3);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3});
  }
  {
    // endingAt(MaxTime) means no upper bound.
    mcap::ReadMessageOptions options;
    options.endingAt(mcap::MaxTime);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{1, 2, 3, 4, 5, 6});
  }
  {
    // The deprecated fields keep their exact historical behavior.
    MCAP_DIAGNOSTIC_PUSH
    MCAP_IGNORE_DEPRECATED
    mcap::ReadMessageOptions options;
    options.startTime = 3;
    options.endTime = 5;
    MCAP_DIAGNOSTIC_POP
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3, 4});
  }
  {
    // The no-argument overloads read everything.
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    size_t count = 0;
    for (const auto& msgView : reader.readMessages()) {
      (void)msgView;
      count++;
    }
    REQUIRE(count == 6);
  }
  {
    // The options-only overload selects messages without a problem callback.
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    mcap::ReadMessageOptions options;
    options.startingAt(3).endingBefore(5);
    std::vector<mcap::Timestamp> times;
    for (const auto& msgView : reader.readMessages(options)) {
      times.push_back(msgView.message.logTime);
    }
    REQUIRE(times == std::vector<mcap::Timestamp>{3, 4});
  }
  {
    // The deprecated positional overloads, including the defaulted end time, are unchanged.
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    MCAP_DIAGNOSTIC_PUSH
    MCAP_IGNORE_DEPRECATED
    std::vector<mcap::Timestamp> times;
    for (const auto& msgView : reader.readMessages(onProblem, 3, 5)) {
      times.push_back(msgView.message.logTime);
    }
    REQUIRE(times == std::vector<mcap::Timestamp>{3, 4});
    times.clear();
    for (const auto& msgView : reader.readMessages(onProblem, 3)) {
      times.push_back(msgView.message.logTime);
    }
    REQUIRE(times == std::vector<mcap::Timestamp>{3, 4, 5, 6});
    MCAP_DIAGNOSTIC_POP
  }
  {
    // With a summary loaded, the linear path narrows its scan to the overlapping chunks.
    auto logTimesWithSummary = [&buffer](const mcap::ReadMessageOptions& options) {
      mcap::McapReader reader;
      requireOk(reader.open(buffer));
      requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan));
      const auto onProblem = [](const mcap::Status& status) {
        FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
      };
      std::vector<mcap::Timestamp> times;
      for (const auto& msgView : reader.readMessages(onProblem, options)) {
        times.push_back(msgView.message.logTime);
      }
      return times;
    };
    mcap::ReadMessageOptions inside;
    inside.startingAfter(2).endingAt(4);
    REQUIRE(logTimesWithSummary(inside) == std::vector<mcap::Timestamp>{3, 4});
    mcap::ReadMessageOptions pastTheEnd;
    pastTheEnd.startingAfter(6);
    REQUIRE(logTimesWithSummary(pastTheEnd) == std::vector<mcap::Timestamp>{});
    mcap::ReadMessageOptions beforeTheStart;
    beforeTheStart.endingBefore(1);
    REQUIRE(logTimesWithSummary(beforeTheStart) == std::vector<mcap::Timestamp>{});
  }
  {
    // The membership predicates evaluate the bounds exactly as provided, on both sides.
    mcap::ReadMessageOptions options;
    options.startingAfter(3).endingAt(5);
    REQUIRE(!options.includesLogTime(3));
    REQUIRE(options.includesLogTime(4));
    REQUIRE(options.includesLogTime(5));
    REQUIRE(!options.includesLogTime(6));
    // A chunk overlaps the range if any log time in its closed span does.
    REQUIRE(!options.overlapsLogTimes(1, 3));
    REQUIRE(options.overlapsLogTimes(1, 4));
    REQUIRE(options.overlapsLogTimes(5, 9));
    REQUIRE(!options.overlapsLogTimes(6, 9));
    // The deprecated fields participate only where no explicit bound was set.
    MCAP_DIAGNOSTIC_PUSH
    MCAP_IGNORE_DEPRECATED
    mcap::ReadMessageOptions deprecated;
    deprecated.startTime = 3;
    deprecated.endTime = 5;
    REQUIRE(!deprecated.includesLogTime(2));
    REQUIRE(deprecated.includesLogTime(3));
    REQUIRE(deprecated.includesLogTime(4));
    REQUIRE(!deprecated.includesLogTime(5));
    deprecated.endingAt(5);
    REQUIRE(deprecated.includesLogTime(5));
    MCAP_DIAGNOSTIC_POP
  }
  {
    // A crossing range is rejected; an empty range is not.
    mcap::ReadMessageOptions options;
    options.startingAt(5).endingBefore(3);
    REQUIRE(!options.validate().ok());
    // readMessages() reports the rejection through the problem callback and yields nothing.
    std::optional<mcap::Status> reported;
    const auto onProblem = [&reported](const mcap::Status& status) {
      reported = status;
    };
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    auto view = reader.readMessages(onProblem, options);
    REQUIRE(reported.has_value());
    REQUIRE(reported->code == mcap::StatusCode::InvalidMessageReadOptions);
    REQUIRE(view.status().code == mcap::StatusCode::InvalidMessageReadOptions);
    REQUIRE(view.begin() == view.end());
    options.startingAt(5).endingBefore(5);
    requireOk(options.validate());
    options.startingAt(5).endingAt(4);
    requireOk(options.validate());
    options.startingAt(6).endingAt(4);
    REQUIRE(!options.validate().ok());
  }
}

TEST_CASE("maximum timestamp bound", "[reader]") {
  Buffer buffer;

  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  writer.open(buffer, opts);
  mcap::Schema schema("schema", "schemaEncoding", "ab");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "messageEncoding", schema.id);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 3, 3, std::vector<std::byte>(8));
  WriteMsg(writer, channel.id, 1, mcap::MaxTime, mcap::MaxTime, std::vector<std::byte>(8));
  writer.close();

  auto logTimes = [&buffer](const mcap::ReadMessageOptions& options) {
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    std::vector<mcap::Timestamp> times;
    for (const auto& msgView : reader.readMessages(onProblem, options)) {
      times.push_back(msgView.message.logTime);
    }
    return times;
  };

  {
    // endingAt(MaxTime) includes the message logged at MaxTime.
    mcap::ReadMessageOptions options;
    options.endingAt(mcap::MaxTime);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3, mcap::MaxTime});
  }
  {
    // The deprecated endTime default keeps its historical exclusive-MaxTime behavior.
    mcap::ReadMessageOptions options;
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3});
  }
  {
    // An explicit end bound, including endingAt(MaxTime), wins over the deprecated endTime.
    MCAP_DIAGNOSTIC_PUSH
    MCAP_IGNORE_DEPRECATED
    mcap::ReadMessageOptions options;
    options.endTime = 4;
    options.endingAt(mcap::MaxTime);
    MCAP_DIAGNOSTIC_POP
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3, mcap::MaxTime});
  }
  {
    // startingAfter(MaxTime) matches nothing and is not an error.
    mcap::ReadMessageOptions options;
    options.startingAfter(mcap::MaxTime);
    REQUIRE(!options.includesLogTime(mcap::MaxTime));
    REQUIRE(!options.overlapsLogTimes(0, mcap::MaxTime));
    requireOk(options.validate());
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{});
  }
  {
    // With no upper bound, or one that also reaches MaxTime, it is an empty query. An upper
    // bound that stops short of MaxTime makes the range crossed, as it does for startingAt.
    mcap::ReadMessageOptions options;
    options.startingAfter(mcap::MaxTime).endingAt(mcap::MaxTime);
    requireOk(options.validate());
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{});
    options.startingAfter(mcap::MaxTime).endingBefore(5);
    REQUIRE(!options.validate().ok());
    options.startingAfter(mcap::MaxTime).endingAt(5);
    REQUIRE(!options.validate().ok());
    options.startingAfter(mcap::MaxTime).endingBefore(mcap::MaxTime);
    REQUIRE(!options.validate().ok());
    options.startingAt(mcap::MaxTime).endingBefore(5);
    REQUIRE(!options.validate().ok());
  }
  {
    // The indexed read path yields nothing for the empty range too.
    mcap::ReadMessageOptions options;
    options.startingAfter(mcap::MaxTime);
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{});
  }
  {
    // A later lower bound replaces the empty range; the endTime default still drops MaxTime.
    mcap::ReadMessageOptions options;
    options.startingAfter(mcap::MaxTime).startingAt(3);
    REQUIRE(options.includesLogTime(3));
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{3});
  }
  {
    // startingAfter below MaxTime keeps its normal exclusive behavior.
    mcap::ReadMessageOptions options;
    options.startingAfter(3).endingAt(mcap::MaxTime);
    REQUIRE(logTimes(options) == std::vector<mcap::Timestamp>{mcap::MaxTime});
  }
}

TEST_CASE("time range bounds with duplicate log times", "[reader]") {
  Buffer buffer;

  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  // A tiny chunk size puts every message in its own chunk, so the duplicates span chunks.
  opts.chunkSize = 1;
  writer.open(buffer, opts);
  mcap::Schema schema("schema", "schemaEncoding", "ab");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "messageEncoding", schema.id);
  writer.addChannel(channel);
  const std::vector<mcap::Timestamp> written{2, 3, 3, 3, 4};
  for (const auto t : written) {
    WriteMsg(writer, channel.id, 0, t, t, std::vector<std::byte>(8));
  }
  writer.close();

  {
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan));
    REQUIRE(reader.chunkIndexes().size() == written.size());
  }

  using ReadOrder = mcap::ReadMessageOptions::ReadOrder;
  auto logTimes = [&buffer](mcap::ReadMessageOptions options, ReadOrder order) {
    options.readOrder = order;
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    std::vector<mcap::Timestamp> times;
    for (const auto& msgView : reader.readMessages(onProblem, options)) {
      times.push_back(msgView.message.logTime);
    }
    return times;
  };

  for (const auto order :
       {ReadOrder::FileOrder, ReadOrder::LogTimeOrder, ReadOrder::ReverseLogTimeOrder}) {
    // Equal inclusive bounds keep every message at that log time, across chunks.
    mcap::ReadMessageOptions point;
    point.startingAt(3).endingAt(3);
    REQUIRE(logTimes(point, order) == std::vector<mcap::Timestamp>{3, 3, 3});
    // The exclusive spellings drop every one of them.
    mcap::ReadMessageOptions after;
    after.startingAfter(3);
    REQUIRE(logTimes(after, order) == std::vector<mcap::Timestamp>{4});
    mcap::ReadMessageOptions before;
    before.endingBefore(3);
    REQUIRE(logTimes(before, order) == std::vector<mcap::Timestamp>{2});
  }
}

#if !defined(MCAP_COMPRESSION_NO_LZ4) && !defined(MCAP_COMPRESSION_NO_ZSTD)
TEST_CASE("LZ4Writer and ZStdWriter", "[writer]") {
  const std::vector<std::byte> data(5000, std::byte(7));
  mcap::LZ4Writer lz4(mcap::CompressionLevel::Default, 0);
  mcap::ZStdWriter zstd(mcap::CompressionLevel::Default, 0);
  // The second pass checks that clear() leaves the writers ready for another chunk.
  for (int i = 0; i < 2; i++) {
    for (mcap::IChunkWriter* writer : std::initializer_list<mcap::IChunkWriter*>{&lz4, &zstd}) {
      REQUIRE(writer->empty());
      writer->write(data.data(), 1000);
      writer->write(data.data() + 1000, data.size() - 1000);
      writer->end();
      REQUIRE(writer->size() == data.size());
      REQUIRE(writer->compressedSize() < data.size());
    }
    mcap::ByteArray output;
    requireOk(mcap::LZ4Reader().decompressAll(lz4.compressedData(), lz4.compressedSize(),
                                              data.size(), &output));
    REQUIRE(output == data);
    requireOk(mcap::ZStdReader::DecompressAll(zstd.compressedData(), zstd.compressedSize(),
                                              data.size(), &output));
    REQUIRE(output == data);
    lz4.clear();
    zstd.clear();
  }
}
#endif

#ifdef MCAP_COMPRESSION_NO_ZSTD
TEST_CASE("Chunks are labeled uncompressed without zstd support", "[writer]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::Zstd;
  opts.forceCompression = true;
  writer.open(buffer, opts);
  mcap::Channel channel("topic", "messageEncoding", 0);
  writer.addChannel(channel);
  WriteMsg(writer, channel.id, 0, 2, 1, {std::byte(1)});
  writer.close();

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  REQUIRE(reader.chunkIndexes().size() == 1);
  REQUIRE(reader.chunkIndexes()[0].compression.empty());
}
#endif

#ifndef MCAP_COMPRESSION_NO_LZ4
TEST_CASE("LZ4 compression", "[reader][writer]") {
  SECTION("Roundtrip") {
    Buffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.compression = mcap::Compression::Lz4;
    opts.forceCompression = true;
    writer.open(buffer, opts);
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);

    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    WriteMsg(writer, channel.id, 0, 2, 1, data);

    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    size_t messageCount = 0;
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    for (const auto& msgView : reader.readMessages(onProblem)) {
      ++messageCount;
      REQUIRE(msgView.message.sequence == 0);
      REQUIRE(msgView.message.channelId == channel.id);
      REQUIRE(msgView.message.logTime == 2);
      REQUIRE(msgView.message.publishTime == 1);
      REQUIRE(msgView.message.dataSize == data.size());
      REQUIRE(std::vector(msgView.message.data, msgView.message.data + msgView.message.dataSize) ==
              data);
    }
    REQUIRE(messageCount == 1);

    reader.close();
  }
}
#endif

#ifndef MCAP_COMPRESSION_NO_LZ4
TEST_CASE("zstd compression", "[reader][writer]") {
  SECTION("Roundtrip") {
    Buffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.compression = mcap::Compression::Zstd;
    opts.forceCompression = true;
    writer.open(buffer, opts);
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);

    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    WriteMsg(writer, channel.id, 0, 2, 1, data);

    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    size_t messageCount = 0;
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    for (const auto& msgView : reader.readMessages(onProblem)) {
      ++messageCount;
      REQUIRE(msgView.message.sequence == 0);
      REQUIRE(msgView.message.channelId == channel.id);
      REQUIRE(msgView.message.logTime == 2);
      REQUIRE(msgView.message.publishTime == 1);
      REQUIRE(msgView.message.dataSize == data.size());
      REQUIRE(std::vector(msgView.message.data, msgView.message.data + msgView.message.dataSize) ==
              data);
    }
    REQUIRE(messageCount == 1);

    reader.close();
  }

  SECTION("Roundtrip with compression threads") {
    // 2 MiB chunks split into four 512 KiB jobs. 5 MiB of messages make three chunks, the last
    // one about 1 MiB.
    static constexpr size_t messageCount = 1280;
    static constexpr size_t messageSize = 4096;
    const auto makeData = [](size_t i) {
      std::mt19937 rng{uint32_t(i)};
      std::vector<std::byte> data(messageSize);
      for (auto& b : data) {
        b = std::byte(rng() % 16);
      }
      return data;
    };

    const auto writeFile = [&](Buffer& buffer, uint32_t compressionThreads) {
      mcap::McapWriter writer;
      mcap::McapWriterOptions opts("test");
      opts.compression = mcap::Compression::Zstd;
      opts.chunkSize = 2 * 1024 * 1024;
      opts.compressionThreads = compressionThreads;
      writer.open(buffer, opts);
      mcap::Schema schema("schema", "schemaEncoding", "ab");
      writer.addSchema(schema);
      mcap::Channel channel("topic", "messageEncoding", schema.id);
      writer.addChannel(channel);
      for (size_t i = 0; i < messageCount; i++) {
        WriteMsg(writer, channel.id, uint32_t(i), i, i, makeData(i));
      }
      writer.close();
    };

    Buffer buffer;
    writeFile(buffer, GENERATE(4u, std::numeric_limits<uint32_t>::max()));

    // Splitting a chunk into jobs changes the compressed bytes, which shows that threads were used.
    Buffer singleThreaded;
    writeFile(singleThreaded, 0);
    const bool identical = buffer.buffer == singleThreaded.buffer;
    REQUIRE_FALSE(identical);

    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
    REQUIRE(reader.chunkIndexes().size() == 3);
    for (const auto& chunkIndex : reader.chunkIndexes()) {
      REQUIRE(chunkIndex.compression == "zstd");
      REQUIRE(chunkIndex.compressedSize < chunkIndex.uncompressedSize);
    }

    size_t readCount = 0;
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    for (const auto& msgView : reader.readMessages(onProblem)) {
      REQUIRE(msgView.message.sequence == readCount);
      REQUIRE(std::vector(msgView.message.data, msgView.message.data + msgView.message.dataSize) ==
              makeData(readCount));
      ++readCount;
    }
    REQUIRE(readCount == messageCount);

    reader.close();
  }
}
#endif

TEST_CASE("Read Order", "[reader][writer]") {
  SECTION("Roundtrip two topics") {
    Buffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.compression = mcap::Compression::None;
    opts.forceCompression = true;
    writer.open(buffer, opts);
    mcap::Schema schema1("schema1", "schemaEncoding", "ab");
    writer.addSchema(schema1);
    mcap::Channel channel1("topic1", "messageEncoding", schema1.id);
    writer.addChannel(channel1);
    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    WriteMsg(writer, channel1.id, 0, 2, 1, data);

    mcap::Schema schema2("schema2", "schemaEncoding", "ab");
    writer.addSchema(schema2);
    mcap::Channel channel2("topic1", "messageEncoding", schema2.id);
    writer.addChannel(channel2);
    WriteMsg(writer, channel2.id, 1, 2, 1, data);

    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    size_t messageCount = 0;
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    for (const auto& msgView : reader.readMessages(onProblem)) {
      REQUIRE(msgView.message.sequence == messageCount);
      if (msgView.message.sequence == 0) {
        REQUIRE(msgView.message.channelId == channel1.id);
      } else {
        REQUIRE(msgView.message.channelId == channel2.id);
      }
      REQUIRE(msgView.message.logTime == 2);
      REQUIRE(msgView.message.publishTime == 1);
      REQUIRE(msgView.message.dataSize == data.size());
      REQUIRE(std::vector(msgView.message.data, msgView.message.data + msgView.message.dataSize) ==
              data);
      ++messageCount;
    }
    REQUIRE(messageCount == 2);

    reader.close();
  }
  SECTION("Roundtrip unordered") {
    Buffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.chunkSize = 512 * 1024;
    opts.compression = mcap::Compression::None;
    opts.forceCompression = true;
    writer.open(buffer, opts);
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);

    // Write larger-than-chunk-size messages.
    std::vector<std::byte> data(1024 * 1024);
    std::fill(data.begin(), data.end(), std::byte(0x42));
    WriteMsg(writer, channel.id, 0, 0, 0, data);
    WriteMsg(writer, channel.id, 2, 2, 2, data);
    WriteMsg(writer, channel.id, 1, 1, 1, data);

    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    size_t messageCount = 0;
    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };

    mcap::ReadMessageOptions options;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    for (const auto& msgView : reader.readMessages(onProblem, options)) {
      REQUIRE(msgView.message.sequence == messageCount);
      REQUIRE(msgView.message.logTime == messageCount);
      REQUIRE(msgView.message.publishTime == messageCount);
      ++messageCount;
    }
    REQUIRE(messageCount == 3);

    options.readOrder = mcap::ReadMessageOptions::ReadOrder::ReverseLogTimeOrder;
    messageCount = 0;
    for (const auto& msgView : reader.readMessages(onProblem, options)) {
      REQUIRE(msgView.message.sequence == (2 - messageCount));
      REQUIRE(msgView.message.logTime == (2 - messageCount));
      REQUIRE(msgView.message.publishTime == (2 - messageCount));
      ++messageCount;
    }
    REQUIRE(messageCount == 3);

    reader.close();
  }
  SECTION("total ordering fallback to offset (chunked)") {
    Buffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.compression = mcap::Compression::None;
    writer.open(buffer, opts);
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);

    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    WriteMsg(writer, channel.id, 0, 100, 100, data);
    WriteMsg(writer, channel.id, 1, 100, 100, data);
    WriteMsg(writer, channel.id, 2, 100, 100, data);
    WriteMsg(writer, channel.id, 3, 300, 300, data);
    WriteMsg(writer, channel.id, 4, 300, 300, data);
    WriteMsg(writer, channel.id, 5, 300, 300, data);
    WriteMsg(writer, channel.id, 6, 200, 200, data);
    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));

    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };

    mcap::ReadMessageOptions options;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    size_t count = 0;
    const std::vector<uint32_t> forward_order_expected = {0, 1, 2, 6, 3, 4, 5};
    for (const auto& msgView : reader.readMessages(onProblem, options)) {
      REQUIRE(msgView.message.sequence == forward_order_expected[count]);
      count++;
    }
    REQUIRE(count == forward_order_expected.size());
    const std::vector<uint32_t> reverse_order_expected = {5, 4, 3, 6, 2, 1, 0};
    count = 0;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::ReverseLogTimeOrder;
    for (const auto& msgView : reader.readMessages(onProblem, options)) {
      REQUIRE(msgView.message.sequence == reverse_order_expected[count]);
      count++;
    }
    REQUIRE(count == reverse_order_expected.size());
  }
  SECTION("reads files with and without message indexes and a summary") {
    const bool noMessageIndex = GENERATE(false, true);
    const bool noSummary = GENERATE(false, true);
    struct CountingBuffer : Buffer {
      uint64_t readCalls = 0;
      uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override {
        ++readCalls;
        return Buffer::read(output, offset, size);
      }
    };
    CountingBuffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.compression = mcap::Compression::None;
    opts.noMessageIndex = noMessageIndex;
    opts.noSummary = noSummary;
    opts.chunkSize = 100;
    writer.open(buffer, opts);
    mcap::Channel channel1("topic1", "messageEncoding", 0);
    writer.addChannel(channel1);
    mcap::Channel channel2("topic2", "messageEncoding", 0);
    writer.addChannel(channel2);

    // Log times repeat and go backwards within a chunk. Even sequences are on topic1.
    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    const std::vector<mcap::Timestamp> logTimes = {3, 1, 2, 2, 6, 4, 5, 9, 7, 8, 8, 10};
    for (uint32_t i = 0; i < logTimes.size(); ++i) {
      WriteMsg(writer, i % 2 == 0 ? channel1.id : channel2.id, i, logTimes[i], 0, data);
    }
    writer.close();

    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    // A file without a summary is scanned for its chunks, which finds no message indexes.
    requireOk(reader.readSummary(noSummary ? mcap::ReadSummaryMethod::AllowFallbackScan
                                           : mcap::ReadSummaryMethod::NoFallbackScan));
    REQUIRE(reader.chunkIndexes().size() > 1);
    for (const auto& chunkIndex : reader.chunkIndexes()) {
      REQUIRE((chunkIndex.messageIndexLength == 0) == (noMessageIndex || noSummary));
    }

    const auto onProblem = [](const mcap::Status& status) {
      FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
    };
    const auto readSequences = [&](const mcap::ReadMessageOptions& options) {
      std::vector<uint32_t> sequences;
      for (const auto& msgView : reader.readMessages(onProblem, options)) {
        sequences.push_back(msgView.message.sequence);
      }
      return sequences;
    };

    mcap::ReadMessageOptions options;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    mcap::McapReader coldReader;
    requireOk(coldReader.open(buffer));
    REQUIRE(coldReader.chunkIndexes().empty());
    std::vector<uint32_t> coldSequences;
    for (const auto& msgView : coldReader.readMessages(onProblem, options)) {
      coldSequences.push_back(msgView.message.sequence);
    }
    REQUIRE(coldSequences == std::vector<uint32_t>{1, 2, 3, 0, 5, 6, 4, 8, 9, 10, 7, 11});
    REQUIRE(readSequences(options) == coldSequences);

    options.readOrder = mcap::ReadMessageOptions::ReadOrder::ReverseLogTimeOrder;
    REQUIRE(readSequences(options) == std::vector<uint32_t>{11, 7, 10, 9, 8, 4, 6, 5, 0, 3, 2, 1});

    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    options.topicFilter = [](std::string_view topic) {
      return topic == "topic2";
    };
    REQUIRE(readSequences(options) == std::vector<uint32_t>{1, 3, 5, 9, 7, 11});

    options.topicFilter = [](std::string_view topic) {
      return topic == "topic1";
    };
    REQUIRE(readSequences(options) == std::vector<uint32_t>{2, 0, 6, 4, 8, 10});

    options.topicFilter = nullptr;
    options.startingAt(4);
    options.endingAt(8);
    REQUIRE(readSequences(options) == std::vector<uint32_t>{5, 6, 4, 8, 9, 10});

    // A filter that selects no channel reads nothing from the file.
    options.topicFilter = [](std::string_view) {
      return false;
    };
    const uint64_t readCalls = buffer.readCalls;
    REQUIRE(readSequences(options).empty());
    REQUIRE(buffer.readCalls == readCalls);
  }

  SECTION("rejects a file without a summary that has messages outside of chunks") {
    Buffer buffer;

    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.compression = mcap::Compression::None;
    opts.noSummary = true;
    writer.open(buffer, opts);
    mcap::Channel channel("topic", "messageEncoding", 0);
    writer.addChannel(channel);
    WriteMsg(writer, channel.id, 0, 1, 0, {std::byte(1)});
    writer.close();

    // Insert a message record between the chunk and the Data End record.
    std::vector<std::byte> message(1 + 8 + 2 + 4 + 8 + 8);
    message[0] = std::byte(mcap::OpCode::Message);
    message[1] = std::byte(message.size() - 9);
    message[9] = std::byte(channel.id);
    message[15] = std::byte(2);  // log time
    const size_t dataEndAndFooterSize = (1 + 8 + 4) + (1 + 8 + 8 + 8 + 4) + sizeof(mcap::Magic);
    buffer.buffer.insert(buffer.buffer.end() - dataEndAndFooterSize, message.begin(),
                         message.end());

    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    std::vector<mcap::Status> problems;
    const auto onProblem = [&](const mcap::Status& status) {
      problems.push_back(status);
    };
    const auto readLogTimes = [&](mcap::ReadMessageOptions::ReadOrder readOrder,
                                  mcap::Timestamp startTime = 0) {
      mcap::ReadMessageOptions options;
      options.readOrder = readOrder;
      options.startingAt(startTime);
      std::vector<mcap::Timestamp> logTimes;
      for (const auto& msgView : reader.readMessages(onProblem, options)) {
        logTimes.push_back(msgView.message.logTime);
      }
      return logTimes;
    };

    REQUIRE(readLogTimes(mcap::ReadMessageOptions::ReadOrder::FileOrder) ==
            std::vector<mcap::Timestamp>{1, 2});
    REQUIRE(problems.empty());

    REQUIRE(readLogTimes(mcap::ReadMessageOptions::ReadOrder::LogTimeOrder).empty());
    REQUIRE(problems.size() == 1);
    REQUIRE(problems[0].code == mcap::StatusCode::NoMessageIndexesAvailable);

    // The read above scanned the file. Reads in file order still return every message.
    REQUIRE(readLogTimes(mcap::ReadMessageOptions::ReadOrder::FileOrder) ==
            std::vector<mcap::Timestamp>{1, 2});
    REQUIRE(problems.size() == 1);
    REQUIRE(reader.byteRange(0).second == buffer.size() - dataEndAndFooterSize);

    // The same holds for a time range that overlaps no chunk.
    REQUIRE(readLogTimes(mcap::ReadMessageOptions::ReadOrder::FileOrder, 2) ==
            std::vector<mcap::Timestamp>{2});
    REQUIRE(problems.size() == 1);
    REQUIRE(readLogTimes(mcap::ReadMessageOptions::ReadOrder::LogTimeOrder, 2).empty());
    REQUIRE(problems.size() == 2);
    REQUIRE(problems[1].code == mcap::StatusCode::NoMessageIndexesAvailable);
  }
}

TEST_CASE("MessageView::messageOffset is the same in every read order", "[reader]") {
  Buffer buffer;

  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.compression = mcap::Compression::None;
  opts.chunkSize = 200;
  writer.open(buffer, opts);
  mcap::Schema schema("schema", "schemaEncoding", "ab");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "messageEncoding", schema.id);
  writer.addChannel(channel);
  const std::vector<std::byte> data(50, std::byte(1));
  for (uint32_t i = 0; i < 10; ++i) {
    WriteMsg(writer, channel.id, i, i, i, data);
  }
  writer.close();

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  REQUIRE(reader.chunkIndexes().size() > 1);

  const auto onProblem = [](const mcap::Status& status) {
    FAIL("Status " + std::to_string((int)status.code) + ": " + status.message);
  };
  const auto readOffsets = [&](mcap::ReadMessageOptions::ReadOrder order) {
    mcap::ReadMessageOptions options;
    options.readOrder = order;
    std::vector<mcap::RecordOffset> offsets;
    for (const auto& msgView : reader.readMessages(onProblem, options)) {
      offsets.push_back(msgView.messageOffset);
    }
    return offsets;
  };

  const auto fileOrder = readOffsets(mcap::ReadMessageOptions::ReadOrder::FileOrder);
  const auto logTimeOrder = readOffsets(mcap::ReadMessageOptions::ReadOrder::LogTimeOrder);
  REQUIRE(fileOrder.size() == 10);
  REQUIRE(logTimeOrder.size() == 10);
  for (size_t i = 0; i < fileOrder.size(); ++i) {
    CAPTURE(i);
    REQUIRE(fileOrder[i].offset == logTimeOrder[i].offset);
    REQUIRE(fileOrder[i].chunkOffset == logTimeOrder[i].chunkOffset);
    if (i > 0) {
      REQUIRE(fileOrder[i - 1] < fileOrder[i]);
    }
  }
}

TEST_CASE("Time-ordered reads sort by log time, then by position in the file", "[reader]") {
  Buffer buffer;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("");
  opts.compression = mcap::Compression::None;
  opts.chunkSize = 500;
  writer.open(buffer, opts);
  mcap::Schema schema("schema", "schemaEncoding", "ab");
  writer.addSchema(schema);
  mcap::Channel channel("topic", "messageEncoding", schema.id);
  writer.addChannel(channel);

  // Log times repeat within and across chunks, and the chunks overlap.
  const std::vector<std::byte> data(50);
  std::mt19937 random(1);
  std::vector<std::pair<mcap::Timestamp, uint32_t>> expected;
  for (uint32_t i = 0; i < 1000; ++i) {
    const mcap::Timestamp logTime = (i + random() % 50) / 4;
    WriteMsg(writer, channel.id, i, logTime, logTime, data);
    expected.emplace_back(logTime, i);
  }
  writer.close();
  std::sort(expected.begin(), expected.end());

  mcap::ReadMessageOptions options;
  SECTION("forward") {
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
  }
  SECTION("reverse") {
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::ReverseLogTimeOrder;
    std::reverse(expected.begin(), expected.end());
  }

  mcap::McapReader reader;
  requireOk(reader.open(buffer));
  std::vector<std::pair<mcap::Timestamp, uint32_t>> messages;
  for (const auto& view : reader.readMessages(requireOk, options)) {
    messages.emplace_back(view.message.logTime, view.message.sequence);
  }
  REQUIRE(reader.chunkIndexes().size() > 50);
  REQUIRE(messages == expected);
}

TEST_CASE("FileReader reads into a buffer", "[reader]") {
  std::FILE* file = std::tmpfile();
  REQUIRE(file != nullptr);
  const std::string data = "0123456789";
  REQUIRE(std::fwrite(data.data(), 1, data.size(), file) == data.size());
  mcap::FileReader reader(file);
#if !defined MCAP_NO_THREADS && !defined _WIN32
  REQUIRE(reader.supportsConcurrentRead());
#else
  REQUIRE(!reader.supportsConcurrentRead());
#endif
  std::string output(4, ' ');
  const auto readInto = [&](uint64_t offset) {
    return reader.readInto(reinterpret_cast<std::byte*>(output.data()), offset, output.size());
  };
  std::byte* bytes = nullptr;
  REQUIRE(reader.read(&bytes, 2, 2) == 2);
  REQUIRE(readInto(5) == 4);
  REQUIRE(output == "5678");
  REQUIRE(readInto(8) == 2);
  REQUIRE(output.substr(0, 2) == "89");
  REQUIRE(readInto(10) == 0);
  // Reading into a buffer does not affect read().
  REQUIRE(reader.read(&bytes, 4, 2) == 2);
  REQUIRE(bytes[0] == std::byte('4'));
  std::fclose(file);
}

#ifndef MCAP_NO_THREADS
// Overwrites the previous read's bytes on every read, as IReadable allows, and checks that calls to
// read() stay on the thread that created it.
struct StrictReadable : mcap::IReadable {
  const std::vector<std::byte>& file;
  std::vector<std::byte> buffer;
  std::thread::id thread = std::this_thread::get_id();
  std::optional<mcap::ByteOffset> throwAt;
  bool concurrentRead;
  std::atomic<size_t> concurrentReads = 0;
  size_t reads = 0;
  std::atomic<bool> readOnOtherThread = false;
  std::atomic<bool> readIntoOnOtherThread = false;

  StrictReadable(const std::vector<std::byte>& file_, bool concurrentRead_)
      : file(file_)
      , concurrentRead(concurrentRead_) {}
  bool supportsConcurrentRead() const override {
    return concurrentRead;
  }
  uint64_t readInto(std::byte* output, uint64_t offset, uint64_t size) override {
    if (throwAt && offset <= *throwAt && *throwAt < offset + size) {
      throw std::runtime_error("read failed");
    }
    if (offset + size > file.size()) {
      return 0;
    }
    ++concurrentReads;
    if (std::this_thread::get_id() != thread) {
      readIntoOnOtherThread = true;
    }
    std::copy_n(file.begin() + offset, size, output);
    return size;
  }
  uint64_t size() const override {
    return file.size();
  }
  uint64_t read(std::byte** output, uint64_t offset, uint64_t size) override {
    if (std::this_thread::get_id() != thread) {
      readOnOtherThread = true;
      return 0;
    }
    if (throwAt && offset <= *throwAt && *throwAt < offset + size) {
      throw std::runtime_error("read failed");
    }
    ++reads;
    std::fill(buffer.begin(), buffer.end(), std::byte(0xff));
    if (offset + size > file.size()) {
      return 0;
    }
    buffer.assign(file.begin() + offset, file.begin() + offset + size);
    *output = buffer.data();
    return size;
  }
};

TEST_CASE("decompressionThreads does not change the result of a read", "[reader]") {
  using ReadOrder = mcap::ReadMessageOptions::ReadOrder;
  const auto compression =
    GENERATE(mcap::Compression::None, mcap::Compression::Lz4, mcap::Compression::Zstd);
  const auto order = GENERATE(ReadOrder::LogTimeOrder, ReadOrder::ReverseLogTimeOrder);
  const bool concurrentRead = GENERATE(false, true);

  Buffer file;
  mcap::McapWriter writer;
  mcap::McapWriterOptions writerOptions("");
  writerOptions.compression = compression;
  writerOptions.forceCompression = true;
  // Small chunks are loaded many at a time.
  writerOptions.chunkSize = GENERATE(1, 100000);
  writer.open(file, writerOptions);
  mcap::Schema schema("schema", "encoding", "data");
  writer.addSchema(schema);
  mcap::Channel a("a", "encoding", schema.id);
  mcap::Channel b("b", "encoding", schema.id);
  writer.addChannel(a);
  writer.addChannel(b);
  std::mt19937 random(1);
  std::vector<std::byte> data(2000);
  for (uint32_t i = 0; i < 2000; ++i) {
    // Chunks overlap, and several messages share each log time.
    const mcap::Timestamp logTime = (i + random() % 200) / 3;
    data[0] = std::byte(i);
    WriteMsg(writer, i % 2 ? a.id : b.id, i, logTime, logTime, data);
  }
  writer.close();

  struct Result {
    std::vector<uint32_t> sequences;
    std::vector<std::string> problems;
    std::string exception;
    bool operator==(const Result& other) const {
      return sequences == other.sequences && problems == other.problems &&
             exception == other.exception;
    }
  };
  std::optional<mcap::ByteOffset> throwAt;
  bool validateChunkCRCs = false;
  size_t stopAfter = std::numeric_limits<size_t>::max();
  size_t readsWithoutThreads = 0;
  bool validFile = false;
  const auto read = [&](uint32_t threads, bool filter) {
    StrictReadable source(file.buffer, concurrentRead);
    mcap::McapReader reader;
    requireOk(reader.open(source));
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
    source.throwAt = throwAt;
    source.reads = 0;
    mcap::ReadMessageOptions options;
    options.readOrder = order;
    options.decompressionThreads = threads;
    options.validateChunkCRCs = validateChunkCRCs;
    if (filter) {
      options.startingAt(100).endingBefore(400);
      options.topicFilter = [](std::string_view topic) {
        return topic == "a";
      };
    }
    Result result;
    const auto onProblem = [&](const mcap::Status& status) {
      result.problems.push_back(status.message);
    };
    try {
      for (const auto& view : reader.readMessages(onProblem, options)) {
        const auto sequence = view.message.sequence;
        if (view.message.data[0] != std::byte(sequence)) {
          result.problems.push_back("wrong data");
        }
        result.sequences.push_back(sequence);
        if (result.sequences.size() == stopAfter) {
          break;
        }
      }
    } catch (const std::exception& e) {
      result.exception = e.what();
    }
    REQUIRE(!source.readOnOtherThread);
    REQUIRE((source.concurrentReads > 0) == (concurrentRead && threads > 0));
    if (threads == 0) {
      readsWithoutThreads = source.reads;
    } else if (validFile) {
      // A chunk that the threads could not load would be read again.
      REQUIRE(source.reads == (concurrentRead ? 0 : readsWithoutThreads));
    }
    return result;
  };
  const auto requireSameResult = [&](bool filter) {
    const auto expected = read(0, filter);
    for (const uint32_t threads : {1, 3, 1000}) {
      REQUIRE(read(threads, filter) == expected);
    }
    return expected;
  };

  SECTION("valid file") {
    validFile = true;
    REQUIRE(requireSameResult(false).sequences.size() == 2000);
    REQUIRE(requireSameResult(true).sequences.size() > 100);
  }
  SECTION("iteration stopped early") {
    stopAfter = 10;
    REQUIRE(requireSameResult(false).sequences.size() == 10);
  }
  // The problem belongs to one chunk, so messages before it must still be read.
  mcap::McapReader indexReader;
  requireOk(indexReader.open(file));
  requireOk(indexReader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  const auto chunk = indexReader.chunkIndexes()[indexReader.chunkIndexes().size() / 2];
  SECTION("damaged chunk") {
    const auto recordsStart = chunk.chunkStartOffset + chunk.chunkLength - chunk.compressedSize;
    std::fill_n(file.buffer.begin() + recordsStart, 20, std::byte(0xff));
    const auto result = requireSameResult(false);
    REQUIRE(result.sequences.size() > 100);
    REQUIRE(result.problems.size() == 1);
  }
  SECTION("wrong chunk CRC") {
    // The CRC follows the opcode, length, two times and uncompressed size.
    file.buffer[chunk.chunkStartOffset + 1 + 8 + 8 + 8 + 8] ^= std::byte(1);
    REQUIRE(requireSameResult(false).sequences.size() == 2000);
    validateChunkCRCs = true;
    const auto result = requireSameResult(false);
    REQUIRE(result.sequences.size() > 100);
    REQUIRE(result.sequences.size() < 2000);
    REQUIRE(result.problems.size() == 1);
    REQUIRE(result.problems[0].find("invalid CRC") == 0);
    REQUIRE(result.problems[0].find(" in chunk at offset " +
                                    std::to_string(chunk.chunkStartOffset)) != std::string::npos);
  }
  SECTION("data source throws") {
    throwAt = chunk.chunkStartOffset;
    const auto result = requireSameResult(false);
    REQUIRE(result.sequences.size() > 100);
    REQUIRE(result.exception == "read failed");
  }
}

TEST_CASE("decompressionThreads load few chunks ahead if the chunk indexes are wrong", "[reader]") {
  Buffer file;
  mcap::McapWriter writer;
  mcap::McapWriterOptions writerOptions("");
  writerOptions.compression = mcap::Compression::None;
  writerOptions.chunkSize = 1;
  writer.open(file, writerOptions);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  const std::vector<std::byte> data(100000);
  for (uint32_t i = 0; i < 50; ++i) {
    WriteMsg(writer, channel.id, i, i, i, data);
  }
  writer.close();

  const auto countReads = [&] {
    StrictReadable source(file.buffer, false);
    mcap::McapReader reader;
    requireOk(reader.open(source));
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
    mcap::ReadMessageOptions options;
    options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
    options.decompressionThreads = 2;
    auto view = reader.readMessages(requireOk, options);
    REQUIRE(view.begin()->message.sequence == 0);
    return source.reads;
  };
  const size_t expected = countReads();

  // Set the last field, the uncompressed size, of all chunk indexes but the first to its maximum.
  mcap::McapReader reader;
  requireOk(reader.open(file));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  size_t chunkIndexes = 0;
  for (auto offset = reader.footer()->summaryStart; offset + 9 < file.buffer.size();) {
    const auto size = mcap::internal::ParseUint64(&file.buffer[offset + 1]);
    if (mcap::OpCode(file.buffer[offset]) == mcap::OpCode::Footer) {
      break;
    }
    offset += 9 + size;
    if (mcap::OpCode(file.buffer[offset - size - 9]) == mcap::OpCode::ChunkIndex &&
        ++chunkIndexes > 1) {
      std::fill_n(file.buffer.begin() + std::ptrdiff_t(offset) - 8, 8, std::byte(0xff));
    }
  }
  REQUIRE(chunkIndexes == 50);
  REQUIRE(countReads() == expected);
}

TEST_CASE("decompressionThreads do not use the data source after close()", "[reader]") {
  // A file opened by name is closed by close().
  const bool byName = GENERATE(false, true);
  const auto path = (std::filesystem::temp_directory_path() / "mcap_threads_test.mcap").string();
  Buffer file;
  mcap::McapWriter writer;
  mcap::McapWriterOptions writerOptions("");
  writerOptions.compression = mcap::Compression::None;
  writerOptions.chunkSize = 100000;
  writer.open(file, writerOptions);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  const std::vector<std::byte> data(100000);
  for (uint32_t i = 0; i < 100; ++i) {
    WriteMsg(writer, channel.id, i, i, i, data);
  }
  writer.close();
  if (byName) {
    std::ofstream(path, std::ios::binary)
      .write(reinterpret_cast<const char*>(file.buffer.data()), std::streamsize(file.size()));
  }

  mcap::ReadMessageOptions options;
  options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
  options.decompressionThreads = 4;
  for (int i = 0; i < 20; ++i) {
    auto source = std::make_unique<StrictReadable>(file.buffer, true);
    mcap::McapReader reader;
    requireOk(byName ? reader.open(path) : reader.open(*source));
    auto view = reader.readMessages(
      [](const mcap::Status& status) {
        requireOk(status);
      },
      options);
    auto it = view.begin();
    REQUIRE(it->message.sequence == 0);
    if (i == 0 && !byName) {
      // The threads read ahead without further calls.
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
      while (!source->readIntoOnOtherThread && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      REQUIRE(source->readIntoOnOtherThread);
    }
    reader.close();
    source.reset();
  }

  // The same if it is closed before the first message.
  mcap::McapReader reader;
  requireOk(reader.open(file));
  requireOk(reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan));
  mcap::IndexedMessageReader indexedReader(reader, options,
                                           [](const mcap::Message&, mcap::RecordOffset) {});
  reader.close();
  REQUIRE(!indexedReader.next());
  REQUIRE(indexedReader.status().code == mcap::StatusCode::NotOpen);
  std::filesystem::remove(path);
}

#else
TEST_CASE("decompressionThreads has no effect without thread support", "[reader]") {
  Buffer file;
  mcap::McapWriter writer;
  mcap::McapWriterOptions writerOptions("");
  writerOptions.compression = mcap::Compression::None;
  writerOptions.chunkSize = 1;
  writer.open(file, writerOptions);
  mcap::Channel channel("topic", "encoding", 0);
  writer.addChannel(channel);
  for (uint32_t i = 0; i < 10; ++i) {
    WriteMsg(writer, channel.id, i, i, i, {});
  }
  writer.close();

  mcap::McapReader reader;
  requireOk(reader.open(file));
  mcap::ReadMessageOptions options;
  options.readOrder = mcap::ReadMessageOptions::ReadOrder::LogTimeOrder;
  options.decompressionThreads = 2;
  uint32_t count = 0;
  for (const auto& view : reader.readMessages(requireOk, options)) {
    REQUIRE(view.message.sequence == count++);
  }
  REQUIRE(count == 10);
}
#endif

TEST_CASE("ReadJobQueue order", "[reader]") {
  SECTION("successive chunks with out-of-order timestamps") {
    mcap::internal::ReadJobQueue q(false);
    {
      mcap::internal::DecompressChunkJob chunk;
      chunk.messageStartTime = 100;
      chunk.messageEndTime = 200;
      chunk.chunkStartOffset = 1000;
      chunk.messageIndexEndOffset = 2000;
      q.push(chunk);
    }
    {
      mcap::internal::DecompressChunkJob chunk;
      chunk.messageStartTime = 0;
      chunk.messageEndTime = 100;
      chunk.chunkStartOffset = 2000;
      chunk.messageIndexEndOffset = 3000;
      q.push(chunk);
    }

    {
      REQUIRE(q.nextMessage() == nullptr);
      const auto result = q.popChunk();
      REQUIRE(result.messageStartTime == 0);
      REQUIRE(result.chunkStartOffset == 2000);
    }
    {
      REQUIRE(q.nextMessage() == nullptr);
      const auto result = q.popChunk();
      REQUIRE(result.messageStartTime == 100);
      REQUIRE(result.chunkStartOffset == 1000);
    }
  }
  SECTION("reverse time order: successive chunks with out-of-order timestamps") {
    mcap::internal::ReadJobQueue q(true);
    {
      mcap::internal::DecompressChunkJob chunk;
      chunk.messageStartTime = 100;
      chunk.messageEndTime = 200;
      chunk.chunkStartOffset = 1000;
      chunk.messageIndexEndOffset = 2000;
      q.push(chunk);
    }
    {
      mcap::internal::DecompressChunkJob chunk;
      chunk.messageStartTime = 0;
      chunk.messageEndTime = 100;
      chunk.chunkStartOffset = 2000;
      chunk.messageIndexEndOffset = 3000;
      q.push(chunk);
    }

    {
      REQUIRE(q.nextMessage() == nullptr);
      const auto result = q.popChunk();
      REQUIRE(result.messageStartTime == 100);
      REQUIRE(result.chunkStartOffset == 1000);
    }
    {
      REQUIRE(q.nextMessage() == nullptr);
      const auto result = q.popChunk();
      REQUIRE(result.messageStartTime == 0);
      REQUIRE(result.chunkStartOffset == 2000);
    }
  }
  SECTION("messages") {
    const bool reverse = GENERATE(false, true);
    mcap::internal::ReadJobQueue q(reverse);
    std::mt19937 random(1);
    std::vector<mcap::Timestamp> expected;
    const auto randomJob = [&] {
      mcap::internal::ReadMessageJob job{};
      job.timestamp = random() % 50;
      expected.push_back(job.timestamp);
      return job;
    };
    for (size_t i = 0; i < 20; ++i) {
      q.push(randomJob());
    }
    const auto takeExpected = [&] {
      const auto next = reverse ? std::max_element(expected.begin(), expected.end())
                                : std::min_element(expected.begin(), expected.end());
      REQUIRE(q.nextMessage()->timestamp == *next);
      expected.erase(next);
    };
    for (size_t i = 0; i < 200; ++i) {
      takeExpected();
      q.replaceMessage(randomJob());
    }
    while (q.len() > 0) {
      takeExpected();
      q.popMessage();
    }
    REQUIRE(expected.empty());
  }
}

TEST_CASE("RecordOffset equality operators", "[reader]") {
  SECTION("non-equal records outside chunk") {
    mcap::RecordOffset a(10);
    mcap::RecordOffset b(20);

    REQUIRE(a != b);
    REQUIRE(b != a);

    REQUIRE(a < b);
    REQUIRE(!(b < a));

    REQUIRE(a <= b);
    REQUIRE(!(b <= a));

    REQUIRE(!(a > b));
    REQUIRE(b > a);

    REQUIRE(!(a >= b));
    REQUIRE(b >= a);
  }

  SECTION("equal records outside chunk") {
    mcap::RecordOffset a(10);
    mcap::RecordOffset b(10);

    REQUIRE(a == b);
    REQUIRE(b == a);

    REQUIRE(!(a < b));
    REQUIRE(!(b < a));

    REQUIRE(a <= b);
    REQUIRE(b <= a);

    REQUIRE(!(a > b));
    REQUIRE(!(b > a));

    REQUIRE(a >= b);
    REQUIRE(b >= a);
  }

  SECTION("non-equal records in same chunk") {
    mcap::RecordOffset a(10, 30);
    mcap::RecordOffset b(20, 30);

    REQUIRE(a != b);
    REQUIRE(b != a);

    REQUIRE(a < b);
    REQUIRE(!(b < a));

    REQUIRE(a <= b);
    REQUIRE(!(b <= a));

    REQUIRE(!(a > b));
    REQUIRE(b > a);

    REQUIRE(!(a >= b));
    REQUIRE(b >= a);
  }

  SECTION("equal records inside chunk") {
    mcap::RecordOffset a(10, 30);
    mcap::RecordOffset b(10, 30);

    REQUIRE(a == b);
    REQUIRE(b == a);

    REQUIRE(!(a < b));
    REQUIRE(!(b < a));

    REQUIRE(a <= b);
    REQUIRE(b <= a);

    REQUIRE(!(a > b));
    REQUIRE(!(b > a));

    REQUIRE(a >= b);
    REQUIRE(b >= a);
  }

  SECTION("non-equal records in same chunk") {
    mcap::RecordOffset a(10, 30);
    mcap::RecordOffset b(20, 30);

    REQUIRE(a != b);
    REQUIRE(b != a);

    REQUIRE(a < b);
    REQUIRE(!(b < a));

    REQUIRE(a <= b);
    REQUIRE(!(b <= a));

    REQUIRE(!(a > b));
    REQUIRE(b > a);

    REQUIRE(!(a >= b));
    REQUIRE(b >= a);
  }

  SECTION("equally-offset records in different chunks") {
    mcap::RecordOffset a(10, 30);
    mcap::RecordOffset b(10, 40);

    REQUIRE(a != b);
    REQUIRE(b != a);

    REQUIRE(a < b);
    REQUIRE(!(b < a));

    REQUIRE(a <= b);
    REQUIRE(!(b <= a));

    REQUIRE(!(a > b));
    REQUIRE(b > a);

    REQUIRE(!(a >= b));
    REQUIRE(b >= a);
  }

  SECTION("oppositely-offset records in different chunks") {
    mcap::RecordOffset a(20, 30);
    mcap::RecordOffset b(10, 40);

    REQUIRE(a != b);
    REQUIRE(b != a);

    REQUIRE(a < b);
    REQUIRE(!(b < a));

    REQUIRE(a <= b);
    REQUIRE(!(b <= a));

    REQUIRE(!(a > b));
    REQUIRE(b > a);

    REQUIRE(!(a >= b));
    REQUIRE(b >= a);
  }

  SECTION("unchunked record before a chunk") {
    mcap::RecordOffset a(20);
    mcap::RecordOffset b(10, 30);

    REQUIRE(a != b);
    REQUIRE(b != a);

    REQUIRE(a < b);
    REQUIRE(!(b < a));

    REQUIRE(a <= b);
    REQUIRE(!(b <= a));

    REQUIRE(!(a > b));
    REQUIRE(b > a);

    REQUIRE(!(a >= b));
    REQUIRE(b >= a);
  }

  SECTION("unchunked record after a chunk") {
    mcap::RecordOffset a(40);
    mcap::RecordOffset b(10, 30);

    REQUIRE(a != b);
    REQUIRE(b != a);

    REQUIRE(!(a < b));
    REQUIRE(b < a);

    REQUIRE(!(a <= b));
    REQUIRE(b <= a);

    REQUIRE(a > b);
    REQUIRE(!(b > a));

    REQUIRE(a >= b);
    REQUIRE(!(b >= a));
  }

  SECTION("unchunked offset at the start of a chunk precedes the chunk's records") {
    // The reverse-order indexed reader keys a chunk's decompress job on the end of its message
    // indexes, which is the start offset of the next chunk. That plain offset must sort before
    // every record inside the next chunk, including one at chunk-relative offset 0.
    mcap::RecordOffset a(30);
    mcap::RecordOffset b(0, 30);
    mcap::RecordOffset c(10, 30);

    REQUIRE(a != b);
    REQUIRE(a != c);

    REQUIRE(a < b);
    REQUIRE(a < c);
    REQUIRE(!(b < a));
    REQUIRE(!(c < a));

    REQUIRE(a <= b);
    REQUIRE(!(b <= a));

    REQUIRE(!(a > b));
    REQUIRE(b > a);
    REQUIRE(c > a);

    REQUIRE(!(a >= b));
    REQUIRE(b >= a);
  }

  SECTION("operators describe a total order") {
    // Every pair of offsets, chunked or not, must be ordered by exactly one of <, ==, >, with the
    // remaining operators derived consistently. This is what std::push_heap and std::pop_heap
    // require of the indexed reader's job queue.
    const std::vector<mcap::RecordOffset> offsets = {
      mcap::RecordOffset(10),     mcap::RecordOffset(30),     mcap::RecordOffset(30),
      mcap::RecordOffset(40),     mcap::RecordOffset(0, 30),  mcap::RecordOffset(10, 30),
      mcap::RecordOffset(10, 30), mcap::RecordOffset(20, 30), mcap::RecordOffset(5, 40),
    };
    for (const auto& a : offsets) {
      for (const auto& b : offsets) {
        CAPTURE(a.offset, a.chunkOffset.value_or(0), a.chunkOffset.has_value());
        CAPTURE(b.offset, b.chunkOffset.value_or(0), b.chunkOffset.has_value());
        const int ordered = int(a < b) + int(a == b) + int(a > b);
        REQUIRE(ordered == 1);
        REQUIRE((a < b) == (b > a));
        REQUIRE((a == b) == (b == a));
        REQUIRE((a != b) == !(a == b));
        REQUIRE((a <= b) == !(a > b));
        REQUIRE((a >= b) == !(a < b));
        for (const auto& c : offsets) {
          if (a < b && b < c) {
            REQUIRE(a < c);
          }
        }
      }
    }
  }
}

TEST_CASE("parsing", "header") {
  SECTION("default library") {
    Buffer buffer;
    mcap::McapWriter writer;
    writer.open(buffer, mcap::McapWriterOptions("my-profile"));
    writer.close();

    mcap::McapReader reader;
    auto status = reader.open(buffer);
    requireOk(status);

    auto header = reader.header();
    REQUIRE(header != std::nullopt);

    REQUIRE(header->library == "mcap-cpp/" MCAP_LIBRARY_VERSION);
    REQUIRE(header->profile == "my-profile");
  }

  SECTION("custom library") {
    Buffer buffer;
    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("my-profile");
    opts.library = "my-library";
    writer.open(buffer, opts);
    writer.close();

    mcap::McapReader reader;
    auto status = reader.open(buffer);
    requireOk(status);

    auto header = reader.header();
    REQUIRE(header != std::nullopt);

    REQUIRE(header->library == "my-library");
    REQUIRE(header->profile == "my-profile");
  }
}

TEST_CASE("Schema isolation between files with noRepeatedSchemas=false", "[writer][reader]") {
  // First file with Schema1
  Buffer buffer1;
  mcap::McapWriter writer;
  mcap::McapWriterOptions opts("test");
  opts.noRepeatedSchemas = false;
  opts.noRepeatedChannels = false;
  writer.open(buffer1, opts);

  mcap::Schema schema1("Schema1", "encoding1", "schema1_data");
  writer.addSchema(schema1);
  mcap::Channel channel1("topic1", "msg_encoding1", schema1.id);
  writer.addChannel(channel1);
  mcap::Schema schema2("Schema2", "encoding2", "schema2_data");
  writer.addSchema(schema2);
  mcap::Channel channel2("topic2", "msg_encoding2", schema2.id);
  writer.addChannel(channel2);

  {
    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    WriteMsg(writer, channel1.id, 0, 1, 1, data);

    writer.close();
  }

  // Verify first file has all schemas and all channels, but only one message
  {
    mcap::McapReader reader;
    auto status = reader.open(buffer1);
    requireOk(status);

    status = reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan);
    requireOk(status);

    const auto maybeStats = reader.statistics();
    REQUIRE(maybeStats.has_value());
    const auto& stats = *maybeStats;
    REQUIRE(stats.messageCount == 1);
    REQUIRE(stats.schemaCount == 2);
    REQUIRE(stats.channelCount == 2);
    REQUIRE(stats.attachmentCount == 0);
    REQUIRE(stats.metadataCount == 0);
    REQUIRE(stats.channelMessageCounts.size() == 1);

    const auto& schemas = reader.schemas();
    REQUIRE(schemas.size() == 2);
    REQUIRE(std::find_if(schemas.begin(), schemas.end(), [](const auto& x) {
              return x.second->name == "Schema1";
            }) != schemas.end());
    REQUIRE(std::find_if(schemas.begin(), schemas.end(), [](const auto& x) {
              return x.second->name == "Schema2";
            }) != schemas.end());

    const auto& channels = reader.channels();
    REQUIRE(channels.size() == 2);
    REQUIRE(std::find_if(channels.begin(), channels.end(), [](const auto& x) {
              return x.second->topic == "topic1";
            }) != channels.end());
    REQUIRE(std::find_if(channels.begin(), channels.end(), [](const auto& x) {
              return x.second->topic == "topic2";
            }) != channels.end());

    reader.close();
  }

  // Second file with Schema2 - using same writer instance
  Buffer buffer2;
  {
    writer.open(buffer2, opts);

    std::vector<std::byte> data = {std::byte(4), std::byte(5), std::byte(6)};
    WriteMsg(writer, channel2.id, 0, 2, 2, data);

    writer.close();
  }

  // Verify second file has all schemas and all channels, but only one message
  {
    mcap::McapReader reader;
    auto status = reader.open(buffer2);
    requireOk(status);

    status = reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan);
    requireOk(status);

    const auto maybeStats = reader.statistics();
    REQUIRE(maybeStats.has_value());
    const auto& stats = *maybeStats;
    REQUIRE(stats.messageCount == 1);
    REQUIRE(stats.schemaCount == 2);
    REQUIRE(stats.channelCount == 2);
    REQUIRE(stats.attachmentCount == 0);
    REQUIRE(stats.metadataCount == 0);
    REQUIRE(stats.channelMessageCounts.size() == 1);

    const auto& schemas = reader.schemas();
    REQUIRE(schemas.size() == 2);
    REQUIRE(std::find_if(schemas.begin(), schemas.end(), [](const auto& x) {
              return x.second->name == "Schema1";
            }) != schemas.end());
    REQUIRE(std::find_if(schemas.begin(), schemas.end(), [](const auto& x) {
              return x.second->name == "Schema2";
            }) != schemas.end());

    const auto& channels = reader.channels();
    REQUIRE(channels.size() == 2);
    REQUIRE(std::find_if(channels.begin(), channels.end(), [](const auto& x) {
              return x.second->topic == "topic1";
            }) != channels.end());
    REQUIRE(std::find_if(channels.begin(), channels.end(), [](const auto& x) {
              return x.second->topic == "topic2";
            }) != channels.end());

    reader.close();
  }
}

TEST_CASE("FileReader works on files larger than 2GiB") {
  std::FILE* file = std::tmpfile();
#if defined _WIN32 || defined __CYGWIN__
  // Seeking past the end automatically makes sparse files on POSIX platforms if the filesystem
  // supports it, but Windows needs an ioctl. Without this, the test runs much slower.
  {
    HANDLE hFile = (HANDLE)_get_osfhandle(_fileno(file));
    REQUIRE(hFile != INVALID_HANDLE_VALUE);
    REQUIRE(DeviceIoControl(hFile, FSCTL_SET_SPARSE, nullptr, 0, nullptr, 0, nullptr, nullptr) ==
            TRUE);
  }
#endif
  // 2^30 + 2^30 = 2^31 > 2^31 - 1
  REQUIRE(std::fseek(file, 1L << 30L, SEEK_CUR) == 0);
  REQUIRE(std::fseek(file, 1L << 30L, SEEK_CUR) == 0);
  REQUIRE(std::fwrite("X", 1, 1, file) == 1);
  REQUIRE(std::ferror(file) == 0);
  std::rewind(file);
  auto reader = mcap::FileReader(file);
  REQUIRE(reader.size() == (1LL << 31LL) + 1);
  std::byte* output;
  REQUIRE(reader.read(&output, 1LL << 31LL, 1) == 1);
  REQUIRE((char)*output == 'X');
  REQUIRE(std::ferror(file) == 0);
  std::fclose(file);
}

TEST_CASE("Multiple empty channels and schemas are preserved", "[reader][writer]") {
  Buffer buffer;

  // Write
  {
    mcap::McapWriter writer;
    writer.open(buffer, mcap::McapWriterOptions("custom_profile"));

    mcap::Schema schema1("sensor_msgs/Imu", "ros2msg", "# IMU message definition");
    writer.addSchema(schema1);

    mcap::Schema schema2("geometry_msgs/Twist", "ros2msg", "# Twist message definition");
    writer.addSchema(schema2);

    mcap::Channel ch1("/imu/data", "cdr", schema1.id);
    writer.addChannel(ch1);

    mcap::Channel ch2("/cmd_vel", "cdr", schema2.id);
    writer.addChannel(ch2);

    // No messages written.
    writer.close();
  }

  // Read
  {
    mcap::McapReader reader;
    auto status = reader.open(buffer);
    REQUIRE(status.ok());

    status = reader.readSummary(mcap::ReadSummaryMethod::NoFallbackScan);
    REQUIRE(status.ok());

    const auto maybeStats = reader.statistics();
    REQUIRE(maybeStats.has_value());
    const auto& stats = *maybeStats;
    REQUIRE(stats.messageCount == 0);
    REQUIRE(stats.schemaCount == 2);
    REQUIRE(stats.channelCount == 2);
    REQUIRE(stats.attachmentCount == 0);
    REQUIRE(stats.metadataCount == 0);
    REQUIRE(stats.channelMessageCounts.size() == 0);

    // Verify schemas
    const auto& schemas = reader.schemas();
    REQUIRE(schemas.size() == 2);

    const auto& imu_schema = std::find_if(schemas.begin(), schemas.end(), [](const auto& x) {
      return x.second->name == "sensor_msgs/Imu";
    });
    REQUIRE(imu_schema != schemas.end());

    const auto& twist_schema = std::find_if(schemas.begin(), schemas.end(), [](const auto& x) {
      return x.second->name == "geometry_msgs/Twist";
    });
    REQUIRE(twist_schema != schemas.end());

    // Verify channels
    const auto& channels = reader.channels();
    REQUIRE(channels.size() == 2);

    const auto& imu_channel = std::find_if(channels.begin(), channels.end(), [](const auto& x) {
      return x.second->topic == "/imu/data";
    });
    REQUIRE(imu_channel != channels.end());

    const auto& cmd_vel_channel = std::find_if(channels.begin(), channels.end(), [](const auto& x) {
      return x.second->topic == "/cmd_vel";
    });
    REQUIRE(cmd_vel_channel != channels.end());

    reader.close();
  }
}

TEST_CASE("Linear reads check the trailing magic", "[reader]") {
  Buffer buffer;
  {
    mcap::McapWriter writer;
    mcap::McapWriterOptions opts("test");
    opts.compression = mcap::Compression::None;
    writer.open(buffer, opts);
    mcap::Schema schema("schema", "schemaEncoding", "ab");
    writer.addSchema(schema);
    mcap::Channel channel("topic", "messageEncoding", schema.id);
    writer.addChannel(channel);
    std::vector<std::byte> data = {std::byte(1), std::byte(2), std::byte(3)};
    WriteMsg(writer, channel.id, 0, 2, 1, data);
    writer.close();
  }

  // Reads every message in file order, collecting the problems reported along the way.
  const auto readAll = [](Buffer& source, std::vector<mcap::Status>& problems) {
    mcap::McapReader reader;
    requireOk(reader.open(source));
    size_t count = 0;
    const auto onProblem = [&](const mcap::Status& status) {
      problems.push_back(status);
    };
    for (const auto& msgView : reader.readMessages(onProblem)) {
      (void)msgView;
      ++count;
    }
    return count;
  };

  SECTION("an intact file reports nothing") {
    std::vector<mcap::Status> problems;
    REQUIRE(readAll(buffer, problems) == 1);
    REQUIRE(problems.empty());
  }

  SECTION("wrong trailing magic is reported after the last message") {
    buffer.buffer.back() = std::byte(0);
    std::vector<mcap::Status> problems;
    REQUIRE(readAll(buffer, problems) == 1);
    REQUIRE(problems.size() == 1);
    REQUIRE(problems[0].code == mcap::StatusCode::MagicMismatch);
  }

  SECTION("a file cut off in its footer is reported once, after the last message") {
    buffer.buffer.resize(buffer.buffer.size() - 20);
    std::vector<mcap::Status> problems;
    REQUIRE(readAll(buffer, problems) == 1);
    REQUIRE(problems.size() == 1);
    REQUIRE(problems[0].code == mcap::StatusCode::InvalidRecord);
  }

  SECTION("bytes after the trailing magic are reported after the last message") {
    buffer.buffer.push_back(std::byte(0));
    std::vector<mcap::Status> problems;
    REQUIRE(readAll(buffer, problems) == 1);
    REQUIRE(problems.size() == 1);
    REQUIRE(problems[0].code == mcap::StatusCode::InvalidFile);
  }

  SECTION("a file with no data section and wrong trailing magic is reported") {
    Buffer headerOnly;
    {
      mcap::McapWriter writer;
      mcap::McapWriterOptions opts("test");
      opts.noSummary = true;
      writer.open(headerOnly, opts);
      writer.close();
    }
    // Drop the Data End record that follows the header, leaving the reader nothing to iterate.
    const auto headerEnd = sizeof(mcap::Magic) + 9 +
                           mcap::internal::ParseUint64(&headerOnly.buffer[sizeof(mcap::Magic) + 1]);
    REQUIRE(headerOnly.buffer[headerEnd] == std::byte(mcap::OpCode::DataEnd));
    headerOnly.buffer.erase(headerOnly.buffer.begin() + headerEnd,
                            headerOnly.buffer.begin() + headerEnd + 9 + 4);
    headerOnly.buffer.back() = std::byte(0);
    std::vector<mcap::Status> problems;
    REQUIRE(readAll(headerOnly, problems) == 0);
    REQUIRE(problems.size() == 1);
    REQUIRE(problems[0].code == mcap::StatusCode::MagicMismatch);
  }

  SECTION("a read narrowed by the chunk index does not look at the end of the file") {
    // The summary is recovered by the fallback scan, so the caller has opted into a damaged file
    // and the read, like an indexed read, says nothing about its end.
    buffer.buffer.resize(buffer.buffer.size() - 20);
    mcap::McapReader reader;
    requireOk(reader.open(buffer));
    requireOk(reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan));
    std::vector<mcap::Status> problems;
    const auto onProblem = [&](const mcap::Status& status) {
      problems.push_back(status);
    };
    const auto countMessages = [&](mcap::Timestamp startTime, mcap::Timestamp endTime) {
      size_t count = 0;
      mcap::ReadMessageOptions options;
      options.startingAt(startTime).endingBefore(endTime);
      for (const auto& msgView : reader.readMessages(onProblem, options)) {
        (void)msgView;
        ++count;
      }
      return count;
    };
    // The only message is at log time 2.
    REQUIRE(countMessages(0, 10) == 1);
    REQUIRE(countMessages(10, 20) == 0);
    REQUIRE(problems.empty());
  }

  SECTION("a file cut off inside a record is reported once") {
    Buffer flat;
    WriteFlatFile(flat);
    flat.buffer.resize(FindRecord(flat, mcap::OpCode::Message) + 60);
    std::vector<mcap::Status> problems;
    REQUIRE(readAll(flat, problems) == 0);
    REQUIRE(problems.size() == 1);
    REQUIRE(problems[0].code == mcap::StatusCode::InvalidRecord);
  }

  SECTION("a file cut off at a record boundary is reported after the last message") {
    Buffer flat;
    WriteFlatFile(flat);
    flat.buffer.resize(FindRecord(flat, mcap::OpCode::DataEnd));
    std::vector<mcap::Status> problems;
    REQUIRE(readAll(flat, problems) == 1);
    REQUIRE(problems.size() == 1);
    REQUIRE(problems[0].code == mcap::StatusCode::InvalidFile);
    REQUIRE(problems[0].message.find("without a Footer record") != std::string::npos);
  }
}

TEST_CASE("TypedRecordReader::expectedEnd", "[reader]") {
  Buffer flat;
  WriteFlatFile(flat);

  // Reads every record in `source`, counting messages, and returns the final status.
  const auto readAll = [](Buffer& source, mcap::TypedRecordReader::ExpectedEnd expectedEnd,
                          size_t& messages) {
    mcap::TypedRecordReader reader{source, 0};
    reader.expectedEnd = expectedEnd;
    reader.onMessage = [&](const mcap::Message&, mcap::ByteOffset,
                           std::optional<mcap::ByteOffset>) {
      ++messages;
    };
    while (reader.next()) {
      if (!reader.status().ok()) {
        break;
      }
    }
    return reader.status();
  };

  SECTION("a fragment of records") {
    // The records between the header and the Data End, with no Footer or magic after them.
    Buffer fragment;
    const auto begin = flat.buffer.begin();
    fragment.buffer.assign(begin + FindRecord(flat, mcap::OpCode::Schema),
                           begin + FindRecord(flat, mcap::OpCode::DataEnd));

    SECTION("is reported by default") {
      size_t messages = 0;
      const auto status =
        readAll(fragment, mcap::TypedRecordReader::ExpectedEnd::Default, messages);
      REQUIRE(messages == 1);
      REQUIRE(status.code == mcap::StatusCode::InvalidFile);
      REQUIRE(status.message.find("without a Footer record") != std::string::npos);
    }

    SECTION("is accepted with AnyRecordBoundary") {
      size_t messages = 0;
      const auto status =
        readAll(fragment, mcap::TypedRecordReader::ExpectedEnd::AnyRecordBoundary, messages);
      REQUIRE(messages == 1);
      REQUIRE(status.ok());
    }
  }

  SECTION("FooterAndMagic checks a range narrower than the input") {
    // Reads [8, end) with FooterAndMagic and returns the final status.
    const auto readRange = [&](uint64_t end) {
      mcap::TypedRecordReader reader{flat, sizeof(mcap::Magic), end};
      reader.expectedEnd = mcap::TypedRecordReader::ExpectedEnd::FooterAndMagic;
      while (reader.next() && reader.status().ok()) {
      }
      return reader.status();
    };
    const uint64_t fileEnd = flat.buffer.size();
    flat.buffer.push_back(std::byte(0));  // a byte after the file, outside the range

    SECTION("a range ending with the magic is accepted") {
      REQUIRE(readRange(fileEnd).ok());
    }

    SECTION("a range ending inside the magic is reported") {
      const auto status = readRange(fileEnd - 1);
      REQUIRE(status.code == mcap::StatusCode::MagicMismatch);
      REQUIRE(status.message.find("7 bytes after the Footer record") != std::string::npos);
    }

    SECTION("a range continuing past the magic is reported") {
      const auto status = readRange(fileEnd + 1);
      REQUIRE(status.code == mcap::StatusCode::InvalidFile);
      REQUIRE(status.message.find("1 bytes after the trailing magic bytes") != std::string::npos);
    }
  }

  SECTION("a whole file with wrong trailing magic") {
    flat.buffer.back() = std::byte(0);
    // Reading from offset 8 skips the leading magic, as callers of this reader do.
    const auto readFile = [&](mcap::TypedRecordReader::ExpectedEnd expectedEnd) {
      mcap::TypedRecordReader reader{flat, sizeof(mcap::Magic)};
      reader.expectedEnd = expectedEnd;
      while (reader.next()) {
        if (!reader.status().ok()) {
          break;
        }
      }
      return reader.status();
    };

    SECTION("is reported by default") {
      REQUIRE(readFile(mcap::TypedRecordReader::ExpectedEnd::Default).code ==
              mcap::StatusCode::MagicMismatch);
    }

    SECTION("is accepted with AnyRecordBoundary") {
      REQUIRE(readFile(mcap::TypedRecordReader::ExpectedEnd::AnyRecordBoundary).ok());
    }
  }
}

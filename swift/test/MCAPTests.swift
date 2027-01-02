// swiftlint:disable force_cast

import CRC
import Foundation
import MCAP
import Testing

struct MCAPTests {
  @Test
  func defaultLibraryIdentifier() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start()
    await writer.end()

    let reader = MCAPStreamedReader()
    reader.append(buffer.data)
    let header = try reader.nextRecord() as! Header

    #expect(header.profile == "")
    #expect(header.library == mcapLibraryIdentifier)
    #expect(header.library.hasPrefix("mcap-swift/"))
  }

  @Test
  func empty() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "", profile: "")
    await writer.end()
    #expect(buffer.data.count == 286)
  }

  @Test
  func footerOffsetsAreZeroWithoutSummaryRecords() async throws {
    let buffer = Buffer()
    let options = MCAPWriter.Options(
      useStatistics: false,
      useChunks: false,
      repeatSchemas: false,
      repeatChannels: false
    )
    let writer = MCAPWriter(buffer, options)
    await writer.start()
    let channel = await writer.addChannel(schemaID: 0, topic: "topic", messageEncoding: "enc", metadata: [:])
    await writer.addMessage(Message(channelID: channel, sequence: 0, logTime: 1, publishTime: 1, data: Data()))
    await writer.end()

    let reader = MCAPStreamedReader()
    reader.append(buffer.data)
    var footer: Footer?
    while let record = try reader.nextRecord() {
      footer = record as? Footer
    }
    #expect(footer?.summaryStart == 0)
    #expect(footer?.summaryOffsetStart == 0)
  }

  @Test
  func validatesChunkCRC() async throws {
    var buffer = Data()
    buffer.append(mcapMagic)
    Header(profile: "", library: "").serialize(to: &buffer)
    Chunk(
      messageStartTime: 0,
      messageEndTime: 0,
      uncompressedSize: 0,
      uncompressedCRC: 12345,
      compression: "",
      records: Data([1, 2, 3])
    ).serialize(to: &buffer)
    DataEnd(dataSectionCRC: 0).serialize(to: &buffer)
    Footer(summaryStart: 0, summaryOffsetStart: 0, summaryCRC: 0).serialize(to: &buffer)

    let reader = MCAPStreamedReader()
    reader.append(buffer)
    let header = try reader.nextRecord() as! Header
    #expect(header.profile == "")
    #expect(header.library == "")
    let error = #expect(throws: MCAPReadError.self) { try reader.nextRecord() }
    #expect(error == MCAPReadError.invalidCRC(expected: 12345, actual: 1_438_416_925))
  }

  @Test(arguments: [("zstd", UInt64(32768)), ("lz4", UInt64(255))])
  func acceptsLargestPossibleUncompressedSize(compression: String, ratio: UInt64) throws {
    var buffer = Data()
    buffer.append(mcapMagic)
    Chunk(
      messageStartTime: 0,
      messageEndTime: 0,
      uncompressedSize: 100 * ratio,
      uncompressedCRC: 0,
      compression: compression,
      records: Data(repeating: 0, count: 100)
    ).serialize(to: &buffer)
    DataEnd(dataSectionCRC: 0).serialize(to: &buffer)

    let handlers: DecompressHandlers = [
      compression: { _, size in
        #expect(size == 100 * ratio)
        return Data()
      },
    ]
    let reader = MCAPStreamedReader(decompressHandlers: handlers)
    reader.append(buffer)
    #expect(try reader.nextRecord() is DataEnd)
  }

  @Test(arguments: ["zstd", "lz4"], [1 << 30, UInt64.max])
  func rejectsImpossibleUncompressedSize(compression: String, uncompressedSize: UInt64) throws {
    let records = Data(repeating: 0, count: 100)
    let buffer = Buffer()
    buffer.data.append(mcapMagic)
    Header(profile: "", library: "").serialize(to: &buffer.data)
    let chunkStartOffset = UInt64(buffer.data.count)
    Chunk(
      messageStartTime: 0,
      messageEndTime: 0,
      uncompressedSize: uncompressedSize,
      uncompressedCRC: 0,
      compression: compression,
      records: records
    ).serialize(to: &buffer.data)
    let chunkLength = UInt64(buffer.data.count) - chunkStartOffset
    DataEnd(dataSectionCRC: 0).serialize(to: &buffer.data)
    let summaryStart = UInt64(buffer.data.count)
    ChunkIndex(
      messageStartTime: 0,
      messageEndTime: 0,
      chunkStartOffset: chunkStartOffset,
      chunkLength: chunkLength,
      messageIndexOffsets: [:],
      messageIndexLength: 0,
      compression: compression,
      compressedSize: UInt64(records.count),
      uncompressedSize: uncompressedSize
    ).serialize(to: &buffer.data)
    Footer(summaryStart: summaryStart, summaryOffsetStart: 0, summaryCRC: 0).serialize(to: &buffer.data)
    buffer.data.append(mcapMagic)

    let expected = MCAPReadError.invalidUncompressedSize(compressedSize: 100, uncompressedSize: uncompressedSize)
    let handlers: DecompressHandlers = [
      compression: { _, _ in
        Issue.record("the decompress handler was called")
        return Data()
      },
    ]
    let streamedReader = MCAPStreamedReader(decompressHandlers: handlers)
    streamedReader.append(buffer.data)
    #expect(try streamedReader.nextRecord() is Header)
    #expect(throws: expected) { try streamedReader.nextRecord() }

    let messages = try MCAPRandomAccessReader(buffer, decompressHandlers: handlers).messageIterator()
    #expect(throws: expected) { try messages.next() }
  }

  /// Builds a file whose only chunk holds `chunkRecords`, then returns the opcodes the streamed reader emits.
  private func streamedOpcodes(chunkRecords: Data) throws -> [Opcode] {
    var buffer = Data()
    buffer.append(mcapMagic)
    Header(profile: "", library: "").serialize(to: &buffer)
    Chunk(
      messageStartTime: 0,
      messageEndTime: 0,
      uncompressedSize: UInt64(chunkRecords.count),
      uncompressedCRC: 0,
      compression: "",
      records: chunkRecords
    ).serialize(to: &buffer)
    DataEnd(dataSectionCRC: 0).serialize(to: &buffer)
    Footer(summaryStart: 0, summaryOffsetStart: 0, summaryCRC: 0).serialize(to: &buffer)
    buffer.append(mcapMagic)

    let reader = MCAPStreamedReader()
    reader.append(buffer)
    var opcodes: [Opcode] = []
    while let record = try reader.nextRecord() {
      opcodes.append(type(of: record).opcode)
    }
    return opcodes
  }

  /// A private record (opcode 0x80) with the given content, which readers skip.
  private func privateRecord(_ content: [UInt8]) -> Data {
    var data = Data([0x80])
    withUnsafeBytes(of: UInt64(content.count).littleEndian) { data.append(contentsOf: $0) }
    data.append(contentsOf: content)
    return data
  }

  @Test
  func readsEmptyChunk() throws {
    #expect(try streamedOpcodes(chunkRecords: Data()) == [.header, .dataEnd, .footer])
  }

  @Test
  func readsChunkEndingWithSkippedRecord() throws {
    var records = Data()
    Schema(id: 1, name: "Example", encoding: "c", data: Data([4, 5, 6])).serialize(to: &records)
    records.append(privateRecord([1, 2, 3]))
    #expect(try streamedOpcodes(chunkRecords: records) == [.header, .schema, .dataEnd, .footer])
  }

  @Test
  func readsChunkEndingWithEmptySkippedRecord() throws {
    var records = Data()
    Schema(id: 1, name: "Example", encoding: "c", data: Data([4, 5, 6])).serialize(to: &records)
    records.append(privateRecord([]))
    #expect(try streamedOpcodes(chunkRecords: records) == [.header, .schema, .dataEnd, .footer])
  }

  @Test
  func rejectsTruncatedRecordInChunk() throws {
    var records = Data()
    Schema(id: 1, name: "Example", encoding: "c", data: Data([4, 5, 6])).serialize(to: &records)
    records.append(contentsOf: [0x80, 5, 0])
    let error = #expect(throws: MCAPReadError.self) { try streamedOpcodes(chunkRecords: records) }
    #expect(error == MCAPReadError.extraneousDataInChunk(length: 3))
  }

  @Test
  func reportsTruncatedInputAfterEnd() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "", profile: "")
    let channel = await writer.addChannel(schemaID: 0, topic: "example", messageEncoding: "a", metadata: [:])
    await writer.addMessage(Message(channelID: channel, sequence: 0, logTime: 1, publishTime: 1, data: Data([1])))
    await writer.end()

    /// Reads every record, one byte at a time, then returns the error that `end()` leads to, if any.
    func errorAfterEnd(_ data: Data) throws -> MCAPReadError? {
      let reader = MCAPStreamedReader()
      for byte in data {
        reader.append(Data([byte]))
        while try reader.nextRecord() != nil {}
      }
      reader.end()
      func nextError() throws -> MCAPReadError? {
        do {
          #expect(try reader.nextRecord() == nil)
          return nil
        } catch let error as MCAPReadError {
          return error
        }
      }
      let error = try nextError()
      // Later calls give the same result.
      #expect(try nextError() == error)
      return error
    }

    #expect(try errorAfterEnd(buffer.data) == nil)
    for length in 0 ..< buffer.data.count {
      guard case .unexpectedEndOfInput = try errorAfterEnd(buffer.data.prefix(length)) else {
        Issue.record("no error for a file cut off at \(length) bytes")
        continue
      }
    }
    // Nothing may follow the trailing magic bytes, and it is not read as a record.
    var extraRecord = buffer.data
    Header(profile: "", library: "").serialize(to: &extraRecord)
    #expect(
      try errorAfterEnd(extraRecord) ==
        .extraneousDataAfterMagic(length: extraRecord.count - buffer.data.count)
    )
    // The trailing magic bytes are all that remains after the Footer.
    #expect(try errorAfterEnd(buffer.data.dropLast(3)) == .unexpectedEndOfInput(bytesRemaining: 5))

    var badMagic = buffer.data
    badMagic[badMagic.count - 1] = 0
    #expect(try errorAfterEnd(badMagic) == .invalidMagic(actual: Array(badMagic.suffix(8))))
  }

  @Test
  func returnsReceivedRecordsAfterEnd() throws {
    var data = mcapMagic
    Header(profile: "", library: "").serialize(to: &data)
    let reader = MCAPStreamedReader()
    reader.append(data)
    reader.end()
    #expect(try reader.nextRecord() is Header)
    #expect(throws: MCAPReadError.unexpectedEndOfInput(bytesRemaining: 0)) { try reader.nextRecord() }
  }

  @Test
  func writesSchemasAndChannelsWhenLastChunkHasNoMessages() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer, MCAPWriter.Options(repeatSchemas: false, repeatChannels: false, chunkSize: 1))
    await writer.start(library: "", profile: "")
    let schema = await writer.addSchema(name: "Example", encoding: "c", data: Data([4, 5, 6]))
    let channel = await writer.addChannel(schemaID: schema, topic: "example", messageEncoding: "a", metadata: [:])
    await writer.addMessage(Message(channelID: channel, sequence: 0, logTime: 1, publishTime: 1, data: Data([1])))
    // The message above filled the chunk, so no later chunk holds these.
    let lateSchema = await writer.addSchema(name: "Late", encoding: "c", data: Data())
    _ = await writer.addChannel(schemaID: lateSchema, topic: "late", messageEncoding: "a", metadata: [:])
    await writer.end()

    let reader = MCAPStreamedReader()
    reader.append(buffer.data)
    var topics: [String] = []
    var schemaNames: [String] = []
    while let record = try reader.nextRecord() {
      if let channel = record as? Channel { topics.append(channel.topic) }
      if let schema = record as? Schema { schemaNames.append(schema.name) }
    }
    #expect(topics == ["example", "late"])
    #expect(schemaNames == ["Example", "Late"])
  }

  @Test
  func rejectsRecordLengthBeyondBuffer() throws {
    var data = Data()
    Message(channelID: 1, sequence: 2, logTime: 3, publishTime: 4, data: Data([5, 6])).serialize(to: &data)

    #expect(throws: MCAPReadError.readBeyondBounds(offset: UInt64(data.count), length: 1)) {
      try Message.deserializing(from: data, at: data.count)
    }

    // Bytes 1 through 8 hold the record length.
    data[1] = 0xFF
    #expect(throws: MCAPReadError.readBeyondBounds(offset: 9, length: 255)) {
      try Message.deserializing(from: data)
    }

    data.replaceSubrange(1 ..< 9, with: repeatElement(0xFF, count: 8))
    #expect(throws: MCAPReadError.readBeyondBounds(offset: 9, length: .max)) {
      try Message.deserializing(from: data)
    }
    let reader = MCAPStreamedReader()
    reader.append(mcapMagic + data)
    #expect(try reader.nextRecord() == nil)
  }

  @Test
  func rejectsMapLengthBeyondBuffer() throws {
    var data = Data()
    Channel(id: 1, schemaID: 0, topic: "", messageEncoding: "", metadata: ["a": "b"]).serializeFields(to: &data)
    // The metadata byte length follows the id, schema id, and two empty strings.
    data[12] = 0xFF
    #expect(throws: MCAPReadError.dataLengthBeyondBounds) {
      try Channel.deserializingFields(from: data)
    }
  }
}

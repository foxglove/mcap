import CRC
import Foundation
import MCAP
import Testing

extension MCAPRandomAccessReader.MessageIterator {
  func readAll() throws -> [Message] {
    var messages: [Message] = []
    while let message = try next() {
      messages.append(message)
    }
    return messages
  }
}

extension Message: @retroactive Equatable {
  // swiftlint:disable:next large_tuple
  var comparisonFields: (ChannelID, UInt32, Timestamp, Timestamp, Data) {
    (channelID, sequence, logTime, publishTime, data)
  }

  public static func == (lhs: Message, rhs: Message) -> Bool {
    lhs.comparisonFields == rhs.comparisonFields
  }
}

struct MCAPRandomAccessReaderTests {
  @Test
  func readsLogTimeOrder() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "lib", profile: "prof")

    let chan = await writer.addChannel(schemaID: 0, topic: "topic", messageEncoding: "enc", metadata: ["foo": "bar"])

    let message1 = Message(channelID: chan, sequence: 0, logTime: 2, publishTime: 1, data: Data([3, 4, 5]))
    let message2 = Message(channelID: chan, sequence: 0, logTime: 4, publishTime: 3, data: Data([3, 4, 5, 6]))

    await writer.addMessage(message2)
    await writer.addMessage(message1)

    await writer.end()

    let reader = try MCAPRandomAccessReader(buffer)
    let iterator = reader.messageIterator()
    let messages = try iterator.readAll()

    #expect(messages == [message1, message2])
  }

  @Test
  func readsChunksWithoutMessageIndexes() async throws {
    let buffer = Buffer()
    // The small chunk size splits the messages across several chunks.
    let writer = MCAPWriter(buffer, MCAPWriter.Options(useMessageIndex: false, chunkSize: 100))
    await writer.start(library: "lib", profile: "prof")

    let chan1 = await writer.addChannel(schemaID: 0, topic: "topic1", messageEncoding: "enc", metadata: [:])
    let chan2 = await writer.addChannel(schemaID: 0, topic: "topic2", messageEncoding: "enc", metadata: [:])

    let message1 = Message(channelID: chan1, sequence: 0, logTime: 1, publishTime: 1, data: Data([3, 4, 5]))
    let message2 = Message(channelID: chan2, sequence: 0, logTime: 2, publishTime: 2, data: Data([3, 4, 5]))
    let message3 = Message(channelID: chan1, sequence: 0, logTime: 3, publishTime: 3, data: Data([3, 4, 5]))
    let message4 = Message(channelID: chan2, sequence: 0, logTime: 4, publishTime: 4, data: Data([3, 4, 5]))
    let message5 = Message(channelID: chan1, sequence: 0, logTime: 5, publishTime: 5, data: Data([3, 4, 5]))

    // Written out of log time order, both within a chunk and across chunks.
    for message in [message3, message5, message2, message4, message1] {
      await writer.addMessage(message)
    }

    await writer.end()

    let reader = try MCAPRandomAccessReader(buffer)
    #expect(reader.chunkIndexes.count > 1)
    #expect(reader.chunkIndexes.map(\.messageIndexOffsets.count).allSatisfy { $0 == 0 })

    #expect(try reader.messageIterator().readAll() == [message1, message2, message3, message4, message5])
    #expect(try reader.messageIterator(topics: ["topic1"]).readAll() == [message1, message3, message5])
    #expect(try reader.messageIterator(topics: ["topic2"]).readAll() == [message2, message4])
    #expect(try reader.messageIterator(topics: ["topic3"]).readAll() == [])
    #expect(try reader.messageIterator(startTime: 3).readAll() == [message3, message4, message5])
    #expect(try reader.messageIterator(topics: ["topic2"], startTime: 3).readAll() == [message4])
    #expect(try reader.messageIterator(startTime: 6).readAll() == [])
  }

  @Test
  func readsChunkWithZeroMessageIndexLength() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "lib", profile: "prof")
    let chan = await writer.addChannel(schemaID: 0, topic: "topic", messageEncoding: "enc", metadata: [:])
    let message = Message(channelID: chan, sequence: 0, logTime: 1, publishTime: 1, data: Data([3, 4, 5]))
    await writer.addMessage(message)
    await writer.end()

    // Keep the chunk's message index offset, but declare that its Message Index records have no length.
    var chunkIndex = try #require(try MCAPRandomAccessReader(buffer).chunkIndexes.first)
    var original = Data()
    chunkIndex.serialize(to: &original)
    chunkIndex.messageIndexLength = 0
    var modified = Data()
    chunkIndex.serialize(to: &modified)
    let range = try #require(buffer.data.range(of: original))
    buffer.data.replaceSubrange(range, with: modified)
    // Zero the summary CRC, which is before the trailing magic, so that the reader does not validate the change.
    let crcOffset = buffer.data.count - mcapMagic.count - 4
    buffer.data.replaceSubrange(crcOffset ..< crcOffset + 4, with: repeatElement(0, count: 4))

    #expect(try MCAPRandomAccessReader(buffer).messageIterator().readAll() == [message])
  }

  @Test
  func doesNotReadChunksWhenNoChannelMatches() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(
      buffer,
      MCAPWriter.Options(useMessageIndex: false, compressChunk: { ("unsupported", $0) })
    )
    await writer.start(library: "lib", profile: "prof")
    let chan = await writer.addChannel(schemaID: 0, topic: "topic", messageEncoding: "enc", metadata: [:])
    await writer.addMessage(Message(channelID: chan, sequence: 0, logTime: 1, publishTime: 1, data: Data()))
    await writer.end()

    // Reading the chunk would throw, because there is no handler for its compression.
    let reader = try MCAPRandomAccessReader(buffer)
    #expect(try reader.messageIterator(topics: ["other"]).readAll() == [])
    #expect(throws: MCAPReadError.unsupportedCompression("unsupported")) {
      try reader.messageIterator(topics: ["topic"]).readAll()
    }
  }

  @Test(arguments: [true, false])
  func throwsWhenMessagesAreNotIndexed(hasMessage: Bool) async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer, MCAPWriter.Options(useChunks: false))
    await writer.start(library: "lib", profile: "prof")
    let chan = await writer.addChannel(schemaID: 0, topic: "topic", messageEncoding: "enc", metadata: [:])
    if hasMessage {
      await writer.addMessage(Message(channelID: chan, sequence: 0, logTime: 1, publishTime: 1, data: Data()))
    }
    await writer.end()

    let iterator = try MCAPRandomAccessReader(buffer).messageIterator()
    if hasMessage {
      #expect(throws: MCAPReadError.missingSummary) { try iterator.next() }
    } else {
      #expect(try iterator.next() == nil)
    }
  }

  @Test
  func rejectsRecordLengthBeyondChunkWithoutMessageIndexes() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer, MCAPWriter.Options(useMessageIndex: false))
    await writer.start(library: "lib", profile: "prof")
    let chan = await writer.addChannel(schemaID: 0, topic: "topic", messageEncoding: "enc", metadata: [:])
    await writer.addMessage(Message(channelID: chan, sequence: 0, logTime: 1, publishTime: 1, data: Data([3, 4, 5])))
    await writer.end()

    let chunkIndex = try #require(try MCAPRandomAccessReader(buffer).chunkIndexes.first)
    let chunkStart = Int(chunkIndex.chunkStartOffset)
    let chunkEnd = chunkStart + Int(chunkIndex.chunkLength)

    // Zero the chunk CRC, which follows the opcode, record length, start time, end time, and uncompressed size,
    // so that the reader does not validate the modified records.
    let crcOffset = chunkStart + 1 + 8 + 8 + 8 + 8
    buffer.data.replaceSubrange(crcOffset ..< crcOffset + 4, with: repeatElement(0, count: 4))

    // The message is the last record in the uncompressed chunk. Declare it longer than the chunk.
    let messageFieldsLength = 2 + 4 + 8 + 8 + 3
    let lengthOffset = chunkEnd - messageFieldsLength - 8
    #expect(buffer.data[lengthOffset - 1] == Opcode.message.rawValue)
    let declaredLength = UInt64(1 << 20)
    withUnsafeBytes(of: declaredLength.littleEndian) {
      buffer.data.replaceSubrange(lengthOffset ..< lengthOffset + 8, with: $0)
    }

    let reader = try MCAPRandomAccessReader(buffer)
    #expect(
      throws: MCAPReadError.readBeyondBounds(
        offset: chunkIndex.uncompressedSize - UInt64(messageFieldsLength),
        length: declaredLength
      )
    ) {
      try reader.messageIterator().readAll()
    }
  }

  @Test
  func filtersTopics() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "lib", profile: "prof")

    let chan1 = await writer.addChannel(schemaID: 0, topic: "topic1", messageEncoding: "enc", metadata: ["foo": "bar"])
    let chan2 = await writer.addChannel(schemaID: 0, topic: "topic2", messageEncoding: "enc", metadata: ["foo": "bar"])

    let message1 = Message(channelID: chan1, sequence: 0, logTime: 2, publishTime: 1, data: Data([3, 4, 5]))
    let message2 = Message(channelID: chan2, sequence: 0, logTime: 4, publishTime: 3, data: Data([3, 4, 5, 6]))

    await writer.addMessage(message1)
    await writer.addMessage(message2)

    await writer.end()

    let reader = try MCAPRandomAccessReader(buffer)

    #expect(try reader.messageIterator().readAll() == [message1, message2])
    #expect(try reader.messageIterator(topics: ["topic1"]).readAll() == [message1])
    #expect(try reader.messageIterator(topics: ["topic2"]).readAll() == [message2])
  }

  @Test
  func readsEqualLogTimesInFileOrder() throws {
    let chanA = Channel(id: 0, schemaID: 0, topic: "a", messageEncoding: "enc", metadata: [:])
    let chanB = Channel(id: 1, schemaID: 0, topic: "b", messageEncoding: "enc", metadata: [:])
    // Two channels take turns in one chunk, and the messages have only two distinct log times.
    let channelsAndLogTimes: [(ChannelID, Timestamp)] = [
      (chanA.id, 1), (chanB.id, 1), (chanA.id, 1), (chanB.id, 1), (chanB.id, 2), (chanA.id, 2),
    ]
    let messages = channelsAndLogTimes.enumerated().map {
      Message(channelID: $1.0, sequence: UInt32($0), logTime: $1.1, publishTime: $1.1, data: Data())
    }

    var chunkRecords = Data()
    chanA.serialize(to: &chunkRecords)
    chanB.serialize(to: &chunkRecords)
    var messageIndexA = MessageIndex(channelID: chanA.id, records: [])
    var messageIndexB = MessageIndex(channelID: chanB.id, records: [])
    for message in messages {
      let record = (logTime: message.logTime, offset: UInt64(chunkRecords.count))
      if message.channelID == chanA.id {
        messageIndexA.records.append(record)
      } else {
        messageIndexB.records.append(record)
      }
      message.serialize(to: &chunkRecords)
    }
    // The entries of a Message Index record can be in any order.
    messageIndexA.records.reverse()

    // The writer is not used here, so that the Message Index records are in a known order: by channel,
    // which is not the order of the messages.
    let buffer = Buffer()
    buffer.data.append(mcapMagic)
    Header(profile: "", library: "").serialize(to: &buffer.data)
    let chunkStartOffset = UInt64(buffer.data.count)
    Chunk(
      messageStartTime: 1,
      messageEndTime: 2,
      uncompressedSize: UInt64(chunkRecords.count),
      uncompressedCRC: 0,
      compression: "",
      records: chunkRecords
    ).serialize(to: &buffer.data)
    let chunkLength = UInt64(buffer.data.count) - chunkStartOffset
    let messageIndexOffsetA = UInt64(buffer.data.count)
    messageIndexA.serialize(to: &buffer.data)
    let messageIndexOffsetB = UInt64(buffer.data.count)
    messageIndexB.serialize(to: &buffer.data)
    let messageIndexLength = UInt64(buffer.data.count) - messageIndexOffsetA
    DataEnd(dataSectionCRC: 0).serialize(to: &buffer.data)
    let summaryStart = UInt64(buffer.data.count)
    chanA.serialize(to: &buffer.data)
    chanB.serialize(to: &buffer.data)
    ChunkIndex(
      messageStartTime: 1,
      messageEndTime: 2,
      chunkStartOffset: chunkStartOffset,
      chunkLength: chunkLength,
      messageIndexOffsets: [chanA.id: messageIndexOffsetA, chanB.id: messageIndexOffsetB],
      messageIndexLength: messageIndexLength,
      compression: "",
      compressedSize: UInt64(chunkRecords.count),
      uncompressedSize: UInt64(chunkRecords.count)
    ).serialize(to: &buffer.data)
    Footer(summaryStart: summaryStart, summaryOffsetStart: 0, summaryCRC: 0).serialize(to: &buffer.data)
    buffer.data.append(mcapMagic)

    let reader = try MCAPRandomAccessReader(buffer)
    #expect(try reader.messageIterator().readAll() == messages)
    #expect(try reader.messageIterator(startTime: 2).readAll() == Array(messages[4...]))
  }

  @Test(arguments: [true, false])
  func rejectsTopicFilterWhenSummaryIsMissingAChannel(useMessageIndex: Bool) async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer, .init(useMessageIndex: useMessageIndex, chunkSize: 1))
    await writer.start(library: "lib", profile: "prof")
    let missing = await writer.addChannel(schemaID: 0, topic: "a", messageEncoding: "enc", metadata: [:])
    let known = await writer.addChannel(schemaID: 0, topic: "b", messageEncoding: "enc", metadata: [:])
    let messages = [(known, 1), (known, 2), (missing, 3)].map {
      Message(channelID: $0.0, sequence: 0, logTime: $0.1, publishTime: 0, data: Data())
    }
    for message in messages {
      await writer.addMessage(message)
    }
    await writer.end()

    // Give the Channel record in the summary an unknown opcode, and clear the summary CRC. The two records
    // have the same length, and can be in either order.
    let channels = try #require(MCAPRandomAccessReader(buffer).summaryOffsetsByOpcode[Opcode.channel.rawValue])
    let firstID = ChannelID(buffer.data[Int(channels.groupStart) + 9])
    buffer.data[Int(channels.groupStart + (firstID == missing ? 0 : channels.groupLength / 2))] = 0x80
    let crcEnd = buffer.data.count - mcapMagic.count
    buffer.data.replaceSubrange(crcEnd - 4 ..< crcEnd, with: [0, 0, 0, 0])

    let reader = try MCAPRandomAccessReader(buffer)
    #expect(Array(reader.channelsById.keys) == [known])
    #expect(throws: MCAPReadError.missingChannelInSummary(missing)) {
      try reader.messageIterator(topics: ["b"]).readAll()
    }
    // These reads do not depend on the topic of the missing channel.
    #expect(try reader.messageIterator().readAll() == messages)
    #expect(try reader.messageIterator(topics: ["b"], endTime: 2).readAll() == Array(messages[..<2]))
    #expect(try reader.messageIterator(topics: []).readAll() == [])
    if useMessageIndex {
      #expect(throws: MCAPReadError.missingChannelInSummary(missing)) {
        try reader.messageIterator(topics: ["a"]).readAll()
      }
    }
  }

  @Test
  func filtersByTime() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "lib", profile: "prof")

    let chan1 = await writer.addChannel(schemaID: 0, topic: "topic1", messageEncoding: "enc", metadata: ["foo": "bar"])
    let chan2 = await writer.addChannel(schemaID: 0, topic: "topic2", messageEncoding: "enc", metadata: ["foo": "bar"])

    let message1 = Message(channelID: chan1, sequence: 0, logTime: 2, publishTime: 1, data: Data([3, 4, 5]))
    let message2 = Message(channelID: chan2, sequence: 0, logTime: 4, publishTime: 3, data: Data([3, 4, 5, 6]))

    await writer.addMessage(message1)
    await writer.addMessage(message2)

    await writer.end()

    let reader = try MCAPRandomAccessReader(buffer)

    #expect(try reader.messageIterator().readAll() == [message1, message2])
    #expect(try reader.messageIterator(startTime: 1).readAll() == [message1, message2])
    #expect(try reader.messageIterator(startTime: 2).readAll() == [message1, message2])
    #expect(try reader.messageIterator(startTime: 3).readAll() == [message2])
    #expect(try reader.messageIterator(startTime: 4).readAll() == [message2])
    #expect(try reader.messageIterator(startTime: 5).readAll() == [])

    #expect(try reader.messageIterator(endTime: 1).readAll() == [])
    #expect(try reader.messageIterator(endTime: 2).readAll() == [message1])
    #expect(try reader.messageIterator(endTime: 3).readAll() == [message1])
    #expect(try reader.messageIterator(endTime: 4).readAll() == [message1, message2])
    #expect(try reader.messageIterator(endTime: 5).readAll() == [message1, message2])

    #expect(try reader.messageIterator(startTime: 1, endTime: 1).readAll() == [])
    #expect(try reader.messageIterator(startTime: 1, endTime: 2).readAll() == [message1])
    #expect(try reader.messageIterator(startTime: 1, endTime: 3).readAll() == [message1])
    #expect(try reader.messageIterator(startTime: 1, endTime: 4).readAll() == [message1, message2])
    #expect(try reader.messageIterator(startTime: 1, endTime: 5).readAll() == [message1, message2])

    #expect(try reader.messageIterator(startTime: 2, endTime: 2).readAll() == [message1])
    #expect(try reader.messageIterator(startTime: 2, endTime: 3).readAll() == [message1])
    #expect(try reader.messageIterator(startTime: 2, endTime: 4).readAll() == [message1, message2])
    #expect(try reader.messageIterator(startTime: 2, endTime: 5).readAll() == [message1, message2])

    #expect(try reader.messageIterator(startTime: 3, endTime: 3).readAll() == [])
    #expect(try reader.messageIterator(startTime: 3, endTime: 4).readAll() == [message2])
    #expect(try reader.messageIterator(startTime: 3, endTime: 5).readAll() == [message2])

    #expect(try reader.messageIterator(startTime: 4, endTime: 4).readAll() == [message2])
    #expect(try reader.messageIterator(startTime: 4, endTime: 5).readAll() == [message2])

    #expect(try reader.messageIterator(startTime: 5, endTime: 5).readAll() == [])
  }

  @Test
  func filtersByTimeWithinChannel() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "lib", profile: "prof")

    // Several messages on one channel share a chunk, and so a Message Index record.
    let chan = await writer.addChannel(schemaID: 0, topic: "topic", messageEncoding: "enc", metadata: [:])
    let messages = (1 ... 5).map {
      Message(channelID: chan, sequence: $0, logTime: Timestamp($0), publishTime: Timestamp($0), data: Data([3, 4, 5]))
    }
    for message in messages {
      await writer.addMessage(message)
    }

    await writer.end()

    let reader = try MCAPRandomAccessReader(buffer)
    #expect(reader.chunkIndexes.count == 1)

    #expect(try reader.messageIterator().readAll() == messages)

    #expect(try reader.messageIterator(endTime: 0).readAll() == [])
    #expect(try reader.messageIterator(endTime: 1).readAll() == Array(messages[..<1]))
    #expect(try reader.messageIterator(endTime: 3).readAll() == Array(messages[..<3]))
    #expect(try reader.messageIterator(endTime: 5).readAll() == messages)
    #expect(try reader.messageIterator(endTime: 6).readAll() == messages)

    #expect(try reader.messageIterator(startTime: 2, endTime: 4).readAll() == Array(messages[1 ..< 4]))
    #expect(try reader.messageIterator(startTime: 3, endTime: 3).readAll() == [messages[2]])
    #expect(try reader.messageIterator(startTime: 4, endTime: 9).readAll() == Array(messages[3...]))
    #expect(try reader.messageIterator(startTime: 6, endTime: 9).readAll() == [])
  }

  @Test
  func rejectsMessageLengthBeyondChunk() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "lib", profile: "prof")
    let chan = await writer.addChannel(schemaID: 0, topic: "topic", messageEncoding: "enc", metadata: [:])
    await writer.addMessage(Message(channelID: chan, sequence: 0, logTime: 1, publishTime: 1, data: Data([3, 4, 5])))
    await writer.end()

    let chunkIndex = try #require(try MCAPRandomAccessReader(buffer).chunkIndexes.first)
    let chunkStart = Int(chunkIndex.chunkStartOffset)
    let chunkEnd = chunkStart + Int(chunkIndex.chunkLength)

    // Zero the chunk CRC, which follows the opcode, record length, start time, end time, and uncompressed size,
    // so that the reader does not validate the modified records.
    let crcOffset = chunkStart + 1 + 8 + 8 + 8 + 8
    buffer.data.replaceSubrange(crcOffset ..< crcOffset + 4, with: repeatElement(0, count: 4))

    // The message is the last record in the uncompressed chunk. Declare it longer than the chunk.
    let messageFieldsLength = 2 + 4 + 8 + 8 + 3
    let lengthOffset = chunkEnd - messageFieldsLength - 8
    #expect(buffer.data[lengthOffset - 1] == Opcode.message.rawValue)
    let declaredLength = UInt64(1 << 20)
    withUnsafeBytes(of: declaredLength.littleEndian) {
      buffer.data.replaceSubrange(lengthOffset ..< lengthOffset + 8, with: $0)
    }

    let reader = try MCAPRandomAccessReader(buffer)
    #expect(
      throws: MCAPReadError.readBeyondBounds(
        offset: chunkIndex.uncompressedSize - UInt64(messageFieldsLength),
        length: declaredLength
      )
    ) {
      try reader.messageIterator().readAll()
    }
  }

  @Test
  func rejectsSummaryStartBeyondFooter() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "lib", profile: "prof")
    await writer.end()

    // The footer is the last record: opcode, record length, summary start, summary offset start, and CRC,
    // followed by the trailing magic. Point the summary start past the footer.
    let footerLength = 1 + 8 + 8 + 8 + 4
    let footerOffset = buffer.data.count - mcapMagic.count - footerLength
    #expect(buffer.data[footerOffset] == Opcode.footer.rawValue)
    let summaryStartOffset = footerOffset + 1 + 8
    let summaryStart = UInt64(footerOffset) + 1
    withUnsafeBytes(of: summaryStart.littleEndian) {
      buffer.data.replaceSubrange(summaryStartOffset ..< summaryStartOffset + 8, with: $0)
    }

    #expect(throws: MCAPReadError.readBeyondBounds(offset: summaryStart, length: 0)) {
      try MCAPRandomAccessReader(buffer)
    }
  }

  @Test
  func rejectsHeaderLengthBeyondFile() async throws {
    let buffer = Buffer()
    let writer = MCAPWriter(buffer)
    await writer.start(library: "lib", profile: "prof")
    await writer.end()

    // The header record follows the leading magic: opcode, then the record length.
    let lengthOffset = mcapMagic.count + 1
    #expect(buffer.data[lengthOffset - 1] == Opcode.header.rawValue)
    buffer.data.replaceSubrange(lengthOffset ..< lengthOffset + 8, with: repeatElement(0xFF, count: 8))

    #expect(throws: MCAPReadError.readBeyondBounds(offset: UInt64(lengthOffset + 8), length: UInt64.max)) {
      try MCAPRandomAccessReader(buffer)
    }
  }
}

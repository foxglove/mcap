import Algorithms
import CRC
import struct Foundation.Data
import HeapModule

public protocol IRandomAccessReadable {
  /**
   - Returns: The total length of the MCAP data.
   */
  func size() -> UInt64

  /**
   - Returns: The data in the range `offset ..< offset + length`, or `nil` if the requested range is not readable.
   */
  func read(offset: UInt64, length: UInt64) -> Data?
}

private extension IRandomAccessReadable {
  func checkedRead(offset: UInt64, length: UInt64) throws -> Data {
    guard let data = read(offset: offset, length: length) else {
      throw MCAPReadError.readBeyondBounds(offset: offset, length: length)
    }
    if UInt64(data.count) != length {
      throw MCAPReadError.readFailed(offset: offset, expectedLength: length, actualLength: UInt64(data.count))
    }
    return data
  }
}

class MessageIndexCursor: Comparable {
  let channelID: ChannelID
  var index: Int
  let records: [(logTime: Timestamp, offset: UInt64)]
  init(channelID: ChannelID, index: Int, records: [(logTime: Timestamp, offset: UInt64)]) {
    self.channelID = channelID
    self.index = index
    self.records = records
  }

  static func == (lhs: MessageIndexCursor, rhs: MessageIndexCursor) -> Bool {
    lhs.records[lhs.index] == rhs.records[rhs.index]
  }

  /// Orders by log time, then by offset in the chunk, so that messages with the same log time are read in file order.
  static func < (lhs: MessageIndexCursor, rhs: MessageIndexCursor) -> Bool {
    lhs.records[lhs.index] < rhs.records[rhs.index]
  }
}

class ChunkCursor: Comparable {
  let chunkIndex: ChunkIndex
  private let startTime: UInt64?
  private let endTime: UInt64?
  private let relevantChannels: Set<ChannelID>?
  private let channelsById: [ChannelID: Channel]
  private var messageIndexCursors: Heap<MessageIndexCursor>?

  init(
    chunkIndex: ChunkIndex,
    startTime: UInt64?,
    endTime: UInt64?,
    relevantChannels: Set<ChannelID>?,
    channelsById: [ChannelID: Channel]
  ) {
    self.chunkIndex = chunkIndex
    self.startTime = startTime
    self.endTime = endTime
    self.relevantChannels = relevantChannels
    self.channelsById = channelsById
  }

  static func == (lhs: ChunkCursor, rhs: ChunkCursor) -> Bool {
    lhs.chunkIndex.chunkStartOffset == rhs.chunkIndex.chunkStartOffset && lhs.sortTime == rhs.sortTime
  }

  static func < (lhs: ChunkCursor, rhs: ChunkCursor) -> Bool {
    let lhsTime = lhs.sortTime
    let rhsTime = rhs.sortTime
    if lhsTime < rhsTime {
      return true
    } else if lhsTime == rhsTime {
      return lhs.chunkIndex.chunkStartOffset < rhs.chunkIndex.chunkStartOffset
    }
    return false
  }

  var sortTime: UInt64 {
    if let messageIndexCursors = messageIndexCursors {
      let cursor = messageIndexCursors.min!
      return cursor.records[cursor.index].logTime
    }
    return chunkIndex.messageStartTime
  }

  var hasMessageIndexes: Bool {
    messageIndexCursors != nil
  }

  /**
   Find the messages to read from the chunk.
   - Parameter loadChunkData: Returns the chunk's uncompressed records. It is called only when the
     chunk has no Message Index records, to find the messages by scanning the chunk.
   */
  func loadMessageIndexes(_ readable: IRandomAccessReadable, loadChunkData: () throws -> Data) throws {
    var messageIndexCursors = Heap<MessageIndexCursor>()
    defer {
      self.messageIndexCursors = messageIndexCursors
    }

    let nextRecord: () throws -> Record?
    if chunkIndex.messageIndexLength > 0, let messageIndexStart = chunkIndex.messageIndexOffsets.values.min() {
      let messageIndexes = try readable.checkedRead(offset: messageIndexStart, length: chunkIndex.messageIndexLength)
      let reader = RecordReader(messageIndexes)
      nextRecord = { try reader.nextRecord() }
    } else {
      var messageIndexes = try Self.scanForMessages(loadChunkData()).makeIterator()
      nextRecord = { messageIndexes.next() }
    }
    while let record = try nextRecord() {
      switch record {
      case let record as MessageIndex:
        guard relevantChannels?.contains(record.channelID) ?? true else {
          // The topic of a channel that is not in the summary is unknown.
          guard channelsById[record.channelID] != nil else {
            throw MCAPReadError.missingChannelInSummary(record.channelID)
          }
          continue
        }
        var records = record.records.sorted { $0 < $1 }
        if let endTime = endTime {
          // Drop the messages after the end of the time range.
          records.removeSubrange(records.partitioningIndex { $0.logTime > endTime }...)
        }
        let startIndex: Int
        if let startTime = startTime {
          startIndex = records.partitioningIndex { $0.logTime >= startTime }
        } else {
          startIndex = 0
        }
        if startIndex >= records.count {
          continue
        }

        messageIndexCursors.insert(MessageIndexCursor(channelID: record.channelID, index: startIndex, records: records))
      default: break
      }
    }
  }

  /**
   Build the Message Index records for a chunk that has none, from its uncompressed records.
   - Returns: One record for each channel with a message in the chunk, in order of first appearance.
   */
  private static func scanForMessages(_ chunkData: Data) throws -> [MessageIndex] {
    var messageIndexes: [MessageIndex] = []
    var positionsByChannel: [ChannelID: Int] = [:]
    try chunkData.withUnsafeBytes { buffer in
      var offset = 0
      while offset < buffer.count {
        let recordOffset = UInt64(offset)
        let opcode = try buffer.read(littleEndian: UInt8.self, from: &offset)
        let length = try buffer.read(littleEndian: UInt64.self, from: &offset)
        guard length <= UInt64(buffer.count - offset) else {
          throw MCAPReadError.readBeyondBounds(offset: UInt64(offset), length: length)
        }
        defer {
          offset += Int(length)
        }
        guard opcode == Opcode.message.rawValue else {
          continue
        }
        let fields = UnsafeRawBufferPointer(rebasing: buffer[offset ..< offset + Int(length)])
        var fieldOffset = 0
        let channelID = try fields.read(littleEndian: ChannelID.self, from: &fieldOffset)
        _ = try fields.read(littleEndian: UInt32.self, from: &fieldOffset) // sequence
        let logTime = try fields.read(littleEndian: Timestamp.self, from: &fieldOffset)
        if let position = positionsByChannel[channelID] {
          messageIndexes[position].records.append((logTime: logTime, offset: recordOffset))
        } else {
          positionsByChannel[channelID] = messageIndexes.count
          messageIndexes.append(MessageIndex(channelID: channelID, records: [(logTime: logTime, offset: recordOffset)]))
        }
      }
    }
    return messageIndexes
  }

  var hasMoreMessages: Bool {
    !messageIndexCursors!.isEmpty
  }

  func popMessage() -> (logTime: Timestamp, offset: UInt64) {
    let cursor = messageIndexCursors!.popMin()!
    let record = cursor.records[cursor.index]
    cursor.index += 1
    if cursor.index < cursor.records.count {
      messageIndexCursors!.insert(cursor)
    }
    return record
  }
}

/**
 A reader that parses MCAP data from a random-access data source. This reader uses the summary and
 index data to seek in the file and read messages in log-time order, and requires the entire file to
 be accessible via byte ranges.

 ```swift
 let readable = // readable
 let reader = try MCAPRandomAccessReader(readable)
 let iterator = reader.messageIterator(topics: ["foo", "bar"])
 while let message = try iterator.next() {
   // process a message...
 }
 ```
 */
public class MCAPRandomAccessReader {
  public let header: Header
  public let footer: Footer
  public let chunkIndexes: [ChunkIndex]
  public let attachmentIndexes: [AttachmentIndex]
  public let metadataIndexes: [MetadataIndex]
  public let channelsById: [ChannelID: Channel]
  public let schemasById: [SchemaID: Schema]
  public let statistics: Statistics?
  public let summaryOffsetsByOpcode: [Opcode.RawValue: SummaryOffset]

  private let readable: IRandomAccessReadable
  private let recordReader = RecordReader()
  private var chunkReader: RecordReader?
  private var readHeaderMagic = false
  private var decompressHandlers: DecompressHandlers

  /**
   Create a random access reader.
   - Parameter readable: A random-access data source from which to read an MCAP file.
   - Parameter decompressHandlers: A user-specified collection of functions to be used to decompress
   chunks in the MCAP file. When a chunk is encountered, its `compression` field is used as the
   key to select one of the functions in `decompressHandlers`. If a decompress handler is not
   available for the chunk's `compression`, a `MCAPReadError.unsupportedCompression` will be
   thrown.
   - Throws: Any error encountered when reading the file's summary and index data.
   */
  public init(_ readable: IRandomAccessReadable, decompressHandlers: DecompressHandlers = [:]) throws {
    self.readable = readable
    self.decompressHandlers = decompressHandlers

    let readableSize = readable.size()

    var chunkIndexes: [ChunkIndex] = []
    var attachmentIndexes: [AttachmentIndex] = []
    var metadataIndexes: [MetadataIndex] = []
    var channelsById: [ChannelID: Channel] = [:]
    var schemasById: [SchemaID: Schema] = [:]
    var summaryOffsetsByOpcode: [Opcode.RawValue: SummaryOffset] = [:]

    // Read leading magic and header
    let magicAndHeaderLength: UInt64
    do {
      let magicAndHeader = try readable.checkedRead(
        offset: 0,
        length: UInt64(mcapMagic.count) + 1 /* header opcode */ + 8 /* header record length */
      )
      let magic = magicAndHeader.prefix(mcapMagic.count)
      if !magic.elementsEqual(mcapMagic) {
        throw MCAPReadError.invalidMagic(actual: Array(magic))
      }
      if magicAndHeader[mcapMagic.count] != Opcode.header.rawValue {
        throw MCAPReadError.missingHeader(actualOpcode: magicAndHeader[mcapMagic.count])
      }
      var offset = mcapMagic.count + 1
      let headerLength = try magicAndHeader.withUnsafeBytes {
        try $0.read(littleEndian: UInt64.self, from: &offset)
      }
      // The length comes from the file. Adding it to the offset unchecked would trap on overflow.
      guard headerLength <= readableSize, UInt64(offset) <= readableSize - headerLength else {
        throw MCAPReadError.readBeyondBounds(offset: UInt64(offset), length: headerLength)
      }
      magicAndHeaderLength = UInt64(offset) + headerLength
      let headerData = try readable.checkedRead(offset: UInt64(offset), length: headerLength)
      header = try Header.deserializingFields(from: headerData)
    }

    // Read trailing magic and footer
    let recordPrefixLength = 1 /* opcode */ + 8 /* record length */
    let footerLengthWithoutCRC = 8 /* summaryStart */ + 8 /* summaryOffsetStart */
    let footerLength = footerLengthWithoutCRC + 4 /* crc */
    let footerAndMagic: Data
    let footerOffset: UInt64
    do {
      let footerAndMagicLength = UInt64(recordPrefixLength + footerLength + mcapMagic.count)
      if readableSize < magicAndHeaderLength + footerAndMagicLength {
        throw MCAPReadError.readBeyondBounds(offset: magicAndHeaderLength, length: footerAndMagicLength)
      }

      footerOffset = readableSize - footerAndMagicLength
      footerAndMagic = try readable.checkedRead(
        offset: footerOffset,
        length: footerAndMagicLength
      )
      let magic = footerAndMagic.suffix(mcapMagic.count)
      if !magic.elementsEqual(mcapMagic) {
        throw MCAPReadError.invalidMagic(actual: Array(magic))
      }

      footer = try Footer.deserializing(from: footerAndMagic)
    }

    if footer.summaryStart == 0 {
      throw MCAPReadError.missingSummary
    }
    // The summary ends where the footer starts. A summary start past that would trap in the subtraction below.
    guard footer.summaryStart <= footerOffset else {
      throw MCAPReadError.readBeyondBounds(offset: footer.summaryStart, length: 0)
    }

    // Read summary
    let summaryData = try readable.checkedRead(offset: footer.summaryStart, length: footerOffset - footer.summaryStart)
    if footer.summaryCRC != 0 {
      var crc = CRC32()
      crc.update(summaryData)
      crc.update(footerAndMagic.prefix(recordPrefixLength + footerLengthWithoutCRC))
      if footer.summaryCRC != crc.final {
        throw MCAPReadError.invalidCRC(expected: footer.summaryCRC, actual: crc.final)
      }
    }

    let reader = RecordReader(summaryData)
    var statistics: Statistics?
    while let record = try reader.nextRecord() {
      switch record {
      case let record as Schema:
        schemasById[record.id] = record
      case let record as Channel:
        channelsById[record.id] = record
      case let record as ChunkIndex:
        chunkIndexes.append(record)
      case let record as AttachmentIndex:
        attachmentIndexes.append(record)
      case let record as MetadataIndex:
        metadataIndexes.append(record)
      case let record as Statistics:
        statistics = record
      case let summaryOffset as SummaryOffset:
        summaryOffsetsByOpcode[summaryOffset.groupOpcode] = summaryOffset
      default:
        break
      }
    }
    if !reader.isDone {
      throw MCAPReadError.extraneousDataInSummary(length: reader.bytesRemaining)
    }

    self.statistics = statistics
    self.chunkIndexes = chunkIndexes
    self.attachmentIndexes = attachmentIndexes
    self.metadataIndexes = metadataIndexes
    self.channelsById = channelsById
    self.schemasById = schemasById
    self.summaryOffsetsByOpcode = summaryOffsetsByOpcode
  }

  private func loadChunkData(_ chunkIndex: ChunkIndex) throws -> Data {
    let chunk = try Chunk
      .deserializing(from: readable.checkedRead(offset: chunkIndex.chunkStartOffset, length: chunkIndex.chunkLength))

    let decompressedData: Data
    if chunk.compression.isEmpty {
      decompressedData = chunk.records
    } else if let decompress = decompressHandlers[chunk.compression] {
      try chunk.checkUncompressedSize()
      decompressedData = try decompress(chunk.records, chunk.uncompressedSize)
    } else {
      throw MCAPReadError.unsupportedCompression(chunk.compression)
    }

    if chunk.uncompressedCRC != 0 {
      var crc = CRC32()
      crc.update(decompressedData)
      if chunk.uncompressedCRC != crc.final {
        throw MCAPReadError.invalidCRC(expected: chunk.uncompressedCRC, actual: crc.final)
      }
    }

    return decompressedData
  }

  /**
   Create an iterator to read messages matching the given parameters.
   - Parameter topics: Topic names to include. If `nil` (the default), all topics will be read.
   - Parameter startTime: Lower bound on ``Message/logTime`` (inclusive). If `nil`, messages will be
     read with no lower time bound.
   - Parameter endTime: Upper bound on ``Message/logTime`` (inclusive). If `nil`, messages will be
     read with no upper time bound.

   Only messages in indexed chunks are read. If the file's statistics count messages but there are no chunk
   indexes, for example because the file was written without chunks, ``MessageIterator/next()`` throws
   ``MCAPReadError/missingSummary``. Use ``MCAPStreamedReader`` to read such a file.

   If `topics` is given and a chunk in the time range has messages on a channel that is not in the summary,
   ``MessageIterator/next()`` throws ``MCAPReadError/missingChannelInSummary(_:)``, because the channel's topic
   is unknown. ``MCAPStreamedReader`` can read such a file too. If the chunks have no message indexes, this is
   detected only if another channel matches `topics`.
   */
  public func messageIterator(
    topics: [String]? = nil,
    startTime: UInt64? = nil,
    endTime: UInt64? = nil
  ) -> MessageIterator {
    MessageIterator(self, topics: topics, startTime: startTime, endTime: endTime)
  }

  /**
   An iterator that reads messages from a ``MCAPRandomAccessReader``.
   */
  public class MessageIterator {
    private var reader: MCAPRandomAccessReader
    private var chunkCursors: Heap<ChunkCursor>
    private var chunkDataByStartOffset: [UInt64: Data] = [:]

    fileprivate init(_ reader: MCAPRandomAccessReader, topics: [String]?, startTime: UInt64?, endTime: UInt64?) {
      self.reader = reader
      var relevantChannels: Set<ChannelID>?
      if let topics = topics.map(Set.init) {
        relevantChannels = Set(reader.channelsById.lazy.filter { topics.contains($1.topic) }.map(\.key))
      }
      chunkCursors = Heap<ChunkCursor>(reader.chunkIndexes.compactMap {
        if relevantChannels?.isEmpty == true {
          // Nothing matches, unless the topic of a channel is unknown. Reading the chunk throws in that case.
          let hasUnknownChannel = $0.messageIndexOffsets.keys.contains { reader.channelsById[$0] == nil }
          if topics?.isEmpty == true || !hasUnknownChannel {
            return nil
          }
        }
        if let startTime = startTime, $0.messageEndTime < startTime {
          return nil
        }
        if let endTime = endTime, $0.messageStartTime > endTime {
          return nil
        }
        if let startTime = startTime, let endTime = endTime, startTime > endTime {
          return nil
        }
        return ChunkCursor(
          chunkIndex: $0,
          startTime: startTime,
          endTime: endTime,
          relevantChannels: relevantChannels,
          channelsById: reader.channelsById
        )
      })
    }

    /// Returns a chunk's uncompressed records, which are kept until the last message is read from the chunk.
    private func loadChunkData(_ chunkIndex: ChunkIndex) throws -> Data {
      if let data = chunkDataByStartOffset[chunkIndex.chunkStartOffset] {
        return data
      }
      let data = try reader.loadChunkData(chunkIndex)
      chunkDataByStartOffset[chunkIndex.chunkStartOffset] = data
      return data
    }

    /**
     Retrieve the next message from the file.
     - Returns: A ``Message``, or `nil` if reading is complete.
     - Throws: Any error encountered during reading, decompression, or parsing.
     */
    public func next() throws -> Message? {
      if reader.chunkIndexes.isEmpty, let statistics = reader.statistics, statistics.messageCount > 0 {
        throw MCAPReadError.missingSummary
      }
      var minCursor = chunkCursors.popMin()
      while let cursor = minCursor, !cursor.hasMessageIndexes {
        try cursor.loadMessageIndexes(reader.readable) { try loadChunkData(cursor.chunkIndex) }
        if cursor.hasMoreMessages {
          chunkCursors.insert(cursor)
        } else {
          chunkDataByStartOffset[cursor.chunkIndex.chunkStartOffset] = nil
        }
        minCursor = chunkCursors.popMin()
      }
      guard let minCursor = minCursor else {
        return nil
      }
      let chunkData = try loadChunkData(minCursor.chunkIndex)

      let (logTime: _, offset) = minCursor.popMessage()
      if offset >= chunkData.count {
        throw MCAPReadError.invalidMessageIndexEntry(
          offset: offset,
          chunkStartOffset: minCursor.chunkIndex.chunkStartOffset,
          chunkLength: minCursor.chunkIndex.chunkLength
        )
      }
      if minCursor.hasMoreMessages {
        chunkCursors.insert(minCursor)
      } else {
        chunkDataByStartOffset[minCursor.chunkIndex.chunkStartOffset] = nil
      }
      return try Message.deserializing(from: chunkData, at: Int(offset))
    }
  }
}

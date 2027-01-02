import CRC
import struct Foundation.Data

public typealias DecompressHandlers =
  [String: (_ compressedData: Data, _ decompressedSize: UInt64) throws -> Data]

/**
 A reader that parses MCAP data from a stream. Rather than expecting the entire MCAP file to be
 available up front, this reader emits records as they are encountered. This means it does not use
 the summary or index data to read the file, and can be used when only some of the data is available
 (such as when streaming over the network).

 Call ``append(_:)`` when new data is available to add it to the reader's internal buffer. Then,
 call ``nextRecord()`` repeatedly to consume records that are fully parseable. Call ``end()`` after
 the last data to find out if the input was cut off.

 ```swift
 let reader = MCAPStreamedReader()
 while let data = readSomeData() {
   reader.append(data)
   while let record = try reader.nextRecord() {
     // process a record...
   }
 }
 reader.end()
 _ = try reader.nextRecord() // throws if the input was cut off
 ```
 */
public class MCAPStreamedReader {
  private let recordReader = RecordReader()
  private var chunkReader: RecordReader?
  private var readHeaderMagic = false
  private var readFooter = false
  private var readTrailingMagic = false
  private var ended = false
  private var decompressHandlers: DecompressHandlers

  /**
   Create a streamed reader.

   - Parameter decompressHandlers: A user-specified collection of functions to be used to decompress
     chunks in the MCAP file. When a chunk is encountered, its `compression` field is used as the
     key to select one of the functions in `decompressHandlers`. If a decompress handler is not
     available for the chunk's `compression`, a `MCAPReadError.unsupportedCompression` will be
     thrown.
   */
  public init(decompressHandlers: DecompressHandlers = [:]) {
    self.decompressHandlers = decompressHandlers
  }

  /**
    Add data to the reader's internal buffer.
   */
  public func append(_ data: Data) {
    recordReader.append(data)
  }

  /**
   Tell the reader that no more data will be appended. Once the records already received have been
   returned, ``nextRecord()`` throws if the input stopped before the Footer record and trailing magic
   bytes were complete, or if more data follows them. Without this call, an input that ends early
   looks the same as one that is still arriving.
   */
  public func end() {
    ended = true
  }

  /**
   Retrieve the next record from the reader, if possible
   - Returns: The next record, or `nil` if not enough data was available to parse a record.
   - Throws: Any error encountered during reading, decompression, or parsing. After ``end()``,
     `MCAPReadError.unexpectedEndOfInput` if the input is incomplete, or
     `MCAPReadError.extraneousDataAfterMagic` if data follows the trailing magic bytes.
   */
  public func nextRecord() throws -> Record? {
    if !readTrailingMagic {
      if let record = try nextAvailableRecord() {
        return record
      }
      guard ended else {
        return nil
      }
      guard readFooter, try recordReader.readMagic() else {
        throw MCAPReadError.unexpectedEndOfInput(bytesRemaining: recordReader.bytesRemaining)
      }
      readTrailingMagic = true
    }
    guard recordReader.isDone else {
      throw MCAPReadError.extraneousDataAfterMagic(length: recordReader.bytesRemaining)
    }
    return nil
  }

  private func nextAvailableRecord() throws -> Record? {
    if !readHeaderMagic {
      if try !recordReader.readMagic() {
        return nil
      }
      readHeaderMagic = true
    }

    if let record = try nextChunkRecord() {
      return record
    }
    while let record = try recordReader.nextRecord() {
      guard let chunk = record as? Chunk else {
        readFooter = record is Footer
        return record
      }
      chunkReader = try RecordReader(_decompress(chunk))
      // An empty chunk yields no record: continue with the next record.
      if let record = try nextChunkRecord() {
        return record
      }
    }
    return nil
  }

  private func nextChunkRecord() throws -> Record? {
    guard let reader = chunkReader else {
      return nil
    }
    if let record = try reader.nextRecord() {
      if reader.isDone {
        chunkReader = nil
      }
      return record
    }
    guard reader.isDone else {
      throw MCAPReadError.extraneousDataInChunk(length: reader.bytesRemaining)
    }
    chunkReader = nil
    return nil
  }

  private func _decompress(_ chunk: Chunk) throws -> Data {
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
}

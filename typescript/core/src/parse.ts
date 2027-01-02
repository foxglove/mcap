import { crc32 } from "@foxglove/crc";

import McapByteReader from "./McapByteReader.ts";
import { MCAP_MAGIC, Opcode } from "./constants.ts";
import type { McapMagic, TypedMcapRecord } from "./types.ts";

/**
 * Parse a MCAP magic string at `startOffset` in `view`.
 */
export function parseMagic(reader: McapByteReader): McapMagic | undefined {
  if (reader.bytesRemaining() < MCAP_MAGIC.length) {
    return undefined;
  }
  const magic = reader.u8ArrayBorrow(MCAP_MAGIC.length);
  if (!MCAP_MAGIC.every((val, i) => val === magic[i])) {
    throw new Error(
      `Expected MCAP magic '${MCAP_MAGIC.map((val) => val.toString(16).padStart(2, "0")).join(
        " ",
      )}', found '${Array.from(magic, (_, i) => magic[i]!.toString(16).padStart(2, "0")).join(
        " ",
      )}'`,
    );
  }
  return { specVersion: "0" };
}

/**
 * Parse a MCAP record from the given reader
 */
// NOTE: internal function in the hot path, (de)structuring  args would be wasteful, acceptable perf/clarity tradeoff
export function parseRecord(
  reader: McapByteReader,
  // eslint-disable-next-line @foxglove/no-boolean-parameters
  validateCrcs = false,
): TypedMcapRecord | undefined {
  const RECORD_HEADER_SIZE = 1 /*opcode*/ + 8; /*record content length*/
  if (reader.bytesRemaining() < RECORD_HEADER_SIZE) {
    return undefined;
  }
  const start = reader.offset;
  // eslint-disable-next-line @typescript-eslint/no-unsafe-enum-assignment -- raw byte from the file; unknown opcodes reach the default case
  const opcode: Opcode = reader.uint8();
  const recordLength = reader.uint64();

  if (recordLength > Number.MAX_SAFE_INTEGER) {
    throw new Error(`Record content length ${recordLength} is too large`);
  }

  const recordLengthNum = Number(recordLength);

  if (reader.bytesRemaining() < recordLengthNum) {
    reader.offset = start; // Rewind to the start of the record
    return undefined;
  }

  // Most field parsers only check the bounds of the buffer, so a damaged record can make them read
  // into the next record or off the end of the buffer.
  const end = reader.offset + recordLengthNum;
  let result: TypedMcapRecord | undefined;
  try {
    result = parseRecordContent(reader, opcode, recordLengthNum, validateCrcs);
  } catch (err) {
    // Fixed-size fields are at most 8 bytes. A RangeError with at least that many left is not
    // from reading off the end, e.g. it can be a failed allocation.
    if (!(err instanceof RangeError) || reader.bytesRemaining() >= 8) {
      throw err;
    }
  }
  if (!result || reader.offset > end) {
    throw new Error(
      `Fields of record with opcode 0x${opcode.toString(
        16,
      )} exceed the record length ${recordLengthNum}`,
    );
  }
  // Skip any extra content after the known fields
  reader.offset = end;

  return result;
}

function parseRecordContent(
  reader: McapByteReader,
  opcode: Opcode,
  recordLength: number,
  // NOTE: internal function in the hot path, (de)structuring  args would be wasteful, acceptable perf/clarity tradeoff
  // eslint-disable-next-line @foxglove/no-boolean-parameters
  validateCrcs: boolean,
): TypedMcapRecord {
  switch (opcode) {
    case Opcode.HEADER:
      return parseHeader(reader);
    case Opcode.FOOTER:
      return parseFooter(reader);
    case Opcode.SCHEMA:
      return parseSchema(reader, recordLength);
    case Opcode.CHANNEL:
      return parseChannel(reader);
    case Opcode.MESSAGE:
      return parseMessage(reader, recordLength);
    case Opcode.CHUNK:
      return parseChunk(reader, recordLength);
    case Opcode.MESSAGE_INDEX:
      return parseMessageIndex(reader);
    case Opcode.CHUNK_INDEX:
      return parseChunkIndex(reader);
    case Opcode.ATTACHMENT:
      return parseAttachment(reader, recordLength, validateCrcs);
    case Opcode.ATTACHMENT_INDEX:
      return parseAttachmentIndex(reader);
    case Opcode.STATISTICS:
      return parseStatistics(reader);
    case Opcode.METADATA:
      return parseMetadata(reader);
    case Opcode.METADATA_INDEX:
      return parseMetadataIndex(reader);
    case Opcode.SUMMARY_OFFSET:
      return parseSummaryOffset(reader);
    case Opcode.DATA_END:
      return parseDataEnd(reader);
    default:
      return parseUnknown(reader, recordLength, opcode);
  }
}

function parseUnknown(
  reader: McapByteReader,
  recordLength: number,
  opcode: number,
): TypedMcapRecord {
  const data = reader.u8ArrayCopy(recordLength);
  return {
    type: "Unknown",
    opcode,
    data,
  };
}

function parseHeader(reader: McapByteReader): TypedMcapRecord {
  const profile = reader.string();
  const library = reader.string();
  return { type: "Header", profile, library };
}

function parseFooter(reader: McapByteReader): TypedMcapRecord {
  const summaryStart = reader.uint64();
  const summaryOffsetStart = reader.uint64();
  const summaryCrc = reader.uint32();
  return {
    type: "Footer",
    summaryStart,
    summaryOffsetStart,
    summaryCrc,
  };
}

function parseSchema(reader: McapByteReader, recordLength: number): TypedMcapRecord {
  const start = reader.offset;
  const id = reader.uint16();
  const name = reader.string();
  const encoding = reader.string();
  const dataLen = reader.uint32();
  const end = reader.offset;
  if (recordLength - (end - start) < dataLen) {
    throw new Error(`Schema data length ${dataLen} exceeds bounds of record`);
  }
  const data = reader.u8ArrayCopy(dataLen);

  return {
    type: "Schema",
    id,
    encoding,
    name,
    data,
  };
}

function parseChannel(reader: McapByteReader): TypedMcapRecord {
  const channelId = reader.uint16();
  const schemaId = reader.uint16();
  const topicName = reader.string();
  const messageEncoding = reader.string();
  const metadata = reader.map(
    (r) => r.string(),
    (r) => r.string(),
  );

  return {
    type: "Channel",
    id: channelId,
    schemaId,
    topic: topicName,
    messageEncoding,
    metadata,
  };
}

function parseMessage(reader: McapByteReader, recordLength: number): TypedMcapRecord {
  const MESSAGE_PREFIX_SIZE = 2 + 4 + 8 + 8; // channelId, sequence, logTime, publishTime
  if (recordLength < MESSAGE_PREFIX_SIZE) {
    throw new Error(
      `Message record length ${recordLength} is less than ${MESSAGE_PREFIX_SIZE} bytes`,
    );
  }
  const channelId = reader.uint16();
  const sequence = reader.uint32();
  const logTime = reader.uint64();
  const publishTime = reader.uint64();
  const data = reader.u8ArrayCopy(recordLength - MESSAGE_PREFIX_SIZE);
  return {
    type: "Message",
    channelId,
    sequence,
    logTime,
    publishTime,
    data,
  };
}

function parseChunk(reader: McapByteReader, recordLength: number): TypedMcapRecord {
  const start = reader.offset;
  const startTime = reader.uint64();
  const endTime = reader.uint64();
  const uncompressedSize = reader.uint64();
  const uncompressedCrc = reader.uint32();
  const compression = reader.string();
  const recordsByteLength = Number(reader.uint64());
  const end = reader.offset;
  const prefixSize = end - start;
  if (recordsByteLength + prefixSize > recordLength) {
    throw new Error("Chunk records length exceeds remaining record size");
  }
  const records = reader.u8ArrayCopy(recordsByteLength);
  return {
    type: "Chunk",
    messageStartTime: startTime,
    messageEndTime: endTime,
    compression,
    uncompressedSize,
    uncompressedCrc,
    records,
  };
}

function parseMessageIndex(reader: McapByteReader): TypedMcapRecord {
  const channelId = reader.uint16();
  const records = reader.keyValuePairs(
    (r) => r.uint64(),
    (r) => r.uint64(),
  );
  return {
    type: "MessageIndex",
    channelId,
    records,
  };
}

function parseChunkIndex(reader: McapByteReader): TypedMcapRecord {
  const messageStartTime = reader.uint64();
  const messageEndTime = reader.uint64();
  const chunkStartOffset = reader.uint64();
  const chunkLength = reader.uint64();
  const messageIndexOffsets = reader.map(
    (r) => r.uint16(),
    (r) => r.uint64(),
  );
  const messageIndexLength = reader.uint64();
  const compression = reader.string();
  const compressedSize = reader.uint64();
  const uncompressedSize = reader.uint64();
  return {
    type: "ChunkIndex",
    messageStartTime,
    messageEndTime,
    chunkStartOffset,
    chunkLength,
    messageIndexOffsets,
    messageIndexLength,
    compression,
    compressedSize,
    uncompressedSize,
  };
}

function parseAttachment(
  reader: McapByteReader,
  recordLength: number,
  // NOTE: internal function in the hot path, (de)structuring  args would be wasteful, acceptable perf/clarity tradeoff
  // eslint-disable-next-line @foxglove/no-boolean-parameters
  validateCrcs: boolean,
): TypedMcapRecord {
  const startOffset = reader.offset;
  const logTime = reader.uint64();
  const createTime = reader.uint64();
  const name = reader.string();
  const mediaType = reader.string();
  const dataLen = reader.uint64();
  // NOTE: probably not necessary, but just in case
  if (BigInt(reader.offset) + dataLen > Number.MAX_SAFE_INTEGER) {
    throw new Error(`Attachment too large: ${dataLen}`);
  }
  if (reader.offset + Number(dataLen) + 4 /*crc*/ > startOffset + recordLength) {
    throw new Error(`Attachment data length ${dataLen} exceeds bounds of record`);
  }
  const data = reader.u8ArrayCopy(Number(dataLen));
  const crcLength = reader.offset - startOffset;
  const expectedCrc = reader.uint32();
  if (validateCrcs && expectedCrc !== 0) {
    reader.offset = startOffset;
    const fullData = reader.u8ArrayBorrow(crcLength);
    const actualCrc = crc32(fullData);
    reader.offset = startOffset + crcLength + 4;
    if (actualCrc !== expectedCrc) {
      throw new Error(`Attachment CRC32 mismatch: expected ${expectedCrc}, actual ${actualCrc}`);
    }
  }

  return {
    type: "Attachment",
    logTime,
    createTime,
    name,
    mediaType,
    data,
  };
}

function parseAttachmentIndex(reader: McapByteReader): TypedMcapRecord {
  const offset = reader.uint64();
  const length = reader.uint64();
  const logTime = reader.uint64();
  const createTime = reader.uint64();
  const dataSize = reader.uint64();
  const name = reader.string();
  const mediaType = reader.string();

  return {
    type: "AttachmentIndex",
    offset,
    length,
    logTime,
    createTime,
    dataSize,
    name,
    mediaType,
  };
}

function parseStatistics(reader: McapByteReader): TypedMcapRecord {
  const messageCount = reader.uint64();
  const schemaCount = reader.uint16();
  const channelCount = reader.uint32();
  const attachmentCount = reader.uint32();
  const metadataCount = reader.uint32();
  const chunkCount = reader.uint32();
  const messageStartTime = reader.uint64();
  const messageEndTime = reader.uint64();
  const channelMessageCounts = reader.map(
    (r) => r.uint16(),
    (r) => r.uint64(),
  );

  return {
    type: "Statistics",
    messageCount,
    schemaCount,
    channelCount,
    attachmentCount,
    metadataCount,
    chunkCount,
    messageStartTime,
    messageEndTime,
    channelMessageCounts,
  };
}

function parseMetadata(reader: McapByteReader): TypedMcapRecord {
  const name = reader.string();
  const metadata = reader.map(
    (r) => r.string(),
    (r) => r.string(),
  );
  return { type: "Metadata", metadata, name };
}

function parseMetadataIndex(reader: McapByteReader): TypedMcapRecord {
  const offset = reader.uint64();
  const length = reader.uint64();
  const name = reader.string();

  return {
    type: "MetadataIndex",
    offset,
    length,
    name,
  };
}

function parseSummaryOffset(reader: McapByteReader): TypedMcapRecord {
  const groupOpcode = reader.uint8();
  const groupStart = reader.uint64();
  const groupLength = reader.uint64();

  return {
    type: "SummaryOffset",
    groupOpcode,
    groupStart,
    groupLength,
  };
}

function parseDataEnd(reader: McapByteReader): TypedMcapRecord {
  const dataSectionCrc = reader.uint32();
  return {
    type: "DataEnd",
    dataSectionCrc,
  };
}

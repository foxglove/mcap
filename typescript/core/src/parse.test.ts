import { crc32 } from "@foxglove/crc";
import { describe, expect, it } from "vitest";

import McapByteReader from "./McapByteReader.ts";
import { McapIndexedReader } from "./McapIndexedReader.ts";
import { McapRecordBuilder } from "./McapRecordBuilder.ts";
import McapStreamReader from "./McapStreamReader.ts";
import { TempBuffer } from "./TempBuffer.ts";
import { MCAP_MAGIC, Opcode } from "./constants.ts";
import { parseRecord } from "./parse.ts";
import { keyValues, record, string, uint16LE, uint32LE, uint64LE } from "./testUtils.ts";
import type { TypedMcapRecord } from "./types.ts";

function withDeclaredLength(rawRecord: Uint8Array, declaredLength: number): Uint8Array {
  const copy = rawRecord.slice();
  new DataView(copy.buffer, copy.byteOffset, copy.byteLength).setBigUint64(
    1,
    BigInt(declaredLength),
    true,
  );
  return copy;
}

function buildValidRecords(): { name: string; bytes: Uint8Array }[] {
  const cases: { name: string; write: (b: McapRecordBuilder) => void }[] = [
    { name: "Header", write: (b) => b.writeHeader({ profile: "ros2", library: "test" }) },
    {
      name: "Footer",
      write: (b) => b.writeFooter({ summaryStart: 100n, summaryOffsetStart: 200n, summaryCrc: 0 }),
    },
    {
      name: "Schema",
      write: (b) =>
        b.writeSchema({
          id: 1,
          name: "std_msgs/String",
          encoding: "ros2msg",
          data: new Uint8Array([1, 2, 3, 4]),
        }),
    },
    {
      name: "Channel",
      write: (b) =>
        b.writeChannel({
          id: 1,
          schemaId: 1,
          topic: "/chatter",
          messageEncoding: "cdr",
          metadata: new Map([["key", "value"]]),
        }),
    },
    {
      name: "Message",
      write: (b) => {
        b.writeMessage({
          channelId: 1,
          sequence: 7,
          logTime: 42n,
          publishTime: 43n,
          data: new Uint8Array([9, 8, 7]),
        });
      },
    },
    {
      name: "Chunk",
      write: (b) =>
        b.writeChunk({
          messageStartTime: 1n,
          messageEndTime: 2n,
          uncompressedSize: 4n,
          uncompressedCrc: 0,
          compression: "zstd",
          records: new Uint8Array([1, 2, 3, 4]),
        }),
    },
    {
      name: "MessageIndex",
      write: (b) => b.writeMessageIndex({ channelId: 1, records: [[10n, 20n]] }),
    },
    {
      name: "ChunkIndex",
      write: (b) =>
        b.writeChunkIndex({
          messageStartTime: 1n,
          messageEndTime: 2n,
          chunkStartOffset: 3n,
          chunkLength: 4n,
          messageIndexOffsets: new Map([[1, 5n]]),
          messageIndexLength: 6n,
          compression: "zstd",
          compressedSize: 7n,
          uncompressedSize: 8n,
        }),
    },
    {
      name: "Attachment",
      write: (b) =>
        b.writeAttachment({
          logTime: 1n,
          createTime: 2n,
          name: "note.txt",
          mediaType: "text/plain",
          data: new Uint8Array([65, 66, 67]),
        }),
    },
    {
      name: "AttachmentIndex",
      write: (b) =>
        b.writeAttachmentIndex({
          offset: 1n,
          length: 2n,
          logTime: 3n,
          createTime: 4n,
          dataSize: 5n,
          name: "note.txt",
          mediaType: "text/plain",
        }),
    },
    {
      name: "Statistics",
      write: (b) =>
        b.writeStatistics({
          messageCount: 1n,
          schemaCount: 1,
          channelCount: 1,
          attachmentCount: 0,
          metadataCount: 0,
          chunkCount: 1,
          messageStartTime: 1n,
          messageEndTime: 2n,
          channelMessageCounts: new Map([[1, 1n]]),
        }),
    },
    {
      name: "Metadata",
      write: (b) => b.writeMetadata({ name: "meta", metadata: new Map([["a", "b"]]) }),
    },
    {
      name: "MetadataIndex",
      write: (b) => b.writeMetadataIndex({ offset: 10n, length: 20n, name: "meta" }),
    },
    {
      name: "SummaryOffset",
      write: (b) =>
        b.writeSummaryOffset({ groupOpcode: Opcode.CHANNEL, groupStart: 100n, groupLength: 50n }),
    },
    { name: "DataEnd", write: (b) => b.writeDataEnd({ dataSectionCrc: 0 }) },
  ];

  return cases.map(({ name, write }) => {
    const builder = new McapRecordBuilder();
    write(builder);
    return { name, bytes: builder.buffer };
  });
}

describe("parseRecord record boundaries", () => {
  it.each(buildValidRecords())(
    "rejects $name whose fields exceed the declared record content length when trailing bytes follow",
    ({ name, bytes }) => {
      const contentLength = bytes.byteLength - 9;
      // For Message, any length >= 22 is valid (data fills the remainder), so test below 22.
      const truncatedLength = name === "Message" ? 21 : contentLength - 1;
      // Keep the full valid bytes plus extra padding in the backing buffer so an unbounded reader
      // would read past the declared record boundary instead of hitting EOF.
      const buffer = new Uint8Array(bytes.byteLength + 64);
      buffer.set(withDeclaredLength(bytes, truncatedLength), 0);

      const reader = new McapByteReader(new DataView(buffer.buffer));
      expect(() => parseRecord(reader, true)).toThrow();
    },
  );

  it.each([
    {
      name: "Header with string length exceeding record content length",
      bytes: record(Opcode.HEADER, [...uint32LE(20), ...new Uint8Array(4)]),
      trailing: [],
    },
    {
      name: "Schema with name length exceeding record content length",
      bytes: record(Opcode.SCHEMA, [...uint16LE(1), ...uint32LE(20), ...new Uint8Array(4)]),
      trailing: [],
    },
    {
      name: "Channel with metadata map length exceeding record content length",
      bytes: record(Opcode.CHANNEL, [
        ...uint16LE(1),
        ...uint16LE(0),
        ...string("a"),
        ...string("b"),
        ...uint32LE(10),
        ...string("k"),
      ]),
      trailing: [...string("v")],
    },
    {
      name: "Chunk with compression string length exceeding record content length",
      bytes: record(Opcode.CHUNK, [
        ...uint64LE(0n),
        ...uint64LE(0n),
        ...uint64LE(0n),
        ...uint32LE(0),
        ...uint32LE(20),
        ...new Uint8Array(4),
      ]),
      trailing: [],
    },
    {
      name: "MessageIndex with records array length exceeding record content length",
      bytes: record(Opcode.MESSAGE_INDEX, [...uint16LE(1), ...uint32LE(32), ...new Uint8Array(16)]),
      trailing: [],
    },
    {
      name: "Attachment with name length exceeding record content length",
      bytes: record(Opcode.ATTACHMENT, [
        ...uint64LE(1n),
        ...uint64LE(2n),
        ...uint32LE(30),
        ...new Uint8Array(4),
      ]),
      trailing: [],
    },
    {
      name: "Statistics with channelMessageCounts map length exceeding record content length",
      bytes: record(Opcode.STATISTICS, [
        ...uint64LE(0n),
        ...uint16LE(0),
        ...uint32LE(0),
        ...uint32LE(0),
        ...uint32LE(0),
        ...uint32LE(0),
        ...uint64LE(0n),
        ...uint64LE(0n),
        ...uint32LE(10),
        ...uint16LE(1),
      ]),
      trailing: [...uint64LE(99n)],
    },
    {
      name: "Metadata with map length exceeding record content length",
      bytes: record(Opcode.METADATA, [...string("m"), ...uint32LE(10), ...string("k")]),
      trailing: [...string("v")],
    },
  ])("rejects $name even when subsequent bytes exist in the buffer", ({ bytes, trailing }) => {
    const buffer = new Uint8Array(bytes.byteLength + Math.max(trailing.length, 64));
    buffer.set(bytes, 0);
    buffer.set(trailing, bytes.byteLength);
    const reader = new McapByteReader(new DataView(buffer.buffer));
    expect(() => parseRecord(reader, true)).toThrow();
  });

  it("ignores unknown trailing extension fields within the declared record length", () => {
    const builder = new McapRecordBuilder({ padRecords: true });
    builder.writeHeader({ profile: "ros2", library: "test" });
    builder.writeSchema({ id: 1, name: "s", encoding: "e", data: new Uint8Array([1, 2]) });
    builder.writeChannel({
      id: 1,
      schemaId: 1,
      topic: "/t",
      messageEncoding: "json",
      metadata: new Map([["k", "v"]]),
    });
    builder.writeMetadata({ name: "m", metadata: new Map([["a", "b"]]) });

    const data = builder.buffer;
    const reader = new McapByteReader(new DataView(data.buffer, data.byteOffset, data.byteLength));
    const records: TypedMcapRecord[] = [];
    for (let rec; (rec = parseRecord(reader, true)); ) {
      records.push(rec);
    }
    expect(reader.bytesRemaining()).toBe(0);
    expect(records.map((r) => r.type)).toEqual(["Header", "Schema", "Channel", "Metadata"]);
  });

  it("rejects a truncated Footer followed by trailing magic in McapStreamReader", () => {
    const reader = new McapStreamReader();
    reader.append(
      new Uint8Array([
        ...MCAP_MAGIC,
        ...record(Opcode.FOOTER, [...uint64LE(0n), ...uint32LE(0)]),
        ...MCAP_MAGIC,
      ]),
    );
    expect(() => reader.nextRecord()).toThrow();
  });

  it("rejects a truncated DataEnd followed by Footer in McapStreamReader", () => {
    const reader = new McapStreamReader();
    reader.append(
      new Uint8Array([
        ...MCAP_MAGIC,
        ...record(Opcode.DATA_END, []),
        ...record(Opcode.FOOTER, [...uint64LE(0n), ...uint64LE(0n), ...uint32LE(0)]),
        ...MCAP_MAGIC,
      ]),
    );
    expect(() => reader.nextRecord()).toThrow();
  });

  it("rejects a Channel inside a chunk whose fields exceed its declared length", () => {
    const validChannel = record(Opcode.CHANNEL, [
      ...uint16LE(1),
      ...uint16LE(0),
      ...string("topic"),
      ...string("json"),
      ...keyValues(string, string, [["k", "v"]]),
    ]);
    // Declare a length shorter than the channel's fields; keep the full bytes + message after it
    // so an unbounded reader reads past the channel boundary and rewinds.
    const truncatedChannel = withDeclaredLength(validChannel, validChannel.byteLength - 9 - 2);
    const message = record(Opcode.MESSAGE, [
      ...uint16LE(1),
      ...uint32LE(0),
      ...uint64LE(1n),
      ...uint64LE(1n),
      1,
      2,
      3,
    ]);
    const chunkPayload = new Uint8Array([...truncatedChannel, ...message]);

    const reader = new McapStreamReader();
    reader.append(
      new Uint8Array([
        ...MCAP_MAGIC,
        ...record(Opcode.CHUNK, [
          ...uint64LE(1n),
          ...uint64LE(1n),
          ...uint64LE(BigInt(chunkPayload.byteLength)),
          ...uint32LE(crc32(chunkPayload)),
          ...string(""),
          ...uint64LE(BigInt(chunkPayload.byteLength)),
          ...chunkPayload,
        ]),
        ...record(Opcode.FOOTER, [...uint64LE(0n), ...uint64LE(0n), ...uint32LE(0)]),
        ...MCAP_MAGIC,
      ]),
    );
    expect(() => reader.nextRecord()).toThrow();
  });

  it("rejects a truncated summary record followed by another summary record in McapIndexedReader", async () => {
    const header = record(Opcode.HEADER, [...string(""), ...string("")]);
    const dataEnd = record(Opcode.DATA_END, [...uint32LE(0)]);
    const summaryStart = BigInt(MCAP_MAGIC.length + header.byteLength + dataEnd.byteLength);
    // Truncated SummaryOffset (8 content bytes instead of 17) followed by a valid Statistics
    // record so an unbounded reader reads past SummaryOffset into Statistics and rewinds cleanly.
    const truncatedSummaryOffset = record(Opcode.SUMMARY_OFFSET, [
      Opcode.CHANNEL,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
    ]);
    const statistics = record(Opcode.STATISTICS, [
      ...uint64LE(0n),
      ...uint16LE(0),
      ...uint32LE(0),
      ...uint32LE(0),
      ...uint32LE(0),
      ...uint32LE(0),
      ...uint64LE(0n),
      ...uint64LE(0n),
      ...uint32LE(0),
    ]);
    const file = new Uint8Array([
      ...MCAP_MAGIC,
      ...header,
      ...dataEnd,
      ...truncatedSummaryOffset,
      ...statistics,
      ...record(Opcode.FOOTER, [...uint64LE(summaryStart), ...uint64LE(0n), ...uint32LE(0)]),
      ...MCAP_MAGIC,
    ]);

    await expect(
      McapIndexedReader.Initialize({ readable: new TempBuffer(file) }),
    ).rejects.toThrow();
  });
});

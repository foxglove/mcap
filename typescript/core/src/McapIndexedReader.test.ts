import { crc32 } from "@foxglove/crc";
import { describe, expect, it, vi } from "vitest";

import { ChunkBuilder } from "./ChunkBuilder.ts";
import { McapIndexedReader } from "./McapIndexedReader.ts";
import { McapRecordBuilder } from "./McapRecordBuilder.ts";
import McapStreamReader from "./McapStreamReader.ts";
import { McapWriter } from "./McapWriter.ts";
import { TempBuffer } from "./TempBuffer.ts";
import { MCAP_MAGIC, Opcode } from "./constants.ts";
import {
  record,
  uint64LE,
  uint32LE,
  string,
  keyValues,
  collect,
  uint16LE,
  uint32PrefixedBytes,
} from "./testUtils.ts";
import type { Channel, TypedMcapRecord, TypedMcapRecords } from "./types.ts";

/**
 * Create an IReadable from a buffer. Simulates small buffer reuse to help test that readers aren't
 * holding onto buffers without copying them.
 */
function makeReadable(data: Uint8Array) {
  let readCalls = 0;
  const reusableBuffer = new Uint8Array(data.byteLength);
  return {
    get readCalls() {
      return readCalls;
    },
    size: async () => BigInt(data.length),
    read: async (offset: bigint, size: bigint) => {
      ++readCalls;
      if (offset > Number.MAX_SAFE_INTEGER || size > Number.MAX_SAFE_INTEGER) {
        throw new Error(`Read too large: offset ${offset}, size ${size}`);
      }
      if (offset < 0 || size < 0 || offset + size > data.length) {
        throw new Error(
          `Read out of range: offset ${offset}, size ${size} (data.length: ${data.length})`,
        );
      }
      reusableBuffer.set(
        new Uint8Array(data.buffer, data.byteOffset + Number(offset), Number(size)),
      );
      reusableBuffer.fill(0xff, Number(size));
      return new Uint8Array(reusableBuffer.buffer, 0, Number(size));
    },
  };
}

function writeChunkWithMessageIndexes(
  builder: McapRecordBuilder,
  chunk: ChunkBuilder,
  /** Size declared in the Chunk record; the returned ChunkIndex always carries the actual size. */
  uncompressedSize = BigInt(chunk.buffer.length),
): TypedMcapRecords["ChunkIndex"] {
  const chunkStartOffset = BigInt(builder.length);
  const chunkLength = builder.writeChunk({
    messageStartTime: chunk.messageStartTime,
    messageEndTime: chunk.messageEndTime,
    uncompressedSize,
    uncompressedCrc: 0,
    compression: "",
    records: chunk.buffer,
  });

  const messageIndexStart = BigInt(builder.length);
  let messageIndexLength = 0n;
  const chunkMessageIndexOffsets = new Map<number, bigint>();
  for (const messageIndex of chunk.indices) {
    chunkMessageIndexOffsets.set(messageIndex.channelId, messageIndexStart + messageIndexLength);
    messageIndexLength += builder.writeMessageIndex(messageIndex);
  }

  return {
    type: "ChunkIndex",
    messageStartTime: chunk.messageStartTime,
    messageEndTime: chunk.messageEndTime,
    chunkStartOffset,
    chunkLength,
    messageIndexOffsets: chunkMessageIndexOffsets,
    messageIndexLength,
    compression: "",
    compressedSize: BigInt(chunk.buffer.byteLength),
    uncompressedSize: BigInt(chunk.buffer.byteLength),
  };
}

describe("McapIndexedReader", () => {
  it("rejects files that are too small", async () => {
    await expect(
      McapIndexedReader.Initialize({
        readable: makeReadable(
          new Uint8Array([
            ...MCAP_MAGIC,
            ...record(Opcode.FOOTER, [
              ...uint64LE(0n), // summary start
              ...uint64LE(0n), // summary offset start
              ...uint32LE(0), // summary crc
            ]),
            ...MCAP_MAGIC,
          ]),
        ),
      }),
    ).rejects.toThrow("Unable to read header at beginning of file; found Footer");

    await expect(
      McapIndexedReader.Initialize({
        readable: makeReadable(
          new Uint8Array([
            ...MCAP_MAGIC,
            ...record(Opcode.HEADER, [
              ...string(""), // profile
              ...string(""), // library
            ]),
            ...MCAP_MAGIC,
          ]),
        ),
      }),
    ).rejects.toThrow("too small to be valid MCAP");
  });

  it("rejects unindexed file", async () => {
    const readable = makeReadable(
      new Uint8Array([
        ...MCAP_MAGIC,
        ...record(Opcode.HEADER, [
          ...string(""), // profile
          ...string(""), // library
        ]),
        ...record(Opcode.FOOTER, [
          ...uint64LE(0n), // summary start
          ...uint64LE(0n), // summary offset start
          ...uint32LE(0), // summary crc
        ]),
        ...MCAP_MAGIC,
      ]),
    );
    await expect(McapIndexedReader.Initialize({ readable })).rejects.toThrow("File is not indexed");
  });

  it("includes library in error messages", async () => {
    const readable = makeReadable(
      new Uint8Array([
        ...MCAP_MAGIC,
        ...record(Opcode.HEADER, [
          ...string(""), // profile
          ...string("lib"), // library
        ]),
        ...record(Opcode.FOOTER, [
          ...uint64LE(0n), // summary start
          ...uint64LE(0n), // summary offset start
          ...uint32LE(0), // summary crc
        ]),
        ...MCAP_MAGIC,
      ]),
    );
    await expect(McapIndexedReader.Initialize({ readable })).rejects.toThrow(
      "File is not indexed [library=lib]",
    );
  });

  it("rejects invalid index crc", async () => {
    const data = [
      ...MCAP_MAGIC,
      ...record(Opcode.HEADER, [
        ...string(""), // profile
        ...string(""), // library
      ]),
      ...record(Opcode.DATA_END, [...uint32LE(0)]),
    ];
    const summaryStart = data.length;

    data.push(
      ...record(Opcode.METADATA, [
        ...string("foobar"),
        ...keyValues(string, string, []), // metadata
      ]),
    );

    data.push(
      ...record(Opcode.FOOTER, [
        ...uint64LE(BigInt(summaryStart)), // summary start
        ...uint64LE(0n), // summary offset start
        ...uint32LE(crc32(new Uint8Array([42]))), // summary crc
      ]),
      ...MCAP_MAGIC,
    );
    const readable = makeReadable(new Uint8Array(data));
    await expect(McapIndexedReader.Initialize({ readable })).rejects.toThrow(
      "Incorrect summary CRC 1656343536 (expected 163128923)",
    );
  });

  it("parses index with schema and channel", async () => {
    const data = [
      ...MCAP_MAGIC,
      ...record(Opcode.HEADER, [
        ...string(""), // profile
        ...string(""), // library
      ]),
      ...record(Opcode.DATA_END, [...uint32LE(0)]),
    ];
    const summaryStart = data.length;
    data.push(
      ...record(Opcode.SCHEMA, [
        ...uint16LE(1), // schema id
        ...string("some data"), // schema name
        ...string("json"), // schema format
        ...uint32PrefixedBytes(new TextEncoder().encode("stuff")), // schema
      ]),
      ...record(Opcode.CHANNEL, [
        ...uint16LE(42), // channel id
        ...uint16LE(1), // schema id
        ...string("myTopic"), // topic
        ...string("utf12"), // encoding
        ...keyValues(string, string, [["foo", "bar"]]), // user data
      ]),
      ...record(Opcode.FOOTER, [
        ...uint64LE(BigInt(summaryStart)), // summary start
        ...uint64LE(0n), // summary offset start
        ...uint32LE(crc32(new Uint8Array(0))), // summary crc
      ]),
      ...MCAP_MAGIC,
    );
    const readable = makeReadable(new Uint8Array(data));
    const reader = await McapIndexedReader.Initialize({ readable });
    await expect(collect(reader.readMessages())).resolves.toEqual([]);
    expect(reader.channelsById).toEqual(
      new Map<number, TypedMcapRecords["Channel"]>([
        [
          42,
          {
            type: "Channel",
            id: 42,
            schemaId: 1,
            topic: "myTopic",
            messageEncoding: "utf12",
            metadata: new Map([["foo", "bar"]]),
          },
        ],
      ]),
    );
    expect(reader.schemasById).toEqual(
      new Map<number, TypedMcapRecords["Schema"]>([
        [
          1,
          {
            type: "Schema",
            id: 1,
            name: "some data",
            encoding: "json",
            data: new TextEncoder().encode("stuff"),
          },
        ],
      ]),
    );
    expect(readable.readCalls).toBe(4);
  });

  describe("indexed with single channel", () => {
    const message1: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: 42,
      sequence: 1,
      publishTime: 0n,
      logTime: 10n,
      data: new Uint8Array(),
    };
    const message2: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: 42,
      sequence: 2,
      publishTime: 1n,
      logTime: 11n,
      data: new Uint8Array(),
    };
    const message3: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: 42,
      sequence: 3,
      publishTime: 2n,
      logTime: 12n,
      data: new Uint8Array(),
    };
    it.each([
      { startTime: undefined, endTime: undefined, expected: [message1, message2, message3] },
      { startTime: 11n, endTime: 11n, expected: [message2] },
      { startTime: 11n, endTime: undefined, expected: [message2, message3] },
      { startTime: undefined, endTime: 11n, expected: [message1, message2] },
      { startTime: 10n, endTime: 12n, expected: [message1, message2, message3] },
    ])(
      "fetches chunk data and reads requested messages between $startTime and $endTime",
      async ({ startTime, endTime, expected }) => {
        const schema = record(Opcode.SCHEMA, [
          ...uint16LE(1), // schema id
          ...string("some data"), // schema name
          ...string("json"), // schema format
          ...uint32PrefixedBytes(new TextEncoder().encode("stuff")), // schema
        ]);
        const channel = record(Opcode.CHANNEL, [
          ...uint16LE(42), // channel id
          ...uint16LE(1), // schema id
          ...string("myTopic"), // topic
          ...string("utf12"), // message encoding
          ...keyValues(string, string, [["foo", "bar"]]), // user data
        ]);
        const message1Data = record(Opcode.MESSAGE, [
          ...uint16LE(message1.channelId),
          ...uint32LE(message1.sequence),
          ...uint64LE(message1.logTime),
          ...uint64LE(message1.publishTime),
        ]);
        const message2Data = record(Opcode.MESSAGE, [
          ...uint16LE(message2.channelId),
          ...uint32LE(message2.sequence),
          ...uint64LE(message2.logTime),
          ...uint64LE(message2.publishTime),
        ]);
        const message3Data = record(Opcode.MESSAGE, [
          ...uint16LE(message3.channelId),
          ...uint32LE(message3.sequence),
          ...uint64LE(message3.logTime),
          ...uint64LE(message3.publishTime),
        ]);
        const chunkContents = [...schema, ...channel];
        const message1Offset = BigInt(chunkContents.length);
        chunkContents.push(...message1Data);
        const message2Offset = BigInt(chunkContents.length);
        chunkContents.push(...message2Data);
        const message3Offset = BigInt(chunkContents.length);
        chunkContents.push(...message3Data);

        const data = [
          ...MCAP_MAGIC,
          ...record(Opcode.HEADER, [
            ...string(""), // profile
            ...string(""), // library
          ]),
        ];
        const chunkOffset = BigInt(data.length);
        data.push(
          ...record(Opcode.CHUNK, [
            ...uint64LE(0n), // start time
            ...uint64LE(0n), // end time
            ...uint64LE(BigInt(chunkContents.length)), // decompressed size
            ...uint32LE(crc32(new Uint8Array(chunkContents))), // decompressed crc32
            ...string(""), // compression
            ...uint64LE(BigInt(chunkContents.length)),
            ...chunkContents,
          ]),
        );
        const chunkLength = BigInt(data.length) - chunkOffset;
        const messageIndexOffset = BigInt(data.length);
        data.push(
          ...record(Opcode.MESSAGE_INDEX, [
            ...uint16LE(42), // channel id
            ...keyValues(uint64LE, uint64LE, [
              [message1.logTime, message1Offset],
              [message2.logTime, message2Offset],
              [message3.logTime, message3Offset],
            ]), // records
          ]),
        );
        const messageIndexLength = BigInt(data.length) - messageIndexOffset;
        data.push(...record(Opcode.DATA_END, [...uint32LE(0)]));
        const summaryStart = data.length;
        data.push(
          ...channel,
          ...record(Opcode.CHUNK_INDEX, [
            ...uint64LE(message1.logTime), // start time
            ...uint64LE(message3.logTime), // end time
            ...uint64LE(chunkOffset), // offset
            ...uint64LE(chunkLength), // chunk length
            ...keyValues(uint16LE, uint64LE, [[42, messageIndexOffset]]), // message index offsets
            ...uint64LE(messageIndexLength), // message index length
            ...string(""), // compression
            ...uint64LE(BigInt(chunkContents.length)), // compressed size
            ...uint64LE(BigInt(chunkContents.length)), // uncompressed size
          ]),
          ...record(Opcode.FOOTER, [
            ...uint64LE(BigInt(summaryStart)), // summary start
            ...uint64LE(0n), // summary offset start
            ...uint32LE(crc32(new Uint8Array(0))), // summary crc
          ]),
          ...MCAP_MAGIC,
        );

        // A read of all three messages scans the chunk. A read that leaves some out also reads
        // the chunk's message index.
        const expectedReadCalls = expected.length === 3 ? 5 : 6;

        {
          const readable = makeReadable(new Uint8Array(data));
          const reader = await McapIndexedReader.Initialize({ readable });
          const collected = await collect(
            reader.readMessages({ startingAt: startTime, endingAt: endTime }),
          );
          expect(collected).toEqual(expected);
          expect(readable.readCalls).toBe(expectedReadCalls);
        }

        {
          const readable = makeReadable(new Uint8Array(data));
          const reader = await McapIndexedReader.Initialize({ readable });
          const collected = await collect(
            reader.readMessages({ startingAt: startTime, endingAt: endTime, reverse: true }),
          );
          expect(collected).toEqual(expected.reverse());
          expect(readable.readCalls).toBe(expectedReadCalls);
        }
      },
    );
  });

  describe("indexed with multiple channels", () => {
    const messages = [
      {
        type: "Message",
        sequence: 1,
        publishTime: 0n,
        logTime: 10n,
        data: new Uint8Array(),
      },
      {
        type: "Message",
        sequence: 2,
        publishTime: 1n,
        logTime: 11n,
        data: new Uint8Array(),
      },
    ];
    it.each([
      { startTime: undefined, endTime: undefined, expectedIndices: [0, 1] },
      { startTime: undefined, endTime: 10n, expectedIndices: [0] },
      { startTime: 11n, endTime: 11n, expectedIndices: [1] },
      { startTime: 11n, endTime: undefined, expectedIndices: [1] },
      { startTime: undefined, endTime: 11n, expectedIndices: [0, 1] },
      { startTime: 10n, endTime: 12n, expectedIndices: [0, 1] },
    ])(
      "fetches chunk data and reads requested messages between $startTime and $endTime",
      async ({ startTime, endTime, expectedIndices }) => {
        const tempBuffer = new TempBuffer();
        const writer = new McapWriter({ writable: tempBuffer });
        await writer.start({ library: "", profile: "" });
        const channelId1 = await writer.registerChannel({
          topic: "test1",
          schemaId: 0,
          messageEncoding: "json",
          metadata: new Map(),
        });
        const channelId2 = await writer.registerChannel({
          topic: "test2",
          schemaId: 0,
          messageEncoding: "json",
          metadata: new Map(),
        });
        const channelIds = [channelId1, channelId2];
        await writer.addMessage({ channelId: channelId1, ...messages[0]! });
        await writer.addMessage({ channelId: channelId2, ...messages[1]! });
        await writer.end();

        {
          const reader = await McapIndexedReader.Initialize({ readable: tempBuffer });
          const collected = await collect(
            reader.readMessages({ startingAt: startTime, endingAt: endTime }),
          );
          expect(collected).toEqual(
            expectedIndices.map((i) => ({ channelId: channelIds[i]!, ...messages[i]! })),
          );
        }

        {
          const reader = await McapIndexedReader.Initialize({ readable: tempBuffer });
          const collected = await collect(
            reader.readMessages({ startingAt: startTime, endingAt: endTime, reverse: true }),
          );
          expect(collected).toEqual(
            expectedIndices.map((i) => ({ channelId: channelIds[i]!, ...messages[i]! })).reverse(),
          );
        }
      },
    );

    it("supports explicit time range bounds", async () => {
      const tempBuffer = new TempBuffer();
      const writer = new McapWriter({ writable: tempBuffer });
      await writer.start({ library: "", profile: "" });
      const channelId1 = await writer.registerChannel({
        topic: "test1",
        schemaId: 0,
        messageEncoding: "json",
        metadata: new Map(),
      });
      const channelId2 = await writer.registerChannel({
        topic: "test2",
        schemaId: 0,
        messageEncoding: "json",
        metadata: new Map(),
      });
      const channelIds = [channelId1, channelId2];
      await writer.addMessage({ channelId: channelId1, ...messages[0]! });
      await writer.addMessage({ channelId: channelId2, ...messages[1]! });
      await writer.end();

      const readWith = async (args: {
        startTime?: bigint;
        endTime?: bigint;
        startingAt?: bigint;
        startingAfter?: bigint;
        endingAt?: bigint;
        endingBefore?: bigint;
      }) => {
        const reader = await McapIndexedReader.Initialize({ readable: tempBuffer });
        return await collect(reader.readMessages(args));
      };

      const expectIndices = (indices: number[]) =>
        indices.map((i) => ({ channelId: channelIds[i]!, ...messages[i]! }));

      // Messages have log times 10 and 11. Inclusive and exclusive bounds on both sides:
      await expect(readWith({ startingAt: 10n, endingAt: 11n })).resolves.toEqual(
        expectIndices([0, 1]),
      );
      await expect(readWith({ startingAt: 10n, endingBefore: 11n })).resolves.toEqual(
        expectIndices([0]),
      );
      await expect(readWith({ startingAfter: 10n, endingAt: 11n })).resolves.toEqual(
        expectIndices([1]),
      );
      // Equal inclusive bounds select the single matching log time.
      await expect(readWith({ startingAt: 10n, endingAt: 10n })).resolves.toEqual(
        expectIndices([0]),
      );
      // The deprecated names keep their historical (inclusive) behavior.
      await expect(readWith({ startTime: 10n, endTime: 10n })).resolves.toEqual(expectIndices([0]));
      // A crossed range throws; an empty range or a bound beyond the file's range does not.
      await expect(readWith({ startingAt: 11n, endingBefore: 10n })).rejects.toThrow(
        "end time cannot come before start time",
      );
      await expect(readWith({ startingAt: 11n, endingBefore: 11n })).resolves.toEqual(
        expectIndices([]),
      );
      await expect(readWith({ startingAt: 99n })).resolves.toEqual(expectIndices([]));
      // At most one bound per side may be provided.
      await expect(readWith({ startingAt: 10n, startingAfter: 10n })).rejects.toThrow(
        "at most one of startTime, startingAt, startingAfter",
      );
      await expect(readWith({ endTime: 11n, endingBefore: 11n })).rejects.toThrow(
        "at most one of endTime, endingAt, endingBefore",
      );
    });

    it("keeps every message at an inclusive bound shared by several messages", async () => {
      const tempBuffer = new TempBuffer();
      // A zero chunk size puts every message in its own chunk, so the duplicates span chunks.
      const writer = new McapWriter({ writable: tempBuffer, chunkSize: 0 });
      await writer.start({ library: "", profile: "" });
      const channelId = await writer.registerChannel({
        topic: "test",
        schemaId: 0,
        messageEncoding: "json",
        metadata: new Map(),
      });
      const written = [2n, 3n, 3n, 3n, 4n].map((logTime, i) => ({
        type: "Message" as const,
        channelId,
        sequence: i,
        publishTime: logTime,
        logTime,
        data: new Uint8Array(),
      }));
      for (const message of written) {
        await writer.addMessage(message);
      }
      await writer.end();

      const reader = await McapIndexedReader.Initialize({ readable: tempBuffer });
      expect(reader.chunkIndexes).toHaveLength(written.length);

      for (const reverse of [false, true]) {
        const readWith = async (args: {
          startingAt?: bigint;
          startingAfter?: bigint;
          endingAt?: bigint;
          endingBefore?: bigint;
        }) => await collect(reader.readMessages({ ...args, reverse }));
        const expected = (indices: number[]) => {
          const picked = indices.map((i) => written[i]!);
          return reverse ? picked.reverse() : picked;
        };
        // Equal inclusive bounds keep every message at that log time, across chunks.
        await expect(readWith({ startingAt: 3n, endingAt: 3n })).resolves.toEqual(
          expected([1, 2, 3]),
        );
        // The exclusive spellings drop every one of them.
        await expect(readWith({ startingAfter: 3n })).resolves.toEqual(expected([4]));
        await expect(readWith({ endingBefore: 3n })).resolves.toEqual(expected([0]));
      }
    });

    it("includes a message logged at the maximum timestamp", async () => {
      const maxTime = 2n ** 64n - 1n;
      const tempBuffer = new TempBuffer();
      const writer = new McapWriter({ writable: tempBuffer });
      await writer.start({ library: "", profile: "" });
      const channelId = await writer.registerChannel({
        topic: "test1",
        schemaId: 0,
        messageEncoding: "json",
        metadata: new Map(),
      });
      await writer.addMessage({ channelId, ...messages[0]! });
      await writer.addMessage({ channelId, ...messages[1]!, logTime: maxTime });
      await writer.end();

      const reader = await McapIndexedReader.Initialize({ readable: tempBuffer });
      const collectedDefault = await collect(reader.readMessages());
      expect(collectedDefault.map((m) => m.logTime)).toEqual([10n, maxTime]);
      const collectedBounded = await collect(reader.readMessages({ endingAt: maxTime }));
      expect(collectedBounded.map((m) => m.logTime)).toEqual([10n, maxTime]);
      // No log time is strictly after the maximum timestamp.
      const collectedAfterMax = await collect(reader.readMessages({ startingAfter: maxTime }));
      expect(collectedAfterMax).toEqual([]);
      // With an end bound that also reaches the maximum it is still an empty query.
      const collectedAfterMaxBounded = await collect(
        reader.readMessages({ startingAfter: maxTime, endingAt: maxTime }),
      );
      expect(collectedAfterMaxBounded).toEqual([]);
      // An end bound that stops short of the maximum makes the range crossed, as it does for
      // an inclusive lower bound at the maximum.
      for (const args of [
        { startingAfter: maxTime, endingBefore: 5n },
        { startingAfter: maxTime, endingAt: 5n },
        { startingAt: maxTime, endingBefore: 5n },
      ]) {
        await expect(collect(reader.readMessages(args))).rejects.toThrow(
          "end time cannot come before start time",
        );
      }
      // startingAfter below the maximum keeps its normal exclusive behavior.
      const collectedAfter = await collect(reader.readMessages({ startingAfter: 10n }));
      expect(collectedAfter.map((m) => m.logTime)).toEqual([maxTime]);
    });
  });

  it("sorts and merges out-of-order and overlapping chunks", async () => {
    const channel1: TypedMcapRecord = {
      type: "Channel",
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const makeMessage = (idx: number): TypedMcapRecords["Message"] => {
      return {
        type: "Message",
        channelId: channel1.id,
        sequence: idx,
        logTime: BigInt(idx),
        publishTime: 0n,
        data: new Uint8Array(),
      };
    };
    const message1 = makeMessage(1);
    const message2 = makeMessage(2);
    const message3 = makeMessage(3);
    const message4 = makeMessage(4);
    const message5 = makeMessage(5);
    const message6 = makeMessage(6);

    const chunk1 = new ChunkBuilder({ useMessageIndex: true });
    chunk1.addChannel(channel1);
    chunk1.addMessage(message6);

    const chunk2 = new ChunkBuilder({ useMessageIndex: true });
    chunk2.addChannel(channel1);
    chunk2.addMessage(message2);
    chunk2.addMessage(message5);

    const chunk3 = new ChunkBuilder({ useMessageIndex: true });
    chunk3.addChannel(channel1);
    chunk3.addMessage(message4);
    chunk3.addMessage(message3);

    const chunk4 = new ChunkBuilder({ useMessageIndex: true });
    chunk4.addChannel(channel1);
    chunk4.addMessage(message1);

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });

    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [];
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk1));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk2));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk3));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk4));

    builder.writeDataEnd({ dataSectionCrc: 0 });

    const summaryStart = BigInt(builder.length);

    for (const index of chunkIndexes) {
      builder.writeChunkIndex(index);
    }

    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    const reader = await McapIndexedReader.Initialize({ readable: makeReadable(builder.buffer) });
    await expect(collect(reader.readMessages())).resolves.toEqual([
      message1,
      message2,
      message3,
      message4,
      message5,
      message6,
    ]);
  });

  it("supports reading topics that only occur in some chunks", async () => {
    const channel1: TypedMcapRecords["Channel"] = {
      type: "Channel",
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const channel2: TypedMcapRecords["Channel"] = {
      type: "Channel",
      id: 2,
      schemaId: 0,
      topic: "b",
      messageEncoding: "utf13",
      metadata: new Map(),
    };

    const message1: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: channel1.id,
      sequence: 0,
      logTime: 0n,
      publishTime: 0n,
      data: new Uint8Array(),
    };
    const message2: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: channel2.id,
      sequence: 0,
      logTime: 1n,
      publishTime: 1n,
      data: new Uint8Array(),
    };

    const chunk1 = new ChunkBuilder({ useMessageIndex: true });
    chunk1.addChannel(channel1);
    chunk1.addMessage(message1);

    const chunk2 = new ChunkBuilder({ useMessageIndex: true });
    chunk2.addChannel(channel2);
    chunk2.addMessage(message2);

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });

    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [];
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk1));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk2));

    builder.writeDataEnd({ dataSectionCrc: 0 });

    const summaryStart = BigInt(builder.length);
    builder.writeChannel(channel1);
    builder.writeChannel(channel2);
    for (const index of chunkIndexes) {
      builder.writeChunkIndex(index);
    }

    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    const reader = await McapIndexedReader.Initialize({ readable: makeReadable(builder.buffer) });
    await expect(collect(reader.readMessages({ topics: ["b"] }))).resolves.toEqual([message2]);
  });

  it("uses stable sort when loading overlapping chunks", async () => {
    const channel1: TypedMcapRecord = {
      type: "Channel",
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const makeMessage = (idx: number): TypedMcapRecords["Message"] => {
      return {
        type: "Message",
        channelId: channel1.id,
        sequence: idx,
        logTime: BigInt(idx),
        publishTime: 0n,
        data: new Uint8Array(),
      };
    };

    const message3 = makeMessage(3);
    const message4 = makeMessage(4);
    const message5 = makeMessage(5);
    const message6 = makeMessage(6);

    /* Chunks have this layout:
      1: [3       6]
      2:   [4]
      3:      [5]
    */

    const chunk1 = new ChunkBuilder({ useMessageIndex: true });
    chunk1.addChannel(channel1);
    chunk1.addMessage(message3);
    chunk1.addMessage(message6);

    const chunk2 = new ChunkBuilder({ useMessageIndex: true });
    chunk2.addChannel(channel1);
    chunk2.addMessage(message4);

    const chunk3 = new ChunkBuilder({ useMessageIndex: true });
    chunk3.addChannel(channel1);
    chunk3.addMessage(message5);

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });

    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [];
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk1));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk2));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk3));

    builder.writeDataEnd({ dataSectionCrc: 0 });

    const summaryStart = BigInt(builder.length);

    for (const index of chunkIndexes) {
      builder.writeChunkIndex(index);
    }

    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    for (const reverse of [true, false]) {
      let expected = [message3, message4, message5, message6];
      if (reverse) {
        expected = expected.reverse();
      }

      const readable = makeReadable(builder.buffer);
      const reader = await McapIndexedReader.Initialize({ readable });
      expect(readable.readCalls).toEqual(4);

      const messageIter = reader.readMessages({ reverse });
      expect(readable.readCalls).toEqual(4);

      const collected = [];

      // Every message is wanted, so each chunk is scanned: one read as its turn comes.
      collected.push((await messageIter.next()).value);
      expect(readable.readCalls).toEqual(5);
      collected.push((await messageIter.next()).value);
      expect(readable.readCalls).toEqual(6);
      collected.push((await messageIter.next()).value);
      expect(readable.readCalls).toEqual(7);
      collected.push((await messageIter.next()).value);
      expect(readable.readCalls).toEqual(7);

      expect(collected).toEqual(expected);
    }
  });

  it("handles multiple messages at same timestamp", async () => {
    const tempBuffer = new TempBuffer();
    const writer = new McapWriter({ writable: tempBuffer });
    await writer.start({ library: "", profile: "" });
    const channelId1 = await writer.registerChannel({
      topic: "test1",
      schemaId: 0,
      messageEncoding: "",
      metadata: new Map(),
    });
    const message1: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: channelId1,
      sequence: 1,
      logTime: 0n,
      publishTime: 0n,
      data: new Uint8Array([1]),
    };
    const message2: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: channelId1,
      sequence: 2,
      logTime: 0n,
      publishTime: 0n,
      data: new Uint8Array([2]),
    };
    const message3: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: channelId1,
      sequence: 3,
      logTime: 0n,
      publishTime: 0n,
      data: new Uint8Array([3]),
    };
    await writer.addMessage(message1);
    await writer.addMessage(message2);
    await writer.addMessage(message3);
    await writer.end();

    for (const reverse of [true, false]) {
      let expected = [message1, message2, message3];
      if (reverse) {
        expected = expected.reverse();
      }

      const reader = await McapIndexedReader.Initialize({ readable: tempBuffer });

      expect(await collect(reader.readMessages({ reverse }))).toEqual(expected);
    }
  });

  it("ensure that chunks are loaded only when needed", async () => {
    const channelA: TypedMcapRecord = {
      type: "Channel",
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const channelB: TypedMcapRecord = {
      type: "Channel",
      id: 2,
      schemaId: 0,
      topic: "b",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const makeMessage = (channel: Channel, idx: number): TypedMcapRecords["Message"] => {
      return {
        type: "Message",
        channelId: channel.id,
        sequence: idx,
        logTime: BigInt(idx),
        publishTime: 0n,
        data: new Uint8Array(),
      };
    };

    const messageA1 = makeMessage(channelA, 1);
    const messageB1 = makeMessage(channelB, 1);
    const messageB2 = makeMessage(channelB, 2);

    const chunk1 = new ChunkBuilder({ useMessageIndex: true });
    chunk1.addChannel(channelA);
    chunk1.addChannel(channelB);
    chunk1.addMessage(messageA1);
    chunk1.addMessage(messageB2);

    const chunk2 = new ChunkBuilder({ useMessageIndex: true });
    chunk2.addChannel(channelB);
    chunk2.addMessage(messageB1);

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });

    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [];
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk1));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk2));

    builder.writeDataEnd({ dataSectionCrc: 0 });

    const summaryStart = BigInt(builder.length);

    builder.writeChannel(channelA);
    builder.writeChannel(channelB);

    for (const index of chunkIndexes) {
      builder.writeChunkIndex(index);
    }

    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    {
      const readable = makeReadable(builder.buffer);
      const reader = await McapIndexedReader.Initialize({ readable });
      expect(readable.readCalls).toEqual(4);

      const messageIter = reader.readMessages({ topics: [channelB.topic] });
      expect(readable.readCalls).toEqual(4);

      const collected = [];

      // Chunk 1 also holds channel A, so its index is read; chunk 2 is scanned.
      collected.push((await messageIter.next()).value);
      expect(readable.readCalls).toEqual(6);
      collected.push((await messageIter.next()).value);
      expect(readable.readCalls).toEqual(7);

      expect(collected).toEqual([messageB1, messageB2]);
    }

    {
      const readable = makeReadable(builder.buffer);
      const reader = await McapIndexedReader.Initialize({ readable });
      expect(readable.readCalls).toEqual(4);

      const messageIter = reader.readMessages({ topics: [channelB.topic], reverse: true });
      expect(readable.readCalls).toEqual(4);

      const collected = [];

      collected.push((await messageIter.next()).value);
      expect(readable.readCalls).toEqual(6);
      collected.push((await messageIter.next()).value);
      expect(readable.readCalls).toEqual(7);

      expect(collected).toEqual([messageB1, messageB2].reverse());
    }
  });

  it("caches message indexes across readMessages() calls when messageIndexCacheSizeBytes > 0", async () => {
    const channelA: TypedMcapRecord = {
      type: "Channel",
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const channelB: TypedMcapRecord = {
      type: "Channel",
      id: 2,
      schemaId: 0,
      topic: "b",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const makeMessage = (channel: Channel, idx: number): TypedMcapRecords["Message"] => ({
      type: "Message",
      channelId: channel.id,
      sequence: idx,
      logTime: BigInt(idx),
      publishTime: 0n,
      data: new Uint8Array(),
    });

    const messageA1 = makeMessage(channelA, 1);
    const messageA2 = makeMessage(channelA, 3);
    const messageB1 = makeMessage(channelB, 2);

    const chunk1 = new ChunkBuilder({ useMessageIndex: true });
    chunk1.addChannel(channelA);
    chunk1.addChannel(channelB);
    chunk1.addMessage(messageA1);
    chunk1.addMessage(messageB1);
    chunk1.addMessage(messageA2);

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });
    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [
      writeChunkWithMessageIndexes(builder, chunk1),
    ];
    builder.writeDataEnd({ dataSectionCrc: 0 });

    const summaryStart = BigInt(builder.length);
    builder.writeChannel(channelA);
    builder.writeChannel(channelB);
    for (const index of chunkIndexes) {
      builder.writeChunkIndex(index);
    }
    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    // Compute the [start, end) byte range occupied by the message index section of each chunk.
    const messageIndexRanges = chunkIndexes.map((chunkIndex) => {
      let start: bigint | undefined;
      for (const offset of chunkIndex.messageIndexOffsets.values()) {
        if (start == undefined || offset < start) {
          start = offset;
        }
      }
      if (start == undefined) {
        throw new Error("expected chunk to have message index offsets");
      }
      return { start, end: start + chunkIndex.messageIndexLength };
    });

    const reads: { offset: bigint; size: bigint }[] = [];
    const underlyingReadable = makeReadable(builder.buffer);
    const recordingReadable = {
      size: underlyingReadable.size.bind(underlyingReadable),
      read: async (offset: bigint, size: bigint) => {
        reads.push({ offset, size });
        return await underlyingReadable.read(offset, size);
      },
    };

    const overlapsMessageIndex = ({ offset, size }: { offset: bigint; size: bigint }) =>
      messageIndexRanges.some(({ start, end }) => offset < end && offset + size > start);

    const reader = await McapIndexedReader.Initialize({
      readable: recordingReadable,
      messageIndexCacheSizeBytes: 1024 * 1024,
    });

    reads.length = 0;
    const firstPass = await collect(reader.readMessages({ topics: [channelA.topic] }));
    expect(firstPass).toEqual([messageA1, messageA2]);
    const firstPassReads = reads.slice();
    expect(firstPassReads.some(overlapsMessageIndex)).toBe(true);

    reads.length = 0;
    const secondPass = await collect(reader.readMessages({ topics: [channelA.topic] }));
    expect(secondPass).toEqual([messageA1, messageA2]);
    expect(reads.some(overlapsMessageIndex)).toBe(false);

    reads.length = 0;
    const thirdPass = await collect(reader.readMessages({ topics: [channelB.topic] }));
    expect(thirdPass).toEqual([messageB1]);
    expect(reads.some(overlapsMessageIndex)).toBe(false);
  });

  it("re-reads message indexes across readMessages() calls when messageIndexCacheSizeBytes is not set", async () => {
    const channel: TypedMcapRecord = {
      type: "Channel",
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const message: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: channel.id,
      sequence: 1,
      logTime: 1n,
      publishTime: 0n,
      data: new Uint8Array(),
    };

    const chunk = new ChunkBuilder({ useMessageIndex: true });
    chunk.addChannel(channel);
    chunk.addMessage(message);
    // A later message that the reads below leave out, so that they use the message index.
    chunk.addMessage({ ...message, sequence: 2, logTime: 2n });

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });
    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [
      writeChunkWithMessageIndexes(builder, chunk),
    ];
    builder.writeDataEnd({ dataSectionCrc: 0 });

    const summaryStart = BigInt(builder.length);
    builder.writeChannel(channel);
    for (const index of chunkIndexes) {
      builder.writeChunkIndex(index);
    }
    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    const chunkIndex = chunkIndexes[0]!;
    let messageIndexStart: bigint | undefined;
    for (const offset of chunkIndex.messageIndexOffsets.values()) {
      if (messageIndexStart == undefined || offset < messageIndexStart) {
        messageIndexStart = offset;
      }
    }
    const messageIndexRange = {
      start: messageIndexStart!,
      end: messageIndexStart! + chunkIndex.messageIndexLength,
    };

    const reads: { offset: bigint; size: bigint }[] = [];
    const underlyingReadable = makeReadable(builder.buffer);
    const recordingReadable = {
      size: underlyingReadable.size.bind(underlyingReadable),
      read: async (offset: bigint, size: bigint) => {
        reads.push({ offset, size });
        return await underlyingReadable.read(offset, size);
      },
    };
    const overlapsMessageIndex = ({ offset, size }: { offset: bigint; size: bigint }) =>
      offset < messageIndexRange.end && offset + size > messageIndexRange.start;

    const reader = await McapIndexedReader.Initialize({ readable: recordingReadable });

    reads.length = 0;
    expect(await collect(reader.readMessages({ endingAt: 1n }))).toEqual([message]);
    expect(reads.some(overlapsMessageIndex)).toBe(true);

    reads.length = 0;
    expect(await collect(reader.readMessages({ endingAt: 1n }))).toEqual([message]);
    // Without caching, the message index is re-read on every call.
    expect(reads.some(overlapsMessageIndex)).toBe(true);
  });

  it("reads metadata records", async () => {
    const data = [
      ...MCAP_MAGIC,
      ...record(Opcode.HEADER, [
        ...string(""), // profile
        ...string(""), // library
      ]),
    ];
    const metadata1Start = data.length;
    data.push(
      ...record(Opcode.METADATA, [
        ...string("foo"), // name
        ...keyValues(string, string, [
          ["a", "1"],
          ["b", "2"],
        ]), // metadata
      ]),
    );
    const metadata2Start = data.length;
    data.push(
      ...record(Opcode.METADATA, [
        ...string("bar"), // name
        ...keyValues(string, string, [
          ["x", "10"],
          ["y", "20"],
        ]), // metadata
      ]),
    );
    const metadata3Start = data.length;
    data.push(
      ...record(Opcode.METADATA, [
        ...string("foo"), // name
        ...keyValues(string, string, [["b", "4"]]), // metadata
      ]),
    );
    const dataEndStart = data.length;
    data.push(
      ...record(Opcode.DATA_END, [
        ...uint32LE(0), // data crc
      ]),
    );
    const summaryStart = data.length;
    data.push(
      ...record(Opcode.METADATA_INDEX, [
        ...uint64LE(BigInt(metadata1Start)), // offset
        ...uint64LE(BigInt(metadata2Start - metadata1Start)), // length
        ...string("foo"), // name
      ]),
      ...record(Opcode.METADATA_INDEX, [
        ...uint64LE(BigInt(metadata2Start)), // offset
        ...uint64LE(BigInt(metadata3Start - metadata2Start)), // length
        ...string("bar"), // name
      ]),
      ...record(Opcode.METADATA_INDEX, [
        ...uint64LE(BigInt(metadata3Start)), // offset
        ...uint64LE(BigInt(dataEndStart - metadata3Start)), // length
        ...string("foo"), // name
      ]),
      ...record(Opcode.FOOTER, [
        ...uint64LE(BigInt(summaryStart)), // summary start
        ...uint64LE(0n), // summary offset start
        ...uint32LE(0), // summary crc
      ]),
      ...MCAP_MAGIC,
    );
    const readable = makeReadable(new Uint8Array(data));
    const reader = await McapIndexedReader.Initialize({ readable });

    expect(reader.metadataIndexes).toHaveLength(3);

    let metadata = await collect(reader.readMetadata());
    expect(metadata).toEqual([
      {
        name: "foo",
        metadata: new Map([
          ["a", "1"],
          ["b", "2"],
        ]),
        type: "Metadata",
      },
      {
        name: "bar",
        metadata: new Map([
          ["x", "10"],
          ["y", "20"],
        ]),
        type: "Metadata",
      },
      {
        name: "foo",
        metadata: new Map([["b", "4"]]),
        type: "Metadata",
      },
    ]);

    metadata = await collect(reader.readMetadata({ name: "bar" }));
    expect(metadata).toEqual([
      {
        name: "bar",
        metadata: new Map([
          ["x", "10"],
          ["y", "20"],
        ]),
        type: "Metadata",
      },
    ]);
  });

  it("reads attachment records", async () => {
    const data = [
      ...MCAP_MAGIC,
      ...record(Opcode.HEADER, [
        ...string(""), // profile
        ...string(""), // library
      ]),
    ];
    const attachment1Start = data.length;
    data.push(
      ...record(Opcode.ATTACHMENT, [
        ...uint64LE(1n), // log time
        ...uint64LE(2n), // create time
        ...string("foo"), // name
        ...string("text/plain"), // media type
        ...uint64LE(5n), // data length
        ...new Uint8Array([0x68, 0x65, 0x6c, 0x6c, 0x6f]), // data
        ...uint32LE(0), // data crc
      ]),
    );
    const attachment2Start = data.length;
    data.push(
      ...record(Opcode.ATTACHMENT, [
        ...uint64LE(4n), // log time
        ...uint64LE(5n), // create time
        ...string("bar"), // name
        ...string("application/octet-stream"), // media type
        ...uint64LE(3n), // data length
        ...new Uint8Array([1, 2, 3]), // data
        ...uint32LE(0), // data crc
      ]),
    );
    const attachment3Start = data.length;
    data.push(
      ...record(Opcode.ATTACHMENT, [
        ...uint64LE(6n), // log time
        ...uint64LE(7n), // create time
        ...string("foo"), // name
        ...string("application/json"), // media type
        ...uint64LE(2n), // data length
        ...new Uint8Array([0x7b, 0x7d]), // data
        ...uint32LE(0), // data crc
      ]),
    );
    const dataEndStart = data.length;
    data.push(
      ...record(Opcode.DATA_END, [
        ...uint32LE(0), // data crc
      ]),
    );
    const summaryStart = data.length;
    data.push(
      ...record(Opcode.ATTACHMENT_INDEX, [
        ...uint64LE(BigInt(attachment1Start)), // offset
        ...uint64LE(BigInt(attachment2Start - attachment1Start)), // length
        ...uint64LE(1n), // log time
        ...uint64LE(2n), // create time
        ...uint64LE(5n), // data size
        ...string("foo"), // name
        ...string("text/plain"), // media type
      ]),
      ...record(Opcode.ATTACHMENT_INDEX, [
        ...uint64LE(BigInt(attachment2Start)), // offset
        ...uint64LE(BigInt(attachment3Start - attachment2Start)), // length
        ...uint64LE(4n), // log time
        ...uint64LE(5n), // create time
        ...uint64LE(3n), // data size
        ...string("bar"), // name
        ...string("application/octet-stream"), // media type
      ]),
      ...record(Opcode.ATTACHMENT_INDEX, [
        ...uint64LE(BigInt(attachment3Start)), // offset
        ...uint64LE(BigInt(dataEndStart - attachment3Start)), // length
        ...uint64LE(6n), // log time
        ...uint64LE(7n), // create time
        ...uint64LE(2n), // data size
        ...string("foo"), // name
        ...string("application/json"), // media type
      ]),
      ...record(Opcode.FOOTER, [
        ...uint64LE(BigInt(summaryStart)), // summary start
        ...uint64LE(0n), // summary offset start
        ...uint32LE(0), // summary crc
      ]),
      ...MCAP_MAGIC,
    );
    const readable = makeReadable(new Uint8Array(data));
    const reader = await McapIndexedReader.Initialize({ readable });

    expect(reader.attachmentIndexes).toHaveLength(3);

    let attachments = await collect(reader.readAttachments());
    expect(attachments).toEqual([
      {
        name: "foo",
        logTime: 1n,
        createTime: 2n,
        mediaType: "text/plain",
        data: new Uint8Array([0x68, 0x65, 0x6c, 0x6c, 0x6f]),
        type: "Attachment",
      },
      {
        name: "bar",
        logTime: 4n,
        createTime: 5n,
        mediaType: "application/octet-stream",
        data: new Uint8Array([1, 2, 3]),
        type: "Attachment",
      },
      {
        name: "foo",
        logTime: 6n,
        createTime: 7n,
        mediaType: "application/json",
        data: new Uint8Array([0x7b, 0x7d]),
        type: "Attachment",
      },
    ]);

    attachments = await collect(reader.readAttachments({ name: "bar" }));
    expect(attachments).toEqual([
      {
        name: "bar",
        logTime: 4n,
        createTime: 5n,
        mediaType: "application/octet-stream",
        data: new Uint8Array([1, 2, 3]),
        type: "Attachment",
      },
    ]);

    attachments = await collect(reader.readAttachments({ mediaType: "application/json" }));
    expect(attachments).toEqual([
      {
        name: "foo",
        logTime: 6n,
        createTime: 7n,
        mediaType: "application/json",
        data: new Uint8Array([0x7b, 0x7d]),
        type: "Attachment",
      },
    ]);

    // eslint-disable-next-line @typescript-eslint/no-deprecated -- covers the deprecated alias
    attachments = await collect(reader.readAttachments({ startTime: 3n, endTime: 5n }));
    expect(attachments).toEqual([
      {
        name: "bar",
        logTime: 4n,
        createTime: 5n,
        mediaType: "application/octet-stream",
        data: new Uint8Array([1, 2, 3]),
        type: "Attachment",
      },
    ]);

    // Attachments have log times 1, 4, and 6.
    attachments = await collect(reader.readAttachments({ startingAt: 4n, endingAt: 4n }));
    expect(attachments.map((attachment) => attachment.logTime)).toEqual([4n]);
    attachments = await collect(reader.readAttachments({ startingAt: 4n, endingBefore: 6n }));
    expect(attachments.map((attachment) => attachment.logTime)).toEqual([4n]);
    attachments = await collect(reader.readAttachments({ startingAfter: 4n, endingAt: 6n }));
    expect(attachments.map((attachment) => attachment.logTime)).toEqual([6n]);
    await expect(
      collect(reader.readAttachments({ endingAt: 4n, endingBefore: 4n })),
    ).rejects.toThrow("at most one of endTime, endingAt, endingBefore");
  });

  it("supports chunk index where message index is empty", async () => {
    const channel1: TypedMcapRecord = {
      type: "Channel",
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const makeMessage = (idx: number): TypedMcapRecords["Message"] => {
      return {
        type: "Message",
        channelId: channel1.id,
        sequence: idx,
        logTime: BigInt(idx),
        publishTime: 0n,
        data: new Uint8Array(),
      };
    };
    const message1 = makeMessage(1);
    const message2 = makeMessage(2);

    const chunk1 = new ChunkBuilder({ useMessageIndex: true });
    chunk1.addChannel(channel1);
    chunk1.addMessage(message1);

    const emptyChunk = new ChunkBuilder({ useMessageIndex: true });

    const chunk2 = new ChunkBuilder({ useMessageIndex: true });
    chunk2.addChannel(channel1);
    chunk2.addMessage(message2);

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });

    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [];
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk1));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, emptyChunk));
    chunkIndexes.push(writeChunkWithMessageIndexes(builder, chunk2));

    builder.writeDataEnd({ dataSectionCrc: 0 });

    const summaryStart = BigInt(builder.length);

    for (const index of chunkIndexes) {
      builder.writeChunkIndex(index);
    }

    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    const reader = await McapIndexedReader.Initialize({ readable: makeReadable(builder.buffer) });
    await expect(collect(reader.readMessages())).resolves.toEqual([message1, message2]);
  });

  it.each([{ useMessageIndex: true }, { useMessageIndex: false }])(
    "reads the same messages by message index or by scanning chunks (useMessageIndex=$useMessageIndex)",
    async ({ useMessageIndex }) => {
      // Reads that leave messages out locate the rest through message indexes when the file
      // has them. Every other read scans the chunks.
      const tempBuffer = new TempBuffer();
      const writer = new McapWriter({ writable: tempBuffer, useMessageIndex, chunkSize: 100 });
      await writer.start({ library: "", profile: "" });
      const channelIds: number[] = [];
      for (const topic of ["a", "b"]) {
        channelIds.push(
          await writer.registerChannel({
            topic,
            schemaId: 0,
            messageEncoding: "",
            metadata: new Map(),
          }),
        );
      }
      // Log times repeat and go backwards within a chunk.
      const logTimes = [3n, 1n, 2n, 2n, 6n, 4n, 5n, 9n, 7n, 8n, 8n, 10n];
      const messages: TypedMcapRecords["Message"][] = logTimes.map((logTime, idx) => ({
        type: "Message",
        channelId: channelIds[idx % 2]!,
        sequence: idx,
        logTime,
        publishTime: 0n,
        data: new Uint8Array([idx]),
      }));
      for (const message of messages) {
        await writer.addMessage(message);
      }
      await writer.end();

      let readCalls = 0;
      const readable = {
        size: async () => await tempBuffer.size(),
        read: async (offset: bigint, length: bigint) => {
          ++readCalls;
          return await tempBuffer.read(offset, length);
        },
      };
      const reader = await McapIndexedReader.Initialize({ readable });
      expect(reader.chunkIndexes.length).toBeGreaterThan(1);
      expect(
        reader.chunkIndexes.every((index) => index.messageIndexLength > 0n === useMessageIndex),
      ).toBe(true);

      // Stable by log time, so equal log times keep their order in the file.
      const sorted = [...messages].sort((a, b) => Number(a.logTime - b.logTime));
      expect(await collect(reader.readMessages())).toEqual(sorted);
      expect(await collect(reader.readMessages({ reverse: true }))).toEqual([...sorted].reverse());
      for (const [idx, topic] of ["a", "b"].entries()) {
        expect(await collect(reader.readMessages({ topics: [topic] }))).toEqual(
          sorted.filter((message) => message.channelId === channelIds[idx]),
        );
      }
      expect(await collect(reader.readMessages({ startingAt: 4n, endingAt: 8n }))).toEqual(
        sorted.filter((message) => message.logTime >= 4n && message.logTime <= 8n),
      );

      // A topic filter that matches no channel reads nothing from the file.
      readCalls = 0;
      expect(await collect(reader.readMessages({ topics: ["c"] }))).toEqual([]);
      expect(readCalls).toBe(0);
    },
  );

  it.each([{ useMessageIndex: true }, { useMessageIndex: false }])(
    "rejects a topic filter when the summary is missing a channel (useMessageIndex=$useMessageIndex)",
    async ({ useMessageIndex }) => {
      const channels = ["a", "b"].map((topic, id): TypedMcapRecords["Channel"] => ({
        type: "Channel",
        id,
        schemaId: 0,
        topic,
        messageEncoding: "",
        metadata: new Map(),
      }));
      const messages = [0, 0, 1].map((channelId, idx): TypedMcapRecords["Message"] => ({
        type: "Message",
        channelId,
        sequence: idx,
        logTime: BigInt(idx),
        publishTime: 0n,
        data: new Uint8Array(),
      }));
      const builder = new McapRecordBuilder();
      builder.writeMagic();
      builder.writeHeader({ profile: "", library: "" });
      const chunkIndexes = [messages.slice(0, 1), messages.slice(1)].map((chunkMessages) => {
        const chunk = new ChunkBuilder({ useMessageIndex });
        for (const message of chunkMessages) {
          chunk.addChannel(channels[message.channelId]!);
          chunk.addMessage(message);
        }
        return writeChunkWithMessageIndexes(builder, chunk);
      });
      builder.writeDataEnd({ dataSectionCrc: 0 });
      const summaryStart = BigInt(builder.length);
      builder.writeChannel(channels[0]!);
      for (const index of chunkIndexes) {
        builder.writeChunkIndex(index);
      }
      builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
      builder.writeMagic();

      const reader = await McapIndexedReader.Initialize({ readable: makeReadable(builder.buffer) });
      await expect(collect(reader.readMessages({ topics: ["a"] }))).rejects.toThrow(
        "the summary section has no record for channel 1",
      );
      if (useMessageIndex) {
        await expect(collect(reader.readMessages({ topics: ["b"] }))).rejects.toThrow(
          "the summary section has no record for channel 1",
        );
      }
      // These reads do not depend on the topic of the missing channel.
      await expect(collect(reader.readMessages())).resolves.toEqual(messages);
      await expect(collect(reader.readMessages({ topics: ["a"], endingAt: 0n }))).resolves.toEqual(
        messages.slice(0, 1),
      );
      await expect(collect(reader.readMessages({ topics: [] }))).resolves.toEqual([]);
    },
  );

  it("rejects a message index entry that points at a message on a channel that is not being read", async () => {
    const makeChannel = (id: number, topic: string): TypedMcapRecords["Channel"] => ({
      type: "Channel",
      id,
      schemaId: 0,
      topic,
      messageEncoding: "utf12",
      metadata: new Map(),
    });
    const channelA = makeChannel(1, "a");
    const channelB = makeChannel(2, "b");
    const makeMessage = (channelId: number): TypedMcapRecords["Message"] => ({
      type: "Message",
      channelId,
      sequence: 0,
      logTime: 1n,
      publishTime: 0n,
      data: new Uint8Array(),
    });

    const chunk = new ChunkBuilder({ useMessageIndex: true });
    chunk.addChannel(channelA);
    chunk.addChannel(channelB);
    chunk.addMessage(makeMessage(channelA.id));
    chunk.addMessage(makeMessage(channelB.id));
    // Point channel A's entry at channel B's message, which has the same log time.
    const [indexA, indexB] = chunk.indices;
    indexA!.records[0]![1] = indexB!.records[0]![1];

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });
    const chunkIndex = writeChunkWithMessageIndexes(builder, chunk);
    builder.writeDataEnd({ dataSectionCrc: 0 });
    const summaryStart = BigInt(builder.length);
    builder.writeChannel(channelA);
    builder.writeChannel(channelB);
    builder.writeChunkIndex(chunkIndex);
    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    const reader = await McapIndexedReader.Initialize({ readable: makeReadable(builder.buffer) });
    await expect(collect(reader.readMessages({ topics: ["a"] }))).rejects.toThrow(
      "A Message Index record must list only the messages on its own channel, but one for a different channel lists a message on channel 2",
    );
  });

  it("passes readOptions to readable.read()", async () => {
    const channel: TypedMcapRecord = {
      type: "Channel",
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    };
    const message: TypedMcapRecords["Message"] = {
      type: "Message",
      channelId: channel.id,
      sequence: 1,
      logTime: 1n,
      publishTime: 0n,
      data: new Uint8Array(),
    };

    const chunk = new ChunkBuilder({ useMessageIndex: true });
    chunk.addChannel(channel);
    chunk.addMessage(message);

    const metadata = {
      name: "meta",
      metadata: new Map([["k", "v"]]),
    };
    const attachment = {
      name: "file",
      logTime: 1n,
      createTime: 2n,
      mediaType: "text/plain",
      data: new Uint8Array([1, 2, 3]),
    };

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });
    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [
      writeChunkWithMessageIndexes(builder, chunk),
    ];
    const metadataOffset = BigInt(builder.length);
    const metadataLength = builder.writeMetadata(metadata);
    const attachmentOffset = BigInt(builder.length);
    const attachmentLength = builder.writeAttachment(attachment);
    builder.writeDataEnd({ dataSectionCrc: 0 });

    const summaryStart = BigInt(builder.length);
    builder.writeChannel(channel);
    for (const index of chunkIndexes) {
      builder.writeChunkIndex(index);
    }
    builder.writeMetadataIndex({
      offset: metadataOffset,
      length: metadataLength,
      name: metadata.name,
    });
    builder.writeAttachmentIndex({
      offset: attachmentOffset,
      length: attachmentLength,
      logTime: attachment.logTime,
      createTime: attachment.createTime,
      dataSize: BigInt(attachment.data.byteLength),
      name: attachment.name,
      mediaType: attachment.mediaType,
    });
    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    const receivedOptions: unknown[] = [];
    const underlyingReadable = makeReadable(builder.buffer);
    const recordingReadable = {
      size: underlyingReadable.size.bind(underlyingReadable),
      read: async (offset: bigint, size: bigint, options?: unknown) => {
        receivedOptions.push(options);
        return await underlyingReadable.read(offset, size);
      },
    };

    const initializeOptions = { label: "init" };
    const reader = await McapIndexedReader.Initialize({
      readable: recordingReadable,
      readOptions: initializeOptions,
    });
    expect(receivedOptions.length).toBeGreaterThan(0);
    expect(receivedOptions.every((options) => options === initializeOptions)).toBe(true);

    receivedOptions.length = 0;
    const readMessagesOptions = { label: "messages" };
    await expect(
      collect(reader.readMessages({ readOptions: readMessagesOptions })),
    ).resolves.toEqual([message]);
    expect(receivedOptions.length).toBeGreaterThan(0);
    expect(receivedOptions.every((options) => options === readMessagesOptions)).toBe(true);

    receivedOptions.length = 0;
    const readMetadataOptions = { label: "metadata" };
    await expect(
      collect(reader.readMetadata({ readOptions: readMetadataOptions })),
    ).resolves.toEqual([{ ...metadata, type: "Metadata" }]);
    expect(receivedOptions.length).toBeGreaterThan(0);
    expect(receivedOptions.every((options) => options === readMetadataOptions)).toBe(true);

    receivedOptions.length = 0;
    const readAttachmentsOptions = { label: "attachments" };
    await expect(
      collect(reader.readAttachments({ readOptions: readAttachmentsOptions })),
    ).resolves.toEqual([{ ...attachment, type: "Attachment" }]);
    expect(receivedOptions.length).toBeGreaterThan(0);
    expect(receivedOptions.every((options) => options === readAttachmentsOptions)).toBe(true);
  });

  it("rejects chunk with mismatched uncompressedSize", async () => {
    const chunk = new ChunkBuilder({ useMessageIndex: true });
    chunk.addChannel({
      id: 1,
      schemaId: 0,
      topic: "a",
      messageEncoding: "utf12",
      metadata: new Map(),
    });
    chunk.addMessage({
      channelId: 1,
      sequence: 1,
      logTime: 1n,
      publishTime: 0n,
      data: new Uint8Array(),
    });

    const builder = new McapRecordBuilder();
    builder.writeMagic();
    builder.writeHeader({ profile: "", library: "" });
    const chunkIndex = writeChunkWithMessageIndexes(
      builder,
      chunk,
      BigInt(chunk.buffer.length) + 16n,
    );
    builder.writeDataEnd({ dataSectionCrc: 0 });
    const summaryStart = BigInt(builder.length);
    builder.writeChunkIndex(chunkIndex);
    builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
    builder.writeMagic();

    const reader = await McapIndexedReader.Initialize({ readable: makeReadable(builder.buffer) });
    await expect(collect(reader.readMessages())).rejects.toThrow(
      /Incorrect chunk uncompressed size/,
    );
  });

  it.each([
    { compression: "zstd", uncompressedSize: 1n << 30n },
    { compression: "zstd", uncompressedSize: (1n << 64n) - 1n },
    { compression: "lz4", uncompressedSize: 1n << 30n },
    { compression: "lz4", uncompressedSize: (1n << 64n) - 1n },
  ])(
    "rejects impossible uncompressedSize $uncompressedSize before calling the $compression handler",
    async ({ compression, uncompressedSize }) => {
      const records = new Uint8Array(100);
      const builder = new McapRecordBuilder();
      builder.writeMagic();
      builder.writeHeader({ profile: "", library: "" });
      const chunkStartOffset = BigInt(builder.length);
      const chunk = { messageStartTime: 0n, messageEndTime: 0n, uncompressedSize, compression };
      const chunkLength = builder.writeChunk({ ...chunk, uncompressedCrc: 0, records });
      builder.writeDataEnd({ dataSectionCrc: 0 });
      const summaryStart = BigInt(builder.length);
      builder.writeChunkIndex({
        ...chunk,
        chunkStartOffset,
        chunkLength,
        messageIndexOffsets: new Map(),
        messageIndexLength: 0n,
        compressedSize: BigInt(records.byteLength),
      });
      builder.writeFooter({ summaryStart, summaryOffsetStart: 0n, summaryCrc: 0 });
      builder.writeMagic();

      const handler = vi.fn(() => new Uint8Array());
      const decompressHandlers = { [compression]: handler };
      const indexedReader = await McapIndexedReader.Initialize({
        readable: makeReadable(builder.buffer),
        decompressHandlers,
      });
      await expect(collect(indexedReader.readMessages())).rejects.toThrow(/cannot decompress to/);

      const streamReader = new McapStreamReader({ decompressHandlers });
      streamReader.append(builder.buffer);
      expect(streamReader.nextRecord()?.type).toBe("Header");
      expect(() => streamReader.nextRecord()).toThrow(/cannot decompress to/);
      expect(handler).not.toHaveBeenCalled();
    },
  );

  it("throws when reading messages from a file without chunks", async () => {
    const tempBuffer = new TempBuffer();
    const writer = new McapWriter({ writable: tempBuffer, useChunks: false });
    await writer.start({ library: "", profile: "" });
    const channelId = await writer.registerChannel({
      topic: "a",
      schemaId: 0,
      messageEncoding: "",
      metadata: new Map(),
    });
    await writer.addMessage({
      channelId,
      sequence: 0,
      logTime: 1n,
      publishTime: 1n,
      data: new Uint8Array(),
    });
    await writer.end();

    const reader = await McapIndexedReader.Initialize({ readable: tempBuffer });
    await expect(collect(reader.readMessages())).rejects.toThrow(/use McapStreamReader/);
  });

  it("reads nothing from a file without messages", async () => {
    const tempBuffer = new TempBuffer();
    const writer = new McapWriter({ writable: tempBuffer });
    await writer.start({ library: "", profile: "" });
    await writer.end();

    const reader = await McapIndexedReader.Initialize({ readable: tempBuffer });
    expect(await collect(reader.readMessages())).toEqual([]);
  });
});

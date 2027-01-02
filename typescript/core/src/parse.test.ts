import { describe, expect, it } from "vitest";

import McapByteReader from "./McapByteReader.ts";
import { McapRecordBuilder } from "./McapRecordBuilder.ts";
import { Opcode } from "./constants.ts";
import { parseRecord } from "./parse.ts";

const records: [string, (builder: McapRecordBuilder) => unknown][] = [
  ["Header", (b) => b.writeHeader({ profile: "p", library: "l" })],
  ["Footer", (b) => b.writeFooter({ summaryStart: 1n, summaryOffsetStart: 2n, summaryCrc: 3 })],
  ["Schema", (b) => b.writeSchema({ id: 1, name: "n", encoding: "e", data: new Uint8Array(3) })],
  [
    "Channel",
    (b) =>
      b.writeChannel({
        id: 1,
        schemaId: 1,
        topic: "t",
        messageEncoding: "e",
        metadata: new Map([["k", "v"]]),
      }),
  ],
  [
    "Message",
    (b) => {
      b.writeMessage({
        channelId: 1,
        sequence: 2,
        logTime: 3n,
        publishTime: 4n,
        data: new Uint8Array(),
      });
    },
  ],
  [
    "Chunk",
    (b) =>
      b.writeChunk({
        messageStartTime: 1n,
        messageEndTime: 2n,
        uncompressedSize: 3n,
        uncompressedCrc: 0,
        compression: "c",
        records: new Uint8Array(3),
      }),
  ],
  ["MessageIndex", (b) => b.writeMessageIndex({ channelId: 1, records: [[1n, 2n]] })],
  [
    "ChunkIndex",
    (b) =>
      b.writeChunkIndex({
        messageStartTime: 1n,
        messageEndTime: 2n,
        chunkStartOffset: 3n,
        chunkLength: 4n,
        messageIndexOffsets: new Map([[1, 5n]]),
        messageIndexLength: 6n,
        compression: "c",
        compressedSize: 7n,
        uncompressedSize: 8n,
      }),
  ],
  [
    "Attachment",
    (b) =>
      b.writeAttachment({
        logTime: 1n,
        createTime: 2n,
        name: "n",
        mediaType: "m",
        data: new Uint8Array(3),
      }),
  ],
  [
    "AttachmentIndex",
    (b) =>
      b.writeAttachmentIndex({
        offset: 1n,
        length: 2n,
        logTime: 3n,
        createTime: 4n,
        dataSize: 5n,
        name: "n",
        mediaType: "m",
      }),
  ],
  [
    "Statistics",
    (b) =>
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
  ],
  ["Metadata", (b) => b.writeMetadata({ name: "n", metadata: new Map([["k", "v"]]) })],
  ["MetadataIndex", (b) => b.writeMetadataIndex({ offset: 1n, length: 2n, name: "n" })],
  [
    "SummaryOffset",
    (b) => b.writeSummaryOffset({ groupOpcode: Opcode.CHANNEL, groupStart: 1n, groupLength: 2n }),
  ],
  ["DataEnd", (b) => b.writeDataEnd({ dataSectionCrc: 1 })],
];

describe("parseRecord", () => {
  it.each(records)("checks the record length of %s", (type, write) => {
    const builder = new McapRecordBuilder();
    write(builder);
    const contentLength = builder.length - 9;

    /** Parse the record with a different record length, and `trailing` bytes after that length */
    const parse = (recordLength: number, trailing: number) => {
      const bytes = new Uint8Array(9 + recordLength + trailing);
      bytes.set(builder.buffer.subarray(0, bytes.length));
      const view = new DataView(bytes.buffer);
      view.setBigUint64(1, BigInt(recordLength), true);
      const reader = new McapByteReader(view);
      return { record: parseRecord(reader, true), offset: reader.offset };
    };

    for (let length = 0; length < contentLength; length++) {
      // As the last record in the buffer, and with the rest of its fields after its end
      for (const trailing of [0, contentLength - length]) {
        let error: unknown;
        try {
          parse(length, trailing);
        } catch (err) {
          error = err;
        }
        expect(error, `length ${length}, ${trailing} trailing bytes`).toBeInstanceOf(Error);
        expect(error).not.toBeInstanceOf(RangeError);
      }
    }

    // Extra content after the known fields is allowed
    expect(parse(contentLength + 3, 5)).toMatchObject({
      record: { type },
      offset: 9 + contentLength + 3,
    });
  });
});

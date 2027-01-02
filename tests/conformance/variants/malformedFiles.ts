import { Opcode } from "@mcap/core";

/** A file that readers must reject with an error, rather than crash or read without a problem. */
export type MalformedFile = {
  name: string;
  /** The kinds of readers that read the damaged part of the file. */
  readers: "all" | "streamed" | "indexed";
  /** Damage a file with three chunks of one message each, rather than one with a single chunk. */
  threeChunks?: boolean;
  /**
   * The sequence numbers of the messages that readers must return before the error. They must not
   * return messages after the damage.
   */
  messagesBeforeError?: number[];
  /** Returns a damaged version of `data`, a valid file whose chunks are not compressed. */
  damage: (data: Uint8Array) => Uint8Array;
};

const MCAP_MAGIC_LENGTH = 8;
const RECORD_PREFIX_LENGTH = 1 + 8;
const CHUNK_CRC_OFFSET = RECORD_PREFIX_LENGTH + 8 + 8 + 8;
const CHUNK_RECORDS_OFFSET = CHUNK_CRC_OFFSET + 4 + 4 + 8;
/** An allocation of this size fails. */
const HUGE_LENGTH = 2n ** 50n;

/** Finds the first record with the given opcode, starting from a record at `startOffset`. */
function findRecord(view: DataView, opcode: Opcode, startOffset: number): number {
  let offset = startOffset;
  while (view.getUint8(offset) !== (opcode as number)) {
    offset += RECORD_PREFIX_LENGTH + Number(view.getBigUint64(offset + 1, true));
  }
  return offset;
}

function findChunk(view: DataView): number {
  return findRecord(view, Opcode.CHUNK, MCAP_MAGIC_LENGTH);
}

/** Makes the first message in a chunk claim to be longer than the chunk. */
function damageMessage(view: DataView, chunk: number): void {
  const message = findRecord(view, Opcode.MESSAGE, chunk + CHUNK_RECORDS_OFFSET);
  view.setBigUint64(message + 1, HUGE_LENGTH, true);
  // Readers that check CRCs should not stop before the message.
  view.setUint32(chunk + CHUNK_CRC_OFFSET, 0);
}

function edit(data: Uint8Array, change: (view: DataView) => void): Uint8Array {
  const copy = new Uint8Array(data);
  change(new DataView(copy.buffer));
  return copy;
}

const malformedFiles: MalformedFile[] = [
  {
    name: "TruncatedInChunk",
    readers: "all",
    damage: (data) =>
      data.slice(0, findChunk(new DataView(data.buffer, data.byteOffset)) + CHUNK_RECORDS_OFFSET),
  },
  {
    name: "TruncatedBetweenRecords",
    readers: "all",
    damage: (data: Uint8Array): Uint8Array => {
      const view = new DataView(data.buffer, data.byteOffset);
      return data.slice(0, findRecord(view, Opcode.DATA_END, MCAP_MAGIC_LENGTH));
    },
  },
  {
    name: "RecordLengthInChunk",
    readers: "all",
    damage: (data) =>
      edit(data, (view) => {
        damageMessage(view, findChunk(view));
      }),
  },
  {
    name: "RecordLengthInSecondChunk",
    readers: "all",
    threeChunks: true,
    messagesBeforeError: [10],
    damage: (data) =>
      edit(data, (view) => {
        const firstMessageIndex = findRecord(view, Opcode.MESSAGE_INDEX, findChunk(view));
        damageMessage(view, findRecord(view, Opcode.CHUNK, firstMessageIndex));
      }),
  },
  {
    name: "ChunkRecordLength",
    readers: "streamed",
    damage: (data) =>
      edit(data, (view) => {
        view.setBigUint64(findChunk(view) + 1, HUGE_LENGTH, true);
      }),
  },
  {
    name: "ChunkIndexOffset",
    readers: "indexed",
    damage: (data) =>
      edit(data, (view) => {
        const chunkIndex = findRecord(view, Opcode.CHUNK_INDEX, MCAP_MAGIC_LENGTH);
        view.setBigUint64(chunkIndex + RECORD_PREFIX_LENGTH + 8 + 8, HUGE_LENGTH, true);
        // Readers that check CRCs should not stop before the chunk index.
        view.setUint32(view.byteLength - MCAP_MAGIC_LENGTH - 4, 0);
      }),
  },
];

export default malformedFiles;

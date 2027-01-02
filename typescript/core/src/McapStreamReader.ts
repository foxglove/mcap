import { crc32 } from "@foxglove/crc";

import McapByteReader from "./McapByteReader.ts";
import { MCAP_MAGIC } from "./constants.ts";
import { isPossibleChunkSize } from "./isPossibleChunkSize.ts";
import { parseMagic, parseRecord } from "./parse.ts";
import type {
  Channel,
  DecompressHandlers,
  McapMagic,
  TypedMcapRecord,
  TypedMcapRecords,
} from "./types.ts";

type McapReaderOptions = {
  /**
   * When set to true, Chunk records will be returned from `nextRecord()`. Chunk contents will still
   * be processed after each chunk record itself, unless `emitChunks` is true.
   */
  includeChunks?: boolean;

  /**
   * Emit raw, potentially compressed chunks without expanding them (default: false).
   * Takes precedence over `includeChunks`.
   * Chunk CRCs and message/channel references are not checked.
   * Consumers are responsible for grouping chunks with indexes and validating expanded contents.
   */
  emitChunks?: boolean;

  /**
   * When a compressed chunk is encountered, the entry in `decompressHandlers` corresponding to the
   * compression will be called to decompress the chunk data.
   */
  decompressHandlers?: DecompressHandlers;

  /**
   * When set to true (the default), chunk CRCs will be validated. Set to false to improve performance.
   */
  validateCrcs?: boolean;

  /**
   * When set to true, the reader will not expect a magic prefix at the beginning of the stream.
   * This is useful when reading a stream that contains a fragment of an MCAP file, or when
   * reading starts in the middle of an MCAP file.
   */
  noMagicPrefix?: boolean;
};

/**
 * A streaming reader for MCAP files.
 *
 * Usage example:
 * ```
 * const reader = new McapStreamReader();
 * stream.on("data", (data) => {
 *   try {
 *     reader.append(data);
 *     for (let record; (record = reader.nextRecord()); ) {
 *       // process available records
 *     }
 *   } catch (e) {
 *     // handle errors
 *   }
 * });
 * ```
 */
export default class McapStreamReader {
  #buffer = new ArrayBuffer(MCAP_MAGIC.length * 2);
  #view = new DataView(this.#buffer, 0, 0);
  #reader = new McapByteReader(this.#view);
  #decompressHandlers;
  #includeChunks;
  #emitChunks;
  #validateCrcs;
  #noMagicPrefix;
  #doneReading = false;
  #ended = false;
  #header: TypedMcapRecords["Header"] | undefined;
  #generator = this.#read();
  #channelsById = new Map<number, TypedMcapRecords["Channel"]>();

  constructor({
    includeChunks = false,
    emitChunks = false,
    decompressHandlers = {},
    validateCrcs = true,
    noMagicPrefix = false,
  }: McapReaderOptions = {}) {
    this.#includeChunks = includeChunks;
    this.#emitChunks = emitChunks;
    this.#decompressHandlers = decompressHandlers;
    this.#validateCrcs = validateCrcs;
    this.#noMagicPrefix = noMagicPrefix;
  }

  /** @returns True if a valid, complete mcap file has been parsed. */
  done(): boolean {
    return this.#doneReading;
  }

  /** @returns The number of bytes that have been received by `append()` but not yet parsed. */
  bytesRemaining(): number {
    return this.#reader.bytesRemaining();
  }

  /**
   * Provide the reader with newly received bytes for it to process. After calling this function,
   * call `nextRecord()` again to parse any records that are now available.
   */
  append(data: Uint8Array): void {
    if (this.#doneReading) {
      throw new Error("Already done reading");
    }
    if (this.#ended) {
      throw new Error("Already ended");
    }
    this.#appendOrShift(data);
  }

  /**
   * Tell the reader that no more data will be appended. Once the records already received have
   * been returned, `nextRecord()` throws if the input stopped before the Footer record and
   * trailing magic bytes were complete. Without this call an input that ends early looks the same
   * as one that is still arriving: `nextRecord()` returns undefined and `done()` stays false.
   *
   * With `noMagicPrefix`, the input is a fragment of a file rather than a whole one, so an input
   * that ends on a record boundary is accepted: `nextRecord()` returns undefined and `done()`
   * becomes true. An input that ends partway through a record still throws.
   */
  end(): void {
    this.#ended = true;
  }

  #appendOrShift(data: Uint8Array): void {
    /** Add data to the buffer, shifting existing data or reallocating if necessary. */
    const consumedBytes = this.#reader.offset;
    const unconsumedBytes = this.#view.byteLength - consumedBytes;
    const neededCapacity = unconsumedBytes + data.byteLength;

    if (neededCapacity <= this.#buffer.byteLength) {
      // Data fits in the current buffer
      if (
        this.#view.byteOffset + this.#view.byteLength + data.byteLength <=
        this.#buffer.byteLength
      ) {
        // Data fits by appending only
        const array = new Uint8Array(this.#buffer, this.#view.byteOffset);
        array.set(data, this.#view.byteLength);
        this.#view = new DataView(
          this.#buffer,
          this.#view.byteOffset,
          this.#view.byteLength + data.byteLength,
        );
        // Reset the reader to use the new larger view. We keep the reader's previous offset as the
        // view's byte offset didn't change, it only got larger.
        this.#reader.reset(this.#view, this.#reader.offset);
      } else {
        // Data fits but requires moving existing data to start of buffer
        const existingData = new Uint8Array(
          this.#buffer,
          this.#view.byteOffset + consumedBytes,
          unconsumedBytes,
        );
        const array = new Uint8Array(this.#buffer);
        array.set(existingData, 0);
        array.set(data, existingData.byteLength);
        this.#view = new DataView(this.#buffer, 0, existingData.byteLength + data.byteLength);
        this.#reader.reset(this.#view);
      }
    } else {
      // New data doesn't fit, copy to a new buffer

      // Currently, the new buffer size may be smaller than the old size. For future optimizations,
      // we could consider making the buffer size increase monotonically.
      this.#buffer = new ArrayBuffer(neededCapacity * 2);
      const array = new Uint8Array(this.#buffer);
      const existingData = new Uint8Array(
        this.#view.buffer,
        this.#view.byteOffset + consumedBytes,
        unconsumedBytes,
      );
      array.set(existingData, 0);
      array.set(data, existingData.byteLength);
      this.#view = new DataView(this.#buffer, 0, existingData.byteLength + data.byteLength);
      this.#reader.reset(this.#view);
    }
  }

  /**
   * Read the next record from the stream if possible. If not enough data is available to parse a
   * complete record, or if the reading has terminated with a valid footer, returns undefined.
   *
   * This function may throw any errors encountered during parsing. If an error is thrown, the
   * reader is in an unspecified state and should no longer be used.
   */
  nextRecord(): TypedMcapRecord | undefined {
    if (this.#doneReading) {
      return undefined;
    }
    const result = this.#generator.next();

    if (result.value?.type === "Channel") {
      const existing = this.#channelsById.get(result.value.id);
      this.#channelsById.set(result.value.id, result.value);
      if (existing && !isChannelEqual(existing, result.value)) {
        throw new Error(
          `Channel record for id ${result.value.id} (topic: ${result.value.topic}) differs from previous channel record of the same id.`,
        );
      }
    } else if (!this.#emitChunks && result.value?.type === "Message") {
      const channelId = result.value.channelId;
      const existing = this.#channelsById.get(channelId);
      if (!existing) {
        throw new Error(`Encountered message on channel ${channelId} without prior channel record`);
      }
    }

    if (result.done === true) {
      this.#doneReading = true;
    }
    return result.value;
  }

  /** Builds an error whose message names the library that wrote the file, once the Header is known. */
  #errorWithLibrary(message: string): Error {
    return new Error(
      `${message} ${this.#header ? `[library=${this.#header.library}]` : "[no header]"}`,
    );
  }

  /**
   * Parses the input one record at a time, yielding without a value whenever it needs more bytes.
   * Each place it waits knows what it is waiting for, so once end() has been called it can report
   * exactly where the input stopped.
   */
  *#read(): Generator<TypedMcapRecord | undefined, TypedMcapRecord | undefined, void> {
    if (!this.#noMagicPrefix) {
      let magic: McapMagic | undefined;
      while (((magic = parseMagic(this.#reader)), !magic)) {
        if (this.#ended) {
          const received = this.#reader.bytesRemaining();
          throw this.#errorWithLibrary(
            `Input ended before the leading MCAP magic was complete (${received} of ${MCAP_MAGIC.length} bytes received)`,
          );
        }
        yield;
      }
    }

    for (;;) {
      let record;
      while (((record = parseRecord(this.#reader, this.#validateCrcs)), !record)) {
        if (this.#ended) {
          const remaining = this.#reader.bytesRemaining();
          if (this.#noMagicPrefix && remaining === 0) {
            // A fragment of a file that ends on a record boundary is complete.
            return undefined;
          }
          const detail =
            remaining === 0
              ? "at a record boundary"
              : `with ${remaining} bytes of an incomplete record remaining`;
          throw this.#errorWithLibrary(`Input ended before the MCAP Footer record ${detail}`);
        }
        yield;
      }

      switch (record.type) {
        case "Header":
          if (this.#header) {
            throw new Error(
              `Duplicate Header record: library=${this.#header.library} profile=${this.#header.profile} vs. library=${record.library} profile=${record.profile}`,
            );
          }
          this.#header = record;
          yield record;
          break;
        case "Unknown":
        case "Schema":
        case "Channel":
        case "Message":
        case "MessageIndex":
        case "ChunkIndex":
        case "Attachment":
        case "AttachmentIndex":
        case "Statistics":
        case "Metadata":
        case "MetadataIndex":
        case "SummaryOffset":
        case "DataEnd":
          yield record;
          break;

        case "Chunk": {
          if (this.#emitChunks) {
            yield record;
            break;
          }
          if (this.#includeChunks) {
            yield record;
          }
          let buffer = record.records;
          if (record.compression !== "" && buffer.byteLength > 0) {
            const decompress = this.#decompressHandlers[record.compression];
            if (!decompress) {
              throw this.#errorWithLibrary(`Unsupported compression ${record.compression}`);
            }
            if (!isPossibleChunkSize(record)) {
              throw this.#errorWithLibrary(
                `${buffer.byteLength} bytes of ${record.compression} data cannot decompress to ${record.uncompressedSize} bytes`,
              );
            }
            buffer = decompress(buffer, record.uncompressedSize);
          }
          if (BigInt(buffer.byteLength) !== record.uncompressedSize) {
            throw this.#errorWithLibrary(
              `Incorrect chunk uncompressed size ${buffer.byteLength} (expected ${record.uncompressedSize})`,
            );
          }
          if (this.#validateCrcs && record.uncompressedCrc !== 0) {
            const chunkCrc = crc32(buffer);
            if (chunkCrc !== record.uncompressedCrc) {
              throw this.#errorWithLibrary(
                `Incorrect chunk CRC ${chunkCrc} (expected ${record.uncompressedCrc})`,
              );
            }
          }
          const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);
          const chunkReader = new McapByteReader(view);
          let chunkRecord;
          while ((chunkRecord = parseRecord(chunkReader, this.#validateCrcs))) {
            switch (chunkRecord.type) {
              case "Header":
              case "Footer":
              case "Chunk":
              case "MessageIndex":
              case "ChunkIndex":
              case "Attachment":
              case "AttachmentIndex":
              case "Statistics":
              case "Metadata":
              case "MetadataIndex":
              case "SummaryOffset":
              case "DataEnd":
                throw this.#errorWithLibrary(
                  `${chunkRecord.type} record not allowed inside a chunk`,
                );
              case "Unknown":
              case "Schema":
              case "Channel":
              case "Message":
                yield chunkRecord;
                break;
            }
          }
          if (chunkReader.bytesRemaining() !== 0) {
            throw this.#errorWithLibrary(
              `${chunkReader.bytesRemaining()} bytes remaining in chunk`,
            );
          }
          break;
        }
        case "Footer": {
          let magic: McapMagic | undefined;
          try {
            while (((magic = parseMagic(this.#reader)), !magic)) {
              if (this.#ended) {
                break;
              }
              yield;
            }
          } catch (error) {
            throw this.#errorWithLibrary((error as Error).message);
          }
          if (!magic) {
            const received = this.#reader.bytesRemaining();
            if (this.#noMagicPrefix && received === 0) {
              // A fragment of a file may end with its footer and no trailing magic.
              return record;
            }
            throw this.#errorWithLibrary(
              `Input ended before the trailing MCAP magic was complete (${received} of ${MCAP_MAGIC.length} bytes received)`,
            );
          }
          if (this.#reader.bytesRemaining() !== 0) {
            throw this.#errorWithLibrary(
              `${this.#reader.bytesRemaining()} bytes remaining after MCAP footer and trailing magic`,
            );
          }
          return record;
        }
      }
    }
  }
}

function isChannelEqual(a: Channel, b: Channel): boolean {
  if (
    !(
      a.id === b.id &&
      a.messageEncoding === b.messageEncoding &&
      a.schemaId === b.schemaId &&
      a.topic === b.topic &&
      a.metadata.size === b.metadata.size
    )
  ) {
    return false;
  }
  for (const [keyA, valueA] of a.metadata.entries()) {
    const valueB = b.metadata.get(keyA);
    if (valueA !== valueB) {
      return false;
    }
  }
  return true;
}

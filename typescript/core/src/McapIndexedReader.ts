import { crc32, crc32Final, crc32Init, crc32Update } from "@foxglove/crc";
import { Heap } from "heap-js";

import { CachedReadable } from "./CachedReadable.ts";
import { ChunkCursor } from "./ChunkCursor.ts";
import McapByteReader from "./McapByteReader.ts";
import { MCAP_MAGIC } from "./constants.ts";
import { isPossibleChunkSize } from "./isPossibleChunkSize.ts";
import { parseMagic, parseRecord } from "./parse.ts";
import type { DecompressHandlers, IReadable, TypedMcapRecords } from "./types.ts";

type McapIndexedReaderArgs<TReadOptions = unknown> = {
  readable: IReadable<TReadOptions>;
  chunkIndexes: readonly TypedMcapRecords["ChunkIndex"][];
  attachmentIndexes: readonly TypedMcapRecords["AttachmentIndex"][];
  metadataIndexes: readonly TypedMcapRecords["MetadataIndex"][];
  statistics: TypedMcapRecords["Statistics"] | undefined;
  decompressHandlers?: DecompressHandlers;
  channelsById: ReadonlyMap<number, TypedMcapRecords["Channel"]>;
  schemasById: ReadonlyMap<number, TypedMcapRecords["Schema"]>;
  summaryOffsetsByOpcode: ReadonlyMap<number, TypedMcapRecords["SummaryOffset"]>;
  header: TypedMcapRecords["Header"];
  footer: TypedMcapRecords["Footer"];
  dataEndOffset: bigint;
  dataSectionCrc?: number;
  /**
   * Maximum number of bytes of message index data to cache in memory across calls to
   * `readMessages()`. When > 0, message indexes read on demand are cached so subsequent calls do
   * not re-read them from the underlying readable. Defaults to 0 (no caching).
   *
   * When caching is enabled, each chunk's full message index region is read on first access so
   * that later queries against different channels can be served from the cache.
   */
  messageIndexCacheSizeBytes?: number;
};

export class McapIndexedReader<TReadOptions = unknown> {
  readonly chunkIndexes: readonly TypedMcapRecords["ChunkIndex"][];
  readonly attachmentIndexes: readonly TypedMcapRecords["AttachmentIndex"][];
  readonly metadataIndexes: readonly TypedMcapRecords["MetadataIndex"][] = [];
  readonly channelsById: ReadonlyMap<number, TypedMcapRecords["Channel"]>;
  readonly schemasById: ReadonlyMap<number, TypedMcapRecords["Schema"]>;
  readonly statistics: TypedMcapRecords["Statistics"] | undefined;
  readonly summaryOffsetsByOpcode: ReadonlyMap<number, TypedMcapRecords["SummaryOffset"]>;
  readonly header: TypedMcapRecords["Header"];
  readonly footer: TypedMcapRecords["Footer"];
  // Used for appending attachments/metadata to existing MCAP files
  readonly dataEndOffset: bigint;
  readonly dataSectionCrc?: number;

  #readable: IReadable<TReadOptions>;
  #messageIndexReadable: IReadable<TReadOptions>;
  #decompressHandlers?: DecompressHandlers;

  #messageStartTime: bigint | undefined;
  #messageEndTime: bigint | undefined;
  #attachmentStartTime: bigint | undefined;
  #attachmentEndTime: bigint | undefined;

  private constructor(args: McapIndexedReaderArgs<TReadOptions>) {
    this.#readable = args.readable;
    this.chunkIndexes = args.chunkIndexes;
    this.attachmentIndexes = args.attachmentIndexes;
    this.metadataIndexes = args.metadataIndexes;
    this.statistics = args.statistics;
    this.#decompressHandlers = args.decompressHandlers;
    this.channelsById = args.channelsById;
    this.schemasById = args.schemasById;
    this.summaryOffsetsByOpcode = args.summaryOffsetsByOpcode;
    this.header = args.header;
    this.footer = args.footer;
    this.dataEndOffset = args.dataEndOffset;
    this.dataSectionCrc = args.dataSectionCrc;

    const messageIndexCacheSizeBytes = args.messageIndexCacheSizeBytes ?? 0;
    this.#messageIndexReadable =
      messageIndexCacheSizeBytes > 0
        ? new CachedReadable(this.#readable, messageIndexCacheSizeBytes)
        : this.#readable;

    for (const chunk of args.chunkIndexes) {
      if (this.#messageStartTime == undefined || chunk.messageStartTime < this.#messageStartTime) {
        this.#messageStartTime = chunk.messageStartTime;
      }
      if (this.#messageEndTime == undefined || chunk.messageEndTime > this.#messageEndTime) {
        this.#messageEndTime = chunk.messageEndTime;
      }
    }

    for (const attachment of args.attachmentIndexes) {
      if (
        this.#attachmentStartTime == undefined ||
        attachment.logTime < this.#attachmentStartTime
      ) {
        this.#attachmentStartTime = attachment.logTime;
      }
      if (this.#attachmentEndTime == undefined || attachment.logTime > this.#attachmentEndTime) {
        this.#attachmentEndTime = attachment.logTime;
      }
    }
  }

  #errorWithLibrary(message: string): Error {
    return new Error(`${message} [library=${this.header.library}]`);
  }

  static async Initialize<TReadOptions = unknown>({
    readable,
    decompressHandlers,
    messageIndexCacheSizeBytes,
    readOptions,
  }: {
    readable: IReadable<TReadOptions>;

    /**
     * When a compressed chunk is encountered, the entry in `decompressHandlers` corresponding to the
     * compression will be called to decompress the chunk data.
     */
    decompressHandlers?: DecompressHandlers;
    /**
     * Maximum number of bytes of message index data to cache in memory across calls to
     * `readMessages()`. When > 0, message indexes read on demand are cached so subsequent calls do
     * not re-read them from the underlying readable. Defaults to 0 (no caching).
     *
     * When caching is enabled, each chunk's full message index region is read on first access so
     * that later queries against different channels can be served from the cache.
     */
    messageIndexCacheSizeBytes?: number;
    /**
     * Opaque options passed to each `readable.read()` call during initialization.
     */
    readOptions?: TReadOptions;
  }): Promise<McapIndexedReader<TReadOptions>> {
    const size = await readable.size();

    let header: TypedMcapRecords["Header"];
    let headerEndOffset: bigint;
    {
      const headerPrefix = await readable.read(
        0n,
        BigInt(MCAP_MAGIC.length + /* Opcode.HEADER */ 1 + /* record content length */ 8),
        readOptions,
      );
      const headerPrefixView = new DataView(
        headerPrefix.buffer,
        headerPrefix.byteOffset,
        headerPrefix.byteLength,
      );
      void parseMagic(new McapByteReader(headerPrefixView));
      const headerContentLength = headerPrefixView.getBigUint64(
        MCAP_MAGIC.length + /* Opcode.HEADER */ 1,
        true,
      );
      const headerReadLength =
        /* Opcode.HEADER */ 1n + /* record content length */ 8n + headerContentLength;

      const headerRecord = await readable.read(
        BigInt(MCAP_MAGIC.length),
        headerReadLength,
        readOptions,
      );
      headerEndOffset = BigInt(MCAP_MAGIC.length) + headerReadLength;
      const headerReader = new McapByteReader(
        new DataView(headerRecord.buffer, headerRecord.byteOffset, headerRecord.byteLength),
      );
      const headerResult = parseRecord(headerReader, true);
      if (headerResult?.type !== "Header") {
        throw new Error(
          `Unable to read header at beginning of file; found ${headerResult?.type ?? "nothing"}`,
        );
      }
      if (headerReader.bytesRemaining() !== 0) {
        throw new Error(`${headerReader.bytesRemaining()} bytes remaining after parsing header`);
      }
      header = headerResult;
    }

    function errorWithLibrary(message: string): Error {
      return new Error(`${message} [library=${header.library}]`);
    }

    let footerOffset: bigint;
    let footerAndMagicView: DataView;
    {
      const headerLengthLowerBound = BigInt(
        MCAP_MAGIC.length +
          /* Opcode.HEADER */ 1 +
          /* record content length */ 8 +
          /* profile length */ 4 +
          /* library length */ 4,
      );
      const footerAndMagicReadLength = BigInt(
        /* Opcode.FOOTER */ 1 +
          /* record content length */ 8 +
          /* summaryStart */ 8 +
          /* summaryOffsetStart */ 8 +
          /* crc */ 4 +
          MCAP_MAGIC.length,
      );
      if (size < headerLengthLowerBound + footerAndMagicReadLength) {
        throw errorWithLibrary(`File size (${size}) is too small to be valid MCAP`);
      }
      footerOffset = size - footerAndMagicReadLength;
      const footerBuffer = await readable.read(footerOffset, footerAndMagicReadLength, readOptions);

      footerAndMagicView = new DataView(
        footerBuffer.buffer,
        footerBuffer.byteOffset,
        footerBuffer.byteLength,
      );
    }

    try {
      void parseMagic(
        new McapByteReader(footerAndMagicView, footerAndMagicView.byteLength - MCAP_MAGIC.length),
      );
    } catch (error) {
      throw errorWithLibrary((error as Error).message);
    }

    let footer: TypedMcapRecords["Footer"];
    {
      const footerReader = new McapByteReader(footerAndMagicView);
      const footerRecord = parseRecord(footerReader, true);
      if (footerRecord?.type !== "Footer") {
        throw errorWithLibrary(
          `Unable to read footer from end of file (offset ${footerOffset}); found ${
            footerRecord?.type ?? "nothing"
          }`,
        );
      }
      if (footerReader.bytesRemaining() !== MCAP_MAGIC.length) {
        throw errorWithLibrary(
          `${
            footerReader.bytesRemaining() - MCAP_MAGIC.length
          } bytes remaining after parsing footer`,
        );
      }
      footer = footerRecord;
    }
    if (footer.summaryStart === 0n) {
      throw errorWithLibrary("File is not indexed");
    }

    // Copy the footer prefix before reading the summary because calling readable.read() may reuse the buffer.
    const footerPrefix = new Uint8Array(
      /* Opcode.FOOTER */ 1 +
        /* record content length */ 8 +
        /* summary start */ 8 +
        /* summary offset start */ 8,
    );
    footerPrefix.set(
      new Uint8Array(
        footerAndMagicView.buffer,
        footerAndMagicView.byteOffset,
        footerPrefix.byteLength,
      ),
    );

    const dataEndLength =
      /* Opcode.DATA_END */ 1n + /* record content length */ 8n + /* data_section_crc */ 4n;

    const dataEndOffset = footer.summaryStart - dataEndLength;
    if (dataEndOffset < headerEndOffset) {
      throw errorWithLibrary(
        `Expected DataEnd position (summary start ${footer.summaryStart} - ${dataEndLength} = ${dataEndOffset}) to be after Header end offset (${headerEndOffset})`,
      );
    }

    // Future optimization: avoid holding whole summary blob in memory at once
    const dataEndAndSummarySection = await readable.read(
      dataEndOffset,
      footerOffset - dataEndOffset,
      readOptions,
    );
    if (footer.summaryCrc !== 0) {
      let summaryCrc = crc32Init();
      summaryCrc = crc32Update(
        summaryCrc,
        dataEndAndSummarySection.subarray(Number(dataEndLength)),
      );
      summaryCrc = crc32Update(summaryCrc, footerPrefix);
      summaryCrc = crc32Final(summaryCrc);
      if (summaryCrc !== footer.summaryCrc) {
        throw errorWithLibrary(
          `Incorrect summary CRC ${summaryCrc} (expected ${footer.summaryCrc})`,
        );
      }
    }

    const indexView = new DataView(
      dataEndAndSummarySection.buffer,
      dataEndAndSummarySection.byteOffset,
      dataEndAndSummarySection.byteLength,
    );
    const indexReader = new McapByteReader(indexView);

    const channelsById = new Map<number, TypedMcapRecords["Channel"]>();
    const schemasById = new Map<number, TypedMcapRecords["Schema"]>();
    const chunkIndexes: TypedMcapRecords["ChunkIndex"][] = [];
    const attachmentIndexes: TypedMcapRecords["AttachmentIndex"][] = [];
    const metadataIndexes: TypedMcapRecords["MetadataIndex"][] = [];
    const summaryOffsetsByOpcode = new Map<number, TypedMcapRecords["SummaryOffset"]>();
    let statistics: TypedMcapRecords["Statistics"] | undefined;
    let dataSectionCrc: number | undefined;

    let first = true;
    let result;
    while ((result = parseRecord(indexReader, true))) {
      if (first && result.type !== "DataEnd") {
        throw errorWithLibrary(
          `Expected DataEnd record to precede summary section, but found ${result.type}`,
        );
      }
      first = false;
      switch (result.type) {
        case "Schema":
          schemasById.set(result.id, result);
          break;
        case "Channel":
          channelsById.set(result.id, result);
          break;
        case "ChunkIndex":
          chunkIndexes.push(result);
          break;
        case "AttachmentIndex":
          attachmentIndexes.push(result);
          break;
        case "MetadataIndex":
          metadataIndexes.push(result);
          break;
        case "Statistics":
          if (statistics) {
            throw errorWithLibrary("Duplicate Statistics record");
          }
          statistics = result;
          break;
        case "SummaryOffset":
          summaryOffsetsByOpcode.set(result.groupOpcode, result);
          break;
        case "DataEnd":
          dataSectionCrc = result.dataSectionCrc === 0 ? undefined : result.dataSectionCrc;
          break;
        case "Header":
        case "Footer":
        case "Message":
        case "Chunk":
        case "MessageIndex":
        case "Attachment":
        case "Metadata":
          throw errorWithLibrary(`${result.type} record not allowed in index section`);
        case "Unknown":
          break;
      }
    }
    if (indexReader.bytesRemaining() !== 0) {
      throw errorWithLibrary(`${indexReader.bytesRemaining()} bytes remaining in index section`);
    }

    return new McapIndexedReader<TReadOptions>({
      readable,
      chunkIndexes,
      attachmentIndexes,
      metadataIndexes,
      statistics,
      decompressHandlers,
      channelsById,
      schemasById,
      summaryOffsetsByOpcode,
      header,
      footer,
      dataEndOffset,
      dataSectionCrc,
      messageIndexCacheSizeBytes,
    });
  }

  /**
   * Read messages from the file, optionally filtering by topic and log time.
   * Provide at most one lower bound (`startingAt` or `startingAfter`) and one
   * upper bound (`endingAt` or `endingBefore`). The bounds resolve to a
   * half-open range `[start, end)`. `start > end` throws; `start == end` is a
   * valid empty range.
   *
   * Throws if the file's statistics count messages but there are no chunk indexes, for example
   * because the file was written without chunks. Use `McapStreamReader` to read such a file.
   * If such a file also has no Statistics record, no messages are returned.
   *
   * Throws if `topics` is given and the summary section has no Channel record for a channel in one of
   * the chunks to read, because its topic is unknown. Use `McapStreamReader` to read such a file.
   * If the chunks have no message indexes, this is detected only if another channel matches `topics`,
   * and messages from earlier chunks can be returned first.
   *
   * If a file has messages both inside and outside of chunks, only those in chunks are returned.
   */
  async *readMessages(
    args: {
      topics?: readonly string[];
      /** @deprecated Alias for `startingAt`; use `startingAt` or `startingAfter` instead. */
      startTime?: bigint;
      /** @deprecated Alias for `endingAt`; use `endingAt` or `endingBefore` instead. */
      endTime?: bigint;
      /** Only messages with `logTime >= startingAt` are returned. */
      startingAt?: bigint;
      /** Only messages with `logTime > startingAfter` are returned. */
      startingAfter?: bigint;
      /** Only messages with `logTime <= endingAt` are returned. */
      endingAt?: bigint;
      /** Only messages with `logTime < endingBefore` are returned. */
      endingBefore?: bigint;
      reverse?: boolean;
      validateCrcs?: boolean;
      readOptions?: TReadOptions;
    } = {},
  ): AsyncGenerator<TypedMcapRecords["Message"], void, void> {
    const { topics, reverse = false, validateCrcs, readOptions } = args;
    const { startingAt, endingAt } = resolveInclusiveTimeRange(
      args,
      this.#messageStartTime,
      this.#messageEndTime,
    );

    // Only messages in chunks are indexed. Say so rather than reading nothing from the file.
    if (this.chunkIndexes.length === 0 && (this.statistics?.messageCount ?? 0n) > 0n) {
      throw this.#errorWithLibrary(
        "Cannot read messages because the file has no chunk indexes; use McapStreamReader instead",
      );
    }

    if (startingAt == undefined || endingAt == undefined || startingAt > endingAt) {
      return;
    }

    let relevantChannels: Set<number> | undefined;
    if (topics) {
      relevantChannels = new Set();
      for (const channel of this.channelsById.values()) {
        if (topics.includes(channel.topic)) {
          relevantChannels.add(channel.id);
        }
      }
    }

    const chunkCursors = new Heap<ChunkCursor>((a, b) => a.compare(b));
    let chunksOrdered = true;
    let prevChunkEndTime: bigint | undefined;
    const readFullMessageIndexRange = this.#messageIndexReadable !== this.#readable;
    for (const chunkIndex of this.chunkIndexes) {
      if (chunkIndex.messageStartTime <= endingAt && chunkIndex.messageEndTime >= startingAt) {
        if (topics && topics.length > 0) {
          for (const channelId of chunkIndex.messageIndexOffsets.keys()) {
            if (!this.channelsById.has(channelId)) {
              throw this.#errorWithLibrary(
                `Cannot filter messages by topic because the summary section has no record for channel ${channelId}; use McapStreamReader instead`,
              );
            }
          }
        }
        chunkCursors.push(
          new ChunkCursor({
            chunkIndex,
            relevantChannels,
            channelsById: this.channelsById,
            startingAt,
            endingAt,
            reverse,
            readFullMessageIndexRange,
          }),
        );
        if (chunksOrdered && prevChunkEndTime != undefined) {
          chunksOrdered = chunkIndex.messageStartTime >= prevChunkEndTime;
        }
        prevChunkEndTime = chunkIndex.messageEndTime;
      }
    }
    if (relevantChannels?.size === 0) {
      return;
    }

    // Holds the decompressed chunk data for "active" chunks. Items are added below when a chunk
    // cursor becomes active (i.e. when we first need to access messages from the chunk) and removed
    // when the cursor is removed from the heap.
    const chunkViewCache = new Map<bigint, DataView>();
    const chunkReader = new McapByteReader(new DataView(new ArrayBuffer(0)));
    for (let cursor; (cursor = chunkCursors.peek()); ) {
      if (!cursor.hasMessageIndexes()) {
        // If we encounter a chunk whose message indexes have not been loaded yet, load them and re-organize the heap.
        const { chunkIndex } = cursor;
        await cursor.loadMessageIndexes(this.#messageIndexReadable, readOptions, async () => {
          const chunkView = await this.#loadChunkData(chunkIndex, {
            validateCrcs: validateCrcs ?? true,
            readOptions,
          });
          chunkViewCache.set(chunkIndex.chunkStartOffset, chunkView);
          return chunkView;
        });
        if (cursor.hasMoreMessages()) {
          chunkCursors.replace(cursor);
        } else {
          chunkCursors.pop();
          chunkViewCache.delete(chunkIndex.chunkStartOffset);
        }
        continue;
      }

      let chunkView = chunkViewCache.get(cursor.chunkIndex.chunkStartOffset);
      if (!chunkView) {
        chunkView = await this.#loadChunkData(cursor.chunkIndex, {
          validateCrcs: validateCrcs ?? true,
          readOptions,
        });
        chunkViewCache.set(cursor.chunkIndex.chunkStartOffset, chunkView);
      }

      const [logTime, offset] = cursor.popMessage();
      if (offset >= BigInt(chunkView.byteLength)) {
        throw this.#errorWithLibrary(
          `Message offset beyond chunk bounds (log time ${logTime}, offset ${offset}, chunk data length ${chunkView.byteLength}) in chunk at offset ${cursor.chunkIndex.chunkStartOffset}`,
        );
      }
      chunkReader.reset(chunkView, Number(offset));
      const record = parseRecord(chunkReader, validateCrcs ?? true);
      if (!record) {
        throw this.#errorWithLibrary(
          `Unable to parse record at offset ${offset} in chunk at offset ${cursor.chunkIndex.chunkStartOffset}`,
        );
      }
      if (record.type !== "Message") {
        throw this.#errorWithLibrary(
          `Unexpected record type ${record.type} in message index (time ${logTime}, offset ${offset} in chunk at offset ${cursor.chunkIndex.chunkStartOffset})`,
        );
      }
      if (record.logTime !== logTime) {
        throw this.#errorWithLibrary(
          `Message log time ${record.logTime} did not match message index entry (${logTime} at offset ${offset} in chunk at offset ${cursor.chunkIndex.chunkStartOffset})`,
        );
      }
      if (relevantChannels && !relevantChannels.has(record.channelId)) {
        throw this.#errorWithLibrary(
          `A Message Index record must list only the messages on its own channel, but one for a different channel lists a message on channel ${record.channelId} (log time ${logTime}, offset ${offset} in chunk at offset ${cursor.chunkIndex.chunkStartOffset})`,
        );
      }
      yield record;

      if (cursor.hasMoreMessages()) {
        // There is no need to reorganize the heap when chunks are ordered and not overlapping.
        // We can simply keep on reading messages from the current chunk.
        if (!chunksOrdered) {
          chunkCursors.replace(cursor);
        }
      } else {
        chunkCursors.pop();
        chunkViewCache.delete(cursor.chunkIndex.chunkStartOffset);
      }
    }
  }

  async *readMetadata(
    args: {
      name?: string;
      readOptions?: TReadOptions;
    } = {},
  ): AsyncGenerator<TypedMcapRecords["Metadata"], void, void> {
    const { name, readOptions } = args;

    for (const metadataIndex of this.metadataIndexes) {
      if (name != undefined && metadataIndex.name !== name) {
        continue;
      }
      const metadataData = await this.#readable.read(
        metadataIndex.offset,
        metadataIndex.length,
        readOptions,
      );
      const metadataReader = new McapByteReader(
        new DataView(metadataData.buffer, metadataData.byteOffset, metadataData.byteLength),
      );
      const metadataRecord = parseRecord(metadataReader, false);
      if (metadataRecord?.type !== "Metadata") {
        throw this.#errorWithLibrary(
          `Metadata data at offset ${
            metadataIndex.offset
          } does not point to metadata record (found ${String(metadataRecord?.type)})`,
        );
      }
      yield metadataRecord;
    }
  }

  /**
   * Read attachments from the file, optionally filtering by name, media
   * type, and log time. Provide at most one lower bound (`startingAt` or
   * `startingAfter`) and one upper bound (`endingAt` or `endingBefore`). The
   * bounds resolve to a half-open range `[start, end)`. `start > end` throws;
   * `start == end` is a valid empty range.
   */
  async *readAttachments(
    args: {
      name?: string;
      mediaType?: string;
      /** @deprecated Alias for `startingAt`; use `startingAt` or `startingAfter` instead. */
      startTime?: bigint;
      /** @deprecated Alias for `endingAt`; use `endingAt` or `endingBefore` instead. */
      endTime?: bigint;
      /** Only attachments with `logTime >= startingAt` are returned. */
      startingAt?: bigint;
      /** Only attachments with `logTime > startingAfter` are returned. */
      startingAfter?: bigint;
      /** Only attachments with `logTime <= endingAt` are returned. */
      endingAt?: bigint;
      /** Only attachments with `logTime < endingBefore` are returned. */
      endingBefore?: bigint;
      validateCrcs?: boolean;
      readOptions?: TReadOptions;
    } = {},
  ): AsyncGenerator<TypedMcapRecords["Attachment"], void, void> {
    const { name, mediaType, validateCrcs, readOptions } = args;
    const { startingAt, endingAt } = resolveInclusiveTimeRange(
      args,
      this.#attachmentStartTime,
      this.#attachmentEndTime,
    );

    if (startingAt == undefined || endingAt == undefined) {
      return;
    }

    for (const attachmentIndex of this.attachmentIndexes) {
      if (name != undefined && attachmentIndex.name !== name) {
        continue;
      }
      if (mediaType != undefined && attachmentIndex.mediaType !== mediaType) {
        continue;
      }
      if (attachmentIndex.logTime > endingAt || attachmentIndex.logTime < startingAt) {
        continue;
      }
      const attachmentData = await this.#readable.read(
        attachmentIndex.offset,
        attachmentIndex.length,
        readOptions,
      );
      const attachmentReader = new McapByteReader(
        new DataView(attachmentData.buffer, attachmentData.byteOffset, attachmentData.byteLength),
      );
      const attachmentRecord = parseRecord(attachmentReader, validateCrcs ?? true);
      if (attachmentRecord?.type !== "Attachment") {
        throw this.#errorWithLibrary(
          `Attachment data at offset ${
            attachmentIndex.offset
          } does not point to attachment record (found ${String(attachmentRecord?.type)})`,
        );
      }
      yield attachmentRecord;
    }
  }

  async #loadChunkData(
    chunkIndex: TypedMcapRecords["ChunkIndex"],
    options?: { validateCrcs: boolean; readOptions?: TReadOptions },
  ): Promise<DataView> {
    const chunkData = await this.#readable.read(
      chunkIndex.chunkStartOffset,
      chunkIndex.chunkLength,
      options?.readOptions,
    );
    const chunkReader = new McapByteReader(
      new DataView(chunkData.buffer, chunkData.byteOffset, chunkData.byteLength),
    );
    const chunkRecord = parseRecord(chunkReader, options?.validateCrcs ?? true);
    if (chunkRecord?.type !== "Chunk") {
      throw this.#errorWithLibrary(
        `Chunk start offset ${
          chunkIndex.chunkStartOffset
        } does not point to chunk record (found ${String(chunkRecord?.type)})`,
      );
    }

    const chunk = chunkRecord;
    let buffer = chunk.records;
    if (chunk.compression !== "" && buffer.byteLength > 0) {
      const decompress = this.#decompressHandlers?.[chunk.compression];
      if (!decompress) {
        throw this.#errorWithLibrary(`Unsupported compression ${chunk.compression}`);
      }
      if (!isPossibleChunkSize(chunk)) {
        throw this.#errorWithLibrary(
          `${buffer.byteLength} bytes of ${chunk.compression} data cannot decompress to ${chunk.uncompressedSize} bytes`,
        );
      }
      buffer = decompress(buffer, chunk.uncompressedSize);
    }
    if (BigInt(buffer.byteLength) !== chunk.uncompressedSize) {
      throw this.#errorWithLibrary(
        `Incorrect chunk uncompressed size ${buffer.byteLength} (expected ${chunk.uncompressedSize})`,
      );
    }
    if (chunk.uncompressedCrc !== 0 && options?.validateCrcs !== false) {
      const chunkCrc = crc32(buffer);
      if (chunkCrc !== chunk.uncompressedCrc) {
        throw this.#errorWithLibrary(
          `Incorrect chunk CRC ${chunkCrc} (expected ${chunk.uncompressedCrc})`,
        );
      }
    }

    return new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);
  }
}

/**
 * Resolve the explicit and deprecated time bounds to the inclusive `startingAt`/`endingAt`
 * pair used internally, throwing on conflicting bounds or a strictly crossed range. This is
 * the only place the deprecated bounds are read.
 */
function resolveInclusiveTimeRange(
  args: {
    startTime?: bigint;
    endTime?: bigint;
    startingAt?: bigint;
    startingAfter?: bigint;
    endingAt?: bigint;
    endingBefore?: bigint;
  },
  defaultStart: bigint | undefined,
  defaultEnd: bigint | undefined,
): { startingAt: bigint | undefined; endingAt: bigint | undefined } {
  if (
    [args.startTime, args.startingAt, args.startingAfter].filter((b) => b != undefined).length > 1
  ) {
    throw new Error("Provide at most one of startTime, startingAt, startingAfter");
  }
  if ([args.endTime, args.endingAt, args.endingBefore].filter((b) => b != undefined).length > 1) {
    throw new Error("Provide at most one of endTime, endingAt, endingBefore");
  }
  let startingAt = args.startingAt ?? args.startTime;
  if (args.startingAfter != undefined) {
    startingAt = args.startingAfter + 1n;
  }
  let endingAt = args.endingAt ?? args.endTime;
  if (args.endingBefore != undefined) {
    endingAt = args.endingBefore - 1n;
  }
  // Only the provided bounds are checked for crossing: the defaults come from the file's own
  // time range, and a bound beyond it is a valid empty query. So is an empty range. BigInt
  // arithmetic makes 2^64 representable, so startingAfter at 2^64 - 1 is an ordinary bound:
  // empty with no upper bound or endingAt 2^64 - 1, crossed with any other.
  if (startingAt != undefined && endingAt != undefined && startingAt > endingAt + 1n) {
    throw new Error("end time cannot come before start time");
  }
  return { startingAt: startingAt ?? defaultStart, endingAt: endingAt ?? defaultEnd };
}

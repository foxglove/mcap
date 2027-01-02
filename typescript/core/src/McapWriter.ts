import { crc32Init, crc32Update, crc32Final, crc32 } from "@foxglove/crc";

import { ChunkBuilder } from "./ChunkBuilder.ts";
import type { ISeekableWriter } from "./ISeekableWriter.ts";
import type { IWritable } from "./IWritable.ts";
import { McapIndexedReader } from "./McapIndexedReader.ts";
import { McapRecordBuilder } from "./McapRecordBuilder.ts";
import { Opcode } from "./constants.ts";
import type {
  Schema,
  Channel,
  Message,
  Header,
  Footer,
  Attachment,
  Chunk,
  ChunkIndex,
  AttachmentIndex,
  MetadataIndex,
  SummaryOffset,
  Metadata,
  Statistics,
  IReadable,
} from "./types.ts";
import { LIBRARY_IDENTIFIER } from "./version.ts";

/**
 * When chunks are disabled, records are buffered and written to the writable once this many bytes
 * have accumulated, when an attachment or metadata record is added, and at end(). This keeps a
 * large data section out of memory and gives the writable reasonably sized writes.
 */
const UNCHUNKED_WRITE_BUFFER_SIZE = 1024 * 1024;

export type McapWriterOptions = {
  writable: IWritable;
  useStatistics?: boolean;
  useSummaryOffsets?: boolean;
  useChunks?: boolean;
  repeatSchemas?: boolean;
  repeatChannels?: boolean;
  useAttachmentIndex?: boolean;
  useMetadataIndex?: boolean;
  useMessageIndex?: boolean;
  useChunkIndex?: boolean;
  startChannelId?: number;
  /**
   * A chunk is finalized once its uncompressed records exceed this many bytes, so chunks may
   * overshoot it by up to one message and its schema and channel records. Ignored when
   * `useChunks` is false. Defaults to 1 MiB.
   */
  chunkSize?: number;
  /** Compresses a finalized chunk's records. `chunkData` is an exact-size copy the callback may keep. */
  compressChunk?: (chunkData: Uint8Array) => { compression: string; compressedData: Uint8Array };
};

/**
 * McapWriter provides an interface for writing messages to MCAP files.
 *
 * NOTE: callers must wait on any method call to complete before calling another
 * method. Calling a method before another has completed will result in a corrupt
 * MCAP file.
 */
export class McapWriter {
  #nextChannelId = 0;
  #nextSchemaId = 1;
  #writable: IWritable;
  #recordWriter = new McapRecordBuilder();
  #schemas = new Map<number, Schema>();
  #channels = new Map<number, Channel>();
  #writtenSchemaIds = new Set<number>();
  #writtenChannelIds = new Set<number>();
  #chunkBuilder: ChunkBuilder | undefined;
  #compressChunk:
    | ((chunkData: Uint8Array) => { compression: string; compressedData: Uint8Array })
    | undefined;
  #chunkSize: number;
  /**
   * undefined means the CRC is not calculated, e.g. when using InitializeForAppending if the
   * original file did not have a dataSectionCrc.
   */
  #dataSectionCrc: number | undefined;

  public statistics: Statistics | undefined;
  #useSummaryOffsets: boolean;
  #repeatSchemas: boolean;
  #repeatChannels: boolean;

  #appendMode = false;

  // indices
  #chunkIndices: ChunkIndex[] | undefined;
  #attachmentIndices: AttachmentIndex[] | undefined;
  #metadataIndices: MetadataIndex[] | undefined;

  constructor(options: McapWriterOptions) {
    const {
      writable,
      useStatistics = true,
      useSummaryOffsets = true,
      useChunks = true,
      repeatSchemas = true,
      repeatChannels = true,
      useAttachmentIndex = true,
      useMetadataIndex = true,
      useMessageIndex = true,
      useChunkIndex = true,
      startChannelId = 0,
      chunkSize = 1024 * 1024,
      compressChunk,
    } = options;

    this.#writable = writable;
    this.#useSummaryOffsets = useSummaryOffsets;
    if (useStatistics) {
      this.statistics = {
        messageCount: 0n,
        schemaCount: 0,
        channelCount: 0,
        attachmentCount: 0,
        metadataCount: 0,
        chunkCount: 0,
        messageStartTime: 0n,
        messageEndTime: 0n,
        channelMessageCounts: new Map(),
      };
    }
    if (useChunks) {
      this.#chunkBuilder = new ChunkBuilder({ useMessageIndex });
    }
    this.#repeatSchemas = repeatSchemas;
    this.#repeatChannels = repeatChannels;
    if (useAttachmentIndex) {
      this.#attachmentIndices = [];
    }
    if (useMetadataIndex) {
      this.#metadataIndices = [];
    }
    if (useChunkIndex) {
      this.#chunkIndices = [];
    }
    this.#nextChannelId = startChannelId;
    this.#chunkSize = chunkSize;
    this.#compressChunk = compressChunk;
  }

  /**
   * Initializes a new McapWriter for appending to an existing MCAP file. The same `readWrite` will
   * be used to load indexes out of the existing file, remove the DataEnd and subsequent records,
   * and then rewrite them when the writer is closed. The existing file must be indexed, since
   * existing indexes, channel and schema IDs, etc. are reused when appending to the file.
   *
   * The summary section must repeat all schemas and channels, otherwise new ones could be given IDs
   * that are already used in the file. This throws without changing the file if the Statistics
   * record counts more of them than are repeated. A file without Statistics is not checked.
   *
   * A writer initialized with this method is already "opened" and does not require a `start()`
   * call, however it does require an eventual call to `end()` to produce a properly indexed MCAP
   * file.
   */
  static async InitializeForAppending<TReadOptions = unknown>(
    readWrite: IReadable<TReadOptions> & ISeekableWriter,
    options: Omit<McapWriterOptions, "writable" | "startChannelId"> & {
      readOptions?: TReadOptions;
    },
  ): Promise<McapWriter> {
    const { readOptions, ...writerOptions } = options;
    const reader = await McapIndexedReader.Initialize({ readable: readWrite, readOptions });
    if (reader.statistics) {
      const { schemaCount, channelCount } = reader.statistics;
      const repeatedSchemas = reader.schemasById.size;
      const repeatedChannels = reader.channelsById.size;
      if (schemaCount > repeatedSchemas || channelCount > repeatedChannels) {
        throw new Error(
          `Cannot append: the summary section repeats only ${repeatedSchemas} of ${schemaCount} schemas and ${repeatedChannels} of ${channelCount} channels. The file was not changed.`,
        );
      }
    }

    await readWrite.seek(reader.dataEndOffset);
    await readWrite.truncate();

    const writer = new McapWriter({ ...writerOptions, writable: readWrite });
    writer.#appendMode = true;
    writer.#dataSectionCrc =
      // Invert the CRC value so we can continue updating it with new data; it will be inverted
      // again in end()
      reader.dataSectionCrc != undefined ? crc32Final(reader.dataSectionCrc) : undefined;
    writer.#chunkIndices = [...reader.chunkIndexes];
    writer.#attachmentIndices = [...reader.attachmentIndexes];
    writer.#metadataIndices = [...reader.metadataIndexes];

    if (writer.statistics) {
      if (reader.statistics) {
        writer.statistics = reader.statistics;
      } else {
        // If statistics calculation was requested, but the input file does not have statistics,
        // then we can't write them because we don't know the correct initial values
        writer.statistics = undefined;
      }
    }

    writer.#schemas = new Map(reader.schemasById);
    for (const schema of reader.schemasById.values()) {
      writer.#nextSchemaId = Math.max(writer.#nextSchemaId, schema.id + 1);
    }

    writer.#channels = new Map(reader.channelsById);
    for (const channel of reader.channelsById.values()) {
      writer.#nextChannelId = Math.max(writer.#nextChannelId, channel.id + 1);

      if (channel.schemaId !== 0 && !reader.schemasById.has(channel.schemaId)) {
        // The summary does not repeat this channel's schema, so addMessage() could not write it
        writer.#writtenChannelIds.add(channel.id);
      } else if ((reader.statistics?.channelMessageCounts.get(channel.id) ?? 0n) > 0n) {
        writer.#writtenChannelIds.add(channel.id);
        writer.#writtenSchemaIds.add(channel.schemaId);
      }
      // Otherwise the channel may only be in the summary, because it has no messages. So
      // addMessage() writes it on first use, even if the data section already has a copy.
    }

    return writer;
  }

  async start(header: Header = { profile: "", library: LIBRARY_IDENTIFIER }): Promise<void> {
    if (this.#appendMode) {
      throw new Error(`Cannot call start() when writer is in append mode`);
    }
    this.#dataSectionCrc = crc32Init();
    this.#recordWriter.writeMagic();
    this.#recordWriter.writeHeader(header);

    await this.#writeRecords();
  }

  async end(): Promise<void> {
    await this.#finalizeChunk();

    // Flush the data section so its CRC is final. DataEnd, the summary section and the footer
    // are then built in #recordWriter and written together.
    await this.#writeRecords();

    this.#recordWriter.writeDataEnd({
      dataSectionCrc: this.#dataSectionCrc == undefined ? 0 : crc32Final(this.#dataSectionCrc),
    });

    const summaryOffsets: SummaryOffset[] = [];

    const summaryStart = this.#nextRecordOffset();
    const summaryStartInBuffer = this.#recordWriter.length;

    if (this.#repeatSchemas) {
      const schemaStart = this.#nextRecordOffset();
      let schemaLength = 0n;
      for (const schema of this.#schemas.values()) {
        schemaLength += this.#recordWriter.writeSchema(schema);
      }
      summaryOffsets.push({
        groupOpcode: Opcode.SCHEMA,
        groupStart: schemaStart,
        groupLength: schemaLength,
      });
    }

    if (this.#repeatChannels) {
      const channelStart = this.#nextRecordOffset();
      let channelLength = 0n;
      for (const channel of this.#channels.values()) {
        channelLength += this.#recordWriter.writeChannel(channel);
      }
      summaryOffsets.push({
        groupOpcode: Opcode.CHANNEL,
        groupStart: channelStart,
        groupLength: channelLength,
      });
    }

    if (this.statistics) {
      const statisticsStart = this.#nextRecordOffset();
      const statisticsLength = this.#recordWriter.writeStatistics(this.statistics);
      summaryOffsets.push({
        groupOpcode: Opcode.STATISTICS,
        groupStart: statisticsStart,
        groupLength: statisticsLength,
      });
    }

    if (this.#metadataIndices) {
      const metadataIndexStart = this.#nextRecordOffset();
      let metadataIndexLength = 0n;
      for (const metadataIndex of this.#metadataIndices) {
        metadataIndexLength += this.#recordWriter.writeMetadataIndex(metadataIndex);
      }
      summaryOffsets.push({
        groupOpcode: Opcode.METADATA_INDEX,
        groupStart: metadataIndexStart,
        groupLength: metadataIndexLength,
      });
    }

    if (this.#attachmentIndices) {
      const attachmentIndexStart = this.#nextRecordOffset();
      let attachmentIndexLength = 0n;
      for (const attachmentIndex of this.#attachmentIndices) {
        attachmentIndexLength += this.#recordWriter.writeAttachmentIndex(attachmentIndex);
      }
      summaryOffsets.push({
        groupOpcode: Opcode.ATTACHMENT_INDEX,
        groupStart: attachmentIndexStart,
        groupLength: attachmentIndexLength,
      });
    }

    if (this.#chunkIndices) {
      const chunkIndexStart = this.#nextRecordOffset();
      let chunkIndexLength = 0n;
      for (const chunkIndex of this.#chunkIndices) {
        chunkIndexLength += this.#recordWriter.writeChunkIndex(chunkIndex);
      }
      summaryOffsets.push({
        groupOpcode: Opcode.CHUNK_INDEX,
        groupStart: chunkIndexStart,
        groupLength: chunkIndexLength,
      });
    }

    const summaryOffsetStart = this.#nextRecordOffset();
    const summaryLength = summaryOffsetStart - summaryStart;

    if (this.#useSummaryOffsets) {
      for (const summaryOffset of summaryOffsets) {
        if (summaryOffset.groupLength !== 0n) {
          this.#recordWriter.writeSummaryOffset(summaryOffset);
        }
      }
    }

    // The summary CRC covers the summary section and summary offsets (not DataEnd), plus the
    // footer fields up to the CRC itself. This is a small copy rather than a subarray: the
    // subarray would start at an unaligned offset, and feeding crc32Update one unaligned input
    // measurably slows its optimized code for the large aligned buffers on the hot path.
    let summaryCrc = crc32Update(
      crc32Init(),
      this.#recordWriter.bufferView().slice(summaryStartInBuffer),
    );

    const footer: Footer = {
      summaryStart: summaryLength === 0n ? 0n : summaryStart,
      summaryOffsetStart: this.#useSummaryOffsets ? summaryOffsetStart : 0n,
      summaryCrc: 0,
    };
    const tempBuffer = new DataView(new ArrayBuffer(1 + 8 + 8 + 8));
    tempBuffer.setUint8(0, Opcode.FOOTER);
    tempBuffer.setBigUint64(1, 8n + 8n + 4n, true);
    tempBuffer.setBigUint64(1 + 8, footer.summaryStart, true);
    tempBuffer.setBigUint64(1 + 8 + 8, footer.summaryOffsetStart, true);
    summaryCrc = crc32Update(summaryCrc, tempBuffer);
    footer.summaryCrc = crc32Final(summaryCrc);

    this.#recordWriter.writeFooter(footer);

    this.#recordWriter.writeMagic();

    // .buffer is a copy, so reset before awaiting the write
    const data = this.#recordWriter.buffer;
    this.#recordWriter.reset();
    await this.#writable.write(data);
  }

  /**
   * Add a schema and return a generated schema id. The schema id is used when adding channels.
   */
  async registerSchema(info: Omit<Schema, "id">): Promise<number> {
    const id = this.#nextSchemaId++;
    this.#schemas.set(id, { ...info, id });
    if (this.statistics) {
      ++this.statistics.schemaCount;
    }
    return id;
  }

  /**
   * Add a channel and return a generated channel id. The channel id is used when adding messages.
   */
  async registerChannel(info: Omit<Channel, "id">): Promise<number> {
    const id = this.#nextChannelId++;
    this.#channels.set(id, { ...info, id });
    if (this.statistics) {
      ++this.statistics.channelCount;
    }
    return id;
  }

  async addMessage(message: Message): Promise<void> {
    if (this.statistics) {
      if (this.statistics.messageCount === 0n) {
        this.statistics.messageStartTime = message.logTime;
        this.statistics.messageEndTime = message.logTime;
      } else {
        if (message.logTime < this.statistics.messageStartTime) {
          this.statistics.messageStartTime = message.logTime;
        }
        if (message.logTime > this.statistics.messageEndTime) {
          this.statistics.messageEndTime = message.logTime;
        }
      }
      this.statistics.channelMessageCounts.set(
        message.channelId,
        (this.statistics.channelMessageCounts.get(message.channelId) ?? 0n) + 1n,
      );
      ++this.statistics.messageCount;
    }

    // write out channel and schema if we have not yet done so
    if (!this.#writtenChannelIds.has(message.channelId)) {
      const channel = this.#channels.get(message.channelId);
      if (!channel) {
        throw new Error(
          `McapWriter#addMessage failed: missing channel for id ${message.channelId}`,
        );
      }

      if (channel.schemaId !== 0 && !this.#writtenSchemaIds.has(channel.schemaId)) {
        const schema = this.#schemas.get(channel.schemaId);
        if (!schema) {
          throw new Error(
            `McapWriter#addMessage failed: missing schema for id ${channel.schemaId}`,
          );
        }
        if (this.#chunkBuilder) {
          this.#chunkBuilder.addSchema(schema);
        } else {
          this.#recordWriter.writeSchema(schema);
        }
        this.#writtenSchemaIds.add(channel.schemaId);
      }

      if (this.#chunkBuilder) {
        this.#chunkBuilder.addChannel(channel);
      } else {
        this.#recordWriter.writeChannel(channel);
      }
      this.#writtenChannelIds.add(message.channelId);
    }

    if (this.#chunkBuilder) {
      this.#chunkBuilder.addMessage(message);
      if (this.#chunkBuilder.byteLength > this.#chunkSize) {
        await this.#finalizeChunk();
      }
    } else {
      this.#recordWriter.writeMessage(message);
      if (this.#recordWriter.length > UNCHUNKED_WRITE_BUFFER_SIZE) {
        await this.#writeRecords();
      }
    }
  }

  async addAttachment(attachment: Attachment): Promise<void> {
    const offset = this.#nextRecordOffset();
    const length = this.#recordWriter.writeAttachment(attachment);
    if (this.statistics) {
      ++this.statistics.attachmentCount;
    }

    if (this.#attachmentIndices) {
      this.#attachmentIndices.push({
        logTime: attachment.logTime,
        createTime: attachment.createTime,
        name: attachment.name,
        mediaType: attachment.mediaType,
        offset,
        dataSize: BigInt(attachment.data.byteLength),
        length,
      });
    }

    await this.#writeRecords();
  }

  async addMetadata(metadata: Metadata): Promise<void> {
    const offset = this.#nextRecordOffset();
    const recordSize = this.#recordWriter.writeMetadata(metadata);
    if (this.statistics) {
      ++this.statistics.metadataCount;
    }

    if (this.#metadataIndices) {
      this.#metadataIndices.push({
        name: metadata.name,
        offset,
        length: recordSize,
      });
    }

    await this.#writeRecords();
  }

  /**
   * The file offset the next record written to #recordWriter will land at. This accounts for
   * records that have been built but not yet flushed to the writable.
   */
  #nextRecordOffset(): bigint {
    return this.#writable.position() + BigInt(this.#recordWriter.length);
  }

  /**
   * Writes everything pending in #recordWriter to the output, folding it into the data section
   * CRC.
   */
  async #writeRecords(): Promise<void> {
    if (this.#recordWriter.length === 0) {
      return;
    }
    if (this.#dataSectionCrc != undefined) {
      this.#dataSectionCrc = crc32Update(this.#dataSectionCrc, this.#recordWriter.bufferView());
    }
    // .buffer is a copy, so reset before awaiting the write
    const data = this.#recordWriter.buffer;
    this.#recordWriter.reset();
    await this.#writable.write(data);
  }

  async #finalizeChunk(): Promise<void> {
    if (!this.#chunkBuilder || this.#chunkBuilder.numMessages === 0) {
      return;
    }
    if (this.statistics) {
      ++this.statistics.chunkCount;
    }

    // A view, not a copy: writeChunk() below copies the records into #recordWriter before the
    // chunk builder is reset. The view stays internal; the compressChunk callback gets an
    // exact-size copy, since its backing buffer is public API.
    const chunkData = this.#chunkBuilder.bufferView();
    const uncompressedSize = BigInt(chunkData.length);
    const uncompressedCrc = crc32(chunkData);
    let compression = "";
    let compressedData = chunkData;
    if (this.#compressChunk) {
      ({ compression, compressedData } = this.#compressChunk(chunkData.slice()));
    }

    const chunkRecord: Chunk = {
      messageStartTime: this.#chunkBuilder.messageStartTime,
      messageEndTime: this.#chunkBuilder.messageEndTime,
      uncompressedSize,
      uncompressedCrc,
      compression,
      records: compressedData,
    };

    const chunkStartOffset = this.#nextRecordOffset();

    const chunkLength = this.#recordWriter.writeChunk(chunkRecord);

    const messageIndexOffsets = this.#chunkIndices ? new Map<number, bigint>() : undefined;

    const messageIndexStart = this.#nextRecordOffset();
    let messageIndexLength = 0n;
    for (const messageIndex of this.#chunkBuilder.indices) {
      messageIndexOffsets?.set(messageIndex.channelId, messageIndexStart + messageIndexLength);
      messageIndexLength += this.#recordWriter.writeMessageIndex(messageIndex);
    }

    if (this.#chunkIndices) {
      this.#chunkIndices.push({
        messageStartTime: chunkRecord.messageStartTime,
        messageEndTime: chunkRecord.messageEndTime,
        chunkStartOffset,
        chunkLength,
        messageIndexOffsets: messageIndexOffsets!,
        messageIndexLength,
        compression: chunkRecord.compression,
        compressedSize: BigInt(chunkRecord.records.byteLength),
        uncompressedSize: chunkRecord.uncompressedSize,
      });
    }
    this.#chunkBuilder.reset();

    await this.#writeRecords();
  }
}

import type { Chunk } from "./types.ts";

/**
 * The most bytes that one compressed byte can decompress to, for the formats in the MCAP spec.
 */
const MAX_COMPRESSION_RATIO = new Map([
  // A non-empty block takes at least 4 bytes and holds at most 128 KiB.
  ["zstd", BigInt((128 * 1024) / 4)],
  // Each byte of a match length adds at most 255 bytes.
  ["lz4", 255n],
]);

/**
 * Whether the chunk's data could decompress to its declared size. The size comes from the file, and
 * decompress handlers allocate it, so readers check this before calling them.
 */
export function isPossibleChunkSize(chunk: Chunk): boolean {
  const maxRatio = MAX_COMPRESSION_RATIO.get(chunk.compression);
  return (
    maxRatio == undefined || chunk.uncompressedSize / maxRatio <= BigInt(chunk.records.byteLength)
  );
}

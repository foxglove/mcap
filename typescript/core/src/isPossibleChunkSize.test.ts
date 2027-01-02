import { describe, expect, it } from "vitest";

import { isPossibleChunkSize } from "./isPossibleChunkSize.ts";

describe("isPossibleChunkSize", () => {
  it.each([
    { compression: "zstd", ratio: 32768n },
    { compression: "lz4", ratio: 255n },
  ])("accepts $compression sizes up to $ratio times the data", ({ compression, ratio }) => {
    const isPossible = (uncompressedSize: bigint) =>
      isPossibleChunkSize({
        messageStartTime: 0n,
        messageEndTime: 0n,
        uncompressedSize,
        uncompressedCrc: 0,
        compression,
        records: new Uint8Array(100),
      });
    expect(isPossible(100n * ratio)).toBe(true);
    expect(isPossible(101n * ratio)).toBe(false);
  });
});

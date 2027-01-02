import { McapWriter, McapIndexedReader } from "@mcap/core";
import { mkdtemp, open, rm } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import { tmpdir } from "node:os";
import * as path from "node:path";
import { describe, expect, it } from "vitest";

import { FileHandleReadable } from "./FileHandleReadable.ts";
import { FileHandleWritable } from "./FileHandleWritable.ts";

async function collect<T>(iterable: AsyncIterable<T>): Promise<T[]> {
  const result: T[] = [];
  for await (const item of iterable) {
    result.push(item);
  }
  return result;
}

describe("FileHandleReadable & FileHandleWritable", () => {
  it("roundtrips", async () => {
    const dir = await mkdtemp(path.join(tmpdir(), "mcap-test"));
    try {
      const handle = await open(path.join(dir, "test.mcap"), "wx+");

      const header = { library: "lib", profile: "prof" };
      const writer = new McapWriter({ writable: new FileHandleWritable(handle) });
      await writer.start(header);
      const channel = {
        topic: "foo",
        schemaId: 0,
        messageEncoding: "enc",
        metadata: new Map(),
      };
      const channelId = await writer.registerChannel(channel);
      const message = {
        channelId,
        sequence: 1,
        logTime: 1n,
        publishTime: 2n,
        data: new Uint8Array([1, 2, 3]),
      };
      await writer.addMessage(message);
      await writer.end();

      const reader = await McapIndexedReader.Initialize({
        readable: new FileHandleReadable(handle),
      });
      expect(reader.header).toEqual({ ...header, type: "Header" });
      expect(await collect(reader.readMessages())).toEqual([{ ...message, type: "Message" }]);
    } finally {
      await rm(dir, { recursive: true });
    }
  });

  it("completes reads that return fewer bytes than requested", async () => {
    const data = new Uint8Array([0, 1, 2, 3, 4, 5, 6]);
    const handle = {
      read: async (buffer: Uint8Array, offset: number, length: number, position: number) => {
        const chunk = data.subarray(position, position + Math.min(length, 2));
        buffer.set(chunk, offset);
        return { bytesRead: chunk.byteLength, buffer };
      },
    } as unknown as FileHandle;

    const readable = new FileHandleReadable(handle);
    expect(await readable.read(1n, 5n)).toEqual(new Uint8Array([1, 2, 3, 4, 5]));
    await expect(readable.read(4n, 5n)).rejects.toThrow(
      "Read only 3 bytes from offset 4, expected 5",
    );
  });

  it("splits reads that are too large for Node.js", async () => {
    const lengths: number[] = [];
    const handle = {
      read: async (buffer: Uint8Array, _offset: number, length: number) => {
        lengths.push(length);
        return { bytesRead: length, buffer };
      },
    } as unknown as FileHandle;

    await new FileHandleReadable(handle).read(0n, 2n ** 30n + 1n);
    expect(lengths).toEqual([2 ** 30, 1]);
  });

  it("completes writes that write fewer bytes than requested", async () => {
    const written: number[] = [];
    const handle = {
      write: async (buffer: Uint8Array, offset: number, length: number) => {
        // Write at most two bytes at a time, and nothing once the file holds five bytes.
        const bytesWritten = Math.min(length, 2, 5 - written.length);
        written.push(...buffer.subarray(offset, offset + bytesWritten));
        return { bytesWritten, buffer };
      },
    } as unknown as FileHandle;

    const writable = new FileHandleWritable(handle);
    await writable.write(new Uint8Array([1, 2, 3]));
    expect(writable.position()).toBe(3n);
    await expect(writable.write(new Uint8Array([4, 5, 6]))).rejects.toThrow(
      "Wrote only 2 of 3 bytes",
    );
    expect(written).toEqual([1, 2, 3, 4, 5]);
  });

  it("splits writes that are too large for Node.js", async () => {
    const lengths: number[] = [];
    const handle = {
      write: async (buffer: Uint8Array, _offset: number, length: number) => {
        lengths.push(length);
        return { bytesWritten: length, buffer };
      },
    } as unknown as FileHandle;

    await new FileHandleWritable(handle).write(new Uint8Array(2 ** 30 + 1));
    expect(lengths).toEqual([2 ** 30, 1]);
  });
});

import type { IReadable } from "@mcap/core";
import type { FileHandle } from "node:fs/promises";

/** Node.js throws an error or aborts the process if asked to read 2 GiB or more at once. */
const MAX_READ_LENGTH = 2 ** 30;

/**
 * IReadable implementation for FileHandle.
 */
export class FileHandleReadable implements IReadable {
  #handle: FileHandle;
  #buffer = new ArrayBuffer(4096);

  constructor(handle: FileHandle) {
    this.#handle = handle;
  }

  async size(): Promise<bigint> {
    return BigInt((await this.#handle.stat()).size);
  }

  async read(offset: bigint, length: bigint): Promise<Uint8Array> {
    if (offset > Number.MAX_SAFE_INTEGER || length > Number.MAX_SAFE_INTEGER) {
      throw new Error(`Read too large: offset ${offset}, length ${length}`);
    }
    if (length > this.#buffer.byteLength) {
      // Leave room to reuse the buffer for a longer read, unless that would take too much memory.
      this.#buffer = new ArrayBuffer(Number(length > MAX_READ_LENGTH ? length : length * 2n));
    }
    const buffer = new Uint8Array(this.#buffer, 0, Number(length));
    let bytesRead = 0;
    while (bytesRead < buffer.byteLength) {
      const result = await this.#handle.read(
        buffer,
        bytesRead,
        Math.min(buffer.byteLength - bytesRead, MAX_READ_LENGTH),
        Number(offset) + bytesRead,
      );
      if (result.bytesRead === 0) {
        throw new Error(`Read only ${bytesRead} bytes from offset ${offset}, expected ${length}`);
      }
      bytesRead += result.bytesRead;
    }
    return buffer;
  }
}

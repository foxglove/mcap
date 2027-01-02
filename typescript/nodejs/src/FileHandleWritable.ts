import type { IWritable } from "@mcap/core";
import type { FileHandle } from "node:fs/promises";

/** Node.js cannot write 2 GiB or more at once. */
const MAX_WRITE_LENGTH = 2 ** 30;

/**
 * IWritable implementation for FileHandle.
 */
export class FileHandleWritable implements IWritable {
  #handle: FileHandle;
  #totalBytesWritten = 0;

  constructor(handle: FileHandle) {
    this.#handle = handle;
  }

  async write(buffer: Uint8Array): Promise<void> {
    let offset = 0;
    while (offset < buffer.byteLength) {
      const { bytesWritten } = await this.#handle.write(
        buffer,
        offset,
        Math.min(buffer.byteLength - offset, MAX_WRITE_LENGTH),
      );
      if (bytesWritten === 0) {
        throw new Error(`Wrote only ${offset} of ${buffer.byteLength} bytes`);
      }
      offset += bytesWritten;
      this.#totalBytesWritten += bytesWritten;
    }
  }

  position(): bigint {
    return BigInt(this.#totalBytesWritten);
  }
}

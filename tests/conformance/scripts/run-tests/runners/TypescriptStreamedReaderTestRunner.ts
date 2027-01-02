import { McapStreamReader } from "@mcap/core";
import type { TypedMcapRecord } from "@mcap/core";
import fs from "node:fs/promises";

import { PartialReadError, StreamedReadTestRunner } from "./TestRunner.ts";
import type { TestVariant } from "../../../variants/types.ts";
import { toSerializableMcapRecord } from "../toSerializableMcapRecord.ts";
import type { StreamedReadTestResult } from "../types.ts";

export default class TypescriptStreamedReaderTestRunner extends StreamedReadTestRunner {
  readonly name = "ts-streamed-reader";
  readonly readsDataEnd = true;

  supportsVariant(_variant: TestVariant): boolean {
    return true;
  }

  async runReadTest(filePath: string): Promise<StreamedReadTestResult> {
    const result: TypedMcapRecord[] = [];
    const reader = new McapStreamReader({ validateCrcs: true });
    reader.append(new Uint8Array(await fs.readFile(filePath)));
    reader.end();
    try {
      let record;
      while ((record = reader.nextRecord())) {
        if (record.type === "MessageIndex") {
          continue;
        }
        result.push(record);
      }
    } catch (error) {
      throw new PartialReadError({ records: result.map(toSerializableMcapRecord) }, error);
    }

    return { records: result.map(toSerializableMcapRecord) };
  }
}

import CppIndexedReaderTestRunner from "./CppIndexedReaderTestRunner.ts";
import type { IndexedReadTestResult, TestCase } from "../types.ts";

/** Tests `McapReader::readMessages()` in file order, its default. */
export default class CppFileOrderReaderTestRunner extends CppIndexedReaderTestRunner {
  override readonly name = "cpp-file-order-reader";
  // This order does not use the offsets in the chunk indexes.
  override readonly malformedFiles = "streamed";
  protected override readonly readOrder = "file-order";

  override expectedResult(testCase: TestCase): IndexedReadTestResult {
    const messages = testCase.records.filter(({ type }) => type === "Message");
    return { ...super.expectedResult(testCase), messages };
  }
}

import Foundation

@main
enum Conformance {
  static func main() async throws {
    if CommandLine.arguments.count < 2 {
      fatalError("Usage: conformance [read-streamed|read-indexed|write] ...")
    }
    do {
      try await run(CommandLine.arguments[1])
    } catch {
      // An error thrown from main would end the program in the same way as a crash.
      FileHandle.standardError.write(Data("\(error)\n".utf8))
      exit(1)
    }
  }

  private static func run(_ command: String) async throws {
    switch command {
    case "read-streamed":
      try await ReadConformanceRunner.main(mode: .streamed)
    case "read-indexed":
      try await ReadConformanceRunner.main(mode: .indexed)
    case "write":
      try await WriteConformanceRunner.main()
    default:
      fatalError("Usage: conformance [read-streamed|read-indexed|write] ...")
    }
  }
}

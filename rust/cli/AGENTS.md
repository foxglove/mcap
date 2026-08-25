# MCAP CLI development guide

This crate (`mcap-cli`) builds the `mcap` command line tool. It is an internal binary crate (`publish = false`) that depends on the sibling `mcap` library crate. End-user usage and installation documentation lives in `../../website/docs/guides/cli.md` (published at https://mcap.dev/guides/cli).

## Common commands

- Run `cargo` commands from the repository root.
- Lint with `cargo clippy -p mcap-cli --all-targets -- --no-deps -D warnings`.

## Architecture

clap parses arguments, `dispatch` (in `commands.rs`) routes to a per-command handler under `commands/`, and the handler reads an input source and renders output. The `mcap` library crate handles the underlying read/write. Multi-level commands group their subcommands in a subdirectory (`add/`, `get/`, `list/`, `convert/`).

A few modules carry more than their name implies:

| Module           | Responsibility                                                                                                                                                                          |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `cli.rs`         | clap `Args`/`Command` definitions, plus shared value parsers — reuse these for new args instead of rolling your own.                                                                    |
| `byte_source.rs` | `ByteSource` trait, its local, stdin, and remote range implementations, and the `byte_source::drivers` sans-io helpers. The input path for new commands.                                |
| `source.rs`      | Remote URL helpers, summary/index range reads, `materialize_input` (path spool for convert), and `--allow-remote-scan` gating. Command I/O prefers `byte_source` over whole-file loads. |
| `parse.rs`       | `ParsedMcap` plus summary-first / linear-scan parsing and the exact-record parsers used by remote range reads.                                                                          |
| `context.rs`     | `CommandContext`, the global options (verbosity, color, `allow_remote_scan`, `time_format`) threaded into every handler.                                                                |
| `build.rs`       | Resolves commit sha (git rev-parse or export-subst) into `GIT_SHORT_SHA` env var.                                                                                                       |

## Conventions

### Exit codes

- `0` — success.
- `1` — hard failure (any handler returning `Err`).
- `2` — argument-parsing error (clap default).
- `3` — completed with warning-level data loss (e.g. `recover` discarded records or stopped on a truncated input). Represented by `CommandOutcome::Warnings`.

When adding a command that can complete despite losing data, return `CommandOutcome::Warnings` rather than printing a warning and exiting `0`.

### Remote inputs

Remote inputs (HTTP(S) and object-store URLs: `s3://`, `gs://`, and Azure `az://`/`abfs://`) are handled via `object_store` (`source.rs` helpers + `byte_source` range reads). Bounded, indexed reads — a summary-section read, or a single attachment/metadata range read under the no-opt-in caps — are allowed without a flag. Any command that would linearly scan or transfer an entire remote object requires the global `--allow-remote-scan` flag (this is an unbounded remote transfer / scan opt-in, not specifically “download to a temp file”). Gate new whole-file remote reads behind `SourceOptions::allow_remote_scan` / `require_remote_scan_for_linear` accordingly. `convert` still uses `materialize_input` because ROS bag/db3 inputs need a local filesystem path for sqlite.

### Bounded-memory reads

CLI-specific reading choices, on top of the root `AGENTS.md` principle:

- Open inputs as a `ByteSource` (`byte_source.rs`) and read them with the `byte_source::drivers` helpers, which drive `mcap::sans_io` (`LinearReader`, `IndexedReader`, `SummaryReader`) — one code path for every input: local file (seek + read), stdin, and remote range reads.
- Spooling to a temp file is the CLI's alone (the libraries never do it); use it when an operation needs random access over a non-seekable or reordered stream, e.g. sorting into an order the file isn't stored in. Spools are created in the system temp dir (`$TMPDIR`, else `/tmp`); where that is a tmpfs the spool is RAM/swap-backed and stays in memory, so point `TMPDIR` at a disk-backed directory for large inputs.

### Output and logging

Results go to stdout; diagnostics and warnings go to stderr. Use the `render` helpers for tabular output so column alignment and byte/time formatting stay consistent.

### Help text

The `mcap --help` output is reproduced by hand in `../../website/docs/guides/cli.md`. When you change a top-level command or a global flag, regenerate that block from the built binary's `--help` so the docs stay in sync.

### Testing

Most tests live inline in each module under `#[cfg(test)]`. Argument-parsing behavior is covered in `cli.rs`/`main.rs`, and dispatch/handler behavior in the relevant command module. For MCAP inputs, build fixtures in-memory with `mcap::Writer` rather than committing files. Committed binary fixtures are used where the input can't be synthesized that way — notably the `convert` tests, which load real ROS bag/db3 files from `testdata/` (resolved via `CARGO_MANIFEST_DIR`).

End-to-end tests that run the built binary live in `tests/cli.rs` (spawned via `CARGO_BIN_EXE_mcap`). Keep them at the process boundary — only behavior the unit tests can't reach, such as real exit codes and reading a non-seekable stdin pipe — and cover command logic with unit tests instead. Tests group by name prefix (`exit_code_*`, `stdin_pipe_*`, `completion_*`).

### Performance benchmarks

CLI benchmarks live in `benches/commands.rs` and run with `cargo bench -p mcap-cli --bench commands`. They are for performance work only: run them when explicitly improving performance or when a change could significantly affect CLI throughput. Do not run them for routine CLI edits.

The full default matrix uses a 250 MB generated workload per case and took about 20 minutes on a Cursor Cloud VM. In most cases, run the narrowest relevant Criterion filter instead of the full suite, for example `cargo bench -p mcap-cli --bench commands -- merge/indexed/100KB` or `cargo bench -p mcap-cli --bench commands -- filter/linear`.

Benchmarks are named `cli/<command>/<mode>/<payload>`, where `du --approximate` is the command `du-approximate`. The modes are `indexed` (summary, chunk indexes, and message indexes present) and `linear` (summary omitted to force scan fallback). `info` runs only on `linear` inputs, and `du-approximate` runs only on `indexed` inputs; a filter such as `info/indexed` matches no benchmarks and prints nothing. Payload sizes are `100B`, `1KB`, `10KB`, `100KB`, and `1MB`. Every generated input uses one schema of `SCHEMA_BYTES` (64 KB). The benchmark names do not include the schema size, so do not compare against a Criterion baseline saved with a different `SCHEMA_BYTES`.

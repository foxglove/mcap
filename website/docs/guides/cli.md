---
sidebar_position: 3
---

# CLI

A command line tool for inspecting and manipulating MCAP files.

## Installation

### Release binaries

Download binaries for your platform from [the latest GitHub release](https://github.com/foxglove/mcap/releases?q=cli).

Rename the downloaded file to `mcap` (`mcap.exe` on Windows).

On macOS or Linux, mark the binary executable:

```
$ chmod +x mcap
```

On Windows, check that the executable runs from its folder in PowerShell:

```
> .\mcap.exe --version
```

To run `mcap` from any directory, put the binary in a directory on your PATH.

### Homebrew

To install using [Homebrew](https://brew.sh) on macOS or Linux, run:

```
$ brew install mcap
```

### From Source

1. Clone the [mcap repository](https://github.com/foxglove/mcap).
2. `$ cargo build -p mcap-cli --release`
3. The binary will be built at `target/release/mcap`.

## Usage

Run `mcap --help` for detailed usage information, or `mcap <command> --help` for the options of a specific command.

```
$ mcap --help
A command line tool for inspecting and manipulating MCAP files.

Usage: mcap [OPTIONS] <COMMAND>

Commands:
  add         Add an attachment or metadata record to an existing MCAP file (modifies the file in place)
  cat         Concatenate the messages in one or more MCAP files to stdout
  completion  Generate shell completion scripts
  compress    Create a compressed copy of an MCAP file
  convert     Convert supported files (ROS 1 .bag, ROS 2 .db3) to MCAP
  decompress  Create an uncompressed copy of an MCAP file
  doctor      Check an MCAP file structure
  du          Compute byte usage statistics for MCAP records
  filter      Copy filtered MCAP data to an output file or stdout
  get         Extract an attachment or metadata record from an MCAP file
  info        Report statistics about an MCAP file
  list        List attachments, channels, chunks, metadata, or schemas in an MCAP file
  merge       Merge MCAP files
  recover     Recover data from a potentially corrupt MCAP file
  sort        Rewrite an MCAP file with messages reordered
  help        Print this message or the help of the given subcommand(s)

Options:
  -c, --color <COLOR>
          When to color log output on stderr

          [default: auto]
          [possible values: auto, always, never]

      --allow-remote-scan
          Allow whole-file scans or downloads of remote inputs.

          Applies to http(s):// and object-store URLs (s3://, s3a://, gs://, az://, abfs://). Small bounded indexed reads work without this flag.

      --time-format <TIME_FORMAT>
          How to render timestamps in command output

          Possible values:
          - auto:        Text uses decimal seconds or RFC3339. CSV and NDJSON use RFC3339
          - rfc3339:     RFC3339 UTC timestamp [alias: iso8601]
          - seconds:     Decimal seconds with 9 fractional digits [alias: s]
          - nanoseconds: Integer nanoseconds [alias: ns]

          [default: auto]

  -v, --verbose...
          Verbosity (-v, -vv, -vvv, etc.)

  -h, --help
          Print help (see a summary with '-h')

  -V, --version
          Print version

Learn more:
  Homepage       https://mcap.dev
  Specification  https://mcap.dev/spec

MCAP is an open source project by Foxglove (https://foxglove.dev).
```

For text and tables, `--time-format=auto` uses the `2000-01-01T00:00:00Z` cutoff
to choose between decimal seconds and RFC3339. See [Timestamp formatting](#timestamp-formatting)
for how the cutoff applies and how CSV and NDJSON are formatted.

### Named output files

For a named output, `mcap` writes to `<output>.part` beside the destination. If
the part file already exists, the command fails. Once generation succeeds,
`mcap` renames the part file to the destination. The `recover` command still
publishes usable output when it exits with warnings (code 3).

An existing destination must be a writable regular file. For commands that
support stdout, use shell redirection to write to a pipe or device. The part
file and final output use normal file creation permissions.
Replacing a file with mode `0600` can produce mode `0644` under umask `022`.

An interrupted run can leave the part file behind. On Windows, a failed run can
also leave it behind. Remove the part file only after the command has stopped.

### Shell completion

Generate a shell completion script with `mcap completion <shell>` (supports `bash`, `zsh`, `fish`, `elvish`, and `powershell`). For example, to enable completions in the current `bash` session:

```
$ source <(mcap completion bash)
```

### ROS Bag to MCAP conversion

Convert a ROS 1 bag file to mcap:

<!-- cspell: disable -->

```
$ mcap convert demo.bag demo.mcap
```

<!-- cspell: enable -->

Convert a ROS 2 db3 file to mcap:

<!-- cspell: disable -->

```
$ mcap convert demo.db3 demo.mcap
```

<!-- cspell: enable -->

The `mcap` CLI dispatches on the input file extension (`.bag` for ROS 1, `.db3` for ROS 2) and reads ROS 2 `.db3` files using the message definitions embedded in the file. ROS 2 Iron and later embed message definitions when recording, so these files convert without a sourced workspace.

Bags recorded before ROS 2 Iron do not contain embedded message definitions and cannot be converted directly. Use the [`ros2 bag convert`](https://github.com/ros2/rosbag2#converting-bags-merge-split-etc-) utility instead (with the original ROS 2 workspace sourced) to convert between `.db3` and MCAP.

### File summarization

Report summary statistics on an MCAP file:

<!-- cspell: disable -->

```
$ mcap info demo.mcap
library:     mcap-cli/0.4.0 mcap-rust/0.25.1
profile:     ros1
messages:    1606
duration:    7.780758504s
start:       2017-03-22T02:26:20.103843113Z
end:         2017-03-22T02:26:27.884601617Z
compression:
	zstd: [14/14 chunks] [124.89 MB/61.46 MB (50.79%)] [7.90 MB/s]
chunks:
	max uncompressed size: 9.65 MB
	max compressed size: 4.76 MB
	overlaps: no
channels:
	(0) /diagnostics              52 msgs (6.6..6.7Hz)    : diagnostic_msgs/DiagnosticArray [ros1msg]
	(1) /image_color/compressed  234 msgs (29.9..30.1Hz)  : sensor_msgs/CompressedImage [ros1msg]
	(2) /tf                      774 msgs (99.3..99.5Hz)  : tf2_msgs/TFMessage [ros1msg]
	(3) /radar/points            156 msgs (19.9..20.0Hz)  : sensor_msgs/PointCloud2 [ros1msg]
	(4) /radar/range             156 msgs (19.9..20.0Hz)  : sensor_msgs/Range [ros1msg]
	(5) /radar/tracks            156 msgs (19.9..20.0Hz)  : radar_driver/RadarTracks [ros1msg]
	(6) /velodyne_points          78 msgs (9.9..10.0Hz)   : sensor_msgs/PointCloud2 [ros1msg]
channels:    7
attachments: 0
metadata:    0
```

<!-- cspell: enable -->

Use `--format=json` to get a single JSON object on stdout for scripts. Text is the default and can also be selected with `--format=text`.

```sh
mcap info demo.mcap --format=json
```

- `library` and `profile` are strings, or `null` when the header is unavailable.
- `message_start_time_ns` and `message_end_time_ns` are log timestamps in integer nanoseconds. `duration_ns` is the end minus the start in nanoseconds. The three fields are `null` for empty recordings or when the range is unavailable. JSON always uses this representation, regardless of `--time-format`.
- `message_count` and all nanosecond fields use decimal strings to preserve full integer precision. `channel_count`, `attachment_count`, `metadata_count`, and IDs are JSON numbers.
- `channels` lists available channels in ID order. Each entry has `id`, `topic`, `message_encoding`, `schema_id` (`0` for no schema), and `message_count`. Message counts are `null` when unavailable. A Statistics record can provide a file-wide message count while omitting per-channel counts.

For remote files without statistics and without scan permission, the channel, attachment, and metadata counts reflect only the channel records and indexes present in the summary. Compression and chunk statistics, channel rates, and schema details are available in the text summary.

### Indexed reading

Echo messages for a specific topic to stdout as newline-delimited JSON (one object per message):

```
$ mcap cat demo.mcap --topics /tf --format=ndjson | head -n 10
{"topic":"/tf","sequence":2,"log_time":"2017-03-22T02:26:20.103843113Z","publish_time":"2017-03-22T02:26:20.103843113Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.117017840,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":3,"log_time":"2017-03-22T02:26:20.113944947Z","publish_time":"2017-03-22T02:26:20.113944947Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.127078895,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":8,"log_time":"2017-03-22T02:26:20.124028613Z","publish_time":"2017-03-22T02:26:20.124028613Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.137141823,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":10,"log_time":"2017-03-22T02:26:20.134219155Z","publish_time":"2017-03-22T02:26:20.134219155Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.147199242,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":11,"log_time":"2017-03-22T02:26:20.144292780Z","publish_time":"2017-03-22T02:26:20.144292780Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.157286100,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":12,"log_time":"2017-03-22T02:26:20.154895238Z","publish_time":"2017-03-22T02:26:20.154895238Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.167376974,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":15,"log_time":"2017-03-22T02:26:20.165152280Z","publish_time":"2017-03-22T02:26:20.165152280Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.177463023,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":20,"log_time":"2017-03-22T02:26:20.175192697Z","publish_time":"2017-03-22T02:26:20.175192697Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.187523449,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":21,"log_time":"2017-03-22T02:26:20.185428613Z","publish_time":"2017-03-22T02:26:20.185428613Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.197612248,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
{"topic":"/tf","sequence":22,"log_time":"2017-03-22T02:26:20.196638030Z","publish_time":"2017-03-22T02:26:20.196638030Z","data":{"transforms":[{"header":{"seq":0,"stamp":1490149580.207699065,"frame_id":"base_link"},"child_frame_id":"radar","transform":{"translation":{"x":3.835,"y":0,"z":0},"rotation":{"x":0,"y":0,"z":0,"w":1}}}]}}
```

### Entering timestamps

The Rust CLI accepts the same timestamp syntax for `mcap cat --start/--end`,
`mcap filter --start/--end`, and `mcap add attachment --log-time/--creation-time`.
Use integer or decimal seconds, an RFC3339 timestamp with an explicit UTC offset
(including `Z`), or a number with a unit suffix (`s`, `ms`, `us`, or `ns`).
Both `1` and `1.0` mean one second. Numeric inputs must represent a whole number
of nanoseconds.

Message ranges compare the bounds directly with stored log times. The start is
inclusive and the end is exclusive. Omit `--end` or set it to zero for an
unbounded end. On a Unix-epoch recording, `250ms` means
`1970-01-01T00:00:00.25Z`. On a boot-time recording, it means 250 milliseconds
after boot.

```sh
mcap cat boot.mcap --start 250ms --end 1.5
mcap filter recording.mcap --start 2024-02-28T19:00:29.659264519Z --end 1709146830.5s -o window.mcap
mcap add attachment recording.mcap -f diagnostics.json --log-time 1709146829.659264519
```

### Timestamp formatting

The global `--time-format` flag controls how `cat`, `info` text output, `list chunks`, and `list attachments` render timestamps. It accepts:

| Value            | Aliases                                | Output                                                                      |
| ---------------- | -------------------------------------- | --------------------------------------------------------------------------- |
| `auto` (default) |                                        | Text and tables use RFC3339 or decimal seconds. CSV and NDJSON use RFC3339. |
| `rfc3339`        | `iso8601`                              | RFC3339 UTC, e.g. `2017-03-22T02:26:20.103843113Z`                          |
| `seconds`        | `s`, `sec`, `secs`                     | decimal seconds, e.g. `1490149580.103843113`                                |
| `nanoseconds`    | `ns`, `nano`, `nanos`, `nsec`, `nsecs` | integer nanoseconds, e.g. `1490149580103843113`                             |

```
$ mcap cat demo.mcap --time-format=seconds
$ mcap info demo.mcap --time-format=nanoseconds
```

In `auto`, `cat` text, `info`, and the list tables choose one format for the whole
command. If the reference timestamp is at or after `2000-01-01T00:00:00Z`, they
use RFC3339. If it is earlier, they use decimal seconds, such as `1.000000000`
for a boot-time recording. `info` uses the recording's start time. `cat` uses
the first displayed message's log time. The list tables use the first chunk's
start time or the first attachment's log time.

In CSV and NDJSON, `auto` always renders `log_time` and `publish_time` as
RFC3339. NDJSON keeps these fields as strings in every format to preserve
nanosecond precision. Times near zero render as dates close to the Unix epoch.
Decoded payload fields follow their own encoding.

```
$ mcap cat relative.mcap --format=ndjson | head -n 1
{"topic":"/data","sequence":1,"log_time":"1970-01-01T00:00:01.000000000Z","publish_time":"1970-01-01T00:00:01.000000000Z","data":{"value":1}}
```

Use `--time-format=seconds` for fixed-point seconds or `--time-format=ns` for
integer nanoseconds. You can paste RFC3339 and decimal seconds directly into a
timestamp argument. Append `ns` to an integer printed in nanoseconds, such as
`--start 1490149580103843113ns`. To select messages using a value from CSV or
NDJSON, copy the `log_time` field.

The display format has no effect on input units or on the nanoseconds stored in
MCAP files. The `duration` in `info` is an elapsed span, list offsets are byte
positions, and `doctor` diagnostics print stored timestamps in nanoseconds.

### CSV output

Export a single topic to CSV with `--format=csv --topics <TOPIC>`. Message fields
are decoded (same encodings as `--format=ndjson`: `ros1`, `protobuf`, and `json`)
and flattened into columns: nested object fields use dot notation
(`pose.position.x`, in alphabetical order) and array elements use an index suffix
(`ranges.0`, `ranges.1`). Each row is prefixed with `log_time`, `publish_time`,
and `sequence` columns. The column set is taken from the first message (to keep
reading bounded-memory, without pre-scanning the file), and `--format=csv`
requires exactly one topic:

```
$ mcap cat demo.mcap --format=csv --topics /chatter
log_time,publish_time,sequence,data
1970-01-01T00:00:00.000000042Z,1970-01-01T00:00:00.000000042Z,0,hello world
1970-01-01T00:00:00.000000043Z,1970-01-01T00:00:00.000000043Z,1,hello again
```

Like `--format=ndjson`, the `log_time` and `publish_time` columns honor the global
[`--time-format`](#timestamp-formatting) flag and default to RFC3339. Use
`--time-format=nanoseconds` for an integer-nanosecond column (the most precise
form for tabular ingest) or `--time-format=seconds` for fixed-point decimal
seconds.

Because the column set comes from the first message, `mcap` reports data loss by
printing a warning to stderr and exiting with code `3` (the same warning status as
a lossy `recover`) when: a later message has fields not in that header (for
example variable-length arrays or schemaless JSON with differing keys); two fields
flatten to the same column name; or a payload field is named like a metadata
column (`log_time`, `publish_time`, `sequence`). In each case the affected column
is dropped while the rest of the row is still written.

Requesting a topic that isn't present in the file is an error. A topic that exists
but has no messages in the selected time range prints a warning and produces no
output (not even a header row, since the columns can't be known without a
message).

### Remote file support

The `mcap` CLI can read files over **HTTP(S)** and from object stores: **Amazon S3** (`s3://`, `s3a://`), **Google Cloud Storage** (`gs://`), and **Azure Blob Storage** (`az://`, `azure://`, `adl://`, `abfs://`, `abfss://`):

<!-- cspell: disable -->

```
$ mcap info gs://your-remote-bucket/demo.mcap
library:     mcap-cli/0.4.0 mcap-rust/0.25.1
profile:     ros1
messages:    1606
duration:    7.780758504s
start:       2017-03-22T02:26:20.103843113Z
end:         2017-03-22T02:26:27.884601617Z
compression:
	zstd: [14/14 chunks] [124.89 MB/61.46 MB (50.79%)] [7.90 MB/s]
chunks:
	max uncompressed size: 9.65 MB
	max compressed size: 4.76 MB
	overlaps: no
channels:
	(0) /diagnostics              52 msgs (6.6..6.7Hz)    : diagnostic_msgs/DiagnosticArray [ros1msg]
	(1) /image_color/compressed  234 msgs (29.9..30.1Hz)  : sensor_msgs/CompressedImage [ros1msg]
	(2) /tf                      774 msgs (99.3..99.5Hz)  : tf2_msgs/TFMessage [ros1msg]
	(3) /radar/points            156 msgs (19.9..20.0Hz)  : sensor_msgs/PointCloud2 [ros1msg]
	(4) /radar/range             156 msgs (19.9..20.0Hz)  : sensor_msgs/Range [ros1msg]
	(5) /radar/tracks            156 msgs (19.9..20.0Hz)  : radar_driver/RadarTracks [ros1msg]
	(6) /velodyne_points          78 msgs (9.9..10.0Hz)   : sensor_msgs/PointCloud2 [ros1msg]
channels:    7
attachments: 0
metadata:    0
```

<!-- cspell: enable -->

Indexed reads use the summary index at the end of the file to fetch only the bytes they need, minimizing latency and data transfer. Commands that only need indexed data — such as `info`, `list`, and single-record `get` — work against remote files without any extra flags.

#### Allowing full remote scans

Some operations must read or download the entire remote file: commands that rewrite a file (`filter`, `merge`, `convert`, `recover`) and any command that falls back to a linear scan (for example a remote file with no summary section, a server that does not support range requests, or `cat` reading message payloads). These require the `--allow-remote-scan` flag to opt in to the larger transfer:

```
mcap filter --allow-remote-scan gs://your-remote-bucket/demo.mcap -o filtered.mcap -y /tf
```

#### Credentials

For S3, credentials and the bucket region resolve exactly like the `aws` CLI: environment variables, `~/.aws/credentials` and `~/.aws/config` (honoring `AWS_PROFILE`), SSO sessions, `credential_process`, and EC2/ECS instance credentials, in that order. If your default profile is configured, no environment variables are needed:

```
mcap info s3://my-bucket/demo.mcap
```

If no region is configured in your environment or `~/.aws/config`, pass it explicitly:

```
AWS_REGION=eu-north-1 mcap info s3://my-bucket/demo.mcap
```

To read a public bucket without any credentials, request unsigned access:

```
AWS_SKIP_SIGNATURE=true AWS_REGION=eu-north-1 mcap info s3://my-public-bucket/demo.mcap
```

`AWS_ENDPOINT` (S3-compatible stores such as MinIO), `AWS_VIRTUAL_HOSTED_STYLE_REQUEST`, and `AWS_REQUEST_PAYER` (requester-pays buckets) are also honored; other S3 tuning variables are ignored with a warning.

For GCS and Azure Blob Storage, credentials are read from the standard environment variables for each backend (`GOOGLE_*` and `AZURE_*`).

### File Diagnostics

#### List chunks in a file

`mcap list chunks` prints the chunk index: each chunk's byte offset and length, message time range, compression, compressed/uncompressed sizes and ratio, and the size of its message index.

```
$ mcap list chunks recording.mcap
offset  length  start        end          compression  compressed size  uncompressed size  compression ratio  message index length
60      312     2.534221109  4.712889376  zstd         259              436                0.594037           78
```

#### Recovering data from a corrupt file

`mcap recover` reads a potentially corrupt or truncated MCAP file and writes a valid, readable copy, rebuilding the chunk indexes and summary section.

```
$ mcap recover damaged.mcap -o recovered.mcap
```

By default (`--compression preserve`) the output keeps the input's compression; pass `--compression zstd|lz4|none` to choose a codec. The exit code reports how recovery went: `0` if every record was recovered, `3` if recovery was lossy (records were discarded or the file was truncated mid-record), and `1` if nothing could be recovered.

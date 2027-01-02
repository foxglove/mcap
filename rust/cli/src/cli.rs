use std::path::PathBuf;
use std::sync::LazyLock;

use anyhow::{Context, Result};
use clap::{ArgAction, Parser, Subcommand};
use clap_complete::Shell;
use log::warn;

use crate::logsetup;

pub(crate) static VERSION: LazyLock<String> = LazyLock::new(|| {
    // `GIT_SHORT_SHA` is the abbreviated commit (set by `build.rs`), or `unknown` when
    // the build had no provenance (no git checkout and not a `git archive` tarball).
    format!(
        "{} ({}) mcap-rust/{}",
        env!("CARGO_PKG_VERSION"),
        env!("GIT_SHORT_SHA"),
        mcap::VERSION
    )
});

/// The `Header.library` stamped on every MCAP this CLI authors. The CLI re-encodes the bytes, so it
/// is the writer and names itself, pairing its own version with the underlying `mcap` crate's
/// `mcap::LIBRARY_IDENTIFIER` (the two are versioned independently). The source file's library is not
/// carried forward; lineage, if ever needed, belongs in a metadata record rather than this field.
/// (`add` is exempt: it appends to an existing file without rewriting the header.)
pub(crate) static LIBRARY_IDENTIFIER: LazyLock<String> = LazyLock::new(|| {
    format!(
        "mcap-cli/{} {}",
        env!("CARGO_PKG_VERSION"),
        mcap::LIBRARY_IDENTIFIER
    )
});

#[derive(Parser, Debug, PartialEq, Eq)]
#[command(
    name = "mcap",
    bin_name = "mcap",
    version = VERSION.as_str(),
    about = "A command line tool for inspecting and manipulating MCAP files.",
    after_help = help_footer(),
)]
pub struct Args {
    /// When to color log output on stderr
    #[arg(
        short,
        long,
        value_enum,
        default_value_t = logsetup::Color::Auto,
        global = true
    )]
    pub color: logsetup::Color,

    /// Allow whole-file scans or downloads of remote inputs.
    ///
    /// Applies to http(s):// and object-store URLs (s3://, s3a://, gs://, az://, abfs://). Small
    /// bounded indexed reads work without this flag.
    #[arg(long, default_value_t = false, global = true)]
    pub allow_remote_scan: bool,

    /// How to render timestamps in command output
    #[arg(
        long,
        value_enum,
        default_value_t = TimeFormat::Auto,
        global = true
    )]
    pub time_format: TimeFormat,

    #[command(subcommand)]
    pub command: Command,

    /// Verbosity (-v, -vv, -vvv, etc.)
    #[arg(short, long, action = ArgAction::Count, global = true)]
    pub verbose: u8,
}

#[derive(Subcommand, Debug, PartialEq, Eq)]
pub enum Command {
    /// Add an attachment or metadata record to an existing MCAP file (modifies the file in place).
    Add(AddCommand),
    /// Concatenate the messages in one or more MCAP files to stdout.
    ///
    /// By default prints one line per message (log time, topic, schema name, and a short byte
    /// preview). Use `--format=ndjson` to print one JSON object per message instead. Use
    /// `--format=csv` to export a single topic (selected via `--topic`) as CSV.
    Cat(CatCommand),
    /// Generate shell completion scripts.
    ///
    /// To load completions in the current shell session:
    ///   bash:       source <(mcap completion bash)
    ///   zsh:        source <(mcap completion zsh)
    ///   fish:       mcap completion fish | source
    ///   powershell: mcap completion powershell | Out-String | Invoke-Expression
    #[command(verbatim_doc_comment, about = "Generate shell completion scripts")]
    Completion(CompletionCommand),
    /// Create a compressed copy of an MCAP file.
    ///
    /// Equivalent to running `mcap filter --compression=zstd`.
    Compress(CompressCommand),
    /// Convert supported input files to MCAP.
    ///
    /// Reads from an input path or URL and writes to an output path; does not use stdin/stdout.
    ///
    /// Supported inputs:
    ///   .bag  ROS 1 bag
    ///   .db3  ROS 2 SQLite db3
    #[command(
        verbatim_doc_comment,
        about = "Convert supported files (ROS 1 .bag, ROS 2 .db3) to MCAP"
    )]
    Convert(ConvertCommand),
    /// Create an uncompressed copy of an MCAP file.
    ///
    /// Equivalent to running `mcap filter --compression=none`.
    Decompress(DecompressCommand),
    /// Check an MCAP file structure.
    ///
    /// Prints diagnostics to stderr; exits non-zero if any structural errors are found.
    Doctor(DoctorCommand),
    /// Compute byte usage statistics for MCAP records.
    Du(DuCommand),
    /// Copy filtered MCAP data to an output file or stdout.
    ///
    /// Copies messages (optionally filtered by topic and time range) plus metadata and
    /// attachments, and can change compression, chunking, and message order. `compress`,
    /// `decompress`, and `sort` are presets over this command.
    Filter(FilterCommand),
    /// Extract an attachment or metadata record from an MCAP file.
    Get(GetCommand),
    /// Report statistics about an MCAP file.
    Info(InfoCommand),
    /// List attachments, channels, chunks, metadata, or schemas in an MCAP file.
    List(ListCommand),
    /// Merge MCAP files.
    ///
    /// Performs a k-way merge of messages from all inputs into a single output, ordered by log time.
    Merge(MergeCommand),
    /// Recover data from a potentially corrupt MCAP file.
    ///
    /// Scans records sequentially, skipping corrupt records and damaged parts of chunks, and stopping
    /// early where the data is truncated or a record length is corrupt, then writes a valid MCAP with
    /// indexes and CRCs rebuilt. Diagnostics go to stderr; exits with status 3 if any records were
    /// discarded, the scan stopped early, or channel definitions had to come from the summary.
    Recover(RecoverCommand),
    /// Rewrite an MCAP file with messages reordered.
    ///
    /// With default options, equivalent to `mcap filter --order=log_time`.
    Sort(SortCommand),
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct CompletionCommand {
    /// Shell to generate a completion script for
    #[arg(value_enum)]
    pub shell: Shell,
}

/// Options shared by every rewrite-based command (`filter`, `compress`, `decompress`, `sort`).
/// Each command flattens these and adds only the knobs that apply to it, so the common definitions
/// (and their help text) live in one place.
#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct CommonRewriteArgs {
    /// Input MCAP file path or URL. If omitted, reads from stdin.
    pub file: Option<PathBuf>,

    /// Output file path. If omitted, writes to stdout.
    #[arg(short = 'o', long = "output")]
    pub output: Option<PathBuf>,

    /// Deprecated: use --output.
    #[arg(long = "output-file", hide = true)]
    pub output_file: Option<PathBuf>,

    /// Target uncompressed chunk size in bytes
    #[arg(long = "chunk-size", default_value_t = mcap::WriteOptions::DEFAULT_CHUNK_SIZE)]
    pub chunk_size: u64,

    /// Disable all output CRC fields
    #[arg(long = "no-crc", default_value_t = false)]
    pub no_crc: bool,
}

impl CommonRewriteArgs {
    /// The resolved output path: the `-o/--output` value, falling back to the deprecated
    /// `--output-file` alias. `None` means write to stdout.
    pub(crate) fn output(&self) -> Option<PathBuf> {
        self.output.clone().or_else(|| self.output_file.clone())
    }

    /// Warns about any deprecated shared flags that were supplied. Called by every rewrite
    /// command handler.
    pub(crate) fn warn_deprecations(&self) {
        if self.output_file.is_some() {
            warn!("--output-file is deprecated; use --output instead");
        }
    }
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct CompressCommand {
    #[command(flatten)]
    pub common: CommonRewriteArgs,

    /// Compression algorithm for output file: zstd, lz4, or none
    #[arg(long = "compression", value_enum, default_value = "zstd")]
    pub compression: CompressionFormat,

    /// Message order in the output: preserve (keep the input order), log_time, or topic
    #[arg(long = "order", value_enum, default_value = "preserve")]
    pub order: MessageOrder,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct DecompressCommand {
    #[command(flatten)]
    pub common: CommonRewriteArgs,

    /// Message order in the output: preserve (keep the input order), log_time, or topic
    #[arg(long = "order", value_enum, default_value = "preserve")]
    pub order: MessageOrder,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
#[command(arg_required_else_help = true)]
pub struct AddCommand {
    #[command(subcommand)]
    pub command: AddSubcommand,
}

/// Output format for `mcap cat`.
///
/// Selected with `--format` (per clispec.dev; `--output` is already used for file output).
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CatFormat {
    /// One line per message (log time, topic, schema name, and a short byte preview).
    #[default]
    Text,
    /// One JSON object per message (supports ros1, protobuf, and json message encodings).
    Ndjson,
    /// CSV rows for a single topic (supports ros1, protobuf, and json message encodings). Requires exactly one topic.
    Csv,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct CatCommand {
    /// One or more paths or URLs to MCAP files. If omitted, reads from stdin.
    pub files: Vec<PathBuf>,

    /// Include one exact topic name per occurrence (repeatable). Cannot be combined with --topics. Without a selector, include all topics.
    #[arg(long = "topic", value_name = "NAME", conflicts_with = "topics")]
    pub exact_topics: Vec<String>,

    /// Include a comma-separated list of exact topic names. An empty list includes all topics.
    #[arg(long, default_value = "", hide_default_value = true)]
    pub topics: String,

    #[command(flatten)]
    pub time_range: TimeRangeArgs,

    /// Output format.
    #[arg(long = "format", value_enum, default_value_t = CatFormat::Text)]
    pub format: CatFormat,

    /// Deprecated: use --format=ndjson.
    #[arg(
        long = "json",
        action = ArgAction::SetTrue,
        conflicts_with = "format",
        hide = true
    )]
    pub json: bool,
}

/// Warns when a `--topic` value looks like a comma-separated list, which `cat --topic` accepted in
/// 0.4. Topic names may contain commas, so this is not an error.
pub(crate) fn warn_commas_in_topic_names(names: &[String]) {
    if names.iter().any(|name| name.contains(',')) {
        warn!("--topic matches commas literally; repeat --topic to select several topics");
    }
}

impl CatCommand {
    /// Warns about deprecated flags that were supplied.
    pub(crate) fn warn_deprecations(&self) {
        if self.json {
            warn!("--json is deprecated; use --format=ndjson instead");
        }
    }

    /// Whether to emit JSON.
    pub(crate) fn json_output(&self) -> bool {
        self.json || matches!(self.format, CatFormat::Ndjson)
    }
}

#[derive(Subcommand, Debug, PartialEq, Eq)]
pub enum AddSubcommand {
    /// Add an attachment to an MCAP file.
    ///
    /// Rewrites FILE in place. WARNING: interrupting this (for example a process kill or disk full)
    /// can leave FILE corrupted.
    Attachment(AddAttachmentCommand),
    /// Add metadata to an MCAP file.
    ///
    /// Rewrites FILE in place. WARNING: interrupting this (for example a process kill or disk full)
    /// can leave FILE corrupted.
    Metadata(AddMetadataCommand),
}

/// Log-time bounds shared by commands that select messages.
#[derive(clap::Args, Clone, Debug, Default, PartialEq, Eq)]
pub struct TimeRangeArgs {
    /// Include messages with log time at or after this timestamp (bare values are seconds)
    ///
    /// Accepts integer or decimal seconds, RFC3339, or a value with s, ms, us, or ns.
    /// Numeric bounds compare directly with stored log times. If omitted, starts at the beginning.
    #[arg(short = 'S', long, value_name = "TIME")]
    pub start: Option<String>,

    /// Include messages with log time before this timestamp (bare values are seconds)
    ///
    /// Accepts integer or decimal seconds, RFC3339, or a value with s, ms, us, or ns.
    /// Zero or omission means no upper bound.
    #[arg(short = 'E', long, value_name = "TIME")]
    pub end: Option<String>,
}

impl TimeRangeArgs {
    pub(crate) fn resolve(&self) -> Result<(u64, Option<u64>)> {
        let start = self
            .start
            .as_deref()
            .map(parse_timestamp)
            .transpose()
            .context("invalid start")?
            .unwrap_or(0);
        let end = self
            .end
            .as_deref()
            .map(parse_timestamp)
            .transpose()
            .context("invalid end")?
            .filter(|&end| end != 0);
        anyhow::ensure!(
            end.is_none_or(|end| end >= start),
            "invalid time range query, end-time is before start-time"
        );
        Ok((start, end))
    }
}

/// Arguments for `add attachment`.
#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct AddAttachmentCommand {
    /// Local path to the MCAP file
    pub file: PathBuf,

    /// Path to the local file to attach
    #[arg(short = 'f', long = "file")]
    pub attachment_file: PathBuf,

    /// Name of attachment to add (defaults to attachment file path)
    #[arg(short = 'n', long = "name")]
    pub name: Option<String>,

    /// Content type of attachment
    #[arg(long = "content-type", default_value = "application/octet-stream")]
    pub content_type: String,

    /// Attachment log time as integer or decimal seconds, RFC3339, or a value with s, ms, us, or ns
    ///
    /// Defaults to the current time.
    #[arg(long = "log-time")]
    pub log_time: Option<String>,

    /// Attachment creation time as integer or decimal seconds, RFC3339, or a value with s, ms, us, or ns
    ///
    /// Defaults to the attachment file's modification time.
    #[arg(long = "creation-time")]
    pub creation_time: Option<String>,
}

/// Arguments for `add metadata`.
#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct AddMetadataCommand {
    /// Local path to the MCAP file
    pub file: PathBuf,

    /// Name of metadata record to add
    #[arg(short = 'n', long = "name")]
    pub name: String,

    /// Key-value pair in key=value format (repeatable)
    #[arg(short = 'k', long = "key")]
    pub key_values: Vec<String>,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
#[command(arg_required_else_help = true)]
pub struct GetCommand {
    #[command(subcommand)]
    pub command: GetSubcommand,
}

#[derive(Subcommand, Debug, PartialEq, Eq)]
pub enum GetSubcommand {
    /// Get an attachment by name.
    Attachment(GetAttachmentCommand),
    /// Get metadata by name.
    Metadata(GetMetadataCommand),
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct GetAttachmentCommand {
    /// Path or URL to the MCAP file
    pub file: PathBuf,

    /// Name of attachment to extract
    #[arg(short = 'n', long = "name")]
    pub name: String,

    /// Byte offset of the attachment record (from `mcap list attachments`), used to disambiguate multiple attachments that share the same name
    #[arg(long = "offset")]
    pub offset: Option<u64>,

    /// Location to write attachment bytes. If omitted, writes to stdout (refuses if stdout is a terminal)
    #[arg(short = 'o', long = "output")]
    pub output: Option<PathBuf>,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct GetMetadataCommand {
    /// Path or URL to the MCAP file
    pub file: PathBuf,

    /// Name of metadata record to get
    #[arg(short = 'n', long = "name")]
    pub name: String,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
#[command(arg_required_else_help = true)]
pub struct ListCommand {
    #[command(subcommand)]
    pub command: ListSubcommand,
}

#[derive(Subcommand, Debug, PartialEq, Eq)]
pub enum ListSubcommand {
    /// List attachments in an MCAP file.
    Attachments(ListAttachmentsCommand),
    /// List channels in an MCAP file.
    Channels(ListChannelsCommand),
    /// List chunks in an MCAP file.
    Chunks(ListChunksCommand),
    /// List metadata in an MCAP file.
    Metadata(ListMetadataCommand),
    /// List schemas in an MCAP file.
    Schemas(ListSchemasCommand),
}

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionFormat {
    Zstd,
    Lz4,
    None,
}

impl CompressionFormat {
    /// Convert to the library's compression enum, where `None` means uncompressed.
    pub fn to_compression(self) -> Option<mcap::Compression> {
        match self {
            CompressionFormat::Zstd => Some(mcap::Compression::Zstd),
            CompressionFormat::Lz4 => Some(mcap::Compression::Lz4),
            CompressionFormat::None => None,
        }
    }
}

/// Timestamp rendering policy for CLI output (`info`, `cat`, `list`, …).
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TimeFormat {
    /// Text uses decimal seconds or RFC3339. CSV and NDJSON use RFC3339
    ///
    /// Text and tables choose once per command. Times at or after 2000-01-01 select RFC3339.
    #[default]
    #[value(name = "auto")]
    Auto,
    /// RFC3339 UTC timestamp [alias: iso8601]
    #[value(name = "rfc3339", alias = "iso8601")]
    Rfc3339,
    /// Decimal seconds with 9 fractional digits [alias: s]
    #[value(name = "seconds", aliases = ["s", "sec", "secs"])]
    Seconds,
    /// Integer nanoseconds [alias: ns]
    #[value(name = "nanoseconds", aliases = ["ns", "nano", "nanos", "nsec", "nsecs"])]
    Nanoseconds,
}

/// Output message order for the rewrite commands (`filter`, `compress`, `decompress`, `sort`).
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MessageOrder {
    /// Keep the input's stored message order.
    #[default]
    #[value(name = "preserve")]
    Preserve,
    /// Sort messages by ascending log time.
    #[value(name = "log_time", alias = "log-time")]
    LogTime,
    /// Group each channel's messages together (channels ordered by topic name, then channel ID),
    /// placing every channel in its own chunk(s) with its messages in ascending log time. This lets
    /// a single-topic reader fetch one contiguous byte range instead of scanning the whole file.
    /// Buffers all selected messages in memory while reordering.
    #[value(name = "topic")]
    Topic,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct ConvertCommand {
    /// Path or URL to the input file
    pub input: PathBuf,

    /// Local path for the destination MCAP file
    pub output: PathBuf,

    /// Compression algorithm for output file: zstd, lz4, or none
    #[arg(long, value_enum, default_value = "zstd")]
    pub compression: CompressionFormat,

    /// Target uncompressed chunk size in bytes
    #[arg(long, default_value_t = mcap::WriteOptions::DEFAULT_CHUNK_SIZE)]
    pub chunk_size: u64,

    /// Disable all output CRC fields
    #[arg(long = "no-crc", default_value_t = false)]
    pub no_crc: bool,

    /// Write records outside of chunks (ignores --chunk-size and --compression)
    #[arg(long = "no-chunks", default_value_t = false)]
    pub no_chunks: bool,
}

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoalesceChannels {
    /// Coalesce channels with matching topic, schema, encoding, and metadata
    Auto,
    /// Like auto, but ignore metadata differences
    Force,
    /// Do not coalesce channels
    None,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
#[command(arg_required_else_help = true)]
pub struct MergeCommand {
    /// One or more paths or URLs to MCAP files
    #[arg(required = true)]
    pub files: Vec<PathBuf>,

    /// Output file path. If omitted, writes to stdout.
    #[arg(short = 'o', long = "output")]
    pub output: Option<PathBuf>,

    /// Deprecated: use --output.
    #[arg(long = "output-file", hide = true)]
    pub output_file: Option<PathBuf>,

    /// Compression algorithm for output file: zstd, lz4, or none
    #[arg(long, value_enum, default_value = "zstd")]
    pub compression: CompressionFormat,

    /// Target uncompressed chunk size in bytes
    #[arg(long, default_value_t = mcap::WriteOptions::DEFAULT_CHUNK_SIZE)]
    pub chunk_size: u64,

    /// Disable all output CRC fields
    #[arg(long = "no-crc", default_value_t = false)]
    pub no_crc: bool,

    /// Write records outside of chunks (ignores --chunk-size and --compression)
    #[arg(long = "no-chunks", default_value_t = false)]
    pub no_chunks: bool,

    /// Allow duplicate-named metadata records in output.
    ///
    /// Identical metadata records are still deduplicated by content.
    #[arg(long, default_value_t = false)]
    pub allow_duplicate_metadata: bool,

    /// Channel coalescing behavior.
    ///
    /// Note: coalescing channels may produce non-monotonic or colliding sequence values within a
    /// coalesced output channel.
    #[arg(long, value_enum, default_value = "auto")]
    pub coalesce_channels: CoalesceChannels,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct FileCommand {
    /// Path or URL to the MCAP file
    pub file: PathBuf,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct DuCommand {
    /// Fast approximation using message indexes (skips decompression, may over-count if non-message records are interleaved in chunks)
    #[arg(long, default_value_t = false)]
    pub approximate: bool,

    /// Path or URL to the MCAP file
    pub file: PathBuf,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct FilterCommand {
    #[command(flatten)]
    pub common: CommonRewriteArgs,

    /// Include one exact topic name per occurrence (repeatable). Choose one of --topic, --include-topic-regex, or --exclude-topic-regex.
    #[arg(
        long = "topic",
        value_name = "NAME",
        conflicts_with_all = ["include_topic_regex", "exclude_topic_regex"]
    )]
    pub exact_topics: Vec<String>,

    /// Include topics whose full name matches this regex (repeatable).
    #[arg(short = 'y', long, conflicts_with = "exclude_topic_regex")]
    pub include_topic_regex: Vec<String>,

    /// Exclude topics whose full name matches this regex (repeatable).
    #[arg(short = 'n', long)]
    pub exclude_topic_regex: Vec<String>,

    /// For topics matching this regex, also include the most recent message before the start time for each channel (captures latched/initial state). No effect when the start time is unset or 0. Requires an indexed input (errors on non-indexed files). Repeatable.
    #[arg(short = 'l', long = "last-per-channel-topic-regex")]
    pub last_per_channel_topic_regex: Vec<String>,

    #[command(flatten)]
    pub time_range: TimeRangeArgs,

    /// Exclude metadata records from the output (metadata is included by default)
    #[arg(long = "exclude-metadata", default_value_t = false)]
    pub exclude_metadata: bool,

    /// Exclude attachments from the output (attachments are included by default)
    #[arg(long = "exclude-attachments", default_value_t = false)]
    pub exclude_attachments: bool,

    /// Deprecated no-op: metadata is included by default. Use --exclude-metadata to drop it.
    #[arg(long = "include-metadata", default_value_t = false, hide = true)]
    pub include_metadata: bool,

    /// Deprecated no-op: attachments are included by default. Use --exclude-attachments to drop them.
    #[arg(long = "include-attachments", default_value_t = false, hide = true)]
    pub include_attachments: bool,

    /// Compression algorithm for output file: zstd, lz4, or none (default: zstd)
    #[arg(long = "compression", value_enum)]
    pub compression: Option<CompressionFormat>,

    /// Deprecated: use --compression. Ignored when --compression is set.
    #[arg(long = "output-compression", value_enum, hide = true)]
    pub output_compression: Option<CompressionFormat>,

    /// Write records outside of chunks (ignores --chunk-size and --compression)
    #[arg(long = "no-chunks", default_value_t = false)]
    pub no_chunks: bool,

    /// Message order in the output: preserve (keep the input order), log_time, or topic
    #[arg(long = "order", value_enum, default_value = "preserve")]
    pub order: MessageOrder,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct DoctorCommand {
    /// Treat decreasing message log times as errors (non-zero exit) instead of warnings
    #[arg(long, default_value_t = false)]
    pub strict_message_order: bool,

    /// Path or URL to the MCAP file
    pub file: PathBuf,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct RecoverCommand {
    /// Input MCAP file path or URL. If omitted, reads from stdin.
    pub file: Option<PathBuf>,

    /// Output MCAP file path. If omitted, writes to stdout.
    #[arg(short = 'o', long = "output")]
    pub output: Option<PathBuf>,

    /// Target uncompressed chunk size in bytes
    #[arg(long = "chunk-size", default_value_t = mcap::WriteOptions::DEFAULT_CHUNK_SIZE)]
    pub chunk_size: u64,

    /// Compression algorithm for output file: zstd, lz4, none, or preserve
    ///
    /// `preserve` (the default) keeps the input file's compression (uncompressed if the input is
    /// unchunked).
    #[arg(long = "compression", default_value = "preserve")]
    pub compression: String,
}

#[derive(clap::Args, Debug, PartialEq, Eq)]
pub struct SortCommand {
    #[command(flatten)]
    pub common: CommonRewriteArgs,

    /// Compression algorithm for output file: zstd, lz4, or none
    #[arg(long, value_enum, default_value = "zstd")]
    pub compression: CompressionFormat,

    /// Write records outside of chunks (ignores --chunk-size and --compression)
    #[arg(long = "no-chunks", default_value_t = false)]
    pub no_chunks: bool,

    /// Message order in the output (defaults to log_time for `sort`).
    #[arg(long = "order", value_enum, default_value = "log_time")]
    pub order: MessageOrder,
}

pub type InfoCommand = FileCommand;
pub type ListAttachmentsCommand = FileCommand;
pub type ListChannelsCommand = FileCommand;
pub type ListChunksCommand = FileCommand;
pub type ListMetadataCommand = FileCommand;
pub type ListSchemasCommand = FileCommand;

/// Parse seconds, RFC3339, or a number with an explicit unit into stored nanoseconds.
pub(crate) fn parse_timestamp(value: &str) -> Result<u64> {
    // Check longer suffixes before "s". A number without an explicit unit is in seconds.
    let numeric = value.strip_prefix('+').unwrap_or(value);
    let scaled = [("ms", 6), ("us", 3), ("ns", 0), ("s", 9)]
        .into_iter()
        .find_map(|(suffix, scale)| numeric.strip_suffix(suffix).map(|number| (number, scale)));
    if let Some((number, scale)) = scaled {
        return parse_scaled_timestamp(number, scale)
            .with_context(|| format!("failed to parse timestamp '{value}'"));
    }
    if !numeric.is_empty()
        && numeric
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return parse_scaled_timestamp(numeric, 9).with_context(|| {
            if numeric.parse::<u64>().is_ok() {
                format!(
                    "failed to parse timestamp '{value}' as seconds (append ns for nanoseconds)"
                )
            } else {
                format!("failed to parse timestamp '{value}' as seconds")
            }
        });
    }

    let parsed = chrono::DateTime::parse_from_rfc3339(value).with_context(|| {
        format!(
            "failed to parse timestamp '{value}': expected integer or decimal seconds, \
             a value with s, ms, us, or ns, or RFC3339 with a timezone"
        )
    })?;
    let seconds = parsed.timestamp();
    anyhow::ensure!(seconds >= 0, "timestamp is before unix epoch: '{value}'");
    let seconds = seconds as u64;
    let nanos = parsed.timestamp_subsec_nanos() as u64;
    seconds
        .checked_mul(1_000_000_000)
        .and_then(|v| v.checked_add(nanos))
        .with_context(|| format!("timestamp is out of range: '{value}'"))
}

fn parse_scaled_timestamp(number: &str, scale: u32) -> Result<u64> {
    let (whole, fraction) = match number.split_once('.') {
        Some((whole, fraction)) => {
            anyhow::ensure!(
                !fraction.is_empty() && fraction.bytes().all(|byte| byte.is_ascii_digit()),
                "expected digits after the decimal point"
            );
            (whole, fraction.trim_end_matches('0'))
        }
        None => (number, ""),
    };
    anyhow::ensure!(
        !whole.is_empty() && whole.bytes().all(|byte| byte.is_ascii_digit()),
        "expected an unsigned decimal number"
    );
    anyhow::ensure!(
        fraction.len() <= scale as usize,
        "timestamp is finer than one nanosecond"
    );
    let fraction_nanos = if fraction.is_empty() {
        0
    } else {
        fraction.parse::<u64>()? * 10_u64.pow(scale - fraction.len() as u32)
    };
    whole
        .parse::<u64>()
        .context("timestamp is out of range")?
        .checked_mul(10_u64.pow(scale))
        .and_then(|nanos| nanos.checked_add(fraction_nanos))
        .context("timestamp is out of range")
}

/// Footer shown at the bottom of the root `mcap --help`.
///
/// Built as a `StyledStr` so the heading uses clap's default section-header style
/// (bold + underline), matching the generated `Commands:`/`Options:` headings.
/// clap strips the embedded styling when color is disabled or the output isn't a terminal.
fn help_footer() -> clap::builder::StyledStr {
    use std::fmt::Write as _;

    use clap::builder::styling::Style;

    const HEADER: Style = Style::new().bold().underline();

    let mut footer = clap::builder::StyledStr::new();
    let _ = write!(
        footer,
        "{HEADER}Learn more:{HEADER:#}\n  \
         Homepage       https://mcap.dev\n  \
         Specification  https://mcap.dev/spec\n\n\
         MCAP is an open source project by Foxglove (https://foxglove.dev)."
    );
    footer
}

#[cfg(test)]
mod tests {
    use super::parse_timestamp;

    #[test]
    fn library_identifier_pairs_cli_and_crate_identifiers() {
        let library = super::LIBRARY_IDENTIFIER.as_str();
        assert!(library.starts_with("mcap-cli/"));
        assert!(library.ends_with(mcap::LIBRARY_IDENTIFIER));
        assert!(library.contains(" mcap-rust/"));
    }

    #[test]
    fn parses_seconds_or_rfc3339() {
        assert_eq!(parse_timestamp("123").expect("seconds"), 123_000_000_000);
        let ts = parse_timestamp("2023-07-25T15:27:30.132545471Z").expect("rfc3339");
        assert_eq!(ts, 1_690_298_850_132_545_471);
    }

    #[test]
    fn rejects_invalid_timestamp() {
        let err = parse_timestamp("not-a-time").expect_err("invalid time should fail");
        let message = err.to_string();
        assert!(message.contains("failed to parse timestamp"));
        assert!(message.contains("decimal seconds"));
        assert!(message.contains("RFC3339 with a timezone"));
    }

    #[test]
    fn parses_exact_timestamp_values() {
        for (input, expected) in [
            ("1", 1_000_000_000),
            ("+1", 1_000_000_000),
            ("1.0", 1_000_000_000),
            ("1.23456789", 1_234_567_890),
            ("1.5s", 1_500_000_000),
            ("250ms", 250_000_000),
            ("1.000001ms", 1_000_001),
            ("1.001us", 1_001),
            ("1709146829659264519ns", 1_709_146_829_659_264_519),
            ("1709146829.659264519", 1_709_146_829_659_264_519),
            ("1.000000000000ns", 1),
            ("0.0000000010", 1),
            ("0.0s", 0),
            ("18446744073", 18_446_744_073_000_000_000),
            ("18446744073.709551615", u64::MAX),
            ("18446744073709551615ns", u64::MAX),
            ("18446744073.709551615s", u64::MAX),
            ("2554-07-21T23:34:33.709551615Z", u64::MAX),
            ("1970-01-01T01:00:00.123456789+01:00", 123_456_789),
            ("1970-01-01T00:00:00.1234567899Z", 123_456_789),
            ("2016-12-31T23:59:60Z", 1_483_228_800_000_000_000),
        ] {
            assert_eq!(parse_timestamp(input).unwrap(), expected, "{input}");
        }
    }

    #[test]
    fn rendered_timestamps_round_trip() {
        use super::TimeFormat;
        use crate::render::TimeRenderer;

        for time in [0, 1_000_000_001, 1_709_146_829_659_264_519, u64::MAX] {
            for format in [TimeFormat::Auto, TimeFormat::Seconds, TimeFormat::Rfc3339] {
                let renderer = TimeRenderer::new(format);
                assert_eq!(parse_timestamp(&renderer.format(time)).unwrap(), time);
                assert_eq!(
                    parse_timestamp(&renderer.format_machine(time)).unwrap(),
                    time
                );
            }
            let nanos = TimeRenderer::new(TimeFormat::Nanoseconds).format(time);
            assert_eq!(parse_timestamp(&format!("{nanos}ns")).unwrap(), time);
        }
    }

    #[test]
    fn bare_integer_overflow_suggests_the_nanoseconds_suffix() {
        let err = parse_timestamp("1709146829659264519").expect_err("seconds should overflow");
        assert!(err.to_string().contains("append ns for nanoseconds"));
        assert_eq!(
            parse_timestamp("1709146829659264519ns").unwrap(),
            1_709_146_829_659_264_519
        );
        for input in [
            "18446744073709551616",
            "18446744073709551616ns",
            "0.0000000001",
        ] {
            let err = parse_timestamp(input).expect_err("invalid timestamp");
            assert!(!err.to_string().contains("append ns"), "{input}");
        }
    }

    #[test]
    fn rejects_inexact_overflowing_or_malformed_timestamps() {
        for input in [
            "0.0000000001",
            "0.0000001ms",
            "0.0001us",
            "0.1ns",
            "18446744074",
            "18446744073709551615",
            "18446744073709551616ns",
            "18446744074s",
            "18446744073.709551616s",
            "2554-07-21T23:34:33.709551616Z",
            "1970-01-01T00:00:00.5+01:00",
            "2026-12-13T01:00:00",
            "-1s",
            "1e3s",
            "1,5s",
            "1s250ms",
            "1m",
            "1.2.3s",
            "1.s",
            ".1s",
        ] {
            assert!(parse_timestamp(input).is_err(), "{input}");
        }
    }
}

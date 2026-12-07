use std::io::IsTerminal as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::byte_source::{self, ByteSource};
use crate::cli::GetAttachmentCommand;
use crate::context::CommandContext;
use crate::{parse, source};

const PLEASE_REDIRECT: &str =
    "Binary output can screw up your terminal. Supply -o or redirect to a file or pipe";

/// Most bytes of the attachment held in memory at once. A remote input takes one range request
/// per block.
const COPY_BLOCK_BYTES: usize = 8 * 1024 * 1024;

/// Offset of the name's length prefix within an attachment record: the opcode and record length,
/// then the log and create times.
const NAME_LENGTH_OFFSET: u64 = 9 + 8 + 8;

pub fn run(ctx: &CommandContext, args: GetAttachmentCommand) -> Result<()> {
    let source_options = source::SourceOptions::new(ctx.allow_remote_scan());
    if let Some(output) = args.output.as_deref() {
        source::ensure_distinct_local_input_output(&args.file, output)?;
    }
    let mut input = byte_source::open_byte_source(&args.file, source_options)?;
    let indexes: Vec<mcap::records::AttachmentIndex> =
        parse::top_level_indexes(input.as_mut(), Some(&args.name))?;
    let index = select_attachment_index(&indexes, &args.name, args.offset)?;
    let read_context = || {
        format!(
            "failed to read attachment {} at offset {}",
            args.name, index.offset
        )
    };
    let start = AttachmentStart::read(input.as_mut(), index, COPY_BLOCK_BYTES)
        .with_context(read_context)?;
    let mut output = open_output(args.output.as_deref())?;
    start
        .copy_data(
            input.as_mut(),
            index,
            COPY_BLOCK_BYTES,
            output.writer.as_mut(),
            &output.name,
        )
        .with_context(read_context)?;
    output.finish()
}

/// Where the attachment data goes, and how to name it in a write error.
struct Output {
    writer: Box<dyn std::io::Write>,
    name: String,
    /// The temporary file `writer` fills and the path it is renamed to once the copy succeeds.
    staged: Option<(tempfile::TempPath, PathBuf)>,
}

impl Output {
    /// Moves a staged file into place. Call once the copy has succeeded.
    fn finish(self) -> Result<()> {
        drop(self.writer);
        if let Some((temp_path, path)) = self.staged {
            temp_path
                .persist(path)
                .with_context(|| format!("failed to write attachment to {}", self.name))?;
        }
        Ok(())
    }
}

/// Opens the file at `path` for the attachment data. A new file, or one replacing a regular
/// file, is written beside `path` and renamed over it by [`Output::finish`], so a failed copy
/// leaves `path` as it was. Anything else, such as a device, a FIFO or a symlink, is written
/// directly, and so is a regular file whose owner or group the replacement cannot be given.
fn open_output_file(path: &Path, name: String) -> Result<Output> {
    let write_context = || format!("failed to write attachment to {name}");
    let existing = match std::fs::symlink_metadata(path) {
        Ok(metadata) => Some(metadata),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(err).with_context(write_context),
    };
    let staged = match &existing {
        Some(existing) if !existing.is_file() => None,
        _ => stage_output_file(path, existing.as_ref()).with_context(write_context)?,
    };
    let (writer, staged): (Box<dyn std::io::Write>, _) = match staged {
        Some((file, temp_path)) => (Box::new(file), Some((temp_path, path.to_path_buf()))),
        None => {
            let file = std::fs::File::create(path).with_context(write_context)?;
            (Box::new(file), None)
        }
    };
    Ok(Output {
        writer,
        name,
        staged,
    })
}

/// Creates the temporary file that replaces `path`, beside it. With `existing`, the regular file
/// now at `path`, the temporary file is given its owner, group and permission bits, and is never
/// open to anyone the existing file is not. Returns `None` when it cannot be given the owner or
/// group, so the caller writes the existing file directly.
fn stage_output_file(
    path: &Path,
    existing: Option<&std::fs::Metadata>,
) -> std::io::Result<Option<(std::fs::File, tempfile::TempPath)>> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        // A new file gets what `File::create` would give it, which the umask then narrows. A
        // replacement starts with the owner's bits alone, until it has the existing file's group.
        let mode = match existing {
            Some(existing) => existing.permissions().mode() & 0o700,
            None => 0o666,
        };
        builder.permissions(std::fs::Permissions::from_mode(mode));
    }
    let (file, temp_path) = builder.tempfile_in(parent)?.into_parts();
    let Some(existing) = existing else {
        return Ok(Some((file, temp_path)));
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        let staged = file.metadata()?;
        if staged.uid() != existing.uid() {
            return Ok(None);
        }
        if staged.gid() != existing.gid()
            && std::os::unix::fs::fchown(&file, None, Some(existing.gid())).is_err()
        {
            return Ok(None);
        }
        let mode = existing.permissions().mode() & 0o777;
        file.set_permissions(std::fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    file.set_permissions(existing.permissions())?;
    Ok(Some((file, temp_path)))
}

fn open_output(output: Option<&Path>) -> Result<Output> {
    if let Some(path) = output {
        open_output_file(path, format!("'{}'", path.display()))
    } else if std::io::stdout().is_terminal() {
        anyhow::bail!("{PLEASE_REDIRECT}");
    } else {
        Ok(Output {
            writer: Box::new(std::io::stdout().lock()),
            name: "stdout".to_string(),
            staged: None,
        })
    }
}

/// The first block of an attachment record, holding at least everything before the data.
struct AttachmentStart {
    bytes: Vec<u8>,
    /// Offset of the data within the record.
    data_start: usize,
    data_len: u64,
}

impl AttachmentStart {
    /// Reads the start of the attachment record `index` points at: `block_bytes` of it, or more
    /// when the name and media type run longer than that.
    fn read(
        source: &mut dyn ByteSource,
        index: &mcap::records::AttachmentIndex,
        block_bytes: usize,
    ) -> Result<Self> {
        if index.offset.checked_add(index.length).is_none() {
            return Err(mcap::McapError::BadIndex.into());
        }
        let mut bytes = source.read_exact_at(index.offset, block_len(index.length, block_bytes))?;
        let record_len = match bytes.first_chunk::<9>() {
            Some(prefix) if prefix[0] == mcap::records::op::ATTACHMENT => {
                u64::from_le_bytes(*prefix.last_chunk().expect("9 bytes hold 8"))
            }
            _ => return Err(mcap::McapError::BadIndex.into()),
        };
        if record_len.checked_add(9) != Some(index.length) {
            return Err(mcap::McapError::BadIndex.into());
        }
        // The data must leave room for the CRC that follows it.
        let data_limit = index.length - 4;
        let data_start = loop {
            match data_start(&bytes) {
                Ok(data_start) => break data_start,
                Err(needed) if needed > data_limit => {
                    return Err(mcap::McapError::BadIndex.into());
                }
                Err(needed) => {
                    let needed = usize::try_from(needed)
                        .context("attachment header is too large to read on this platform")?;
                    bytes = source.read_exact_at(index.offset, needed)?;
                }
            }
        };
        if data_start as u64 > data_limit {
            return Err(mcap::McapError::BadIndex.into());
        }
        let data_len = u64::from_le_bytes(
            *bytes[..data_start]
                .last_chunk()
                .expect("the header ends with the data length"),
        );
        let available = data_limit - data_start as u64;
        if data_len > available {
            return Err(mcap::McapError::BadAttachmentLength {
                header: data_len,
                available,
            }
            .into());
        }
        Ok(Self {
            bytes,
            data_start,
            data_len,
        })
    }

    /// Writes the attachment's data to `output`, reading `block_bytes` of the record at a time,
    /// and then checks the record's CRC. The data is written before the CRC can be checked, so a
    /// CRC failure leaves the damaged data in `output`.
    fn copy_data(
        self,
        source: &mut dyn ByteSource,
        index: &mcap::records::AttachmentIndex,
        block_bytes: usize,
        output: &mut dyn std::io::Write,
        output_name: &str,
    ) -> Result<()> {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&self.bytes[9..self.data_start]);
        let data_end = self.data_start as u64 + self.data_len;
        let crc_end = data_end + 4;
        let mut saved_crc = Vec::with_capacity(4);

        // Offsets are relative to the start of the record.
        let mut block = self.bytes;
        let mut block_start = 0u64;
        let mut pos = self.data_start as u64;
        loop {
            let block_end = (block_start + block.len() as u64).min(crc_end);
            let held = &block[(pos - block_start) as usize..(block_end - block_start) as usize];
            let data_held = data_end.saturating_sub(pos).min(held.len() as u64) as usize;
            let (data, crc) = held.split_at(data_held);
            output
                .write_all(data)
                .with_context(|| format!("failed to write attachment to {output_name}"))?;
            hasher.update(data);
            saved_crc.extend_from_slice(crc);
            pos = block_end;
            if pos == crc_end {
                break;
            }
            block =
                source.read_exact_at(index.offset + pos, block_len(crc_end - pos, block_bytes))?;
            block_start = pos;
        }
        output
            .flush()
            .with_context(|| format!("failed to write attachment to {output_name}"))?;

        let saved = u32::from_le_bytes(saved_crc.try_into().expect("the CRC is 4 bytes"));
        let calculated = hasher.finalize();
        if saved != 0 && saved != calculated {
            return Err(mcap::McapError::BadAttachmentCrc { saved, calculated }.into());
        }
        Ok(())
    }
}

/// The length of the next block to read when `remaining` bytes are left.
fn block_len(remaining: u64, block_bytes: usize) -> usize {
    usize::try_from(remaining).map_or(block_bytes, |remaining| remaining.min(block_bytes))
}

/// Finds where the data starts in the attachment record that `bytes` is the start of, which is
/// after the name, the media type and the data length. `Err` holds how much of the record it
/// takes to tell, when that is more than `bytes`.
fn data_start(bytes: &[u8]) -> std::result::Result<usize, u64> {
    let string_len = |at: u64| -> std::result::Result<u64, u64> {
        let end = at + 4;
        let start = usize::try_from(at).map_err(|_| end)?;
        let len = bytes
            .get(start..)
            .and_then(|rest| rest.first_chunk::<4>())
            .ok_or(end)?;
        Ok(u64::from(u32::from_le_bytes(*len)))
    };
    let media_type_length_offset = NAME_LENGTH_OFFSET + 4 + string_len(NAME_LENGTH_OFFSET)?;
    let data_start = media_type_length_offset + 4 + string_len(media_type_length_offset)? + 8;
    match usize::try_from(data_start) {
        Ok(start) if start <= bytes.len() => Ok(start),
        _ => Err(data_start),
    }
}

fn select_attachment_index<'a>(
    indexes: &'a [mcap::records::AttachmentIndex],
    name: &str,
    offset: Option<u64>,
) -> Result<&'a mcap::records::AttachmentIndex> {
    let matches: Vec<&mcap::records::AttachmentIndex> =
        indexes.iter().filter(|index| index.name == name).collect();

    match matches.len() {
        0 => anyhow::bail!("attachment {name} not found"),
        1 => {
            let first_match = matches[0];
            if let Some(offset) = offset {
                if first_match.offset != offset {
                    anyhow::bail!("failed to find attachment {name} at offset {offset}");
                }
            }
            Ok(first_match)
        }
        _ => {
            let offset = offset.ok_or_else(|| {
                anyhow::anyhow!("multiple attachments named {name} exist (specify an offset)")
            })?;

            matches
                .into_iter()
                .find(|index| index.offset == offset)
                .ok_or_else(|| {
                    anyhow::anyhow!("failed to find attachment {name} at offset {offset}")
                })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::{select_attachment_index, AttachmentStart};
    use crate::byte_source::MemorySource;
    use crate::cli::GetAttachmentCommand;
    use crate::context::CommandContext;
    use mcap::records::AttachmentIndex;

    fn attachment(name: &str, offset: u64) -> AttachmentIndex {
        AttachmentIndex {
            offset,
            length: 1,
            log_time: 0,
            create_time: 0,
            data_size: 1,
            name: name.to_string(),
            media_type: "application/octet-stream".to_string(),
        }
    }

    fn mcap_with_attachment() -> Vec<u8> {
        mcap_with_attachment_data(b"payload")
    }

    /// Reads attachment "a" out of `mcap_bytes`, `block_bytes` at a time.
    fn copy_attachment(mcap_bytes: Vec<u8>, block_bytes: usize) -> anyhow::Result<Vec<u8>> {
        let mut source = MemorySource::new(mcap_bytes);
        let indexes: Vec<AttachmentIndex> =
            crate::parse::top_level_indexes(&mut source, Some("a")).expect("indexes");
        let start = AttachmentStart::read(&mut source, &indexes[0], block_bytes)?;
        let mut output = Vec::new();
        start.copy_data(&mut source, &indexes[0], block_bytes, &mut output, "test")?;
        Ok(output)
    }

    #[test]
    fn copies_data_in_blocks_smaller_than_the_header_and_the_data() {
        let data: Vec<u8> = (0..=255).collect();
        // One block holds the whole record, 16 bytes holds neither the header nor the data, and
        // 37 leaves the CRC split across two blocks.
        for block_bytes in [1 << 20, 16, 37] {
            let output = copy_attachment(mcap_with_attachment_data(&data), block_bytes)
                .expect("attachment should copy");
            assert_eq!(output, data, "block size {block_bytes}");
        }
    }

    #[test]
    fn reports_data_that_fails_the_crc() {
        let data = [0xAB; 64];
        let mut mcap_bytes = mcap_with_attachment_data(&data);
        let at = mcap_bytes
            .windows(data.len())
            .position(|window| window == data)
            .expect("attachment data");
        mcap_bytes[at] ^= 0xFF;

        let err = copy_attachment(mcap_bytes, 16).expect_err("damaged data should fail");
        assert!(matches!(
            err.downcast_ref::<mcap::McapError>(),
            Some(mcap::McapError::BadAttachmentCrc { .. })
        ));
    }

    fn mcap_with_attachment_data(data: &[u8]) -> Vec<u8> {
        let mut mcap_bytes = Vec::new();
        {
            let mut writer =
                mcap::Writer::new(std::io::Cursor::new(&mut mcap_bytes)).expect("writer");
            writer
                .attach(&mcap::Attachment {
                    log_time: 1,
                    create_time: 1,
                    name: "a".to_string(),
                    media_type: "application/octet-stream".to_string(),
                    data: Cow::Borrowed(data),
                })
                .expect("attachment");
            writer.finish().expect("finish");
        }
        mcap_bytes
    }

    #[test]
    fn selects_single_match_without_offset() {
        let indexes = vec![attachment("a", 10)];
        let selected =
            select_attachment_index(&indexes, "a", None).expect("attachment should resolve");
        assert_eq!(selected.offset, 10);
    }

    #[test]
    fn run_rejects_same_input_and_output_without_truncating() {
        let input = mcap_with_attachment();
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("same-path.mcap");
        std::fs::write(&path, &input).expect("write input");

        let err = super::run(
            &CommandContext::default(),
            GetAttachmentCommand {
                file: path.clone(),
                name: "a".to_string(),
                offset: None,
                output: Some(path.clone()),
            },
        )
        .expect_err("same input/output should fail");

        assert!(err.to_string().contains("input and output paths"));
        assert_eq!(std::fs::read(&path).expect("read input"), input);
    }

    fn get_attachment_to(input: &std::path::Path, output: &std::path::Path) -> anyhow::Result<()> {
        super::run(
            &CommandContext::default(),
            GetAttachmentCommand {
                file: input.to_path_buf(),
                name: "a".to_string(),
                offset: None,
                output: Some(output.to_path_buf()),
            },
        )
    }

    #[test]
    fn run_replaces_the_output_file_only_when_the_copy_succeeds() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let good = dir.path().join("good.mcap");
        let damaged = dir.path().join("damaged.mcap");
        let output = dir.path().join("out.bin");
        let mut mcap_bytes = mcap_with_attachment();
        std::fs::write(&good, &mcap_bytes).expect("write input");
        let at = mcap_bytes
            .windows(7)
            .position(|window| window == b"payload")
            .expect("attachment data");
        mcap_bytes[at] ^= 0xFF;
        std::fs::write(&damaged, &mcap_bytes).expect("write input");
        std::fs::write(&output, b"earlier contents").expect("write output");

        get_attachment_to(&damaged, &output).expect_err("damaged data should fail");
        assert_eq!(std::fs::read(&output).expect("output"), b"earlier contents");
        // The two inputs and the output: the temporary file is gone.
        assert_eq!(std::fs::read_dir(dir.path()).expect("dir").count(), 3);

        get_attachment_to(&good, &output).expect("attachment should copy");
        assert_eq!(std::fs::read(&output).expect("output"), b"payload");
        assert_eq!(std::fs::read_dir(dir.path()).expect("dir").count(), 3);
    }

    #[cfg(unix)]
    #[test]
    fn staged_output_file_takes_the_existing_file_mode_and_group() {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

        let dir = tempfile::TempDir::new().expect("temp dir");
        let output = dir.path().join("out.bin");
        std::fs::write(&output, b"earlier contents").expect("write output");
        std::fs::set_permissions(&output, std::fs::Permissions::from_mode(0o640))
            .expect("set mode");
        let existing = std::fs::symlink_metadata(&output).expect("metadata");

        let (file, _temp_path) = super::stage_output_file(&output, Some(&existing))
            .expect("stage")
            .expect("owner and group can be kept");
        let staged = file.metadata().expect("metadata");
        assert_eq!(staged.permissions().mode() & 0o7777, 0o640);
        assert_eq!(staged.gid(), existing.gid());
    }

    #[test]
    fn errors_when_name_not_found() {
        let indexes = vec![attachment("a", 10)];
        let err = select_attachment_index(&indexes, "b", None)
            .expect_err("missing attachment should error");
        assert_eq!(err.to_string(), "attachment b not found");
    }

    #[test]
    fn errors_when_duplicate_without_offset() {
        let indexes = vec![attachment("a", 10), attachment("a", 20)];
        let err = select_attachment_index(&indexes, "a", None)
            .expect_err("duplicate attachments need offset");
        assert_eq!(
            err.to_string(),
            "multiple attachments named a exist (specify an offset)"
        );
    }

    #[test]
    fn resolves_duplicate_with_matching_offset() {
        let indexes = vec![attachment("a", 10), attachment("a", 20)];
        let selected =
            select_attachment_index(&indexes, "a", Some(20)).expect("offset should disambiguate");
        assert_eq!(selected.offset, 20);
    }

    #[test]
    fn errors_when_duplicate_offset_missing() {
        let indexes = vec![attachment("a", 10), attachment("a", 20)];
        let err = select_attachment_index(&indexes, "a", Some(999))
            .expect_err("unknown offset should error");
        assert_eq!(err.to_string(), "failed to find attachment a at offset 999");
    }

    #[test]
    fn errors_when_single_match_has_different_offset() {
        let indexes = vec![attachment("a", 10)];
        let err = select_attachment_index(&indexes, "a", Some(999))
            .expect_err("single record should enforce provided offset");
        assert_eq!(err.to_string(), "failed to find attachment a at offset 999");
    }
}

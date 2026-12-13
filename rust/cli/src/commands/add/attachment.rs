use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};

use crate::cli::{parse_timestamp_or_nanos, AddAttachmentCommand};
use crate::commands::add::shared::{self, AttachmentToAdd};
use crate::context::CommandContext;

pub fn run(_ctx: &CommandContext, args: AddAttachmentCommand) -> Result<()> {
    let attachment_data = fs::read(&args.attachment_file).with_context(|| {
        format!(
            "failed to read attachment source '{}'",
            args.attachment_file.display()
        )
    })?;

    let create_time = match args.creation_time.as_deref() {
        Some(value) => parse_timestamp_or_nanos(value)?,
        None => {
            let metadata = fs::metadata(&args.attachment_file).with_context(|| {
                format!(
                    "failed to read metadata for attachment source '{}'",
                    args.attachment_file.display()
                )
            })?;
            let modified = metadata.modified().with_context(|| {
                format!(
                    "failed to read modified time for attachment source '{}'",
                    args.attachment_file.display()
                )
            })?;
            system_time_to_nanos(modified)?
        }
    };

    let log_time = match args.log_time.as_deref() {
        Some(value) => parse_timestamp_or_nanos(value)?,
        None => system_time_to_nanos(SystemTime::now())?,
    };

    let attachment = AttachmentToAdd {
        log_time,
        create_time,
        name: args
            .name
            .unwrap_or_else(|| args.attachment_file.display().to_string()),
        media_type: args.content_type,
        data: attachment_data,
    };

    shared::amend_mcap_file(&args.file, &[attachment], &[])
        .with_context(|| format!("failed to add attachment to '{}'", args.file.display()))?;
    Ok(())
}

fn system_time_to_nanos(time: SystemTime) -> Result<u64> {
    let duration = time
        .duration_since(UNIX_EPOCH)
        .context("timestamp is before unix epoch")?;
    duration
        .as_secs()
        .checked_mul(1_000_000_000)
        .and_then(|v| v.checked_add(duration.subsec_nanos() as u64))
        .context("timestamp is out of range")
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::{run, AddAttachmentCommand, CommandContext};

    #[test]
    fn stores_exact_attachment_timestamps() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("recording.mcap");
        let attachment_file = dir.path().join("diagnostics.json");
        let cursor = std::io::Cursor::new(Vec::new());
        let mut writer = mcap::WriteOptions::new().create(cursor).unwrap();
        writer.finish().unwrap();
        fs::write(&file, writer.into_inner().into_inner()).unwrap();
        fs::write(&attachment_file, b"{}").unwrap();

        for (name, log_time, creation_time, expected) in [
            (
                "sample",
                "1709146829.659264519",
                "1709146829659264518ns",
                (1_709_146_829_659_264_519, 1_709_146_829_659_264_518),
            ),
            ("epoch", "0s", "1.001us", (0, 1_001)),
        ] {
            run(
                &CommandContext::default(),
                AddAttachmentCommand {
                    file: file.clone(),
                    attachment_file: attachment_file.clone(),
                    name: Some(name.to_string()),
                    content_type: "application/json".to_string(),
                    log_time: Some(log_time.to_string()),
                    creation_time: Some(creation_time.to_string()),
                },
            )
            .unwrap();

            let bytes = fs::read(&file).unwrap();
            let summary = mcap::Summary::read(&bytes).unwrap().unwrap();
            let index = summary
                .attachment_indexes
                .iter()
                .find(|index| index.name == name)
                .unwrap();
            let attachment = mcap::read::attachment(&bytes, index).unwrap();
            assert_eq!((attachment.log_time, attachment.create_time), expected);
        }
    }
}

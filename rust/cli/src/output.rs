//! Publication of named CLI outputs.

use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Seek};
use std::path::Path;

use anyhow::{Context, Result};

/// Stages regular-file output until `write` succeeds. An existing regular file is updated through
/// its original descriptor to retain its permissions, metadata, and links. The final copy into an
/// existing file can fail partway. Special files and dangling symlinks keep direct writes.
pub(crate) fn write_file<T>(
    path: &Path,
    sync: bool,
    write: impl FnOnce(&mut File) -> Result<T>,
) -> Result<T> {
    write_file_inner(path, sync, write)
        .with_context(|| format!("failed to write output '{}'", path.display()))
}

fn write_file_inner<T>(
    path: &Path,
    sync: bool,
    write: impl FnOnce(&mut File) -> Result<T>,
) -> Result<T> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_symlink() => match fs::metadata(path) {
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return write_direct(path, sync, write)
            }
            metadata => metadata,
        },
        metadata => metadata,
    };
    match metadata {
        Ok(metadata) if metadata.is_file() => {
            let mut destination = OpenOptions::new().write(true).open(path)?;
            if !destination.metadata()?.is_file() {
                anyhow::bail!("destination changed while opening it");
            }
            let mut pending = tempfile::tempfile_in(parent).or_else(|err| {
                // Writing an existing file can be permitted even when its directory is not writable.
                if matches!(
                    err.kind(),
                    ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem
                ) {
                    tempfile::tempfile()
                } else {
                    Err(err)
                }
            })?;
            let result = write(&mut pending)?;
            pending.rewind()?;
            #[cfg(target_os = "linux")]
            check_existing_destination(path, &destination)?;
            // Once publication starts, an interrupted copy must not leave the old footer behind.
            destination.set_len(0)?;
            io::copy(&mut pending, &mut destination)
                .context("failed to publish staged contents to existing file")?;
            if sync {
                destination.sync_all()?;
            }
            Ok(result)
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            let mut builder = tempfile::Builder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                // Match File::create, including the process umask and directory inheritance.
                builder.permissions(fs::Permissions::from_mode(0o666));
            }
            let mut pending = builder.prefix(".mcap-output-").tempfile_in(parent)?;
            let result = write(pending.as_file_mut())?;
            if sync {
                pending.as_file().sync_all()?;
            }
            publish_new_file(pending, path, sync)
                .context("failed to publish staged contents to new file")?;
            Ok(result)
        }
        Ok(_) => write_direct(path, sync, write),
        Err(err) => Err(err.into()),
    }
}

#[cfg(target_os = "linux")]
fn check_existing_destination(path: &Path, destination: &File) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    let identity = |metadata: fs::Metadata| (metadata.dev(), metadata.ino());
    let original = identity(destination.metadata()?);
    anyhow::ensure!(
        identity(fs::metadata(path)?) == original,
        "destination changed while staging output"
    );
    // Linux checks protected_regular only for opens with O_CREAT. Match File::create's check
    // without truncating or writing through a different descriptor.
    let checked = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    anyhow::ensure!(
        identity(checked.metadata()?) == original,
        "destination changed while staging output"
    );
    Ok(())
}

fn publish_new_file(pending: tempfile::NamedTempFile, path: &Path, sync: bool) -> io::Result<()> {
    match pending.persist_noclobber(path) {
        Ok(_) => Ok(()),
        Err(err)
            if matches!(
                err.error.kind(),
                ErrorKind::Unsupported | ErrorKind::PermissionDenied
            ) =>
        {
            let mut pending = err.file;
            pending.rewind()?;
            let mut destination = OpenOptions::new().write(true).create_new(true).open(path)?;
            io::copy(&mut pending, &mut destination)?;
            if sync {
                destination.sync_all()?;
            }
            Ok(())
        }
        Err(err) => Err(err.error),
    }
}

fn write_direct<T>(
    path: &Path,
    sync: bool,
    write: impl FnOnce(&mut File) -> Result<T>,
) -> Result<T> {
    let mut destination = File::create(path)?;
    let result = write(&mut destination)?;
    if sync {
        destination.sync_all()?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;

    #[test]
    fn generation_failure_leaves_existing_and_absent_destinations_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("existing.mcap");
        let absent = dir.path().join("absent.mcap");
        fs::write(&existing, b"old destination").unwrap();

        for path in [&existing, &absent] {
            let result: anyhow::Result<()> = super::write_file(path, false, |file| {
                file.write_all(b"partial result")?;
                anyhow::bail!("synthetic output failure");
            });
            assert_eq!(
                result.unwrap_err().root_cause().to_string(),
                "synthetic output failure"
            );
        }
        assert_eq!(fs::read(existing).unwrap(), b"old destination");
        assert!(!absent.exists());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn shorter_output_replaces_the_entire_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        fs::write(&path, b"old destination is much longer").unwrap();
        super::write_file(&path, false, |file| Ok(file.write_all(b"new")?)).unwrap();
        assert_eq!(fs::read(path).unwrap(), b"new");
    }

    #[cfg(unix)]
    #[test]
    fn publication_preserves_links_and_permissions() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("recording.mcap");
        fs::write(&destination, b"old").unwrap();
        fs::set_permissions(&destination, fs::Permissions::from_mode(0o640)).unwrap();
        let hard_link = dir.path().join("hard.mcap");
        fs::hard_link(&destination, &hard_link).unwrap();
        let symbolic_link = dir.path().join("symbolic.mcap");
        symlink(&destination, &symbolic_link).unwrap();

        super::write_file(&symbolic_link, false, |file| Ok(file.write_all(b"new")?)).unwrap();
        assert_eq!(fs::read_link(symbolic_link).unwrap(), destination);
        assert_eq!(fs::read(hard_link).unwrap(), b"new");
        assert_eq!(
            fs::metadata(destination).unwrap().permissions().mode() & 0o777,
            0o640
        );
    }

    #[test]
    fn new_output_preserves_a_destination_created_during_staging() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        let result = super::write_file(&path, false, |file| {
            file.write_all(b"staged output")?;
            fs::write(&path, b"other output")?;
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(fs::read(path).unwrap(), b"other output");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn publication_refuses_a_destination_replaced_during_staging() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        let renamed = dir.path().join("renamed.mcap");
        fs::write(&path, b"old destination").unwrap();

        let result = super::write_file(&path, false, |file| {
            file.write_all(b"staged output")?;
            fs::rename(&path, &renamed)?;
            fs::write(&path, b"replacement destination")?;
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(fs::read(path).unwrap(), b"replacement destination");
        assert_eq!(fs::read(renamed).unwrap(), b"old destination");
    }
}

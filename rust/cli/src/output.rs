//! Publication of named CLI outputs.

use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context, Result};

/// Writes to an exclusively created sibling part file and renames it after generation succeeds.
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
    let destination = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => {
            // Rename checks the directory. Retain the write-access requirement for the old file.
            #[cfg(unix)]
            {
                use rustix::fs::{accessat, Access, AtFlags, CWD};

                accessat(CWD, path, Access::WRITE_OK, AtFlags::EACCESS)
                    .context("existing output is not writable")?;
            }
            #[cfg(not(unix))]
            OpenOptions::new()
                .write(true)
                .open(path)
                .context("existing output is not writable")?;
            #[cfg(target_os = "linux")]
            check_shared_directory_owner(path, &metadata)?;
            Some(metadata)
        }
        Ok(metadata) if metadata.is_symlink() => bail!("output is a symbolic link"),
        Ok(_) => bail!("output is not a regular file"),
        Err(err) if err.kind() == ErrorKind::NotFound => None,
        Err(err) => return Err(err.into()),
    };

    let mut name = path
        .file_name()
        .context("output needs a filename")?
        .to_owned();
    name.push(".part");
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if destination.is_some() {
        use std::os::unix::fs::OpenOptionsExt;

        // Keep the staged replacement private until it is ready to publish.
        options.mode(0o600);
    }
    let mut part = PartFile::create(path.with_file_name(name), &options)?;
    let result = write(&mut part.file)?;

    #[cfg(unix)]
    if let Some(destination) = destination {
        use std::os::unix::fs::PermissionsExt;

        let mode = destination.permissions().mode() & 0o777;
        part.file
            .set_permissions(fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = destination;

    if sync {
        part.file.sync_all()?;
    }
    part.publish(path)?;
    Ok(result)
}

#[cfg(target_os = "linux")]
fn check_shared_directory_owner(path: &Path, destination: &fs::Metadata) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    if destination.uid() == rustix::process::geteuid().as_raw() {
        return Ok(());
    }

    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let directory = fs::metadata(parent)?;
    let shared_sticky = directory.mode() & 0o1000 != 0 && directory.mode() & 0o022 != 0;
    // Linux can protect foreign-owned files in shared sticky directories when opening with O_CREAT.
    // Rename does not repeat that check, so refuse before staging or using the old file's mode.
    ensure!(
        !shared_sticky || directory.uid() == destination.uid(),
        "existing output in a shared sticky directory belongs to another user"
    );
    Ok(())
}

struct PartFile {
    path: PathBuf,
    file: File,
    published: bool,
}

impl PartFile {
    fn create(path: PathBuf, options: &OpenOptions) -> Result<Self> {
        let file = match options.open(&path) {
            Ok(file) => file,
            Err(err)
                if err.kind() == ErrorKind::AlreadyExists
                    || (err.kind() == ErrorKind::PermissionDenied
                        && fs::symlink_metadata(&path).is_ok()) =>
            {
                bail!(
                    "part file {path:?} already exists; remove it only after confirming no command is using it"
                );
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("failed to create part file '{}'", path.display()));
            }
        };
        Ok(Self {
            path,
            file,
            published: false,
        })
    }

    fn publish(&mut self, destination: &Path) -> Result<()> {
        ensure!(
            self.path_names_file().with_context(|| {
                format!("failed to check staged part file '{}'", self.path.display())
            })?,
            "part path '{}' no longer names the staged file",
            self.path.display()
        );
        fs::rename(&self.path, destination)
            .with_context(|| format!("failed to publish part file '{}'", self.path.display()))?;
        self.published = true;
        Ok(())
    }

    fn path_names_file(&self) -> io::Result<bool> {
        let metadata = fs::symlink_metadata(&self.path)?;
        if !metadata.is_file() {
            return Ok(false);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;

            let opened = self.file.metadata()?;
            Ok((metadata.dev(), metadata.ino()) == (opened.dev(), opened.ino()))
        }
        #[cfg(not(unix))]
        {
            use same_file::Handle;

            Ok(Handle::from_path(&self.path)? == Handle::from_file(self.file.try_clone()?)?)
        }
    }
}

impl Drop for PartFile {
    fn drop(&mut self) {
        if !self.published && self.path_names_file().unwrap_or(false) {
            if let Err(err) = fs::remove_file(&self.path) {
                log::warn!(
                    "failed to remove part file '{}': {err}",
                    self.path.display()
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;

    use super::write_file;

    #[test]
    fn generation_failure_leaves_existing_and_absent_destinations_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("existing.mcap");
        let absent = dir.path().join("absent.mcap");
        fs::write(&existing, b"old destination").unwrap();

        for path in [&existing, &absent] {
            let result: anyhow::Result<()> = write_file(path, false, |file| {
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
    fn publishes_named_part_over_existing_or_newly_created_output() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        let part = dir.path().join("recording.mcap.part");
        for already_exists in [false, true] {
            write_file(&path, false, |file| {
                file.write_all(b"new")?;
                assert_eq!(fs::read(&part)?, b"new");
                if !already_exists {
                    assert!(!path.exists());
                    fs::write(&path, b"another writer added a longer destination")?;
                } else {
                    assert_eq!(fs::read(&path)?, b"old destination is much longer");
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(fs::read(&path).unwrap(), b"new");
            assert!(!part.exists());
            fs::write(&path, b"old destination is much longer").unwrap();
        }
    }

    #[test]
    fn part_collision_preserves_existing_file_or_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        let part = dir.path().join("recording.mcap.part");
        fs::write(&part, b"existing part").unwrap();
        let assert_collision = || {
            let error = write_file::<()>(&path, false, |_| panic!("should not write")).unwrap_err();
            assert_eq!(
                error.root_cause().to_string(),
                format!(
                    "part file {part:?} already exists; remove it only after confirming no command is using it"
                )
            );
            assert!(!path.exists());
        };
        assert_collision();
        assert_eq!(fs::read(&part).unwrap(), b"existing part");
        fs::remove_file(&part).unwrap();
        fs::create_dir(&part).unwrap();
        assert_collision();
        assert!(part.is_dir());
    }

    #[test]
    fn failed_rename_cleans_part_and_leaves_destination_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        let error = write_file(&path, false, |file| {
            file.write_all(b"staged output")?;
            fs::create_dir(&path)?;
            Ok(())
        })
        .unwrap_err();
        assert!(format!("{error:#}").contains("failed to publish part file"));
        assert!(path.is_dir());
        assert!(!dir.path().join("recording.mcap.part").exists());
    }

    #[cfg(unix)]
    #[test]
    fn refuses_an_existing_destination_without_write_access() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        fs::write(&path, b"old destination").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o444)).unwrap();
        if fs::OpenOptions::new().write(true).open(&path).is_ok() {
            // Elevated users may still have write access to this file.
            return;
        }

        let error = write_file::<()>(&path, false, |_| panic!("should not write")).unwrap_err();
        assert!(format!("{error:#}").contains("existing output is not writable"));
        assert_eq!(fs::read(&path).unwrap(), b"old destination");
        assert!(!dir.path().join("recording.mcap.part").exists());
    }

    #[cfg(unix)]
    #[test]
    fn publication_preserves_mode_and_replaces_only_the_output_name() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        let hard_link = dir.path().join("hard.mcap");
        fs::write(&path, b"old").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
        fs::hard_link(&path, &hard_link).unwrap();

        write_file(&path, false, |file| Ok(file.write_all(b"new")?)).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert_eq!(fs::read(hard_link).unwrap(), b"old");
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o640
        );
    }

    #[cfg(unix)]
    #[test]
    fn symbolic_destinations_are_rejected() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("link.mcap");
        let target = dir.path().join("target.mcap");
        symlink(&target, &path).unwrap();
        for target_exists in [false, true] {
            if target_exists {
                fs::write(&target, b"old").unwrap();
            }
            let error = write_file::<()>(&path, false, |_| panic!("should not write")).unwrap_err();
            assert_eq!(error.root_cause().to_string(), "output is a symbolic link");
            assert_eq!(fs::read_link(&path).unwrap(), target);
            if target_exists {
                assert_eq!(fs::read(&target).unwrap(), b"old");
            } else {
                assert!(!target.exists());
            }
            assert!(!dir.path().join("link.mcap.part").exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_replaced_part_is_neither_published_nor_removed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recording.mcap");
        let part = dir.path().join("recording.mcap.part");
        let moved = dir.path().join("moved.part");

        let error = write_file(&path, false, |file| {
            file.write_all(b"staged output")?;
            fs::rename(&part, &moved)?;
            fs::write(&part, b"other writer's part")?;
            Ok(())
        })
        .unwrap_err();
        assert!(format!("{error:#}").contains("no longer names the staged file"));
        assert_eq!(fs::read(part).unwrap(), b"other writer's part");
        assert!(!path.exists());
    }
}

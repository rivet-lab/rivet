//! A temp file of a run, which a killed run leaves for the next one to remove.

use std::fs::File;
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};

use crate::destination::local::{lock_live, remove_staging, staging_name, sweep_once, unlock};

/// What the name of a scratch file says it is.
const SCRATCH: &str = "rivet-scratch";

/// How many names one file tries when another file has the name or a sweep removes it first.
const ATTEMPTS: usize = 3;

/// A file in the temporary directory, readable by this user alone, which goes away with this value.
#[derive(Debug)]
pub struct ScratchFile {
    path: PathBuf,
    file: File,
}

impl ScratchFile {
    /// An empty file, once the files of dead processes are removed.
    pub fn new() -> std::io::Result<Self> {
        Self::within(&std::env::temp_dir())
    }

    /// A file that holds `bytes`.
    pub fn holding(bytes: &[u8]) -> std::io::Result<Self> {
        let mut scratch = Self::new()?;
        scratch.file.write_all(bytes)?;
        Ok(scratch)
    }

    /// [`ScratchFile::new`] in `dir`.
    fn within(dir: &Path) -> std::io::Result<Self> {
        if seeded!("dead-scratch-file-kept", false, true) {
            sweep_once(dir);
        }
        for _ in 0..ATTEMPTS {
            let path = dir.join(staging_name(SCRATCH));
            match create_private(&path) {
                Ok(file) if is_ours(&file) => return Ok(Self { path, file }),
                Ok(_) => remove_staging(&path),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        Err(std::io::Error::new(
            ErrorKind::AlreadyExists,
            format!("no free name for a temp file in {}", dir.display()),
        ))
    }

    /// Where the file is.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The open file.
    pub fn as_file(&self) -> &File {
        &self.file
    }
}

impl Drop for ScratchFile {
    fn drop(&mut self) {
        remove_staging(&self.path);
        unlock(&self.file);
    }
}

/// Create `path`, which must not exist, for reading and writing by this user alone.
fn create_private(path: &Path) -> std::io::Result<File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Whether this process may write into `file`: no sweep took it, or its file system has no locks, and then no sweep takes any.
fn is_ours(file: &File) -> bool {
    lock_live(file).unwrap_or(true)
}

#[cfg(test)]
mod tests {
    use crate::destination::local::{staging_name, try_lock_exclusive};
    use crate::destination::scratch::{SCRATCH, ScratchFile};

    /// How many entries `dir` has.
    fn entries(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir).unwrap().count()
    }

    /// A file of a dead process is removed before the first new one; a live file, another program's file and an older release's stay.
    #[test]
    fn only_the_file_of_a_dead_process_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let dead = dir.path().join(staging_name(SCRATCH));
        std::fs::write(&dead, b"rows").unwrap();
        let live = dir.path().join(staging_name(SCRATCH));
        let writer = std::fs::File::create(&live).unwrap();
        assert!(try_lock_exclusive(&writer).unwrap());
        let foreign = dir.path().join(".tmpA1b2C3");
        std::fs::write(&foreign, b"x").unwrap();

        let ours = ScratchFile::within(dir.path()).unwrap();
        assert!(!dead.exists() && live.exists() && foreign.exists());
        assert!(ours.path().exists() && entries(dir.path()) == 3);
        drop(ours);
        assert_eq!(entries(dir.path()), 2);
    }

    /// The file holds what it was given, no other user reads it, and two of them share no name.
    #[test]
    fn a_scratch_file_holds_its_bytes_for_this_user_alone() {
        let scratch = ScratchFile::holding(b"body").unwrap();
        assert_eq!(std::fs::read(scratch.path()).unwrap(), b"body");
        assert_ne!(scratch.path(), ScratchFile::new().unwrap().path());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = scratch.as_file().metadata().unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    /// A directory that is not there is an error, not a panic.
    #[test]
    fn a_missing_temporary_directory_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let gone = ScratchFile::within(&dir.path().join("gone")).unwrap_err();
        assert_eq!(gone.kind(), std::io::ErrorKind::NotFound);
    }
}

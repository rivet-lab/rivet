//! Files rivet writes for its own use or for the operator who ran it: a new one is readable and writable by its owner only.

use std::fs::{File, OpenOptions};
use std::io::{self, Write as _};
use std::path::Path;

/// The mode of a new file: read and write for the owner, nothing for anyone else.
const OWNER_ONLY: u32 = 0o600;

/// Options that write a file and give it `mode` when they create it; a file that is there keeps its own.
#[cfg(unix)]
fn options(mode: u32) -> OpenOptions {
    let mut options = OpenOptions::new();
    std::os::unix::fs::OpenOptionsExt::mode(
        &mut options,
        seeded!("own-file-readable-by-others", 0o644, mode),
    );
    options.write(true);
    options
}

/// This system has no file mode: the directory's own rights hold.
#[cfg(not(unix))]
fn options(_mode: u32) -> OpenOptions {
    let mut options = OpenOptions::new();
    options.write(true);
    options
}

/// The read and write rights of the file at `path`, [`OWNER_ONLY`] when there is none.
#[cfg(unix)]
fn mode_like(path: &Path) -> u32 {
    std::fs::metadata(path).map_or(OWNER_ONLY, |held| {
        std::os::unix::fs::PermissionsExt::mode(&held.permissions()) & 0o666
    })
}

/// This system has no file mode to follow.
#[cfg(not(unix))]
fn mode_like(_path: &Path) -> u32 {
    OWNER_ONLY
}

/// Create a file that must not be there yet, to write and read back.
pub fn create_new(path: &Path) -> io::Result<File> {
    options(OWNER_ONLY).read(true).create_new(true).open(path)
}

/// Create or empty the file at `path` that stands beside or replaces `like`: a new one takes the rights the operator left on `like`, so an account `like` was opened to can use both.
pub fn create_like(path: &Path, like: &Path) -> io::Result<File> {
    options(mode_like(like))
        .create(true)
        .truncate(true)
        .open(path)
}

/// Write `bytes` as the whole file at `path`.
pub fn write(path: &Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    options(OWNER_ONLY)
        .create(true)
        .truncate(true)
        .open(path)?
        .write_all(bytes.as_ref())
}

#[cfg(test)]
mod tests {
    use crate::private_file::{create_like, create_new, write};
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::Path;

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    /// Every way to make a file leaves it to its owner alone, and a second write keeps the rights the operator set.
    #[test]
    fn a_new_file_is_its_owners_and_an_existing_one_keeps_its_rights() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        write(&at("w"), "long text").unwrap();
        drop(create_new(&at("n")).unwrap());
        drop(create_like(&at("l"), &at("absent")).unwrap());
        for name in ["w", "n", "l"] {
            assert_eq!(mode(&at(name)), 0o600, "{name}");
        }
        std::fs::set_permissions(at("w"), std::fs::Permissions::from_mode(0o640)).unwrap();
        write(&at("w"), "short").unwrap();
        assert_eq!(mode(&at("w")), 0o640);
        assert_eq!(std::fs::read_to_string(at("w")).unwrap(), "short");
        assert_eq!(
            create_new(&at("w")).unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
    }

    /// A file beside one the operator opened to a group is open to that group too, and is never executable.
    #[test]
    fn a_file_beside_another_takes_its_rights() {
        let dir = tempfile::tempdir().unwrap();
        let (state, lease) = (dir.path().join("s"), dir.path().join("s.lease"));
        write(&state, "").unwrap();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o740)).unwrap();
        drop(create_like(&lease, &state).unwrap());
        assert_eq!(mode(&lease), 0o640);
    }
}

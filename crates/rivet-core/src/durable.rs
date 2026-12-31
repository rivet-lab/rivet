//! Files that outlive a power loss: a name is put in place only over bytes the disk already holds.

use std::fs::File;
use std::io;
use std::path::Path;

/// Put the written file `staged`, held at `tmp`, at `target`, with its bytes and its name on the disk when this returns.
pub fn publish(staged: &File, tmp: &Path, target: &Path) -> io::Result<()> {
    unless_unsupported(sync_file(staged, tmp))?;
    std::fs::rename(tmp, target)?;
    note("rename", target);
    sync_names_in(parent_of(target))
}

/// [`publish`] that fails with `AlreadyExists` when `target` is there; the file keeps its name `tmp` beside the new one.
pub fn publish_new(staged: &File, tmp: &Path, target: &Path) -> io::Result<()> {
    unless_unsupported(sync_file(staged, tmp))?;
    std::fs::hard_link(tmp, target)?;
    note("link", target);
    sync_names_in(parent_of(target))
}

/// Create `dir` and every missing directory above it, each with its name on the disk.
pub fn create_dir_all(dir: &Path) -> io::Result<()> {
    let missing: Vec<&Path> = dir
        .ancestors()
        .take_while(|d| !d.as_os_str().is_empty() && !d.exists())
        .collect();
    std::fs::create_dir_all(dir)?;
    missing
        .into_iter()
        .rev()
        .try_for_each(|made| sync_names_in(parent_of(made)))
}

/// The directory that holds the name of `path`.
fn parent_of(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// Wait until the disk holds the bytes of `file`, open at `path`.
fn sync_file(file: &File, path: &Path) -> io::Result<()> {
    if seeded!("published-file-not-synced", true, false) {
        return Ok(());
    }
    note("sync", path);
    file.sync_all()
}

/// Wait until the disk holds the names in `dir`; a directory this account may write but not read is left to the file system.
#[cfg(unix)]
fn sync_names_in(dir: &Path) -> io::Result<()> {
    match File::open(dir) {
        Ok(open) => unless_unsupported(sync_file(&open, dir)),
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Ok(()),
        Err(e) => Err(e),
    }
}

/// A directory cannot be opened as a file here, so its names are left to the file system.
#[cfg(not(unix))]
fn sync_names_in(_dir: &Path) -> io::Result<()> {
    Ok(())
}

/// A file system that has no such operation is no failure of the write.
fn unless_unsupported(synced: io::Result<()>) -> io::Result<()> {
    match synced {
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported
            ) =>
        {
            Ok(())
        }
        other => other,
    }
}

#[cfg(any(test, feature = "testkit"))]
thread_local! {
    static STEPS: std::cell::RefCell<Vec<(&'static str, std::path::PathBuf)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Record one step of this thread for [`steps_of`].
#[cfg(any(test, feature = "testkit"))]
fn note(step: &'static str, path: &Path) {
    STEPS.with_borrow_mut(|s| s.push((step, path.to_path_buf())));
}

/// Nothing records the steps outside the tests.
#[cfg(not(any(test, feature = "testkit")))]
fn note(_step: &'static str, _path: &Path) {}

/// The syncs and renames `work` made on this thread, in order.
#[cfg(any(test, feature = "testkit"))]
pub fn steps_of(work: impl FnOnce()) -> Vec<(&'static str, std::path::PathBuf)> {
    STEPS.take();
    work();
    STEPS.take()
}

#[cfg(test)]
mod tests {
    use crate::durable::{
        create_dir_all, parent_of, publish, steps_of, sync_names_in, unless_unsupported,
    };
    use std::fs::File;
    use std::io;
    use std::path::Path;

    /// The bytes reach the disk before the name does, and the name before the caller goes on.
    #[test]
    fn a_published_file_is_synced_before_its_name_and_its_name_after() {
        let dir = tempfile::tempdir().unwrap();
        let (tmp, target) = (dir.path().join("t"), dir.path().join("f"));
        std::fs::write(&tmp, b"x").unwrap();
        let steps = steps_of(|| publish(&File::open(&tmp).unwrap(), &tmp, &target).unwrap());
        assert_eq!(
            steps,
            [
                ("sync", tmp.clone()),
                ("rename", target.clone()),
                ("sync", dir.path().to_path_buf()),
            ]
        );
        assert_eq!(std::fs::read(&target).unwrap(), b"x");
        assert!(!tmp.exists());
    }

    /// Each new directory is a name in the one above it; an existing one costs nothing.
    #[test]
    fn a_created_directory_is_a_name_on_the_disk_too() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (dir.path().join("a"), dir.path().join("a/b"));
        let steps = steps_of(|| create_dir_all(&b).unwrap());
        assert_eq!(
            steps,
            [("sync", dir.path().to_path_buf()), ("sync", a.clone())]
        );
        assert!(b.is_dir());
        assert_eq!(steps_of(|| create_dir_all(&b).unwrap()), []);
    }

    /// A bare file name lives in the working directory.
    #[test]
    fn the_parent_of_a_bare_name_is_the_working_directory() {
        assert_eq!(parent_of(Path::new("c.ckpt")), Path::new("."));
        assert_eq!(parent_of(Path::new("d/c.ckpt")), Path::new("d"));
    }

    /// A directory this account may write but not read took files before and still does.
    #[cfg(unix)]
    #[test]
    fn a_directory_that_cannot_be_read_still_takes_a_file() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let drop_box = dir.path().join("d");
        std::fs::create_dir(&drop_box).unwrap();
        let (tmp, target) = (drop_box.join("t"), drop_box.join("f"));
        std::fs::write(&tmp, b"x").unwrap();
        let staged = File::open(&tmp).unwrap();
        std::fs::set_permissions(&drop_box, std::fs::Permissions::from_mode(0o300)).unwrap();
        let published = publish(&staged, &tmp, &target);
        std::fs::set_permissions(&drop_box, std::fs::Permissions::from_mode(0o700)).unwrap();
        published.unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"x");
    }

    /// The system is really asked, and one that has no sync does not fail the write; any other error does.
    #[test]
    fn only_a_missing_sync_is_forgiven() {
        #[cfg(target_os = "linux")]
        {
            let null = Path::new("/dev/null");
            let refused = crate::durable::sync_file(&File::open(null).unwrap(), null);
            assert!(refused.is_err(), "fsync of /dev/null answers EINVAL");
            unless_unsupported(refused).unwrap();
        }
        unless_unsupported(Err(io::ErrorKind::Unsupported.into())).unwrap();
        for lost in [io::ErrorKind::StorageFull, io::ErrorKind::Other] {
            assert!(unless_unsupported(Err(lost.into())).is_err());
        }
        assert!(sync_names_in(Path::new("/no/such/directory")).is_err());
    }
}

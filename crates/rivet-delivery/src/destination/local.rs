use crate::error::codes;
use anyhow::OrCode as _;
use std::path::{Component, Path, PathBuf};

use crate::config::DestinationConfig;
use crate::error::Result;

pub struct LocalDestination {
    base_path: String,
}

impl LocalDestination {
    pub fn new(config: &DestinationConfig) -> Result<Self> {
        let base_path = config
            .path
            .clone()
            .or_else(|| config.prefix.clone())
            .unwrap_or_else(|| ".".to_string());
        Ok(Self { base_path })
    }

    /// Join an attacker-influenceable `key` under `base_path` without letting it escape the destination root (CWE-22).
    fn safe_join(&self, key: &str) -> Result<PathBuf> {
        if key.contains('\0') {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_PATH_UNSAFE,
                "destination key contains a NUL byte: {key:?}"
            );
        }
        let rel = Path::new(key);
        if rel.is_absolute() {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_PATH_UNSAFE,
                "destination key must be relative, got absolute path: {key:?}"
            );
        }
        for component in rel.components() {
            match component {
                Component::Normal(_) | Component::CurDir => {}
                Component::ParentDir | Component::Prefix(_) | Component::RootDir => {
                    crate::rivet_bail!(
                        crate::error::codes::CONFIG_PATH_UNSAFE,
                        "destination key escapes the destination root: {key:?}"
                    );
                }
            }
        }
        Ok(Path::new(&self.base_path).join(rel))
    }
}

/// How many fresh staging names one write tries when a sweep unlinks its file before it holds the lock.
const STAGE_ATTEMPTS: usize = 3;

/// Take the exclusive lock that marks a staging file's writer alive; `false` when another holder has it.
pub(super) fn try_lock_exclusive(file: &std::fs::File) -> std::io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(std::fs::TryLockError::WouldBlock) => Ok(false),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

/// Release the lock explicitly, so a descriptor inherited by a child cannot keep it.
pub(super) fn unlock(file: &std::fs::File) {
    if let Err(e) = file.unlock() {
        log::warn!(target: "rivet::destination::local", "could not release a staging file lock: {e}");
    }
}

/// Remove a staging file this process created; a file that is already gone is removed.
pub(super) fn remove_staging(path: &Path) {
    if let Err(e) = std::fs::remove_file(path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        log::warn!(target: "rivet::destination::local", "could not remove the staging file {}: {e}", path.display());
    }
}

/// Whether a sweep unlinked the staging file between its creation and its lock.
fn is_unlinked(file: &std::fs::File) -> std::io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        Ok(file.metadata()?.nlink() == 0)
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(false)
    }
}

/// Take the writer's lock on a fresh staging file; `true` only when this writer holds it and no sweep unlinked the file.
pub(super) fn lock_live(file: &std::fs::File) -> std::io::Result<bool> {
    Ok(try_lock_exclusive(file)? && !is_unlinked(file)?)
}

/// Copy `src` into a fresh staging file beside `target`, created with `O_EXCL` (CWE-367) and locked until the caller releases it.
fn stage(src: &Path, target: &Path, file_name: &str) -> Result<(PathBuf, std::fs::File)> {
    for _ in 0..STAGE_ATTEMPTS {
        let tmp = target.with_file_name(staging_name(file_name));
        let mut out = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        let copied = (|| -> Result<bool> {
            if !lock_live(&out).or_code(&codes::DEST_REQUEST_FAILED)? {
                return Ok(false);
            }
            let mut input = std::fs::File::open(src).or_code(&codes::DEST_REQUEST_FAILED)?;
            std::io::copy(&mut input, &mut out).or_code(&codes::DEST_REQUEST_FAILED)?;
            Ok(true)
        })();
        match copied {
            Ok(true) => return Ok((tmp, out)),
            Ok(false) => remove_staging(&tmp),
            Err(e) => {
                remove_staging(&tmp);
                return Err(e);
            }
        }
    }
    crate::rivet_bail!(
        crate::error::codes::INTERNAL_DEST_INVARIANT,
        "the staging file for {} was removed {STAGE_ATTEMPTS} times before it was written",
        target.display()
    )
}

/// The name part that proves a staging file's writer holds a lock; a `.tmp` without it was written by a release that held none.
const LOCKED_MARK: &str = "lk";

/// Whether `name` is a staging file of [`staging_name`]: `.{file}.{pid}-{hex}.{seq}.lk.tmp`.
fn is_staging_name(name: &str) -> bool {
    let Some(core) = name
        .strip_prefix('.')
        .and_then(|n| n.strip_suffix(".tmp"))
        .and_then(|n| n.strip_suffix(LOCKED_MARK))
        .and_then(|n| n.strip_suffix('.'))
    else {
        return false;
    };
    let Some((rest, seq)) = core.rsplit_once('.') else {
        return false;
    };
    let Some((file, owner)) = rest.rsplit_once('.') else {
        return false;
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let hex = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_hexdigit());
    !file.is_empty()
        && digits(seq)
        && owner
            .split_once('-')
            .is_some_and(|(pid, stamp)| digits(pid) && hex(stamp))
}

/// Remove the staging files in `dir` whose writer is gone, proven by taking the lock the writer holds until its rename.
fn sweep_dead_staging(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if !is_staging_name(&name) || !entry.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        let Ok(file) = std::fs::File::open(&path) else {
            continue;
        };
        match try_lock_exclusive(&file) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(e) => {
                log::warn!(target: "rivet::destination::local", "could not test the staging file {name} for a live writer: {e}");
                continue;
            }
        }
        match absent_is_removed(std::fs::remove_file(&path)) {
            Ok(()) => {
                log::info!(target: "rivet::destination::local", "removed the staging file {name} a stopped run left behind")
            }
            Err(e) => log::warn!(target: "rivet::destination::local",
                "could not remove the staging file {name} a stopped run left behind: {e}"
            ),
        }
        unlock(&file);
    }
}

/// Sweep `dir` once per process, before the first write into it.
pub(super) fn sweep_once(dir: &Path) {
    static SWEPT: std::sync::Mutex<Option<std::collections::BTreeSet<PathBuf>>> =
        std::sync::Mutex::new(None);
    let first = SWEPT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get_or_insert_with(Default::default)
        .insert(dir.to_path_buf());
    if first && seeded!("dead-staging-file-kept", false, true) {
        sweep_dead_staging(dir);
    }
}

/// The staging file name for one write of `file_name`.
pub(super) fn staging_name(file_name: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    static STARTUP: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    let stamp = STARTUP.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0)
    });
    format!(
        ".{file_name}.{}-{stamp:x}.{}.{LOCKED_MARK}.tmp",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// Renames `src` to `dst`; a cross-device rename falls back to copy then remove, any other error is returned.
fn rename_or_copy(
    src: &Path,
    dst: &Path,
    rename: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    match rename(src, dst) {
        Ok(()) => Ok(()),
        Err(e) if e.raw_os_error() == Some(libc::EXDEV) => {
            std::fs::copy(src, dst)?;
            std::fs::remove_file(src)
        }
        Err(e) => Err(e),
    }
}

/// An idempotent delete: a key that is already gone counts as removed.
fn absent_is_removed(r: std::io::Result<()>) -> std::io::Result<()> {
    match r {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// `None` for an entry removed or renamed since its directory was read; every other error stays.
fn unless_gone<T>(r: std::io::Result<T>) -> Result<Option<T>> {
    let kept = match r {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            seeded!("vanished-entry-fails-the-local-listing", Err(e), Ok(None))
        }
        r => r.map(Some),
    };
    kept.or_code(&codes::DEST_REQUEST_FAILED)
}

/// The listing entry of the file `key`.
fn object_meta(key: String, meta: &std::fs::Metadata) -> crate::destination::ObjectMeta {
    crate::destination::ObjectMeta {
        key,
        size_bytes: meta.len(),
        content_md5: None,
        changed_at: changed_at(meta),
    }
}

/// When the file was last written, or put in its place by a rename that keeps the time it was written.
#[cfg(unix)]
fn changed_at(meta: &std::fs::Metadata) -> Option<std::time::SystemTime> {
    use std::os::unix::fs::MetadataExt as _;
    let since = std::time::Duration::new(
        u64::try_from(meta.ctime()).ok()?,
        u32::try_from(meta.ctime_nsec()).ok()?,
    );
    let placed = std::time::UNIX_EPOCH.checked_add(since)?;
    Some(meta.modified().ok()?.max(placed))
}

/// When the file was last written.
#[cfg(not(unix))]
fn changed_at(meta: &std::fs::Metadata) -> Option<std::time::SystemTime> {
    meta.modified().ok()
}

impl crate::destination::Destination for LocalDestination {
    fn write(
        &self,
        local_path: &Path,
        remote_key: &str,
    ) -> Result<crate::destination::WriteOutcome> {
        let target = self.safe_join(remote_key)?;
        if let Some(parent) = target.parent() {
            crate::durable::create_dir_all(parent).or_code(&codes::DEST_REQUEST_FAILED)?;
            sweep_once(parent);
        }
        let file_name = target
            .file_name()
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_DEST_INVARIANT,
                    format!("destination key has no file name: {remote_key}"),
                )
            })?
            .to_string_lossy()
            .into_owned();
        let (tmp, staged) = stage(local_path, &target, &file_name)?;
        crate::test_hook::maybe_block_at("before_commit_rename");
        let published = crate::durable::publish(&staged, &tmp, &target);
        unlock(&staged);
        if let Err(e) = published {
            remove_staging(&tmp);
            return Err(anyhow::Error::surfaced(&codes::DEST_REQUEST_FAILED, e));
        }
        log::info!(target: "rivet::destination::local", "wrote {}", target.display());
        Ok(crate::destination::WriteOutcome::opaque())
    }

    fn capabilities(&self) -> crate::destination::DestinationCapabilities {
        crate::destination::DestinationCapabilities {
            commit_protocol: crate::destination::WriteCommitProtocol::Atomic,
            idempotent_overwrite: true,
            retry_safe: true,
            partial_write_risk: false,
        }
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
        let root = self.safe_join(prefix)?;
        if !root.exists() {
            return Ok(Vec::new());
        }
        let base = Path::new(&self.base_path);
        let mut out = Vec::new();
        let mut stack = vec![root];
        while let Some(dir) = stack.pop() {
            let Some(meta) = unless_gone(std::fs::metadata(&dir))? else {
                continue;
            };
            if meta.is_file() {
                let rel = dir
                    .strip_prefix(base)
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| dir.to_string_lossy().into_owned());
                out.push(object_meta(rel, &meta));
                continue;
            }
            for entry in unless_gone(std::fs::read_dir(&dir))?.into_iter().flatten() {
                let Some(entry) = unless_gone(entry)? else {
                    continue;
                };
                let Some(m) = unless_gone(entry.metadata())? else {
                    continue;
                };
                let path = entry.path();
                if m.is_dir() {
                    stack.push(path);
                } else if m.is_file() {
                    let rel = path
                        .strip_prefix(base)
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_else(|_| path.to_string_lossy().into_owned());
                    out.push(object_meta(rel, &m));
                }
            }
        }
        Ok(out)
    }

    fn read(&self, key: &str) -> Result<Vec<u8>> {
        let path = self.safe_join(key)?;
        std::fs::read(path).or_code(&codes::DEST_REQUEST_FAILED)
    }

    fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
        let path = self.safe_join(key)?;
        match std::fs::metadata(&path) {
            Ok(m) if m.is_file() => Ok(Some(object_meta(key.to_string(), &m))),
            Ok(_) => Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(anyhow::Error::surfaced(&codes::DEST_REQUEST_FAILED, e)),
        }
    }

    fn remove(&self, key: &str) -> Result<()> {
        absent_is_removed(std::fs::remove_file(self.safe_join(key)?))
            .or_code(&codes::DEST_REQUEST_FAILED)
    }

    fn r#move(&self, from: &str, to: &str) -> Result<()> {
        let src = self.safe_join(from)?;
        let dst = self.safe_join(to)?;
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent).or_code(&codes::DEST_REQUEST_FAILED)?;
        }
        rename_or_copy(&src, &dst, |a, b| std::fs::rename(a, b))
            .or_code(&codes::DEST_REQUEST_FAILED)
    }

    /// No upload of this store can be left unfinished.
    fn abort_unfinished_uploads(&self, _owned: &dyn Fn(&str) -> bool) -> Result<usize> {
        Ok(0)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{DestinationConfig, DestinationType};
    use crate::destination::local::{
        LocalDestination, is_staging_name, is_unlinked, lock_live, remove_staging, rename_or_copy,
        stage, staging_name, sweep_dead_staging, sweep_once, try_lock_exclusive, unless_gone,
        unlock,
    };
    use crate::destination::{Destination, WriteCommitProtocol, local};
    use std::io::Write;

    fn dest() -> LocalDestination {
        LocalDestination {
            base_path: ".".into(),
        }
    }

    /// ADR-0004: local temp-then-rename is Atomic.
    #[test]
    fn local_commit_protocol_is_atomic() {
        let caps = dest().capabilities();
        assert_eq!(caps.commit_protocol, WriteCommitProtocol::Atomic);
    }

    /// Writing the same key twice replaces the file; no orphaned artifact is left.
    #[test]
    fn local_idempotent_overwrite() {
        assert!(dest().capabilities().idempotent_overwrite);
    }

    /// Temp-then-rename means a killed write leaves nothing at the final key, so the local destination is retry-safe with no partial-write risk.
    #[test]
    fn local_retry_safe_no_partial_write_risk() {
        let caps = dest().capabilities();
        assert!(
            caps.retry_safe,
            "temp-then-rename is retry-safe (no artifact at the final key on failure)"
        );
        assert!(
            !caps.partial_write_risk,
            "rename is atomic on the same filesystem; no partial file at the final key"
        );
    }

    fn dest_at(base_path: &std::path::Path) -> LocalDestination {
        LocalDestination::new(&DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(base_path.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .unwrap()
    }

    fn source_file_with(bytes: &[u8]) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(bytes).unwrap();
        f.flush().unwrap();
        f
    }

    /// Writing into a nested key must auto-create every missing parent directory.
    #[test]
    fn write_auto_creates_nested_parent_directories() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let src = source_file_with(b"hello\n");

        dest.write(src.path(), "a/b/c/payload.csv").unwrap();

        let target = dir.path().join("a/b/c/payload.csv");
        assert!(target.exists(), "nested target must exist");
        assert_eq!(std::fs::read(&target).unwrap(), b"hello\n");
    }

    /// A part, a manifest and `_SUCCESS` are on the disk before the write returns, so progress recorded after it never outlives them.
    #[test]
    fn a_write_returns_after_the_disk_holds_the_file_and_its_name() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let src = source_file_with(b"rows\n");
        let steps = crate::durable::steps_of(|| {
            dest.write(src.path(), "t/part.parquet").unwrap();
        });
        let [made, bytes, name, names] = &steps[..] else {
            panic!("{steps:?}");
        };
        let sub = dir.path().join("t");
        assert_eq!(made, &("sync", dir.path().to_path_buf()));
        assert_eq!(bytes.0, "sync");
        assert!(is_staging_name(
            &bytes.1.file_name().unwrap().to_string_lossy()
        ));
        assert_eq!(name, &("rename", sub.join("part.parquet")));
        assert_eq!(names, &("sync", sub));
    }

    /// Writing twice to the same key must produce a deterministic final state (second payload wins).
    #[test]
    fn writing_same_key_twice_replaces_content_deterministically() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());

        let first = source_file_with(b"first run\n");
        dest.write(first.path(), "data.csv").unwrap();

        let second = source_file_with(b"second run\n");
        dest.write(second.path(), "data.csv").unwrap();

        let target = dir.path().join("data.csv");
        assert_eq!(
            std::fs::read(&target).unwrap(),
            b"second run\n",
            "second write must replace the first; no stale content"
        );
    }

    /// Writing into a read-only directory must fail fast with an Err, not panic and not silently succeed.
    #[cfg(unix)]
    #[test]
    fn write_to_readonly_directory_returns_error_not_panic() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let readonly = dir.path().join("readonly");
        std::fs::create_dir(&readonly).unwrap();
        let mut perms = std::fs::metadata(&readonly).unwrap().permissions();
        perms.set_mode(0o500);
        std::fs::set_permissions(&readonly, perms).unwrap();

        let dest = dest_at(&readonly);
        let src = source_file_with(b"data");

        let result = dest.write(src.path(), "out.csv");

        let mut restore = std::fs::metadata(&readonly).unwrap().permissions();
        restore.set_mode(0o700);
        let _ = std::fs::set_permissions(&readonly, restore);

        assert!(
            result.is_err(),
            "writing into a read-only directory must return Err, not succeed"
        );
    }

    /// When the resolved destination path refers to an existing *file* (not a directory), `create_dir_all` on its parent succeeds but `fs::copy` then fails.
    #[test]
    fn write_when_base_path_points_at_a_file_returns_error() {
        let f = tempfile::NamedTempFile::new().unwrap();
        let dest = dest_at(f.path());
        let src = source_file_with(b"data");

        let result = dest.write(src.path(), "nested/out.csv");
        assert!(
            result.is_err(),
            "writing under a file-typed base_path must fail cleanly"
        );
    }

    /// A missing source file is an Err, not a panic.
    #[test]
    fn write_with_nonexistent_source_returns_error() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());

        let missing = dir.path().join("does_not_exist.csv");
        let result = dest.write(&missing, "out.csv");
        assert!(result.is_err(), "missing source must surface as Err");
    }

    /// The `remote_key` may contain characters that are legal on POSIX file systems but unusual (spaces, unicode).
    #[test]
    fn write_preserves_unusual_but_legal_key_characters() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let src = source_file_with(b"payload");

        let key = "with space/🚀 αρχείο.csv";
        dest.write(src.path(), key).unwrap();

        assert!(
            dir.path().join(key).exists(),
            "unicode-and-space key must be preserved verbatim"
        );
    }

    /// A successful write must leave exactly the final file.
    #[test]
    fn write_leaves_no_temp_file_behind_on_success() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let src = source_file_with(b"full payload\n");

        dest.write(src.path(), "nested/part-000001.parquet")
            .unwrap();

        let parent = dir.path().join("nested");
        let entries: Vec<_> = std::fs::read_dir(&parent)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            entries,
            vec!["part-000001.parquet".to_string()],
            "only the final file may remain; no .tmp sibling"
        );
        assert_eq!(
            std::fs::read(parent.join("part-000001.parquet")).unwrap(),
            b"full payload\n"
        );
    }

    /// A failed write must leave nothing at the final key.
    #[test]
    fn failed_write_leaves_no_file_at_final_key() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());

        let missing = dir.path().join("vanished-source.csv");
        let result = dest.write(&missing, "out/data.csv");
        assert!(result.is_err());

        let parent = dir.path().join("out");
        assert!(
            !parent.join("data.csv").exists(),
            "no file at the final key"
        );
        let leftovers: Vec<_> = std::fs::read_dir(&parent)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            leftovers.is_empty(),
            "no temp artifact may survive a failed write: {leftovers:?}"
        );
    }

    /// A stale temp left by a crashed previous run must not poison the next attempt.
    #[test]
    fn stale_temp_from_crashed_run_does_not_affect_the_next_write() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let stale = dir.path().join(".data.csv.tmp");
        std::fs::write(&stale, b"truncated garb").unwrap();

        let src = source_file_with(b"clean payload\n");
        dest.write(src.path(), "data.csv").unwrap();

        assert_eq!(
            std::fs::read(dir.path().join("data.csv")).unwrap(),
            b"clean payload\n",
            "the write must land whatever a crashed predecessor left behind"
        );
        let temps: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert_eq!(
            temps,
            vec![".data.csv.tmp".to_string()],
            "a temp that is not a rivet staging name is never swept"
        );
    }

    /// A staging file whose writer is gone is swept before the first write into its directory.
    #[test]
    fn a_staging_file_nobody_holds_is_swept_before_the_first_write() {
        let dir = tempfile::tempdir().unwrap();
        let stale = dir.path().join(".part.parquet.4242-1a2b.0.lk.tmp");
        std::fs::write(&stale, b"truncated").unwrap();
        let dest = dest_at(dir.path());
        let src = source_file_with(b"payload\n");

        dest.write(src.path(), "data.csv").unwrap();

        assert!(!stale.exists(), "the dead writer's staging file is removed");
        assert_eq!(
            std::fs::read(dir.path().join("data.csv")).unwrap(),
            b"payload\n"
        );
    }

    /// A `.tmp` of the shape an older release staged, which held no lock, is never swept: its writer may be alive.
    #[test]
    fn a_staging_file_of_a_release_that_held_no_lock_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let older = dir.path().join(".part.parquet.4242-1a2b.0.tmp");
        std::fs::write(&older, b"in flight in an older release").unwrap();
        let dest = dest_at(dir.path());
        let src = source_file_with(b"payload\n");

        dest.write(src.path(), "data.csv").unwrap();

        assert_eq!(
            std::fs::read(&older).unwrap(),
            b"in flight in an older release"
        );
    }

    /// A staging file a live writer holds is never swept.
    #[test]
    fn a_staging_file_a_live_writer_holds_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join(".part.parquet.4242-1a2b.0.lk.tmp");
        std::fs::write(&held, b"in flight").unwrap();
        let holder = std::fs::File::open(&held).unwrap();
        assert!(try_lock_exclusive(&holder).unwrap());
        let dest = dest_at(dir.path());
        let src = source_file_with(b"payload\n");

        dest.write(src.path(), "data.csv").unwrap();

        assert_eq!(std::fs::read(&held).unwrap(), b"in flight");
        unlock(&holder);
    }

    /// Only a name [`staging_name`] could have produced is a staging file.
    #[test]
    fn only_a_rivet_staging_name_is_swept() {
        assert!(is_staging_name(&staging_name("manifest.json")));
        assert!(is_staging_name(".part.parquet.4242-1a2b.7.lk.tmp"));
        for other in [
            ".data.csv.tmp",
            "notes.tmp",
            ".a.b.tmp",
            ".x.4242-zz.0.tmp",
            ".x.pid-1a2b.0.tmp",
            "..4242-1a2b.0.tmp",
            ".x.4242-1a2b.0.tmp.bak",
            ".part.parquet.4242-1a2b.7.tmp",
            ".x.4242-1a2b.0.lk",
            ".x.4242-1a2b.0lk.tmp",
        ] {
            assert!(!is_staging_name(other), "{other}");
        }
    }

    /// A name of the staging shape that fails exactly one part of it is not a staging file.
    #[test]
    fn a_staging_name_that_fails_one_part_of_its_shape_is_not_swept() {
        assert!(is_staging_name(".f.4242-1a2b.0.lk.tmp"));
        for other in [
            "..4242-1a2b.0.lk.tmp",
            ".f.4242-1a2b..lk.tmp",
            ".f.4242-1a2b.x.lk.tmp",
            ".f.-1a2b.0.lk.tmp",
            ".f.pid-1a2b.0.lk.tmp",
            ".f.4242-.0.lk.tmp",
            ".f.4242-zz.0.lk.tmp",
            ".f.4242.0.lk.tmp",
        ] {
            assert!(!is_staging_name(other), "{other}");
        }
    }

    /// A directory is swept once per process: a staging file left after the first sweep survives the next call.
    #[test]
    fn a_directory_is_swept_only_on_its_first_write() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".part.parquet.4242-1a2b.0.lk.tmp"), b"dead").unwrap();

        sweep_once(dir.path());
        std::fs::write(
            dir.path().join(".part.parquet.4242-1a2b.1.lk.tmp"),
            b"dead later",
        )
        .unwrap();
        sweep_once(dir.path());

        let mut left: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(
            left,
            vec![".part.parquet.4242-1a2b.1.lk.tmp".to_string()],
            "the first call sweeps the directory and a later call does not sweep it again"
        );
    }

    /// A staging file that is already gone is removed without a warning; one that cannot be removed warns, naming it.
    #[test]
    fn remove_staging_is_silent_for_an_absent_file_and_warns_for_one_it_cannot_remove() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        let absent = dir.path().join(".gone.4242-1a2b.0.lk.tmp");
        let present = dir.path().join(".here.4242-1a2b.0.lk.tmp");
        let stuck = dir.path().join(".stuck.4242-1a2b.0.lk.tmp");
        std::fs::write(&present, b"x").unwrap();
        std::fs::create_dir(&stuck).unwrap();

        remove_staging(&absent);
        remove_staging(&present);
        remove_staging(&stuck);

        assert!(!present.exists());
        assert!(captured_warnings_mentioning(".gone.4242-1a2b.0.lk.tmp").is_empty());
        assert!(captured_warnings_mentioning(".here.4242-1a2b.0.lk.tmp").is_empty());
        assert_eq!(
            captured_warnings_mentioning(".stuck.4242-1a2b.0.lk.tmp").len(),
            1
        );
    }

    /// A lock is released by the explicit unlock while the descriptor that took it is still open.
    #[test]
    fn unlock_hands_the_lock_to_a_second_locker_while_the_first_descriptor_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".part.parquet.4242-1a2b.0.lk.tmp");
        std::fs::write(&path, b"x").unwrap();
        let holder = std::fs::File::open(&path).unwrap();
        let waiter = std::fs::File::open(&path).unwrap();
        assert!(try_lock_exclusive(&holder).unwrap());
        assert!(!try_lock_exclusive(&waiter).unwrap());

        unlock(&holder);

        assert!(try_lock_exclusive(&waiter).unwrap());
        drop(holder);
    }

    /// A file a sweep removed from its directory is unlinked; a file still named is not.
    #[cfg(unix)]
    #[test]
    fn is_unlinked_tells_a_removed_file_from_a_named_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".part.parquet.4242-1a2b.0.lk.tmp");
        std::fs::write(&path, b"x").unwrap();
        let file = std::fs::File::open(&path).unwrap();
        assert!(!is_unlinked(&file).unwrap());

        std::fs::remove_file(&path).unwrap();

        assert!(is_unlinked(&file).unwrap());
    }

    /// A staging file is live only when its writer got the lock and a sweep did not unlink it first.
    #[cfg(unix)]
    #[test]
    fn a_staging_file_is_live_only_when_locked_by_this_writer_and_still_named() {
        let dir = tempfile::tempdir().unwrap();
        let named = dir.path().join(".a.4242-1a2b.0.lk.tmp");
        let held = dir.path().join(".b.4242-1a2b.0.lk.tmp");
        let swept = dir.path().join(".c.4242-1a2b.0.lk.tmp");
        for p in [&named, &held, &swept] {
            std::fs::write(p, b"x").unwrap();
        }
        let live = std::fs::File::open(&named).unwrap();
        let other = std::fs::File::open(&held).unwrap();
        let blocked = std::fs::File::open(&held).unwrap();
        assert!(try_lock_exclusive(&other).unwrap());
        let unlinked = std::fs::File::open(&swept).unwrap();
        std::fs::remove_file(&swept).unwrap();

        assert!(lock_live(&live).unwrap());
        assert!(!lock_live(&blocked).unwrap());
        assert!(!lock_live(&unlinked).unwrap());
    }

    /// A staged copy holds its writer's lock until released, carries the source bytes, and is named as a staging file.
    #[test]
    fn stage_copies_the_source_under_a_held_lock() {
        let dir = tempfile::tempdir().unwrap();
        let src = source_file_with(b"payload\n");
        let target = dir.path().join("data.csv");

        let (tmp, held) = stage(src.path(), &target, "data.csv").unwrap();

        assert!(is_staging_name(&tmp.file_name().unwrap().to_string_lossy()));
        assert_eq!(std::fs::read(&tmp).unwrap(), b"payload\n");
        let probe = std::fs::File::open(&tmp).unwrap();
        assert!(!try_lock_exclusive(&probe).unwrap());
        unlock(&held);
        assert!(try_lock_exclusive(&probe).unwrap());
    }

    /// The staging name is unique per write, which is what makes concurrent writers into one prefix safe.
    #[test]
    fn two_writes_of_one_key_never_share_a_staging_name() {
        let a = staging_name("manifest.json");
        let b = staging_name("manifest.json");
        assert_ne!(
            a, b,
            "two stagings of the same key must not collide, or one writer unlinks the other's \
             file and the loser's rename fails with ENOENT — reported by the run as a non-fatal \
             manifest write failure while its data sits on the prefix unnamed by any manifest"
        );
        for n in [&a, &b] {
            assert!(
                n.starts_with(".manifest.json."),
                "still a recognisable sibling: {n}"
            );
            assert!(n.ends_with(".tmp"), "still sweepable: {n}");
        }
    }

    #[test]
    fn list_prefix_returns_files_with_relative_keys_and_sizes() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        std::fs::write(dir.path().join("a.txt"), b"abc").unwrap();
        std::fs::create_dir_all(dir.path().join("nested/sub")).unwrap();
        std::fs::write(dir.path().join("nested/b.txt"), b"hello").unwrap();
        std::fs::write(dir.path().join("nested/sub/c.bin"), b"\0\0\0\0").unwrap();

        let mut listed = dest.list_prefix("").unwrap();
        listed.sort_by(|x, y| x.key.cmp(&y.key));
        let names: Vec<_> = listed.iter().map(|m| m.key.clone()).collect();
        assert_eq!(
            names,
            vec![
                "a.txt".to_string(),
                "nested/b.txt".to_string(),
                "nested/sub/c.bin".to_string(),
            ]
        );
        let sizes: Vec<_> = listed.iter().map(|m| m.size_bytes).collect();
        assert_eq!(sizes, vec![3u64, 5u64, 4u64]);
    }

    #[test]
    fn list_prefix_scopes_to_subdirectory() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        std::fs::write(dir.path().join("top.txt"), b"x").unwrap();
        std::fs::create_dir_all(dir.path().join("only_me")).unwrap();
        std::fs::write(dir.path().join("only_me/a.parquet"), b"yy").unwrap();
        std::fs::write(dir.path().join("only_me/b.parquet"), b"zzz").unwrap();

        let listed = dest.list_prefix("only_me").unwrap();
        let names: std::collections::HashSet<_> = listed.iter().map(|m| m.key.clone()).collect();
        assert_eq!(
            names,
            ["only_me/a.parquet", "only_me/b.parquet"]
                .iter()
                .map(|s| s.to_string())
                .collect()
        );
    }

    /// Files and directories that come and go while the prefix is listed fail no listing and hide no file that stays.
    #[test]
    fn list_prefix_beside_removals_and_renames_lists_what_stays() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let stays: Vec<String> = (0..50).map(|i| format!("part-{i}.parquet")).collect();
        for name in &stays {
            std::fs::write(dir.path().join(name), b"PAR1").unwrap();
        }
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    for i in 0..50 {
                        let staged = dir.path().join(format!("gone-{i}.tmp"));
                        std::fs::write(&staged, b"x").unwrap();
                        let landed = dir.path().join(format!("gone-{i}"));
                        std::fs::rename(&staged, &landed).unwrap();
                        std::fs::remove_file(&landed).unwrap();
                        let sub = dir.path().join(format!("sub-{i}"));
                        std::fs::create_dir(&sub).unwrap();
                        std::fs::remove_dir(&sub).unwrap();
                    }
                }
            });
            let listed: Vec<_> = (0..500).map(|_| dest.list_prefix("")).collect();
            done.store(true, Ordering::Relaxed);
            for listing in listed {
                let keys: Vec<String> = listing.unwrap().into_iter().map(|m| m.key).collect();
                assert!(stays.iter().all(|name| keys.contains(name)), "{keys:?}");
            }
        });
    }

    /// Only an absent entry is passed over: a listing that is refused stays refused.
    #[test]
    fn only_a_missing_entry_is_gone() {
        use std::io::{Error, ErrorKind};
        let of = |kind: ErrorKind| unless_gone::<()>(Err(Error::from(kind)));
        assert!(matches!(of(ErrorKind::NotFound), Ok(None)));
        let refused = of(ErrorKind::PermissionDenied).unwrap_err();
        let kind = refused.downcast_ref::<Error>().map(Error::kind);
        assert_eq!(kind, Some(ErrorKind::PermissionDenied));
        assert!(matches!(unless_gone(Ok(7)), Ok(Some(7))));
    }

    /// Two runs that sweep one directory at once warn about no file the other one removed.
    #[test]
    fn two_sweeps_of_one_directory_warn_about_nothing() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        for i in 0..300 {
            let name = staging_name(&format!("two-sweeps-{i}.parquet"));
            std::fs::write(dir.path().join(name), b"x").unwrap();
        }
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| sweep_dead_staging(dir.path()));
            }
        });
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        let warned = captured_warnings_mentioning("two-sweeps-");
        assert!(warned.is_empty(), "{warned:?}");
    }

    #[test]
    fn list_prefix_missing_returns_empty_not_error() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let listed = dest.list_prefix("does_not_exist").unwrap();
        assert!(listed.is_empty());
    }

    #[test]
    fn read_round_trips_bytes_verbatim() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let payload: &[u8] = b"manifest body goes here\n";
        std::fs::write(dir.path().join("manifest.json"), payload).unwrap();
        let got = dest.read("manifest.json").unwrap();
        assert_eq!(got, payload);
    }

    #[test]
    fn head_returns_some_for_existing_file_with_correct_size() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        std::fs::write(dir.path().join("part-000001.parquet"), [42u8; 1234]).unwrap();
        let m = dest.head("part-000001.parquet").unwrap().unwrap();
        assert_eq!(m.key, "part-000001.parquet");
        assert_eq!(m.size_bytes, 1234);
    }

    /// A file tells when it was put in its place, whatever older write time it carries, and a newer write time counts.
    #[test]
    fn a_file_changed_when_it_was_placed_or_written_whichever_is_later() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let file = std::fs::File::create(dir.path().join("p")).unwrap();
        let placed = file.metadata().unwrap().modified().unwrap();
        let hour = std::time::Duration::from_secs(3600);
        let changed = || {
            let told = dest.head("p").unwrap().unwrap().changed_at;
            assert_eq!(dest.list_prefix("").unwrap()[0].changed_at, told);
            told.unwrap()
        };
        file.set_modified(placed + hour).unwrap();
        assert_eq!(changed(), placed + hour);
        file.set_modified(placed - hour).unwrap();
        assert_eq!(changed() >= placed, cfg!(unix));
    }

    #[test]
    fn remove_deletes_the_key_and_an_absent_key_is_ok() {
        use std::io::{Error, ErrorKind};
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        std::fs::write(dir.path().join("_SUCCESS"), b"x").unwrap();
        dest.remove("_SUCCESS").unwrap();
        assert!(!dir.path().join("_SUCCESS").exists());
        dest.remove("_SUCCESS").unwrap();
        assert!(local::absent_is_removed(Err(Error::from(ErrorKind::PermissionDenied))).is_err());
    }

    #[test]
    fn head_returns_none_for_absent_file_not_error() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        assert!(dest.head("missing.txt").unwrap().is_none());
    }

    #[test]
    fn head_returns_none_for_directory_not_file() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        std::fs::create_dir_all(dir.path().join("subdir")).unwrap();
        assert!(dest.head("subdir").unwrap().is_none());
    }

    #[test]
    fn read_returns_err_on_missing_key() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        assert!(dest.read("nope.json").is_err());
    }

    #[test]
    fn move_relocates_file_and_creates_parent_directories() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        std::fs::write(dir.path().join("part-000001.parquet"), b"payload").unwrap();

        dest.r#move(
            "part-000001.parquet",
            "_quarantine/run_xyz/part-000001.parquet",
        )
        .unwrap();

        assert!(!dir.path().join("part-000001.parquet").exists());
        let body = std::fs::read(
            dir.path()
                .join("_quarantine")
                .join("run_xyz")
                .join("part-000001.parquet"),
        )
        .unwrap();
        assert_eq!(body, b"payload");
    }

    #[test]
    fn move_returns_err_on_missing_source() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        let result = dest.r#move("absent.parquet", "_quarantine/r/absent.parquet");
        assert!(
            result.is_err(),
            "moving a non-existent file must surface as Err so the caller logs it"
        );
    }

    #[test]
    fn move_overwrites_existing_destination_object() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());
        std::fs::write(dir.path().join("a"), b"new").unwrap();
        std::fs::create_dir_all(dir.path().join("_quarantine/r")).unwrap();
        std::fs::write(dir.path().join("_quarantine/r/a"), b"old").unwrap();

        dest.r#move("a", "_quarantine/r/a").unwrap();
        assert!(!dir.path().join("a").exists());
        let body = std::fs::read(dir.path().join("_quarantine/r/a")).unwrap();
        assert_eq!(body, b"new", "rename overwrites target");
    }

    /// A cross-device rename error falls back to copy then remove, leaving the bytes at the destination only.
    #[test]
    fn cross_device_rename_falls_back_to_copy_then_remove() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = (dir.path().join("src"), dir.path().join("dst"));
        std::fs::write(&src, b"payload").unwrap();

        rename_or_copy(&src, &dst, |_, _| {
            Err(std::io::Error::from_raw_os_error(libc::EXDEV))
        })
        .unwrap();

        assert_eq!(std::fs::read(&dst).unwrap(), b"payload");
        assert!(!src.exists(), "the source is removed after the copy");
    }

    /// A rename error other than a cross-device one is returned as it came, with no copy made.
    #[test]
    fn non_cross_device_rename_error_is_returned_without_a_copy() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = (dir.path().join("src"), dir.path().join("dst"));
        std::fs::write(&src, b"payload").unwrap();

        let err = rename_or_copy(&src, &dst, |_, _| {
            Err(std::io::Error::from_raw_os_error(libc::EACCES))
        })
        .unwrap_err();

        assert_eq!(err.raw_os_error(), Some(libc::EACCES));
        assert!(src.exists(), "the source is untouched");
        assert!(
            !dst.exists(),
            "no copy is made for a non cross-device error"
        );
    }

    /// SEC-RED V14: `remote_key` is joined onto `base_path` via `Path::join` with no traversal containment, so a key containing `../` (or an absolute path) escapes the destination directory and lets an attacker-influenced key write/move/read arbitrary files on the host.
    #[test]
    fn sec_local_write_rejects_traversal_key() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("base");
        std::fs::create_dir_all(&base).unwrap();
        let dest = dest_at(&base);

        let escaped_rel = dir.path().join("escape.parquet");
        let src = source_file_with(b"pwned-relative");
        let result = dest.write(src.path(), "../escape.parquet");
        assert!(
            result.is_err(),
            "write must REFUSE a `../` traversal key (V14), got Ok"
        );
        assert!(
            !escaped_rel.exists(),
            "write must NOT create a file outside base_path: {}",
            escaped_rel.display()
        );

        let escaped_abs = dir.path().join("abs-escape.parquet");
        let abs_key = escaped_abs.to_string_lossy().into_owned();
        let src_abs = source_file_with(b"pwned-absolute");
        let result_abs = dest.write(src_abs.path(), &abs_key);
        assert!(
            result_abs.is_err(),
            "write must REFUSE an absolute key that escapes base_path (V14), got Ok"
        );
        assert!(
            !escaped_abs.exists(),
            "write must NOT create a file at an absolute escaped path: {}",
            escaped_abs.display()
        );

        let secret = dir.path().join("secret.txt");
        std::fs::write(&secret, b"top-secret").unwrap();
        let read_res = dest.read("../secret.txt");
        assert!(
            read_res.is_err(),
            "read must REFUSE a `../` traversal key (V14); leaking host files"
        );

        std::fs::write(base.join("inside.parquet"), b"payload").unwrap();
        let move_escaped = dir.path().join("moved-out.parquet");
        let move_res = dest.r#move("inside.parquet", "../moved-out.parquet");
        assert!(
            move_res.is_err(),
            "r#move must REFUSE a `../` traversal destination key (V14), got Ok"
        );
        assert!(
            !move_escaped.exists(),
            "r#move must NOT relocate a file outside base_path: {}",
            move_escaped.display()
        );
    }

    /// V14: a `..` buried mid-path (not just a leading one) and a NUL byte are equally refused.
    #[test]
    fn sec_local_rejects_buried_traversal_and_nul_keys() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("base");
        std::fs::create_dir_all(&base).unwrap();
        let dest = dest_at(&base);
        let src = source_file_with(b"x");

        assert!(
            dest.write(src.path(), "ok/../../escape.parquet").is_err(),
            "a `..` component anywhere in the key must be refused"
        );
        assert!(
            dest.write(src.path(), "bad\0name.parquet").is_err(),
            "a NUL byte in the key must be refused"
        );
        dest.write(src.path(), "ver..1/data.parquet").unwrap();
        assert!(base.join("ver..1/data.parquet").exists());
    }

    /// V16 (CWE-367): the deterministic staging temp is created with `O_EXCL`.
    #[cfg(unix)]
    #[test]
    fn sec_write_does_not_follow_symlink_at_staging_temp() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dest_at(dir.path());

        let victim = dir.path().join("victim.txt");
        std::fs::write(&victim, b"original").unwrap();

        let planted = dir.path().join(".data.csv.tmp");
        std::os::unix::fs::symlink(&victim, &planted).unwrap();

        let src = source_file_with(b"clean payload\n");
        dest.write(src.path(), "data.csv").unwrap();

        assert_eq!(
            std::fs::read(&victim).unwrap(),
            b"original",
            "no staged write may follow a planted symlink into the victim"
        );
        assert_eq!(
            std::fs::read(dir.path().join("data.csv")).unwrap(),
            b"clean payload\n",
            "the real key still gets the payload via a fresh regular temp"
        );
        assert!(
            dir.path()
                .join("data.csv")
                .symlink_metadata()
                .unwrap()
                .file_type()
                .is_file(),
            "the final key is a regular file, never a link"
        );
    }

    /// Pins the shipped OPT-6 temp-then-rename contract that ADR-0004 + semantics.md document.
    #[test]
    fn local_is_retry_safe_with_no_partial_write() {
        let caps = dest().capabilities();
        assert!(caps.retry_safe, "local temp-then-rename must be retry_safe");
        assert!(
            !caps.partial_write_risk,
            "local temp-then-rename must have no partial_write_risk"
        );
    }
}

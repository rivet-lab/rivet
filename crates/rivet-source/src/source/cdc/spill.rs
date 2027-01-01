//! Spilling a buffered transaction to disk — the frame, shared by both encodings.

use crate::error::codes;
use crate::scalar::{to_u64, to_usize};
use anyhow::OrCode as _;
use std::io::{BufReader, BufWriter, Read, Seek, Write};
use std::path::PathBuf;
use std::sync::Arc;

use crate::error::Result;
use crate::source::cdc::value::{RivetValue, WireLabels};
use crate::source::cdc::{ChangeEvent, ChangeOp, Position};

/// A length-prefixed record log in a temp file, deleted when dropped.
#[derive(Debug)]
pub(crate) struct SpillFile {
    /// `None` once [`SpillFile::into_reader`] has handed the file over.
    path: Option<PathBuf>,
    writer: Option<BufWriter<std::fs::File>>,
    records: usize,
    bytes: u64,
}

/// This process's spill identity: `{pid}-{startup-hex}`.
fn process_token() -> &'static str {
    static TOKEN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    TOKEN.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| u64::from(d.subsec_nanos()) ^ (d.as_secs() << 20))
            .unwrap_or(0);
        format!("{}-{nanos:x}", std::process::id())
    })
}

/// The pid a spill file's name carries, if it is one of ours.
pub(crate) fn spill_file_pid(name: &str) -> Option<u32> {
    let core = name.strip_prefix("rivet-spill-")?.strip_suffix(".bin")?;
    let (rest, last) = core.rsplit_once('-')?;
    if let Some((_, pid)) = rest.rsplit_once('-')
        && let Ok(p) = pid.parse()
    {
        return Some(p);
    }
    last.parse().ok()
}

/// Remove spill files left behind by a process that is no longer running.
pub(crate) fn sweep_dead_spills_now(dir: &std::path::Path) {
    sweep_dead_spills(dir, pid_is_alive);
}

pub(crate) fn sweep_dead_spills(dir: &std::path::Path, is_alive: impl Fn(u32) -> bool) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let path = e.path();
        let Some(pid) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(spill_file_pid)
        else {
            continue;
        };
        let _ = pid;
        if spill_is_held(&path, &is_alive, pid) {
            continue;
        }
        match std::fs::remove_file(&path) {
            Ok(()) => {
                log::info!(target: "rivet::source::cdc::spill", "cdc spill: removed an orphan left by pid {pid}")
            }
            Err(err) => {
                log::debug!(target: "rivet::source::cdc::spill", "cdc spill: could not remove {}: {err}", path.display())
            }
        }
    }
}

/// Is this spill file still OWNED — i.e.
fn spill_is_held(path: &std::path::Path, is_alive: &impl Fn(u32) -> bool, pid: u32) -> bool {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd as _;
        match std::fs::OpenOptions::new().read(true).open(path) {
            Ok(f) => {
                #[expect(
                    unsafe_code,
                    reason = "the spill's liveness signal is a non-blocking flock probe"
                )]
                // SAFETY: `f` owns the open descriptor for the whole call.
                let rc = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
                rc != 0
            }
            Err(_) => {
                let _ = (is_alive, pid);
                true
            }
        }
    }
    #[cfg(not(unix))]
    {
        is_alive(pid)
    }
}

/// Whether a local process is running.
fn pid_is_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        let Ok(pid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        #[expect(unsafe_code, reason = "kill with signal 0 is the pid liveness probe")]
        // SAFETY: signal 0 only probes the pid and takes no pointer.
        let rc = unsafe { libc::kill(pid, 0) };
        rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

/// The spill directory's filesystem refused `flock`, the sweep's liveness signal.
fn flock_refusal(path: &std::path::Path, err: std::io::Error) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_SPILL_UNLOCKABLE,
        format!(
            "cdc spill: this filesystem refused flock on {} ({err}) — the lock is \
             the crash-liveness signal spills depend on. Point RIVET_CDC_SPILL_DIR \
             at a local filesystem (flock-capable), or raise the rollover memory \
             cap so this transaction stays in memory.",
            path.display()
        ),
    )
}

/// The checksum a record is written with: its bytes and its place in the log.
fn record_sum(place: usize, record: &[u8]) -> Result<[u8; 8]> {
    let place = u64::try_from(place).or_code(&codes::INTERNAL_SOURCE_INVARIANT)?;
    Ok(xxhash_rust::xxh3::xxh3_64_with_seed(record, place).to_be_bytes())
}

/// No spill log could be made in `dir`.
fn create_refusal(dir: &std::path::Path, err: std::io::Error) -> anyhow::Error {
    crate::error::coded_io(
        crate::error::codes::SOURCE_CDC_SPILL_UNWRITABLE,
        format!(
            "cdc spill: cannot create a log in `{}`: {err}. Point RIVET_CDC_SPILL_DIR at a \
             directory this user may write, or unset it to spill beside the checkpoint",
            dir.display()
        ),
        err,
    )
}

/// The spill log could not take another record.
fn write_refusal(err: std::io::Error) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_SPILL_UNWRITABLE,
        format!("cdc spill: writing a change to the log: {err}"),
    )
}

/// The spill log could not be flushed to disk before being read back.
fn flush_refusal(err: std::io::Error) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_SPILL_UNWRITABLE,
        format!("cdc spill: flushing the log before reading it back: {err}"),
    )
}

impl SpillFile {
    /// Create one in `dir`, named for the caller so a leaked file says who left it.
    pub(crate) fn create(dir: &std::path::Path, label: &str) -> Result<Self> {
        std::fs::create_dir_all(dir).map_err(|e| create_refusal(dir, e))?;
        {
            static SWEPT: std::sync::Mutex<Option<std::collections::BTreeSet<PathBuf>>> =
                std::sync::Mutex::new(None);
            let mut seen = SWEPT
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if seen
                .get_or_insert_with(Default::default)
                .insert(dir.to_path_buf())
            {
                sweep_dead_spills(dir, pid_is_alive);
            }
        }
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = dir.join(format!("rivet-spill-{label}-{seq}-{}.bin", process_token()));
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options.open(&path).map_err(|e| create_refusal(dir, e))?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd as _;
            #[expect(
                unsafe_code,
                reason = "the spill's liveness signal is a non-blocking flock"
            )]
            // SAFETY: `file` owns the open descriptor for the whole call.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc != 0 {
                return Err(flock_refusal(&path, std::io::Error::last_os_error()));
            }
        }
        Ok(Self {
            path: Some(path),
            writer: Some(BufWriter::new(file)),
            records: 0,
            bytes: 0,
        })
    }

    /// Append one record.
    pub(crate) fn push(&mut self, record: &[u8]) -> Result<()> {
        let len = u32::try_from(record.len()).map_err(|_too_large| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SPILL,
                format!(
                    "cdc spill: a single record is {} bytes, past the 4 GiB frame limit",
                    record.len()
                ),
            )
        })?;
        let w = self.writer.as_mut().ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SPILL,
                "cdc spill: pushed after the log was sealed".to_string(),
            )
        })?;
        let sum = record_sum(self.records, record)?;
        w.write_all(&len.to_be_bytes())
            .and_then(|()| w.write_all(&sum))
            .and_then(|()| w.write_all(record))
            .map_err(write_refusal)?;
        self.records += 1;
        self.bytes += 12 + u64::from(len);
        Ok(())
    }

    pub(crate) fn len(&self) -> usize {
        self.records
    }

    /// On-disk footprint — what the memory cap traded away, so a caller can say so.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Seal the log and hand back a STREAMING reader over it.
    pub(crate) fn into_reader(mut self) -> Result<SpillReader> {
        let Some(w) = self.writer.take() else {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SPILL,
                "cdc spill: sealed twice"
            );
        };
        let mut file = w.into_inner().map_err(|e| flush_refusal(e.into_error()))?;
        file.flush().or_code(&codes::SOURCE_CDC_SPILL_UNWRITABLE)?;
        file.rewind().or_code(&codes::SOURCE_CDC_SPILL_UNWRITABLE)?;
        Ok(SpillReader {
            path: self.path.take(),
            reader: BufReader::new(file),
            read: 0,
            total: self.records,
        })
    }

    /// Read every record back into memory, in order — TESTS only.
    #[cfg(test)]
    pub(crate) fn drain(self) -> Result<Vec<Vec<u8>>> {
        let mut r = self.into_reader()?;
        let mut out = Vec::with_capacity(r.len());
        for _ in 0..r.len() {
            out.push(r.next_record().expect("len() promises this record")?);
        }
        assert!(
            r.next_record().is_none(),
            "the reader must be DONE after len() records — more means the count \
             and the file disagree"
        );
        Ok(out)
    }
}

/// One-pass reader over a sealed [`SpillFile`], deleting the file when dropped.
pub(crate) struct SpillReader {
    path: Option<PathBuf>,
    reader: BufReader<std::fs::File>,
    read: usize,
    total: usize,
}

impl SpillReader {
    /// How many records the log holds in total — the transaction's tail length, which is what tells the caller WHICH record carries the commit flag.
    pub(crate) fn len(&self) -> usize {
        self.total
    }

    /// Records not yet handed out.
    pub(crate) fn remaining(&self) -> usize {
        self.total - self.read
    }

    /// The next record, or `None` once all `len()` of them have been read.
    pub(crate) fn next_record(&mut self) -> Option<Result<Vec<u8>>> {
        if self.read >= self.total {
            return None;
        }
        let i = self.read;
        self.read += 1;
        Some(self.read_one(i))
    }

    fn read_one(&mut self, i: usize) -> Result<Vec<u8>> {
        let mut len = [0u8; 4];
        let mut sum = [0u8; 8];
        let prefix = self.reader.read_exact(&mut len);
        prefix
            .and_then(|()| self.reader.read_exact(&mut sum))
            .map_err(|e| {
                anyhow::Error::new(crate::error::CodedError::new(
                    crate::error::codes::INTERNAL_SPILL,
                    format!(
                        "cdc spill: record {i} of {} has no length prefix — the log is \
                 truncated, and a torn transaction is worse than none: {e}",
                        self.total
                    ),
                ))
            })?;
        let len = to_usize(u32::from_be_bytes(len));
        let mut buf = Vec::with_capacity(len.min(1 << 20));
        let got = std::io::Read::take(&mut self.reader, to_u64(len))
            .read_to_end(&mut buf)
            .map_err(|e| {
                anyhow::Error::new(crate::error::CodedError::new(
                    crate::error::codes::INTERNAL_SPILL,
                    format!(
                        "cdc spill: record {i} of {} declares {len} bytes the log does not \
                     hold — truncated: {e}",
                        self.total
                    ),
                ))
            })?;
        if got != len {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SPILL,
                "cdc spill: record {i} of {} declares {len} bytes the log does not \
                 hold — truncated at {got}",
                self.total
            );
        }
        if record_sum(i, &buf)? != sum {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SPILL,
                "cdc spill: record {i} of {} is not the one that was written (its checksum \
                 differs) — the disk changed it, so nothing of this transaction is delivered. \
                 Run again: the transaction is read from the source once more. If it repeats, \
                 point RIVET_CDC_SPILL_DIR at another disk.",
                self.total
            );
        }
        Ok(buf)
    }
}

impl Drop for SpillReader {
    fn drop(&mut self) {
        if let Some(p) = self.path.take() {
            crate::error::best_effort("removing a spill file", std::fs::remove_file(p));
        }
    }
}

impl Drop for SpillFile {
    /// Best effort: a leaked spill file is a disk-space problem, and failing a run in `Drop` over one would turn a tidy-up into an outage.
    fn drop(&mut self) {
        self.writer.take();
        if let Some(p) = self.path.take() {
            crate::error::best_effort("removing a spill file", std::fs::remove_file(p));
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::cdc::spill::{
        Cur, SpillFile, encode_event, get_value, pid_is_alive, spill_file_pid, sweep_dead_spills,
        sweep_dead_spills_now, tag,
    };
    use std::io::BufWriter;
    use std::path::PathBuf;

    fn dir() -> tempfile::TempDir {
        tempfile::tempdir().expect("spill dir")
    }

    /// A spill holds source rows, so only its owner may read it.
    #[cfg(unix)]
    #[test]
    fn a_spill_file_is_private_to_its_owner() {
        use std::os::unix::fs::PermissionsExt as _;
        let d = dir();
        let _spill = SpillFile::create(d.path(), "t").unwrap();
        let file = std::fs::read_dir(d.path()).unwrap().next().unwrap();
        let mode = file.unwrap().metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    /// A byte changed anywhere in the file, or two records of one length changed places, is refused and never handed out as a row.
    #[test]
    fn a_record_the_disk_changed_is_refused() {
        let d = dir();
        let written = [b"first".to_vec(), b"other".to_vec()];
        let frame = 12 + 5;
        for damage in (0..2 * frame).map(Some).chain([None]) {
            let mut s = SpillFile::create(d.path(), "bits").expect("create");
            for r in &written {
                s.push(r).expect("push");
            }
            let path = s.path.clone().unwrap();
            let mut reader = s.into_reader().expect("seal");
            let mut bytes = std::fs::read(&path).unwrap();
            match damage {
                Some(at) => bytes[at] ^= 1,
                None => bytes.rotate_left(frame),
            }
            std::fs::write(&path, bytes).unwrap();
            let read: Vec<_> = std::iter::from_fn(|| reader.next_record()).collect();
            assert!(
                read.iter().any(Result::is_err),
                "damage {damage:?} went unseen"
            );
            for (got, want) in read.iter().zip(&written).take_while(|(g, _)| g.is_ok()) {
                assert_eq!(got.as_ref().unwrap(), want, "damage {damage:?}");
            }
        }
    }

    /// Records come back in ORDER and byte-identical.
    #[test]
    fn records_round_trip_in_the_order_they_were_written() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "order").expect("create");
        let written: Vec<Vec<u8>> = vec![b"a".to_vec(), b"bbbb".to_vec(), b"cc".to_vec()];
        for r in &written {
            s.push(r).expect("push");
        }
        assert_eq!(s.len(), 3);
        assert_eq!(s.bytes(), (12 + 1) + (12 + 4) + (12 + 2));
        assert_eq!(s.drain().expect("drain"), written);
    }

    /// An EMPTY record is a record — not a terminator, not a skip.
    #[test]
    fn an_empty_record_survives_the_round_trip() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "empty").expect("create");
        for r in [b"x".as_slice(), b"".as_slice(), b"y".as_slice()] {
            s.push(r).expect("push");
        }
        assert_eq!(
            s.drain().expect("drain"),
            vec![b"x".to_vec(), Vec::new(), b"y".to_vec()],
            "a zero-length record must round-trip as one; treating it as an end \
             marker silently truncates the transaction at the first NULL-ish row"
        );
    }

    /// Binary content is not text: NULs and invalid UTF-8 pass through untouched.
    #[test]
    fn arbitrary_bytes_pass_through_unchanged() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "bin").expect("create");
        let nasty = vec![0u8, 0xff, b'\n', 0x00, 0xc3, 0x28, 4, 0, 0, 0];
        s.push(&nasty).expect("push");
        assert_eq!(s.drain().expect("drain"), vec![nasty]);
    }

    /// A large record crosses the buffered-writer boundary rather than sitting inside one buffer.
    #[test]
    fn a_record_larger_than_the_write_buffer_round_trips() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "big").expect("create");
        let big: Vec<u8> = (0..200_000u32)
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect();
        s.push(b"before").expect("push");
        s.push(&big).expect("push");
        s.push(b"after").expect("push");
        let back = s.drain().expect("drain");
        assert_eq!(back.len(), 3);
        assert_eq!(back[1], big, "a multi-buffer record must survive intact");
        assert_eq!(
            back[2],
            b"after".to_vec(),
            "and the record AFTER it must too"
        );
    }

    /// The file is GONE once the spill is dropped.
    #[test]
    fn the_file_does_not_outlive_the_spill() {
        let d = dir();
        let path = {
            let mut s = SpillFile::create(d.path(), "cleanup").expect("create");
            s.push(b"payload").expect("push");
            s.path
                .clone()
                .expect("the file is still owned by the spill")
        };
        assert!(
            !path.exists(),
            "the spill file outlived its owner at {}",
            path.display()
        );

        let spill_then_panic = || {
            let mut s = SpillFile::create(d.path(), "panicky").expect("create");
            s.push(b"payload").expect("push");
            let p = s.path.clone().expect("owned");
            std::panic::panic_any(p);
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "the test catches the panic it provokes"
        )]
        let caught = std::panic::catch_unwind(spill_then_panic);
        let path = caught.expect_err("the closure panics on purpose");
        let path = path.downcast::<PathBuf>().expect("the path rode the panic");
        assert!(!path.exists(), "a panic must not leak a spill file");
    }

    /// A truncated log is an ERROR, never a short read.
    #[test]
    fn a_truncated_log_is_refused_rather_than_partially_read() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "torn").expect("create");
        s.push(b"one").expect("push");
        s.push(b"two").expect("push");
        let path = s.path.clone().expect("owned");
        s.writer.take();
        let full = std::fs::read(&path).expect("read the log");
        std::fs::write(&path, &full[..full.len() - 2]).expect("truncate");
        let mut torn = SpillFile::create(d.path(), "torn2").expect("create");
        torn.records = s.records;
        let torn_path = torn.path.clone().expect("owned");
        std::fs::copy(&path, &torn_path).expect("stage the torn log");
        torn.writer = Some(BufWriter::new(
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&torn_path)
                .expect("reopen"),
        ));
        let err = torn.drain().expect_err("a truncated log must ERROR");
        let text = format!("{err:#}");
        assert!(
            text.contains("truncated"),
            "the error must name the cause — a short read here is a torn \
             transaction, and the caller has to know that is what happened: {text}"
        );
    }

    /// Two spills open at once never share a path.
    #[test]
    fn two_spills_in_one_process_do_not_share_a_file() {
        let d = dir();
        let mut a = SpillFile::create(d.path(), "pg-tx").expect("a");
        let mut b = SpillFile::create(d.path(), "pg-tx").expect("b");
        assert_ne!(
            a.path, b.path,
            "same label, same pid — the names must differ"
        );
        a.push(b"aaa").expect("push a");
        b.push(b"bbbb").expect("push b");
        assert_eq!(a.drain().expect("drain a"), vec![b"aaa".to_vec()]);
        assert_eq!(b.drain().expect("drain b"), vec![b"bbbb".to_vec()]);
    }

    /// The sweep still finds the pid after the counter was added to the name.
    #[test]
    fn a_counted_spill_name_still_yields_the_writer_pid() {
        let d = dir();
        let s = SpillFile::create(d.path(), "mssql-batch").expect("create");
        let name = s
            .path
            .as_ref()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .expect("named")
            .to_string();
        assert_eq!(
            spill_file_pid(&name),
            Some(std::process::id()),
            "the pid must stay the LAST field, or the sweep stops recognising \
             rivet's own files and every orphan lives forever: {name}"
        );
    }

    /// `create` REFUSES an existing path — it must never truncate whoever owns the inode.
    #[test]
    fn create_refuses_an_existing_path_rather_than_truncating_it() {
        let d = dir();
        for _ in 0..50 {
            let probe = SpillFile::create(d.path(), "collide").expect("probe");
            let probe_name = probe
                .path
                .as_ref()
                .and_then(|p| p.file_name())
                .and_then(|n| n.to_str())
                .expect("named")
                .to_string();
            let (head, tail) = probe_name.split_once("collide-").expect("label");
            let (seq, rest) = tail.split_once('-').expect("seq");
            let next: u64 = seq.parse::<u64>().expect("numeric") + 1;
            let victim = d.path().join(format!("{head}collide-{next}-{rest}"));
            std::fs::write(&victim, b"someone else's bytes").expect("plant");

            match SpillFile::create(d.path(), "collide") {
                Err(err) => {
                    assert!(
                        err.downcast_ref::<std::io::Error>()
                            .is_some_and(|e| e.kind() == std::io::ErrorKind::AlreadyExists),
                        "the refusal must be the collision, got: {err:#}"
                    );
                    assert_eq!(
                        std::fs::read(&victim).expect("re-read"),
                        b"someone else's bytes",
                        "the existing inode must be untouched — truncating it was \
                         the loss"
                    );
                    return;
                }
                Ok(second) => {
                    drop(second);
                    let _ = std::fs::remove_file(&victim);
                }
            }
        }
        panic!("50 predictions raced away — the fixture never landed");
    }

    /// An UNLOCKED spill is collected; a LOCKED one is spared; a foreign file is untouched.
    #[cfg(unix)]
    #[test]
    fn a_sweep_collects_unlocked_spills_and_spares_locked_ones() {
        let d = dir();
        let token = "9999-cafef00d";
        let live = d.path().join(format!("rivet-spill-pg-tx-0-{token}.bin"));
        let dead = d
            .path()
            .join(format!("rivet-spill-mssql-batch-1-{token}.bin"));
        let foreign = d.path().join("some-other-tool.bin");
        for f in [&live, &dead, &foreign] {
            std::fs::write(f, b"x").expect("stage");
        }
        let holder = std::fs::OpenOptions::new()
            .read(true)
            .open(&live)
            .expect("open the live file");
        assert_eq!(
            holder.try_lock().ok(),
            Some(()),
            "the fixture must actually HOLD the lock, or the spare arm is vacuous"
        );

        sweep_dead_spills(d.path(), |_| false);
        assert!(
            live.exists(),
            "a spill whose lock is HELD has a live owner in some pid namespace — \
             deleting it mid-append tears the transaction it holds"
        );
        assert!(
            !dead.exists(),
            "a spill nobody holds is an orphan: the kernel released its lock at \
             the owner's death, whatever pid number the name carries"
        );
        assert!(
            foreign.exists(),
            "a file rivet did not name is not rivet's to delete"
        );
        drop(holder);
    }

    /// Off unix the fallback is the injected pid probe, sparing on doubt.
    #[test]
    fn regenerate_spill_fuzz_seeds() {
        if crate::host_env::EnvVar::RegenerateFixtures.var().as_deref() != Ok("1") {
            return;
        }
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fuzz/seeds/spill_frame_decode");
        std::fs::create_dir_all(&dir).unwrap();
        let ev = |vals: Vec<crate::source::cdc::RivetValue>| crate::source::cdc::ChangeEvent {
            op: crate::source::cdc::ChangeOp::Insert,
            schema: "public".into(),
            table: "t".into(),
            before: None,
            after: Some(vals),
            position: crate::source::cdc::Position::new(serde_json::json!({"lsn":"0/1"})),
            committed: true,
            image_names: Some(std::sync::Arc::from(
                vec!["id".to_string(), "v".to_string()].into_boxed_slice(),
            )),
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        };
        use crate::source::cdc::RivetValue as V;
        let seeds = [
            ("scalar.bin", ev(vec![V::Int(1), V::Bytes(b"x".to_vec())])),
            ("nulls.bin", ev(vec![V::Null, V::Null])),
            (
                "array.bin",
                ev(vec![V::Array(vec![V::Int(1), V::Null]), V::Bool(true)]),
            ),
        ];
        for (name, e) in seeds {
            std::fs::write(dir.join(name), encode_event(&e)).unwrap();
        }
    }

    /// Round-10 mutants: `sweep_dead_spills_now` stubbed to () survived.
    #[test]
    fn sweep_now_reaps_an_unlocked_orphan_and_spares_foreign_files() {
        let d = dir();
        let orphan = d.path().join("rivet-spill-pg-tx-0-999999-aa.bin");
        let foreign = d.path().join("keep.bin");
        std::fs::write(&orphan, b"x").unwrap();
        std::fs::write(&foreign, b"y").unwrap();
        sweep_dead_spills_now(d.path());
        assert!(!orphan.exists(), "an unlocked orphan must be reaped");
        assert!(foreign.exists(), "a foreign file is never touched");
    }

    #[cfg(not(unix))]
    #[test]
    fn a_sweep_falls_back_to_the_pid_probe_off_unix() {
        let d = dir();
        let live = d.path().join("rivet-spill-pg-tx-0-111-aa.bin");
        let dead = d.path().join("rivet-spill-pg-tx-1-222-bb.bin");
        for f in [&live, &dead] {
            std::fs::write(f, b"x").expect("stage");
        }
        sweep_dead_spills(d.path(), |pid| pid == 111);
        assert!(live.exists() && !dead.exists());
    }

    /// The pid still parses out of the token-bearing name.
    #[test]
    fn a_spill_name_yields_the_writer_pid() {
        assert_eq!(
            spill_file_pid("rivet-spill-pg-tx-0-4242-1a2b3c.bin"),
            Some(4242),
            "the startup token holds the LAST slot; the pid is second from the end"
        );
        assert_eq!(
            spill_file_pid("rivet-spill-mssql-batch-7-9-deadbeef.bin"),
            Some(9)
        );
        assert_eq!(spill_file_pid("rivet-spill-pg-tx-4242.bin"), Some(4242));
        assert_eq!(spill_file_pid("some-other-tool-9.bin"), None);
        assert_eq!(spill_file_pid("rivet-spill-pg-tx-4242.txt"), None);
    }

    /// A corrupt frame of nested `ARRAY(len=1)` units must come back as an `Err`, never a stack overflow.
    #[test]
    fn a_nesting_bomb_is_refused_not_a_stack_overflow() {
        let mut frame = Vec::new();
        for _ in 0..200_000 {
            frame.push(tag::ARRAY);
            frame.extend_from_slice(&1u64.to_be_bytes());
        }
        frame.push(tag::NULL);
        let mut c = Cur { b: &frame, at: 0 };
        let err = get_value(&mut c).expect_err("a nesting bomb must be refused");
        assert!(
            err.to_string().contains("nesting"),
            "the refusal must name the cause: {err:#}"
        );
    }

    /// A record whose length prefix LIES (declares 4 GiB the file does not hold) must refuse after reading what is actually there.
    #[test]
    fn a_lying_length_prefix_refuses_without_committing_the_declared_bytes() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "liar").expect("create");
        s.push(b"real record").expect("push");
        let mut r = s.into_reader().expect("seal");
        let path = r.path.clone().expect("reader owns the path");
        let mut bytes = std::fs::read(&path).expect("read spill");
        bytes[0..4].copy_from_slice(&u32::MAX.to_be_bytes());
        std::fs::write(&path, &bytes).expect("rewrite");
        let err = r
            .next_record()
            .expect("one record")
            .expect_err("must refuse");
        assert!(
            err.to_string().contains("truncated"),
            "the refusal must name truncation: {err:#}"
        );
    }

    /// The PRODUCTION probe, all three arms: alive, dead, and exists-but-foreign.
    #[cfg(unix)]
    #[test]
    fn the_real_liveness_probe_tells_alive_dead_and_foreign_apart() {
        assert!(
            pid_is_alive(std::process::id()),
            "if the probe cannot see its own process, the sweep deletes every spill \
             it finds, including one being written right now"
        );

        let dead = std::process::Command::new("true")
            .status()
            .map(|_| ())
            .and_then(|()| {
                let child = std::process::Command::new("true").spawn()?;
                let pid = child.id();
                let mut child = child;
                child.wait()?;
                Ok(pid)
            })
            .expect("spawn+reap a short-lived child");
        assert!(
            !pid_is_alive(dead),
            "a reaped child's pid must read DEAD — a probe that says alive here \
             never collects any orphan, and the sweep exists for nothing"
        );

        assert!(
            pid_is_alive(1),
            "EPERM means the process EXISTS — reading it as dead deletes another \
             user's in-flight spill"
        );
    }

    /// The reader hands records out ONE at a time, in order, and stops at `len()`.
    #[test]
    fn the_reader_streams_records_in_order_and_counts_down() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "stream").expect("create");
        for r in [b"a".as_slice(), b"bbbb".as_slice(), b"cc".as_slice()] {
            s.push(r).expect("push");
        }
        let mut r = s.into_reader().expect("seal");
        assert_eq!(r.len(), 3);
        assert_eq!(r.remaining(), 3);
        assert_eq!(r.next_record().expect("one").expect("ok"), b"a".to_vec());
        assert_eq!(r.remaining(), 2, "remaining must fall as records are read");
        assert_eq!(r.next_record().expect("two").expect("ok"), b"bbbb".to_vec());
        assert_eq!(r.next_record().expect("three").expect("ok"), b"cc".to_vec());
        assert_eq!(r.remaining(), 0);
        assert!(
            r.next_record().is_none(),
            "past the declared count the reader is DONE — a fourth record here \
             would mean the count and the file disagree"
        );
    }

    /// A reader that ends EARLY errors; it does not quietly return `None`.
    #[test]
    fn a_short_log_errors_rather_than_ending_the_stream() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "short").expect("create");
        s.push(b"one").expect("push");
        s.push(b"two").expect("push");
        let path = s.path.clone().expect("owned");
        s.writer.take();
        let full = std::fs::read(&path).expect("read");

        let mut torn = SpillFile::create(d.path(), "short2").expect("create");
        torn.records = 2;
        let torn_path = torn.path.clone().expect("owned");
        std::fs::write(&torn_path, &full[..full.len() - 2]).expect("truncate");
        torn.writer = Some(BufWriter::new(
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&torn_path)
                .expect("reopen"),
        ));
        let mut r = torn.into_reader().expect("seal");
        assert_eq!(
            r.next_record().expect("first").expect("ok"),
            b"one".to_vec()
        );
        let err = r
            .next_record()
            .expect("the count says a second record exists")
            .expect_err("and the log does not hold it");
        assert!(
            format!("{err:#}").contains("truncated"),
            "the error must name the cause: {err:#}"
        );
    }

    /// The file is gone once the READER is dropped — the handover must not leak.
    #[test]
    fn the_reader_takes_over_the_cleanup() {
        let d = dir();
        let mut s = SpillFile::create(d.path(), "handover").expect("create");
        s.push(b"payload").expect("push");
        let path = s.path.clone().expect("owned");
        let mut r = s.into_reader().expect("seal");
        assert!(
            path.exists(),
            "the file must survive the handover — the reader still needs it"
        );
        assert_eq!(
            r.next_record().expect("one").expect("ok"),
            b"payload".to_vec()
        );
        drop(r);
        assert!(!path.exists(), "the reader must delete the log it finished");
    }
}

/// A committed transaction whose tail is on disk, streaming out one row at a time.
pub(crate) struct SpooledTx {
    reader: SpillReader,
    commit: Position,
    at: usize,
}

/// The column lists of the last row that went through a spill: a row that repeats them is stored without them and read back sharing them.
#[derive(Default)]
pub(crate) struct Shapes {
    names: Option<Arc<[String]>>,
    before_names: Option<Arc<[String]>>,
    types: Option<Arc<[String]>>,
    labels: Option<Arc<[WireLabels]>>,
}

impl Shapes {
    /// `record(ev)` without the lists the last row held, behind one byte that marks them.
    pub(crate) fn seal(
        &mut self,
        mut ev: ChangeEvent,
        record: impl FnOnce(&ChangeEvent) -> Vec<u8>,
    ) -> Vec<u8> {
        let marks = [
            take_repeated(&mut self.names, &mut ev.image_names),
            take_repeated(&mut self.before_names, &mut ev.before_names),
            take_repeated(&mut self.types, &mut ev.image_types),
            take_repeated(&mut self.labels, &mut ev.image_labels),
        ];
        let mut out = record(&ev);
        out.insert(0, marks.iter().fold(0, |m, held| m << 1 | u8::from(*held)));
        out
    }

    /// The row [`Self::seal`] stored as `rec`, with the lists it repeats put back.
    pub(crate) fn open(
        &mut self,
        rec: &[u8],
        decode: impl FnOnce(&[u8]) -> Result<ChangeEvent>,
    ) -> Result<ChangeEvent> {
        let Some((marks, rec)) = rec.split_first() else {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_SPILL,
                "cdc spill: a record without its leading byte"
            );
        };
        let mut ev = decode(rec)?;
        put_back(marks & 8 != 0, &mut self.names, &mut ev.image_names);
        put_back(marks & 4 != 0, &mut self.before_names, &mut ev.before_names);
        put_back(marks & 2 != 0, &mut self.types, &mut ev.image_types);
        put_back(marks & 1 != 0, &mut self.labels, &mut ev.image_labels);
        Ok(ev)
    }
}

/// Takes `now` out when it repeats `last`, else remembers it as the last.
fn take_repeated<T: PartialEq>(last: &mut Option<Arc<[T]>>, now: &mut Option<Arc<[T]>>) -> bool {
    let same = match (&*last, &*now) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b) || a == b,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    };
    if same {
        *now = None;
    } else {
        last.clone_from(now);
    }
    same
}

/// Fills `now` from `last` when the row was stored without it, else remembers it as the last.
fn put_back<T>(repeated: bool, last: &mut Option<Arc<[T]>>, now: &mut Option<Arc<[T]>>) {
    if repeated {
        now.clone_from(last);
    } else {
        last.clone_from(now);
    }
}

impl SpooledTx {
    pub(crate) fn new(reader: SpillReader, commit: Position) -> Self {
        Self {
            reader,
            commit,
            at: 0,
        }
    }

    /// Rows still on disk — what tells the caller the tail is not yet finished.
    pub(crate) fn remaining(&self) -> usize {
        self.reader.remaining()
    }

    /// The next row of the tail, decoded and stamped, or `None` once it is done.
    pub(crate) fn next_event(
        &mut self,
        decode: impl FnOnce(&[u8]) -> Result<ChangeEvent>,
    ) -> Result<Option<ChangeEvent>> {
        let Some(rec) = self.reader.next_record() else {
            return Ok(None);
        };
        let mut ev = decode(&rec?)?;
        crate::source::cdc::TxnFramer::close_tail_event(
            &mut ev,
            &self.commit,
            self.at,
            self.reader.len(),
        );
        ev.committed |= seeded!("spilled-row-closes-its-transaction", true, false);
        self.at += 1;
        Ok(Some(ev))
    }
}

/// A row closes its transaction when nothing follows it, or what follows belongs to a different one.
pub(crate) fn closes_group(this: &Position, next: Option<&Position>) -> bool {
    seeded!(
        "spilled-row-closes-its-transaction",
        true,
        next.is_none_or(|n| n.0 != this.0)
    )
}

/// A spilled tail holding MORE THAN ONE transaction — SQL Server's shape.
pub(crate) struct SpooledGroups {
    reader: SpillReader,
    /// Decoded, not yet handed out — held so the NEXT row's position can decide whether this one closes its transaction.
    peeked: Option<ChangeEvent>,
}

impl SpooledGroups {
    /// Seal a spill into a group-aware tail, priming the lookahead.
    pub(crate) fn new(
        reader: SpillReader,
        mut decode: impl FnMut(&[u8]) -> Result<ChangeEvent>,
    ) -> Result<Self> {
        let mut me = Self {
            reader,
            peeked: None,
        };
        me.peeked = me.read_one(&mut decode)?;
        Ok(me)
    }

    fn read_one(
        &mut self,
        mut decode: impl FnMut(&[u8]) -> Result<ChangeEvent>,
    ) -> Result<Option<ChangeEvent>> {
        match self.reader.next_record() {
            None => Ok(None),
            Some(rec) => Ok(Some(decode(&rec?)?)),
        }
    }

    /// The position of the FIRST row on disk.
    pub(crate) fn first_position(&self) -> Option<&Position> {
        self.peeked.as_ref().map(|e| &e.position)
    }

    /// The next row, with `committed` set from the row that follows it.
    pub(crate) fn next_event(
        &mut self,
        mut decode: impl FnMut(&[u8]) -> Result<ChangeEvent>,
    ) -> Result<Option<ChangeEvent>> {
        let Some(mut ev) = self.peeked.take() else {
            return Ok(None);
        };
        self.peeked = self.read_one(&mut decode)?;
        ev.committed = closes_group(&ev.position, self.peeked.as_ref().map(|n| &n.position));
        Ok(Some(ev))
    }

    /// Rows not yet handed out — the peeked one plus whatever is still on disk.
    pub(crate) fn remaining(&self) -> usize {
        self.reader.remaining() + usize::from(self.peeked.is_some())
    }
}

/// Wire tags.
mod tag {
    pub(super) const NULL: u8 = 0;
    pub(super) const BOOL: u8 = 1;
    pub(super) const INT: u8 = 2;
    pub(super) const UINT: u8 = 3;
    pub(super) const FLOAT: u8 = 4;
    pub(super) const DATETIME: u8 = 5;
    pub(super) const TIME_MICROS: u8 = 6;
    pub(super) const BYTES: u8 = 7;
    pub(super) const ARRAY: u8 = 8;
    pub(super) const TIME_NANOS: u8 = 9;
}

fn put_len(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&to_u64(n).to_be_bytes());
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_len(out, b.len());
    out.extend_from_slice(b);
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    put_bytes(out, s.as_bytes());
}

/// Cursor over a frame.
struct Cur<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Cur<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (out, end) = self
            .at
            .checked_add(n)
            .and_then(|end| Some((self.b.get(self.at..end)?, end)))
            .ok_or_else(|| {
                anyhow::Error::new(crate::error::CodedError::new(
                    crate::error::codes::INTERNAL_SPILL,
                    format!(
                        "cdc spill: a frame asks for {n} bytes at offset {} of {} — truncated",
                        self.at,
                        self.b.len()
                    ),
                ))
            })?;
        self.at = end;
        Ok(out)
    }

    /// The next `N` bytes.
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?.try_into().map_err(|_other_length| {
            anyhow::Error::new(crate::error::CodedError::new(
                crate::error::codes::INTERNAL_SPILL,
                format!("cdc spill: a read of {N} bytes returned another length"),
            ))
        })
    }

    fn u8(&mut self) -> Result<u8> {
        let [byte] = self.array()?;
        Ok(byte)
    }

    fn len(&mut self) -> Result<usize> {
        let raw = u64::from_be_bytes(self.array()?);
        usize::try_from(raw).map_err(|_too_large| {
            anyhow::Error::new(crate::error::CodedError::new(
                crate::error::codes::INTERNAL_SPILL,
                format!("cdc spill: a frame declares {raw} bytes, past this platform's usize"),
            ))
        })
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.len()?;
        Ok(self.take(n)?.to_vec())
    }

    fn string(&mut self) -> Result<String> {
        let b = self.bytes()?;
        String::from_utf8(b).map_err(|e| {
            anyhow::Error::new(crate::error::CodedError::new(
                crate::error::codes::INTERNAL_SPILL,
                format!("cdc spill: not utf-8: {e}"),
            ))
        })
    }
}

fn put_value(out: &mut Vec<u8>, v: &RivetValue) {
    match v {
        RivetValue::Null => out.push(tag::NULL),
        RivetValue::Bool(b) => {
            out.push(tag::BOOL);
            out.push(u8::from(*b));
        }
        RivetValue::Int(i) => {
            out.push(tag::INT);
            out.extend_from_slice(&i.to_be_bytes());
        }
        RivetValue::UInt(u) => {
            out.push(tag::UINT);
            out.extend_from_slice(&u.to_be_bytes());
        }
        RivetValue::Float(f) => {
            out.push(tag::FLOAT);
            out.extend_from_slice(&f.to_be_bytes());
        }
        RivetValue::DateTime(dt) => {
            out.push(tag::DATETIME);
            out.extend_from_slice(&dt.and_utc().timestamp().to_be_bytes());
            out.extend_from_slice(&dt.and_utc().timestamp_subsec_nanos().to_be_bytes());
        }
        RivetValue::TimeMicros(us) => {
            out.push(tag::TIME_MICROS);
            out.extend_from_slice(&us.to_be_bytes());
        }
        RivetValue::TimeNanos(ns) => {
            out.push(tag::TIME_NANOS);
            out.extend_from_slice(&ns.to_be_bytes());
        }
        RivetValue::Bytes(b) => {
            out.push(tag::BYTES);
            put_bytes(out, b);
        }
        RivetValue::Array(items) => {
            out.push(tag::ARRAY);
            put_len(out, items.len());
            for it in items {
                put_value(out, it);
            }
        }
    }
}

fn get_value(c: &mut Cur<'_>) -> Result<RivetValue> {
    get_value_at(c, 0)
}

/// Nesting ceiling for ARRAY frames.
const MAX_VALUE_DEPTH: u32 = 128;

fn get_value_at(c: &mut Cur<'_>, depth: u32) -> Result<RivetValue> {
    if depth > MAX_VALUE_DEPTH {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SPILL,
            "cdc spill: value nesting deeper than {MAX_VALUE_DEPTH} — the frame is corrupt"
        );
    }
    let t = c.u8()?;
    Ok(match t {
        tag::NULL => RivetValue::Null,
        tag::BOOL => RivetValue::Bool(c.u8()? != 0),
        tag::INT => RivetValue::Int(i64::from_be_bytes(c.array()?)),
        tag::UINT => RivetValue::UInt(u64::from_be_bytes(c.array()?)),
        tag::FLOAT => RivetValue::Float(f64::from_be_bytes(c.array()?)),
        tag::DATETIME => {
            let secs = i64::from_be_bytes(c.array()?);
            let nanos = u32::from_be_bytes(c.array()?);
            RivetValue::DateTime(
                chrono::DateTime::from_timestamp(secs, nanos)
                    .ok_or_else(|| {
                        anyhow::Error::new(crate::error::CodedError::new(
                            crate::error::codes::INTERNAL_SPILL,
                            format!("cdc spill: {secs}s + {nanos}ns is not a date-time"),
                        ))
                    })?
                    .naive_utc(),
            )
        }
        tag::TIME_MICROS => RivetValue::TimeMicros(i64::from_be_bytes(c.array()?)),
        tag::TIME_NANOS => RivetValue::TimeNanos(i64::from_be_bytes(c.array()?)),
        tag::BYTES => RivetValue::Bytes(c.bytes()?),
        tag::ARRAY => {
            let n = c.len()?;
            let mut items = Vec::with_capacity(n.min(4096));
            for _ in 0..n {
                items.push(get_value_at(c, depth + 1)?);
            }
            RivetValue::Array(items)
        }
        other => crate::rivet_bail!(
            crate::error::codes::INTERNAL_SPILL,
            "cdc spill: unknown value tag {other}"
        ),
    })
}

/// Encode one event for the spill — lossless, and type-decision-free.
pub fn encode_event(ev: &ChangeEvent) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    out.push(match ev.op {
        ChangeOp::Insert => 0,
        ChangeOp::Update => 1,
        ChangeOp::Delete => 2,
    });
    put_str(&mut out, &ev.schema);
    put_str(&mut out, &ev.table);
    put_str(&mut out, &ev.position.json().to_string());
    out.push(u8::from(ev.committed));
    out.extend_from_slice(&ev.seq.to_be_bytes());
    put_opt_str(&mut out, ev.poison.as_deref());
    put_opt_str(&mut out, ev.row_id.as_deref());
    put_opt_str(&mut out, ev.before_poison.as_deref());
    put_names(&mut out, ev.image_names.as_deref());
    put_names(&mut out, ev.before_names.as_deref());
    put_wire_labels(&mut out, ev.image_labels.as_deref());
    put_names(&mut out, ev.image_types.as_deref());
    put_image(&mut out, ev.before.as_deref());
    put_image(&mut out, ev.after.as_deref());
    out
}

/// A name list is `None` (absent) or a list, and the two are distinct.
fn put_names(out: &mut Vec<u8>, names: Option<&[String]>) {
    match names {
        None => out.push(0),
        Some(names) => {
            out.push(1);
            put_len(out, names.len());
            for n in names {
                put_str(out, n);
            }
        }
    }
}

/// A wire-label list is `None` (absent) or a list of columns, each with its labels or none.
fn put_wire_labels(out: &mut Vec<u8>, labels: Option<&[WireLabels]>) {
    match labels {
        None => out.push(0),
        Some(labels) => {
            out.push(1);
            put_len(out, labels.len());
            for w in labels {
                put_str(out, &w.column);
                put_names(out, w.labels.as_deref());
            }
        }
    }
}

/// Read what [`put_wire_labels`] wrote.
fn get_wire_labels(c: &mut Cur<'_>) -> Result<Option<std::sync::Arc<[WireLabels]>>> {
    if c.u8()? == 0 {
        return Ok(None);
    }
    let n = c.len()?;
    let mut labels = Vec::with_capacity(n.min(4096));
    for _ in 0..n {
        let column = c.string()?;
        let listed = get_names(c)?.map(|l| l.to_vec());
        labels.push(WireLabels {
            column,
            labels: listed,
        });
    }
    Ok(Some(labels.into()))
}

/// Read what [`put_names`] wrote.
fn get_names(c: &mut Cur<'_>) -> Result<Option<std::sync::Arc<[String]>>> {
    if c.u8()? == 0 {
        return Ok(None);
    }
    let n = c.len()?;
    let mut names = Vec::with_capacity(n.min(4096));
    for _ in 0..n {
        names.push(c.string()?);
    }
    Ok(Some(names.into()))
}

fn put_opt_str(out: &mut Vec<u8>, s: Option<&str>) {
    match s {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            put_str(out, v);
        }
    }
}

/// An image is `None` (absent) or a list of values — and the two are DISTINCT.
fn put_image(out: &mut Vec<u8>, img: Option<&[RivetValue]>) {
    match img {
        None => out.push(0),
        Some(vs) => {
            out.push(1);
            put_len(out, vs.len());
            for v in vs {
                put_value(out, v);
            }
        }
    }
}

fn get_image(c: &mut Cur<'_>) -> Result<Option<Vec<RivetValue>>> {
    if c.u8()? == 0 {
        return Ok(None);
    }
    let n = c.len()?;
    let mut vs = Vec::with_capacity(n.min(4096));
    for _ in 0..n {
        vs.push(get_value(c)?);
    }
    Ok(Some(vs))
}

/// Inverse of [`encode_event`], refusing anything it cannot read exactly.
pub fn decode_event(rec: &[u8]) -> Result<ChangeEvent> {
    let mut c = Cur { b: rec, at: 0 };
    let op = match c.u8()? {
        0 => ChangeOp::Insert,
        1 => ChangeOp::Update,
        2 => ChangeOp::Delete,
        other => crate::rivet_bail!(
            crate::error::codes::INTERNAL_SPILL,
            "cdc spill: unknown op tag {other}"
        ),
    };
    let schema = c.string()?;
    let table = c.string()?;
    let position = Position::new(serde_json::from_str(&c.string()?).map_err(|e| {
        anyhow::Error::new(crate::error::CodedError::new(
            crate::error::codes::INTERNAL_SPILL,
            format!("cdc spill: the position is not json: {e}"),
        ))
    })?);
    let committed = c.u8()? != 0;
    let seq = u64::from_be_bytes(c.array()?);
    let poison = if c.u8()? == 0 {
        None
    } else {
        Some(c.string()?)
    };
    let row_id = if c.u8()? == 0 {
        None
    } else {
        Some(c.string()?)
    };
    let before_poison = if c.u8()? == 0 {
        None
    } else {
        Some(c.string()?)
    };
    let image_names = get_names(&mut c)?;
    let before_names = get_names(&mut c)?;
    let image_labels = get_wire_labels(&mut c)?;
    let image_types = get_names(&mut c)?;
    let before = get_image(&mut c)?;
    let after = get_image(&mut c)?;
    if c.at != rec.len() {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SPILL,
            "cdc spill: {} trailing byte(s) after a complete event — the frame and \
             this build disagree about the layout",
            rec.len() - c.at
        );
    }
    Ok(ChangeEvent {
        op,
        schema,
        table,
        before,
        after,
        position,
        committed,
        image_names,
        seq,
        poison,
        row_id,
        before_names,
        before_poison,
        image_labels,
        image_types,
    })
}

#[cfg(test)]
mod frame_tests {
    use crate::source::cdc::spill::{
        Shapes, SpillFile, SpooledGroups, SpooledTx, closes_group, decode_event, encode_event, tag,
    };
    use crate::source::cdc::value::{RivetValue, WireLabels};
    use crate::source::cdc::{ChangeEvent, ChangeOp, Position};
    use serde_json::json;
    use std::sync::Arc;

    fn ev() -> ChangeEvent {
        ChangeEvent {
            op: ChangeOp::Update,
            schema: "public".into(),
            table: "orders".into(),
            before: None,
            after: None,
            position: Position::new(json!({ "lsn": "0/ABC" })),
            committed: false,
            image_names: None,
            seq: 7,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    /// A list that goes from present to absent and back is never taken for the one before it, and a repeated list takes no room.
    #[test]
    fn a_row_is_read_back_with_its_own_lists() {
        let list = |c: &str| Some(Arc::from(vec![c.to_string()]));
        let lists = [None, list("a"), list("a"), None, list("a"), list("b")];
        let rows: Vec<ChangeEvent> = lists
            .into_iter()
            .map(|names: Option<Arc<[String]>>| ChangeEvent {
                image_names: names,
                before_names: list("k"),
                ..ev()
            })
            .collect();
        let (mut out, mut back) = (Shapes::default(), Shapes::default());
        let mut sizes = Vec::new();
        for ev in rows {
            let rec = out.seal(ev.clone(), encode_event);
            sizes.push(rec.len());
            let got = back.open(&rec, decode_event).unwrap();
            assert_eq!(format!("{got:?}"), format!("{ev:?}"));
        }
        assert!(sizes[2] < sizes[1], "{sizes:?}");
        let err = back.open(&[], decode_event).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_SPILL", 6);
    }

    /// Compare the DECODED event against the ORIGINAL, field by field.
    fn round_trips(e: &ChangeEvent) {
        let back = decode_event(&encode_event(e)).expect("decode");
        let ChangeEvent {
            op,
            schema,
            table,
            before,
            after,
            position,
            committed,
            image_names,
            seq,
            poison,
            row_id,
            before_names,
            before_poison,
            image_labels,
            image_types,
        } = &back;
        assert_eq!(op.as_str(), e.op.as_str(), "op");
        assert_eq!(schema, &e.schema, "schema");
        assert_eq!(table, &e.table, "table");
        assert_eq!(position.json(), e.position.json(), "position");
        assert_eq!(committed, &e.committed, "committed");
        assert_eq!(seq, &e.seq, "seq");
        assert_eq!(poison, &e.poison, "poison");
        assert_eq!(row_id, &e.row_id, "row_id");
        assert_eq!(before_poison, &e.before_poison, "before_poison");
        assert_eq!(
            before_names.as_deref(),
            e.before_names.as_deref(),
            "before_names"
        );
        assert_eq!(
            image_names.as_deref(),
            e.image_names.as_deref(),
            "image_names"
        );
        assert_eq!(
            image_labels.as_deref(),
            e.image_labels.as_deref(),
            "image_labels"
        );
        assert_eq!(
            image_types.as_deref(),
            e.image_types.as_deref(),
            "image_types"
        );
        assert_eq!(format!("{before:?}"), format!("{:?}", e.before), "before");
        assert_eq!(format!("{after:?}"), format!("{:?}", e.after), "after");
    }

    /// EVERY `RivetValue` variant survives, including the ones a text rendering loses.
    #[test]
    fn every_value_variant_round_trips() {
        let values = vec![
            RivetValue::Null,
            RivetValue::Bool(true),
            RivetValue::Bool(false),
            RivetValue::Int(i64::MIN),
            RivetValue::Int(-1),
            RivetValue::UInt(u64::MAX),
            RivetValue::Float(-0.0),
            RivetValue::Float(0.0),
            RivetValue::Float(f64::NAN),
            RivetValue::Float(f64::NEG_INFINITY),
            RivetValue::DateTime(
                chrono::DateTime::from_timestamp(-1, 999_999_999)
                    .expect("pre-epoch with nanos")
                    .naive_utc(),
            ),
            RivetValue::TimeMicros(-1),
            RivetValue::TimeNanos(86_399_999_999_900),
            RivetValue::Bytes(Vec::new()),
            RivetValue::Bytes(vec![0x00, 0xff, 0xc3, 0x28]),
            RivetValue::Array(Vec::new()),
            RivetValue::Array(vec![RivetValue::Null, RivetValue::Bytes(b"a".to_vec())]),
            RivetValue::Array(vec![RivetValue::Array(vec![RivetValue::Int(1)])]),
        ];
        for v in &values {
            let mut e = ev();
            e.after = Some(vec![v.clone()]);
            round_trips(&e);
        }
        for op in [ChangeOp::Insert, ChangeOp::Update, ChangeOp::Delete] {
            let mut e = ev();
            e.op = op;
            e.before = Some(vec![RivetValue::Int(1)]);
            round_trips(&e);
        }
        let mut e = ev();
        e.after = Some(values);
        round_trips(&e);
    }

    /// Two different events NEVER encode alike.
    #[test]
    fn distinct_events_have_distinct_frames() {
        let mut cases: Vec<(&str, ChangeEvent)> = Vec::new();

        let mut a = ev();
        (a.schema, a.table) = ("a".into(), "bc".into());
        cases.push(("schema a | table bc", a));
        let mut b = ev();
        (b.schema, b.table) = ("ab".into(), "c".into());
        cases.push(("schema ab | table c", b));

        let mut c = ev();
        c.after = None;
        cases.push(("after absent", c));
        let mut d = ev();
        d.after = Some(Vec::new());
        cases.push(("after empty", d));

        for (name, v) in [
            ("after [null]", RivetValue::Null),
            ("after [empty bytes]", RivetValue::Bytes(Vec::new())),
            ("after [empty array]", RivetValue::Array(Vec::new())),
        ] {
            let mut e = ev();
            e.after = Some(vec![v]);
            cases.push((name, e));
        }

        let mut f = ev();
        f.after = Some(vec![RivetValue::Array(vec![
            RivetValue::Int(1),
            RivetValue::Int(2),
        ])]);
        cases.push(("after [[1,2]]", f));
        let mut g = ev();
        g.after = Some(vec![
            RivetValue::Array(vec![RivetValue::Int(1)]),
            RivetValue::Array(vec![RivetValue::Int(2)]),
        ]);
        cases.push(("after [[1],[2]]", g));

        let mut h = ev();
        h.poison = Some(String::new());
        cases.push(("poison empty", h));
        let mut r = ev();
        r.row_id = Some("AAAVrgAAYAABQk7AAA".into());
        cases.push(("row id", r));
        let mut bp = ev();
        bp.before_poison = Some(String::new());
        cases.push(("before poison empty", bp));
        let mut b = ev();
        b.before_names = Some(vec!["id".to_string()].into());
        cases.push(("before names", b));
        let mut b0 = ev();
        b0.before_names = Some(Vec::<String>::new().into());
        cases.push(("before names empty", b0));
        let wire = |column: &str, labels: Option<Vec<&str>>| WireLabels {
            column: column.into(),
            labels: labels.map(|l| l.into_iter().map(String::from).collect()),
        };
        for (name, labels) in [
            ("wire labels empty", Some(Vec::new())),
            (
                "wire labels listed and unlisted",
                Some(vec![
                    wire("e", Some(vec!["a", "\u{1F600}", ""])),
                    wire("s", None),
                    wire("t", Some(Vec::new())),
                ]),
            ),
        ] {
            let mut w = ev();
            w.image_labels = labels.map(Into::into);
            cases.push((name, w));
        }
        let mut i = ev();
        i.image_names = Some(Vec::<String>::new().into());
        cases.push(("names empty", i));
        let mut j = ev();
        j.committed = true;
        cases.push(("committed", j));
        for (n, op) in [
            ("op insert", ChangeOp::Insert),
            ("op delete", ChangeOp::Delete),
        ] {
            let mut e = ev();
            e.op = op;
            cases.push((n, e));
        }
        let mut k = ev();
        k.seq = 8;
        cases.push(("seq 8", k));

        for (i, (n1, e1)) in cases.iter().enumerate() {
            round_trips(e1);
            for (j, (n2, e2)) in cases.iter().enumerate() {
                if i == j {
                    continue;
                }
                assert_ne!(
                    encode_event(e1),
                    encode_event(e2),
                    "`{n1}` and `{n2}` encode identically — two different changes \
                     that share one frame is a change the spill cannot give back"
                );
            }
        }
    }

    /// A frame that is short, long, or carries an unknown tag is REFUSED.
    #[test]
    fn a_frame_that_does_not_decode_exactly_is_refused() {
        let mut e = ev();
        e.after = Some(vec![RivetValue::Int(7)]);
        let full = encode_event(&e);

        for cut in 1..full.len() {
            assert!(
                decode_event(&full[..cut]).is_err(),
                "a frame truncated to {cut} of {} bytes decoded as a whole event — \
                 half a change is worse than none",
                full.len()
            );
        }
        let mut long = full.clone();
        long.push(0);
        assert!(
            decode_event(&long).is_err(),
            "trailing bytes mean the writer and this build disagree about the \
             layout; accepting them delivers a silently truncated event"
        );
        let mut null_ev = ev();
        null_ev.after = Some(vec![RivetValue::Null]);
        let mut bad_tag = encode_event(&null_ev);
        assert_eq!(
            bad_tag.last().copied(),
            Some(tag::NULL),
            "the fixture must END on the value tag, or this asserts nothing"
        );
        *bad_tag.last_mut().expect("non-empty") = 200;
        assert!(
            decode_event(&bad_tag).is_err(),
            "an unknown value tag must ERROR, never degrade to NULL"
        );
        assert!(decode_event(&[]).is_err(), "an empty frame is not an event");
        assert!(
            decode_event(&[99]).is_err(),
            "an unknown op tag must ERROR — a spilled DELETE read as an INSERT \
             would resurrect the row it was deleting"
        );
    }

    /// A drained tail carries the commit position on every row and `committed` on exactly ONE — the last.
    #[test]
    fn a_drained_tail_closes_on_its_last_row_only() {
        let d = tempfile::tempdir().expect("dir");
        const N: usize = 3;
        let mut f = SpillFile::create(d.path(), "tail").expect("create");
        for i in 0..N {
            let mut e = ev();
            e.after = Some(vec![RivetValue::Int(i64::try_from(i).unwrap())]);
            e.committed = true;
            f.push(&encode_event(&e)).expect("push");
        }
        let commit = Position::new(json!({ "lsn": "0/FEED" }));
        let mut sp = SpooledTx::new(f.into_reader().expect("seal"), commit.clone());

        assert_eq!(sp.remaining(), N, "all rows still on disk before the drain");
        let mut flags = Vec::new();
        while let Some(e) = sp.next_event(decode_event).expect("decode") {
            assert!(
                flags.len() < N,
                "the tail answered a {}th event though it holds {N}",
                flags.len() + 1
            );
            assert_eq!(
                sp.remaining(),
                N - flags.len() - 1,
                "remaining must fall by exactly one per drained row"
            );
            assert_eq!(
                e.position.json(),
                commit.json(),
                "every row of a spilled tail carries the transaction's COMMIT \
                 position — the resume position depends on it"
            );
            flags.push(e.committed);
        }
        assert_eq!(flags.len(), N, "the whole tail must come back");
        assert_eq!(
            flags,
            vec![false, false, true],
            "exactly the LAST row closes the transaction; a flag anywhere else \
             lets the sink roll and ack mid-transaction"
        );
        assert_eq!(sp.remaining(), 0);
    }

    /// A spilled tail holding SEVERAL transactions closes each one on ITS last row.
    #[test]
    fn a_spilled_batch_closes_each_transaction_on_its_own_last_row() {
        let d = tempfile::tempdir().expect("dir");
        let lsns = ["0/A", "0/A", "0/B", "0/C", "0/C"];
        let mut f = SpillFile::create(d.path(), "groups").expect("create");
        for (i, l) in lsns.iter().enumerate() {
            let mut e = ev();
            e.position = Position::new(json!({ "lsn": l }));
            e.after = Some(vec![RivetValue::Int(i64::try_from(i).unwrap())]);
            e.committed = true;
            f.push(&encode_event(&e)).expect("push");
        }
        let mut sp =
            SpooledGroups::new(f.into_reader().expect("seal"), decode_event).expect("prime");
        assert_eq!(
            sp.first_position().map(|p| p.0["lsn"].as_str()),
            Some(Some("0/A")),
            "the caller needs the tail's FIRST position to know whether the \
             in-memory head's last group continues onto disk"
        );
        assert_eq!(sp.remaining(), lsns.len());

        let mut got = Vec::new();
        while let Some(e) = sp.next_event(decode_event).expect("decode") {
            assert!(
                got.len() < lsns.len(),
                "the tail answered a {}th event though it holds {}",
                got.len() + 1,
                lsns.len()
            );
            got.push((
                e.position.json()["lsn"].as_str().expect("lsn").to_string(),
                e.committed,
            ));
        }
        assert_eq!(
            got,
            vec![
                ("0/A".into(), false),
                ("0/A".into(), true),
                ("0/B".into(), true),
                ("0/C".into(), false),
                ("0/C".into(), true),
            ],
            "each transaction closes on its OWN last row — not once at the end of \
             the tail (which fuses them) and not on every row (which rolls \
             mid-transaction)"
        );
        assert_eq!(sp.remaining(), 0);
    }

    /// The group-boundary predicate, at its two ends.
    #[test]
    fn a_row_closes_its_group_when_nothing_of_it_follows() {
        let a = Position::new(json!({ "lsn": "0/A" }));
        let b = Position::new(json!({ "lsn": "0/B" }));
        assert!(closes_group(&a, None), "the last row always closes");
        assert!(
            closes_group(&a, Some(&b)),
            "a different transaction follows"
        );
        assert!(
            !closes_group(&a, Some(&a.clone())),
            "the same transaction continues — closing here lets the sink ack \
             mid-transaction, and a crash before the rest advances the resume past \
             the commit"
        );
    }
}

/// MEASURED cost of spilling, not estimated.
#[cfg(test)]
mod spill_cost {
    use crate::source::cdc::spill::{SpillFile, decode_event, encode_event};
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeOp, Position};
    use serde_json::json;

    /// Measurements must be ASKED for, not swept up.
    fn measuring() -> bool {
        if crate::host_env::EnvVar::Measure.var().is_ok() {
            return true;
        }
        eprintln!(
            "SKIP: set RIVET_MEASURE=1 and run with --test-threads=1 — this is a \
             measurement, and swept up in a parallel --ignored pass it grades noise"
        );
        false
    }

    /// A row shaped like a real captured one: a key, some text, a timestamp, a decimal carried as bytes, a flag, and a wide column.
    fn realistic(i: u64) -> ChangeEvent {
        ChangeEvent {
            op: ChangeOp::Update,
            schema: "public".into(),
            table: "orders".into(),
            before: None,
            after: Some(vec![
                RivetValue::Int(i64::try_from(i).unwrap()),
                RivetValue::Bytes(format!("customer-{i}-acme-industries").into_bytes()),
                RivetValue::DateTime(
                    chrono::DateTime::from_timestamp(1_700_000_000 + i64::try_from(i).unwrap(), 0)
                        .expect("ts")
                        .naive_utc(),
                ),
                RivetValue::Bytes(b"12345.6789".to_vec()),
                RivetValue::Bool(i.is_multiple_of(2)),
                RivetValue::Bytes(vec![b'x'; 200]),
            ]),
            position: Position::new(json!({ "lsn": "0/16B2E00" })),
            committed: false,
            image_names: Some(std::sync::Arc::from(
                ["id", "name", "at", "amount", "ok", "pad"]
                    .map(String::from)
                    .to_vec(),
            )),
            seq: i,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    /// Bytes ON DISK per row, against the in-memory footprint the cap counts.
    #[test]
    #[ignore = "measurement: run with --release --nocapture"]
    fn how_much_disk_does_a_spilled_row_take() {
        if !measuring() {
            return;
        }
        const N: u64 = 100_000;
        let d = tempfile::tempdir().expect("dir");
        let mut f = SpillFile::create(d.path(), "cost").expect("create");
        let mut in_memory = 0usize;
        for i in 0..N {
            let e = realistic(i);
            in_memory += e.estimated_bytes();
            f.push(&encode_event(&e)).expect("push");
        }
        let on_disk = f.bytes();
        println!(
            "spill cost: {N} rows | on disk {} B total, {:.1} B/row | in memory {} B \
             total, {:.1} B/row | ratio {:.2}x",
            on_disk,
            crate::test_num::f64_of(on_disk) / crate::test_num::f64_of(N),
            in_memory,
            crate::test_num::f64_of(in_memory) / crate::test_num::f64_of(N),
            crate::test_num::f64_of(on_disk) / crate::test_num::f64_of(in_memory),
        );
    }

    /// How fast the log is written and read back.
    #[test]
    #[ignore = "measurement: run with --release --nocapture"]
    fn how_fast_is_a_spilled_transaction_written_and_parsed() {
        if !measuring() {
            return;
        }
        const N: u64 = 100_000;
        let d = tempfile::tempdir().expect("dir");
        let events: Vec<ChangeEvent> = (0..N).map(realistic).collect();

        let t0 = std::time::Instant::now();
        let mut f = SpillFile::create(d.path(), "speed").expect("create");
        for e in &events {
            f.push(&encode_event(e)).expect("push");
        }
        let wrote = t0.elapsed();
        let bytes = f.bytes();

        let t1 = std::time::Instant::now();
        let mut r = f.into_reader().expect("seal");
        let mut n = 0u64;
        let mut cells = 0usize;
        while let Some(rec) = r.next_record() {
            let e = decode_event(&rec.expect("record")).expect("decode");
            cells += e.after.as_ref().map_or(0, Vec::len);
            n += 1;
        }
        let read = t1.elapsed();
        assert_eq!(n, N);
        assert_eq!(cells, usize::try_from(N).unwrap() * 6);
        println!(
            "spill speed: {N} rows, {} B | write {:?} ({:.0} rows/s) | \
             read+decode {:?} ({:.0} rows/s, {:.0} MB/s)",
            bytes,
            wrote,
            crate::test_num::f64_of(N) / wrote.as_secs_f64(),
            read,
            crate::test_num::f64_of(N) / read.as_secs_f64(),
            crate::test_num::f64_of(bytes) / read.as_secs_f64() / 1e6,
        );
    }

    /// The same two numbers for PostgreSQL's RAW-ROW encoding, which is a different shape.
    #[test]
    #[ignore = "measurement: run with --release --nocapture"]
    fn how_much_does_a_raw_wire_row_cost() {
        if !measuring() {
            return;
        }
        const N: u64 = 100_000;
        let d = tempfile::tempdir().expect("dir");
        let line = |i: u64| {
            format!(
                "table public.orders: UPDATE: id[integer]:{i} \
                 name[text]:'customer-{i}-acme-industries' \
                 at[timestamp]:'2023-11-14 22:13:20' amount[numeric]:12345.6789 \
                 ok[boolean]:true pad[text]:'{}'",
                "x".repeat(200)
            )
        };
        let mut f = SpillFile::create(d.path(), "raw").expect("create");
        let t0 = std::time::Instant::now();
        for i in 0..N {
            let (lsn, data) = ("0/16B2E00", line(i));
            let mut rec = Vec::with_capacity(4 + lsn.len() + data.len());
            rec.extend_from_slice(&u32::try_from(lsn.len()).unwrap().to_be_bytes());
            rec.extend_from_slice(lsn.as_bytes());
            rec.extend_from_slice(data.as_bytes());
            f.push(&rec).expect("push");
        }
        let wrote = t0.elapsed();
        let bytes = f.bytes();
        let t1 = std::time::Instant::now();
        let mut r = f.into_reader().expect("seal");
        let mut n = 0u64;
        while let Some(rec) = r.next_record() {
            let _ = rec.expect("record").len();
            n += 1;
        }
        let read = t1.elapsed();
        assert_eq!(n, N);
        println!(
            "raw-row cost: {N} rows | on disk {} B, {:.1} B/row | write {:?} | \
             read {:?} ({:.0} rows/s)",
            bytes,
            crate::test_num::f64_of(bytes) / crate::test_num::f64_of(N),
            wrote,
            read,
            crate::test_num::f64_of(N) / read.as_secs_f64(),
        );
    }
}

/// What ONE buffered change actually costs in memory.
#[cfg(test)]
mod event_cost {
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeOp, Position};
    use serde_json::json;

    /// Measurements must be ASKED for, not swept up.
    fn measuring() -> bool {
        if crate::host_env::EnvVar::Measure.var().is_ok() {
            return true;
        }
        eprintln!(
            "SKIP: set RIVET_MEASURE=1 and run with --test-threads=1 — this is a \
             measurement, and swept up in a parallel --ignored pass it grades noise"
        );
        false
    }

    use crate::test_budget::rss_bytes;

    fn narrow(i: u64, names: &std::sync::Arc<[String]>, pos: &Position) -> ChangeEvent {
        ChangeEvent {
            op: ChangeOp::Insert,
            schema: "public".into(),
            table: "orders".into(),
            before: None,
            after: Some(vec![
                RivetValue::Int(i64::try_from(i).unwrap()),
                RivetValue::Int(i64::try_from(i).unwrap()),
                RivetValue::Bytes(b"x".to_vec()),
            ]),
            position: pos.clone(),
            committed: false,
            image_names: Some(names.clone()),
            seq: i,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    /// Where a buffered transaction's memory actually goes.
    #[test]
    #[ignore = "measurement: run with --release --nocapture"]
    fn what_does_one_buffered_change_actually_cost() {
        if !measuring() {
            return;
        }
        const N: u64 = 1_000_000;
        let names: std::sync::Arc<[String]> =
            std::sync::Arc::from(["id", "v", "pad"].map(String::from).to_vec());
        let pos = Position::new(json!({ "lsn": "0/16B2E00" }));

        println!(
            "size_of::<ChangeEvent>() = {} B (inline only — every String, Vec, Arc \
             and the position's JSON map are separate heap allocations on top)",
            std::mem::size_of::<ChangeEvent>()
        );

        let before = rss_bytes();
        let mut v: Vec<ChangeEvent> = Vec::with_capacity(usize::try_from(N).unwrap());
        for i in 0..N {
            v.push(narrow(i, &names, &pos));
        }
        let after = rss_bytes();
        let per = crate::test_num::f64_of(after.max(before) - before) / crate::test_num::f64_of(N);
        let estimated: usize = v.iter().map(ChangeEvent::estimated_bytes).sum();
        println!(
            "{N} narrow events: RSS +{:.0} MB -> {per:.0} B/event | \
             estimated_bytes says {:.0} B/event | the cap under-counts {:.1}x",
            crate::test_num::f64_of(after.max(before) - before) / 1e6,
            crate::test_num::f64_of(estimated) / crate::test_num::f64_of(N),
            per / (crate::test_num::f64_of(estimated) / crate::test_num::f64_of(N)),
        );

        let mid = rss_bytes();
        let shared: Vec<serde_json::Value> = (0..N).map(|_| pos.json().clone()).collect();
        let end = rss_bytes();
        println!(
            "{N} cloned positions alone: RSS +{:.0} MB -> {:.0} B/clone",
            crate::test_num::f64_of(end.max(mid) - mid) / 1e6,
            crate::test_num::f64_of(end.max(mid) - mid) / crate::test_num::f64_of(N),
        );
        assert_eq!(v.len(), usize::try_from(N).unwrap());
        assert_eq!(shared.len(), usize::try_from(N).unwrap());

        let ratio = (crate::test_num::f64_of(estimated) / crate::test_num::f64_of(N)) / per;
        println!(
            "budget check: charged {:.0} B/event vs real {per:.0} B/event — {ratio:.2}x",
            crate::test_num::f64_of(estimated) / crate::test_num::f64_of(N)
        );
        assert!(
            (0.75..=1.25).contains(&ratio),
            "the memory estimate is {ratio:.2}x the real cost. A budget that does \
             not track what it budgets is not a budget."
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::source::cdc::spill::{decode_event, flock_refusal, flush_refusal, write_refusal};

    /// The two environment refusals of the spill directory, driven through their builders (an `flock`-refusing or full filesystem cannot be staged offline), and a corrupt frame.
    #[cfg(unix)]
    #[test]
    fn spill_refusals_carry_their_codes() {
        let err = write_refusal(std::io::Error::from(std::io::ErrorKind::StorageFull));
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_SPILL_UNWRITABLE", 1);
        let err = flock_refusal(
            std::path::Path::new("/spills/tx.spill"),
            std::io::Error::from_raw_os_error(libc::ENOLCK),
        );
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_SPILL_UNLOCKABLE", 1);
        assert!(
            err.to_string()
                .starts_with("cdc spill: this filesystem refused flock on /spills/tx.spill ("),
            "{err}"
        );
        let err = flush_refusal(std::io::Error::from_raw_os_error(libc::ENOSPC));
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_SPILL_UNWRITABLE", 1);
        let err = decode_event(&[9u8; 3]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_SPILL", 6);
    }
}

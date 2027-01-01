//! BESIDE — an export met while its run is alive (docs/sabotage-matrix.yaml: a resource taken away
//! mid-run, two processes on one export). [`Rig::beside_a_live_run`] is the one way in: it panics
//! unless the run was alive when the cell acted, so a cell cannot grade a run nobody met.
//! [`Rig::read_only`] takes a local resource away and panics unless a write is then refused.

use crate::common::rig::*;

/// How long a slowed live run may take to reach its mid-run mark, and to end once the cell has acted.
const CEILING: std::time::Duration = std::time::Duration::from_secs(180);

/// A local resource of a rig that a cell takes away.
#[derive(Clone, Copy, Debug)]
pub enum Local {
    /// The SQLite state files beside the config.
    State,
    /// The directory that holds the SQLite state, its one file left writable: a read-only volume mount.
    StateDirectory,
    /// The local destination directory.
    Destination,
}

/// Whether a write lock on the SQLite state `db` is free.
fn sqlite_takes_a_write(db: &std::path::Path) -> bool {
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE;
    rusqlite::Connection::open_with_flags(db, flags).is_ok_and(|c| {
        c.busy_timeout(std::time::Duration::ZERO).is_ok()
            && c.execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok()
    })
}

/// Whether no session of the Postgres state `url` has a transaction open.
fn no_open_transaction(url: &str) -> bool {
    let open = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND xact_start IS NOT NULL";
    postgres::Client::connect(url, postgres::NoTls)
        .and_then(|mut c| c.query_one(open, &[]))
        .is_ok_and(|row| row.get::<_, i64>(0) == 0)
}

/// Hold the run `pid` at a moment it is inside no write to its state: the Postgres state `url`, or the SQLite file `db`.
fn held_between_writes(pid: u32, db: &Path, url: Option<String>) -> Held {
    let t0 = std::time::Instant::now();
    loop {
        let held = Held::stop(pid);
        let free = match &url {
            Some(url) => no_open_transaction(url),
            None => sqlite_takes_a_write(db),
        };
        if free {
            return held;
        }
        drop(held);
        assert!(
            t0.elapsed() < CEILING,
            "fixture: the run's state {} was never free to write while it was held",
            url.map_or_else(|| db.display().to_string(), |_| "in Postgres".into())
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// [`held_between_writes`] to the state backend under test.
fn held_between_state_writes(pid: u32, db: &Path) -> Held {
    held_between_writes(pid, db, crate::common::state::state_url_under_test())
}

/// How many parquet parts the directory `out` holds.
fn parts_under(out: &Path) -> usize {
    crate::common::runner::files_under(out)
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .count()
}

/// A run met while it was alive: how it ended, and what the cell did beside it.
pub struct Met<T> {
    /// What the live run printed, and its exit.
    pub run: std::process::Output,
    /// What the action beside it returned.
    pub acted: T,
    outlived: bool,
}

impl<T> Met<T> {
    /// The run and the action's result; panics unless the run outlived the action (a command that must answer beside a LIVE run).
    pub fn answered_while_alive(self) -> (std::process::Output, T) {
        assert!(
            self.outlived,
            "fixture: the live run ended before the command beside it answered"
        );
        (self.run, self.acted)
    }
}

/// Poll until `ready`; `Err` when the run has `exited` first or `ceiling` passed, so nothing is done beside a run that is not there.
pub(crate) fn wait_mid_run(
    mut ready: impl FnMut() -> bool,
    mut exited: impl FnMut() -> bool,
    ceiling: std::time::Duration,
) -> Result<(), String> {
    let t0 = std::time::Instant::now();
    loop {
        if exited() {
            return Err("the run exited before it was seen mid-export".to_string());
        }
        if ready() {
            return Ok(());
        }
        if t0.elapsed() >= ceiling {
            return Err(format!(
                "the run did not reach its mid-run mark in {ceiling:?}"
            ));
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
}

/// Why paths made read-only are not a resource taken away, else `None`: there must be one, and a write must be refused.
pub(crate) fn not_taken_away(
    what: Local,
    paths: &[PathBuf],
    still_writable: bool,
) -> Option<String> {
    if paths.is_empty() {
        return Some(format!(
            "sabotage: no {what:?} of this rig to make read-only"
        ));
    }
    still_writable.then(|| {
        format!("sabotage: the {what:?} is still writable after chmod (running as root?): nothing was taken away")
    })
}

/// The part paths more than one of `manifests` (parsed manifest documents) declares, sorted.
pub(crate) fn declared_twice(manifests: &[serde_json::Value]) -> Vec<String> {
    let mut seen = std::collections::BTreeMap::<&str, usize>::new();
    for part in manifests
        .iter()
        .filter_map(|m| m["parts"].as_array())
        .flatten()
    {
        if let Some(path) = part["path"].as_str() {
            *seen.entry(path).or_default() += 1;
        }
    }
    seen.into_iter()
        .filter(|(_, n)| *n > 1)
        .map(|(p, _)| p.to_string())
        .collect()
}

/// The parts of `manifest` whose name does not hold the stamp of the run that declares them (run id `<export>_<yyyymmdd>T<hhmmss>.<mmm>_<pid>`, stamp `<yyyymmdd>_<hhmmss>_<mmm>_<pid>`, or with the `T` kept in a keyset part), sorted.
pub(crate) fn not_named_by_its_run(manifest: &serde_json::Value) -> Vec<String> {
    let (run_id, export) = (
        manifest["run_id"].as_str().unwrap_or_default(),
        manifest["export_name"].as_str().unwrap_or_default(),
    );
    let own = run_id
        .strip_prefix(export)
        .unwrap_or(run_id)
        .replace('.', "_");
    let heads = [
        format!("{export}{}_", own.replace('T', "_")),
        format!("{export}{own}_"),
    ];
    let mut odd: Vec<String> = manifest["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| p["path"].as_str())
        .filter(|path| !heads.iter().any(|head| path.starts_with(head)))
        .map(str::to_string)
        .collect();
    odd.sort();
    odd
}

/// An export's run lease held by a thread of the cell until dropped.
pub struct LeaseHeld(Option<(std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>)>);

impl Drop for LeaseHeld {
    fn drop(&mut self) {
        if let Some((release, holder)) = self.0.take() {
            drop(release);
            let _ = holder.join();
        }
    }
}

/// A local resource made read-only until dropped: the rule that names its paths, and the write bits taken.
pub struct ReadOnly {
    what: Local,
    dir: PathBuf,
    out: PathBuf,
    bits: u32,
}

impl ReadOnly {
    /// The paths that are this resource now: SQLite creates and removes `-wal`, `-shm` and `-journal` beside the state while it is away.
    fn paths(&self) -> Vec<PathBuf> {
        match self.what {
            Local::Destination => vec![self.out.clone()],
            Local::StateDirectory => vec![self.dir.clone()],
            Local::State => state_files(&self.dir),
        }
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        chmod(self.paths(), |mode| mode | self.bits);
    }
}

/// A small volume of its own that a cell fills and frees: a disk image on macOS, a tmpfs elsewhere, unmounted on drop.
pub struct TinyVolume {
    at: tempfile::TempDir,
}

/// Run `cmd`, its words apart; `Err` says what it answered.
fn ran(cmd: &[&str]) -> Result<(), String> {
    let out = std::process::Command::new(cmd[0])
        .args(&cmd[1..])
        .output()
        .map_err(|e| format!("{cmd:?}: {e}"))?;
    if out.status.success() {
        return Ok(());
    }
    Err(format!("{cmd:?}: {}", String::from_utf8_lossy(&out.stderr)))
}

impl TinyVolume {
    /// Mount a volume of `megabytes`; `None`, with the skip recorded, where the cell may not mount one.
    pub fn mounted(megabytes: u32) -> Option<Self> {
        let at = tempfile::tempdir().expect("a mount point");
        let mount = at.path().join("mnt");
        std::fs::create_dir(&mount).expect("mkdir the mount point");
        let dir = mount.to_string_lossy();
        if cfg!(target_os = "macos") {
            let image = at.path().join("volume.dmg").to_string_lossy().to_string();
            let size = format!("{megabytes}m");
            ran(&[
                "hdiutil", "create", "-size", &size, "-fs", "HFS+", "-volname", "rivet", "-quiet",
                &image,
            ])
            .and_then(|()| {
                ran(&[
                    "hdiutil",
                    "attach",
                    "-nobrowse",
                    "-quiet",
                    "-mountpoint",
                    &dir,
                    &image,
                ])
            })
            .unwrap_or_else(|why| panic!("{why}"));
        } else {
            if let Err(why) = ran(&["sudo", "-n", "true"]) {
                crate::common::skip_needs(
                    crate::common::Need::Volume,
                    &format!(
                        "no volume this cell may fill: a tmpfs needs root without a password: {why}"
                    ),
                );
                return None;
            }
            let options = format!("size={megabytes}m,mode=0777");
            ran(&[
                "sudo", "-n", "mount", "-t", "tmpfs", "-o", &options, "rivet", &dir,
            ])
            .unwrap_or_else(|why| panic!("{why}"));
        }
        Some(Self { at })
    }

    /// The root of the volume.
    pub fn path(&self) -> PathBuf {
        self.at.path().join("mnt")
    }

    /// Fill the volume, again while a writer beside the cell frees what it staged; panics unless a write to it is then refused.
    pub fn fill(&self) {
        use std::io::Write as _;
        let mut ballast = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.path().join(".ballast"))
            .expect("open the ballast");
        let mut takes = |bytes: usize| {
            let block = vec![0u8; bytes];
            ballast
                .write_all(&block)
                .and_then(|()| ballast.sync_data())
                .is_ok()
        };
        for _ in 0..20 {
            for bytes in [1 << 16, 512] {
                while takes(bytes) {}
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        if let Some(why) = not_filled(takes(8192)) {
            panic!("{why}");
        }
    }

    /// Give the space back.
    pub fn free(&self) {
        std::fs::remove_file(self.path().join(".ballast")).expect("remove the ballast");
    }
}

impl Drop for TinyVolume {
    fn drop(&mut self) {
        let dir = self.path().to_string_lossy().to_string();
        let _ = if cfg!(target_os = "macos") {
            ran(&["hdiutil", "detach", "-quiet", "-force", &dir])
        } else {
            ran(&["sudo", "-n", "umount", "-l", &dir])
        };
    }
}

/// Why a volume a cell filled is not full, else `None`: a further write must be refused.
pub(crate) fn not_filled(still_writable: bool) -> Option<String> {
    still_writable.then(|| {
        "sabotage: the volume still takes a write after it was filled: nothing was taken away"
            .to_string()
    })
}

/// The SQLite state files in `dir`.
fn state_files(dir: &Path) -> Vec<PathBuf> {
    crate::common::runner::files_under(dir)
        .into_iter()
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(".rivet_state.db"))
        })
        .collect()
}

/// Give each of `paths` that is still there the mode `to(its mode)`: the paths changed, and the modes they had.
fn chmod(paths: Vec<PathBuf>, to: impl Fn(u32) -> u32) -> Vec<(PathBuf, u32)> {
    use std::os::unix::fs::PermissionsExt as _;
    paths
        .into_iter()
        .filter_map(|p| {
            let mode = std::fs::metadata(&p).ok()?.permissions().mode();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(to(mode))).ok()?;
            Some((p, mode))
        })
        .collect()
}

/// Whether a write to `p` (a new file in a directory, an append to a file) still succeeds.
fn writable(p: &Path) -> bool {
    if p.is_dir() {
        let probe = p.join(".sabotage-probe");
        let ok = std::fs::write(&probe, b"").is_ok();
        let _ = std::fs::remove_file(&probe);
        ok
    } else {
        std::fs::OpenOptions::new().append(true).open(p).is_ok()
    }
}

impl Rig {
    /// This rig reading ten rows every `ms` milliseconds, so its run stays alive long enough to be met.
    pub fn slowed(self, ms: u32) -> Self {
        self.source_line("tuning:")
            .source_line("  batch_size: 10")
            .source_line(&format!("  throttle_ms: {ms}"))
    }

    /// Whether this rig's local destination holds a parquet part yet.
    pub fn has_a_part(&self) -> bool {
        parts_under(&self.out_dir()) > 0
    }

    /// The run `pid` of this rig held still, inside no write to the Postgres state `state_url` (empty: the SQLite state beside the config), until the guard goes.
    pub fn held_still(&self, pid: u32, state_url: &str) -> Held {
        let db = self.config_path().with_file_name(".rivet_state.db");
        let url = (!state_url.is_empty()).then(|| state_url.to_string());
        held_between_writes(pid, &db, url)
    }

    /// Counts the parquet parts at this rig's fake-gcs destination that `before` does not name, for [`crate::common::forward::TcpForward::hold_reads_once`].
    pub fn new_gcs_parts_counter(
        &self,
        before: &[String],
    ) -> impl Fn() -> usize + Send + Sync + 'static {
        let (bucket, prefix) = self.fake_gcs_destination();
        let (bucket, before) = (bucket.to_string(), before.to_vec());
        move || {
            let names = crate::common::fake_gcs_names(&bucket, &prefix).into_iter();
            names
                .filter(|n| n.ends_with(".parquet") && !before.contains(n))
                .count()
        }
    }

    /// Counts the parquet parts at this rig's local destination, for [`crate::common::forward::TcpForward::hold_reads_once`].
    pub fn parts_counter(&self) -> impl Fn() -> usize + Send + Sync + 'static {
        let out = self.out_dir();
        move || parts_under(&out)
    }

    /// Start `rivet run` and hand it back alive once `ready`; panics when it exits first.
    pub fn spawn_mid_run(
        &self,
        envs: &[(&str, &str)],
        ready: impl Fn(&Rig) -> bool,
    ) -> Spawned<'_> {
        self.spawn_mid_run_args(&[], envs, ready)
    }

    /// [`Rig::spawn_mid_run`] with `extra` arguments on the command line.
    pub fn spawn_mid_run_args(
        &self,
        extra: &[&str],
        envs: &[(&str, &str)],
        ready: impl Fn(&Rig) -> bool,
    ) -> Spawned<'_> {
        let mut live = self.spawn_args_env(extra, envs);
        let mut exited = false;
        let seen = wait_mid_run(
            || ready(self),
            || {
                exited = std::process::Child::try_wait(&mut live)
                    .expect("try_wait")
                    .is_some();
                exited
            },
            CEILING,
        );
        if let Err(why) = seen {
            if !exited {
                let _ = live.kill();
            }
            let said = live.wait_with_output().expect("reap the run");
            panic!("fixture: {why}\n{}", String::from_utf8_lossy(&said.stderr));
        }
        live
    }

    /// Start `rivet run`, wait until `ready`, do `act` beside it and reap it; panics unless the run was alive when `act` began.
    pub fn beside_a_live_run<T>(
        &self,
        envs: &[(&str, &str)],
        ready: impl Fn(&Rig) -> bool,
        act: impl FnOnce(&Rig) -> T,
    ) -> Met<T> {
        self.beside(envs, ready, |r, _| act(r), |_| false, |_, _| {})
    }

    /// Do `act` beside a run of this rig in the middle of its read through `front`: after its first part, or within its only one when the table is a megabyte or more. The run is handed back ungraded, and [`Met::answered_while_alive`] says it was still reading.
    pub fn mid_read<T>(
        &self,
        front: &crate::common::forward::TcpForward,
        envs: &[(&str, &str)],
        act: impl FnOnce(&Rig) -> T,
    ) -> Met<T> {
        let held = front.hold_mid_read(self.parts_counter());
        self.beside_a_live_run(envs, |_| held.reached(), |r| held.during(|| act(r)))
    }

    /// Do `act` beside a `rivet compact` of this rig that waits in the middle of reading a file of the table through `store`; `act` itself may read no file that long. The compact is handed back ungraded.
    pub fn mid_compact<T>(
        &self,
        store: &crate::common::forward::TcpForward,
        envs: &[(&str, &str)],
        act: impl FnOnce(&Rig) -> T,
    ) -> Met<T> {
        store.hold_answers_after(crate::common::forward::MID_READ);
        let mut compact = self
            .signalable_command(&self.cli_argv(&["compact"]), envs)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn rivet compact");
        let ended = |c: &mut std::process::Child| c.try_wait().expect("try_wait").is_some();
        let reached = wait_mid_run(|| store.holds_an_answer(), || ended(&mut compact), CEILING);
        let acted = reached.map(|()| act(self));
        let outlived = !ended(&mut compact);
        store.let_answers_through();
        let run = compact.wait_with_output().expect("reap the compact");
        let acted = acted.unwrap_or_else(|e| {
            panic!(
                "compact: {e}; it said {}",
                String::from_utf8_lossy(&run.stderr)
            )
        });
        Met {
            run,
            acted,
            outlived,
        }
    }

    /// [`Rig::beside_a_live_run`] with the run held still while `act` runs, so the run cannot end or move before `act` has.
    pub fn beside_a_held_run<T>(
        &self,
        ready: impl Fn(&Rig) -> bool,
        act: impl FnOnce(&Rig) -> T,
    ) -> Met<T> {
        let held = |r: &Rig, pid| {
            let db = r.config_path().with_file_name(".rivet_state.db");
            let _held = held_between_state_writes(pid, &db);
            act(r)
        };
        self.beside(&[], ready, held, |_| false, |_, _| {})
    }

    /// [`Rig::beside_a_live_run`] with the run held still from its part number `parts` until `act` has answered: the run works beside a quick command, and outlives a slow one.
    pub fn beside_a_run_that_waits<T>(
        &self,
        envs: &[(&str, &str)],
        parts: usize,
        act: impl FnOnce(&Rig) -> T,
    ) -> Met<T> {
        let out = self.out_dir();
        let db = self.config_path().with_file_name(".rivet_state.db");
        let tick = std::time::Duration::from_millis(25);
        let met = |r: &Rig, pid| {
            let (acting, answered) = std::sync::mpsc::channel::<()>();
            std::thread::scope(|threads| {
                threads.spawn(move || {
                    while parts_under(&out) < parts {
                        if answered.recv_timeout(tick)
                            != Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                        {
                            return;
                        }
                    }
                    let _held = held_between_state_writes(pid, &db);
                    let _ = answered.recv();
                });
                let acted = act(r);
                drop(acting);
                acted
            })
        };
        self.beside(envs, Rig::has_a_part, met, |_| false, |_, _| {})
    }

    /// [`Rig::beside_a_live_run`] for an action that may take the run's lease first: a run that did not exit 0 while `took_over(&acted)` is logged ungraded, as in [`Rig::runs_at_once`] (a snapshot cannot tell what the action removed from what the refused run left).
    pub fn beside_a_live_run_it_may_refuse<T>(
        &self,
        envs: &[(&str, &str)],
        ready: impl Fn(&Rig) -> bool,
        act: impl FnOnce(&Rig) -> T,
        took_over: impl Fn(&T) -> bool,
    ) -> Met<T> {
        self.beside(envs, ready, |r, _| act(r), took_over, |_, _| {})
    }

    /// [`Rig::beside_a_live_run`] for an action that takes the SOURCE away: a run that still ends with exit 0 is graded against the source, so `restore` puts it back after the run has exited and before it is graded.
    pub fn beside_a_live_run_over_a_source_taken<T>(
        &self,
        envs: &[(&str, &str)],
        ready: impl Fn(&Rig) -> bool,
        act: impl FnOnce(&Rig) -> T,
        restore: impl FnOnce(&Rig, &T),
    ) -> Met<T> {
        self.beside(envs, ready, |r, _| act(r), |_| false, restore)
    }

    /// The one bracket behind the `beside_a_live_run*` family: `restore` runs only for a run that exited 0, before the reaping that grades it.
    fn beside<T>(
        &self,
        envs: &[(&str, &str)],
        ready: impl Fn(&Rig) -> bool,
        act: impl FnOnce(&Rig, u32) -> T,
        took_over: impl Fn(&T) -> bool,
        restore: impl FnOnce(&Rig, &T),
    ) -> Met<T> {
        let mut live = self.spawn_mid_run(envs, ready);
        let acted = act(self, live.id());
        // Polled on the child itself: `Spawned::try_wait` grades a run the moment it exits, before
        // `took_over` can say the action took its lease first.
        let outlived = std::process::Child::try_wait(&mut live)
            .expect("try_wait")
            .is_none();
        let t0 = std::time::Instant::now();
        let status = loop {
            if let Some(status) = std::process::Child::try_wait(&mut live).expect("try_wait") {
                break status;
            }
            if t0.elapsed() >= CEILING {
                let _ = live.kill();
                let _ = live.wait();
                panic!("the live run did not end within {CEILING:?} of the action beside it");
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        };
        if status.success() {
            restore(self, &acted);
        }
        let run = match !status.success() && took_over(&acted) {
            true => live.reaped_beside_a_delivery(status),
            false => live.wait_with_output().expect("reap the run"),
        };
        Met {
            run,
            acted,
            outlived,
        }
    }

    /// Start `n` `rivet run` of this rig back to back and reap them once all have ended: what each printed and its exit. Each is graded like any other run, except a run that did not exit 0 while another of the group delivered: by then that delivery's marker, manifest and state rows are in the snapshot, so it is logged ungraded and the delivery's grade covers the prefix.
    pub fn runs_at_once(&self, n: usize) -> Vec<std::process::Output> {
        let mut live: Vec<Spawned<'_>> = (0..n).map(|_| self.spawn_args_env(&[], &[])).collect();
        let ended: Vec<std::process::ExitStatus> = live
            .iter_mut()
            .map(|run| {
                std::process::Child::wait(run).expect("wait for a run started beside another")
            })
            .collect();
        let one_delivered = ended.iter().any(|s| s.success());
        live.into_iter()
            .zip(ended)
            .map(|(run, status)| match one_delivered && !status.success() {
                true => run.reaped_beside_a_delivery(status),
                false => run.wait_with_output().expect("reap the run"),
            })
            .collect()
    }

    /// The part paths more than one run-unique manifest of this rig's local destination declares: one file two runs both claim.
    pub fn parts_declared_twice(&self) -> Vec<String> {
        declared_twice(&self.manifests())
    }

    /// The declared parts of this rig's local destination that are not named after the run that declares them.
    pub fn parts_not_named_by_their_run(&self) -> Vec<String> {
        self.manifests()
            .iter()
            .flat_map(not_named_by_its_run)
            .collect()
    }

    /// Every run-unique manifest of this rig's local destination, parsed.
    fn manifests(&self) -> Vec<serde_json::Value> {
        crate::common::parquet::declared_manifests(&self.out_dir())
            .iter()
            .map(|m| {
                serde_json::from_slice(&std::fs::read(m).expect("read a manifest"))
                    .expect("a JSON manifest")
            })
            .collect()
    }

    /// Delete the lease files of this rig's SQLite state (what a live checkpointed run locks); panics when there is none.
    pub fn delete_lease_files(&self) -> usize {
        let cfg = self.config_path();
        let leases: Vec<PathBuf> =
            crate::common::runner::files_under(cfg.parent().expect("a config directory"))
                .into_iter()
                .filter(|p| p.to_string_lossy().contains(".rivet_state.db.lease-"))
                .collect();
        assert!(
            !leases.is_empty(),
            "sabotage: no lease file beside this rig's state to delete"
        );
        for l in &leases {
            std::fs::remove_file(l).expect("delete the lease file");
        }
        leases.len()
    }

    /// Hold the run lease `key` on the state `state_url` names (none: SQLite beside the config) as another process would, until the guard is dropped.
    pub fn hold_the_lease(&self, key: String, state_url: Option<String>) -> LeaseHeld {
        let cfg = self.config_path().display().to_string();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (held, is_held) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let state = match state_url {
                Some(url) => rivet::state::StateStore::open_at_ref(
                    &rivet::state::StateRef::Postgres(url.into()),
                ),
                None => rivet::state::StateStore::open(&cfg),
            }
            .expect("the rig's state");
            let _lease = state
                .leases()
                .try_load_lease(&key)
                .expect("take the lease")
                .expect("the cell holds the export's run lease");
            held.send(()).expect("the cell waits for the lease");
            let _ = released.recv();
        });
        is_held.recv().expect("the holder took the lease");
        LeaseHeld(Some((release, holder)))
    }

    /// Make a local resource of this rig read-only until the guard is dropped; panics unless it exists and a write to it is then refused.
    pub fn read_only(&self, what: Local) -> ReadOnly {
        let cfg = self.config_path();
        let dir = cfg.parent().expect("a config directory").to_path_buf();
        if let Local::StateDirectory = what {
            // The last connection to close checkpoints and removes `-wal` and `-shm`, as a finished run does.
            rusqlite::Connection::open(dir.join(".rivet_state.db"))
                .and_then(|c| c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())))
                .expect("checkpoint the state");
            let state: Vec<PathBuf> = state_files(&dir)
                .into_iter()
                .filter(|p| !p.to_string_lossy().contains(".rivet_state.db.lease-"))
                .collect();
            assert_eq!(
                state.len(),
                1,
                "fixture: a state no process has open is one file beside its lease sidecars, with no -wal or -shm: {state:?}"
            );
        }
        let mut guard = ReadOnly {
            what,
            dir,
            out: self.out_dir(),
            bits: 0,
        };
        let taken = chmod(guard.paths(), |mode| mode & !0o222);
        guard.bits = taken
            .iter()
            .fold(0, |bits, (_, mode)| bits | (mode & 0o222));
        let paths: Vec<PathBuf> = taken.into_iter().map(|(p, _)| p).collect();
        if let Some(why) = not_taken_away(what, &paths, paths.iter().any(|p| writable(p))) {
            drop(guard);
            panic!("{why}");
        }
        guard
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CEILING, Local, Met, Rig, TinyVolume, declared_twice, not_filled, not_named_by_its_run,
        not_taken_away, wait_mid_run,
    };
    use std::path::PathBuf;

    #[test]
    fn nothing_is_done_beside_a_run_that_exited_or_never_got_there() {
        let soon = std::time::Duration::from_millis(60);
        let mut polls = 0;
        let third = || {
            polls += 1;
            polls >= 3
        };
        assert_eq!(wait_mid_run(third, || false, CEILING), Ok(()));
        assert_eq!(
            wait_mid_run(|| true, || true, CEILING),
            Err("the run exited before it was seen mid-export".to_string())
        );
        assert_eq!(
            wait_mid_run(|| false, || false, soon),
            Err(format!(
                "the run did not reach its mid-run mark in {soon:?}"
            ))
        );
    }

    #[test]
    fn a_resource_that_is_not_there_or_still_writable_was_not_taken_away() {
        let p = vec![PathBuf::from("out")];
        assert_eq!(not_taken_away(Local::Destination, &p, false), None);
        assert!(
            not_taken_away(Local::State, &[], false)
                .is_some_and(|w| w.contains("no State of this rig"))
        );
        assert!(
            not_taken_away(Local::Destination, &p, true)
                .is_some_and(|w| w.contains("still writable"))
        );
    }

    #[test]
    fn a_part_two_manifests_declare_is_found_and_one_each_is_not() {
        let m = |paths: &[&str]| serde_json::json!({ "parts": paths.iter().map(|p| serde_json::json!({ "path": p })).collect::<Vec<_>>() });
        assert_eq!(
            declared_twice(&[m(&["a.parquet"]), m(&["b.parquet", "a.parquet"])]),
            ["a.parquet"]
        );
        assert!(declared_twice(&[m(&["a.parquet"]), m(&["b.parquet"]), m(&[])]).is_empty());
        assert!(declared_twice(&[serde_json::json!({})]).is_empty());
    }

    #[test]
    fn a_part_is_named_by_its_run_only_when_it_holds_the_run_stamp() {
        let m = |paths: &[&str]| {
            serde_json::json!({
                "run_id": "orders_20261008T174117.653_33972",
                "export_name": "orders",
                "parts": paths.iter().map(|p| serde_json::json!({ "path": p })).collect::<Vec<_>>(),
            })
        };
        let own = [
            "orders_20261008_174117_653_33972_9f3a1c0b5d7e2a41.parquet",
            "orders_20261008_174117_653_33972_9f3a1c0b5d7e2a41_part1.parquet",
            "orders_20261008T174117_653_33972_pk_w0_1.parquet",
        ];
        assert!(not_named_by_its_run(&m(&own)).is_empty());
        let other = [
            "orders_20261008T174117_653_33973_pk_w0_1.parquet",
            "orders_20261008_174117_653_33973_9f3a1c0b5d7e2a41.parquet",
            "orders_20261008_174122_776.parquet",
        ];
        assert_eq!(
            not_named_by_its_run(&m(&[own[0], other[2], other[1], other[0]])),
            other
        );
    }

    #[test]
    fn a_read_only_destination_refuses_a_write_until_the_guard_goes() {
        let rig = Rig::pg_batch("beside_read_only");
        let out = rig.out_dir();
        std::fs::create_dir_all(&out).unwrap();
        let guard = rig.read_only(Local::Destination);
        assert!(std::fs::write(out.join("part.parquet"), b"x").is_err());
        drop(guard);
        assert!(std::fs::write(out.join("part.parquet"), b"x").is_ok());
        assert!(rig.has_a_part());
    }

    #[test]
    fn a_state_file_sqlite_creates_while_the_state_is_away_is_given_back_too() {
        let rig = Rig::pg_batch("beside_state_sibling");
        let db = rig.config_path().with_file_name(".rivet_state.db");
        let open = || rusqlite::Connection::open(&db).expect("open the state");
        open()
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t (x);")
            .expect("a WAL state, closed: one file");
        let guard = rig.read_only(Local::State);
        let write = "INSERT INTO t VALUES (1)";
        assert!(open().execute(write, []).is_err());
        assert!(
            db.with_file_name(".rivet_state.db-shm").is_file(),
            "fixture: the refused write left a `-shm` beside the state"
        );
        drop(guard);
        open()
            .execute(write, [])
            .expect("the state takes a write once it is given back");
    }

    #[test]
    #[should_panic(expected = "no State of this rig to make read-only")]
    fn a_state_that_is_not_there_cannot_be_made_read_only() {
        let _ = Rig::pg_batch("beside_no_state").read_only(Local::State);
    }

    #[test]
    #[should_panic(expected = "the live run ended before the command beside it answered")]
    fn a_command_that_answered_after_the_run_ended_did_not_answer_beside_it() {
        use std::os::unix::process::ExitStatusExt as _;
        let met = Met {
            run: std::process::Output {
                status: std::process::ExitStatus::from_raw(0),
                stdout: Vec::new(),
                stderr: Vec::new(),
            },
            acted: (),
            outlived: false,
        };
        let _ = met.answered_while_alive();
    }

    #[test]
    fn a_volume_that_still_takes_a_write_was_not_filled() {
        assert!(not_filled(true).is_some_and(|why| why.contains("nothing was taken away")));
        assert_eq!(not_filled(false), None);
    }

    #[test]
    fn a_filled_volume_refuses_a_write_until_it_is_freed() {
        let Some(volume) = TinyVolume::mounted(4) else {
            return;
        };
        let file = volume.path().join("part");
        std::fs::write(&file, vec![0u8; 8192]).expect("an empty volume takes a write");
        volume.fill();
        assert!(std::fs::write(&file, vec![0u8; 65536]).is_err());
        volume.free();
        std::fs::write(&file, vec![0u8; 65536]).expect("a freed volume takes a write");
    }
}

use anyhow::OrCode as _;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak, mpsc};
use std::time::{Duration, Instant};

use crate::config::dial::postgres::Pg as _;
use crate::error::{Result, codes};
use crate::state::pg_session::PgSession;

use crate::state::{StateRef, StateStore};

/// One holder at a time per key (a warehouse table, an export's checkpointed run).
pub struct LoadLease<'a> {
    store: &'a StateStore,
    key: String,
    holder: String,
    _file: Option<std::fs::File>,
    /// The 0.32.1 file of the same key, held shared so a 0.32.1 run of it and this one exclude each other.
    _legacy: Option<std::fs::File>,
    kept: Option<(Arc<Keeper>, u64)>,
}

impl LoadLease<'_> {
    /// Whether this process still holds the lease.
    pub fn is_held(&self) -> bool {
        self.kept
            .as_ref()
            .is_none_or(|(keeper, id)| keeper.shared.holds(*id))
    }

    /// Whether the state still records the lease as ours, asked now and renewed by the asking, so one that only ran out is taken again; a state that does not answer leaves it to [`LoadLease::is_held`].
    pub fn confirm(&self) -> bool {
        let Some((keeper, id)) = &self.kept else {
            return true;
        };
        if seeded!("expired-lease-not-taken-again", true, false) {
            return self.is_held();
        }
        let sent = Instant::now();
        let ours = self.store.db.query_opt(
            "UPDATE state_lease SET expires_at = now() + CAST(CAST(?1 AS TEXT) AS INTERVAL) \
             WHERE lease_key = ?2 AND holder = ?3 RETURNING CAST(1 AS BIGINT)",
            &[
                format!("{} seconds", keeper.shared.ttl).into(),
                self.key.as_str().into(),
                self.holder.as_str().into(),
            ],
            |r| r.i64(0),
        );
        match ours {
            Ok(row) => {
                let mine = (self.key.clone(), self.holder.clone());
                let asked = [(*id, mine.0.clone(), mine.1.clone())];
                keeper
                    .shared
                    .settle(&asked, &row.map(|_| mine).into_iter().collect(), sent);
                self.is_held()
            }
            Err(e) => {
                log::warn!(target: "rivet::state::load_lease", "state lease '{}': could not be asked for ({e:#})", self.key);
                self.is_held()
            }
        }
    }
}

impl Drop for LoadLease<'_> {
    fn drop(&mut self) {
        for file in [&self._file, &self._legacy].into_iter().flatten() {
            use std::os::unix::io::AsRawFd;
            #[expect(
                unsafe_code,
                reason = "the lease is released by an explicit flock unlock"
            )]
            // SAFETY: `file` owns the open descriptor for the whole call.
            unsafe {
                libc::flock(file.as_raw_fd(), libc::LOCK_UN)
            };
        }
        if let Some((keeper, id)) = self.kept.take() {
            keeper.shared.rows().remove(&id);
            crate::error::best_effort(
                "giving a lease back",
                self.store.db.execute(
                    "DELETE FROM state_lease WHERE lease_key = ?1 AND holder = ?2",
                    &[self.key.as_str().into(), self.holder.as_str().into()],
                ),
            );
        }
    }
}

#[cfg(any(test, feature = "testkit"))]
impl<'a> LoadLease<'a> {
    /// A held lease on `key` as a Postgres state grants one, kept by a keeper with no thread and no connection.
    pub fn kept_for_test(store: &'a StateStore, key: &str) -> Self {
        let shared = Arc::new(Shared {
            ttl: 30,
            alive: AtomicBool::new(true),
            next_id: AtomicU64::new(0),
            rows: Mutex::new(HashMap::new()),
        });
        let id = shared.keep(key, "h:1:1", Instant::now());
        let keeper = Arc::new(Keeper {
            shared,
            stop: None,
            thread: None,
        });
        Self {
            store,
            key: key.to_string(),
            holder: "h:1:1".to_string(),
            _file: None,
            _legacy: None,
            kept: Some((keeper, id)),
        }
    }

    /// Lose the lease the way a renewal that found another holder on its row does.
    pub fn lose_for_test(&self) {
        if let Some((keeper, _)) = &self.kept {
            let shared = &keeper.shared;
            shared.settle(&shared.asked(), &HashSet::new(), Instant::now());
        }
    }
}

/// One `state_lease` row the keeper renews.
struct Kept {
    key: String,
    holder: String,
    renewed: Instant,
    lost: bool,
}

impl Kept {
    /// Whether the row is still ours `age` after its last renewal: not lost, and less than a whole `ttl` seconds old.
    fn fresh(&self, age: Duration, ttl: u64) -> bool {
        !self.lost && age < Duration::from_secs(ttl)
    }
}

/// What the keeper's thread and the leases it keeps share.
struct Shared {
    ttl: u64,
    alive: AtomicBool,
    next_id: AtomicU64,
    rows: Mutex<HashMap<u64, Kept>>,
}

impl Shared {
    /// The kept rows; a poisoned lock still answers.
    fn rows(&self) -> MutexGuard<'_, HashMap<u64, Kept>> {
        self.rows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Start keeping `key` for `holder`, whose row was written at `granted`.
    fn keep(&self, key: &str, holder: &str, granted: Instant) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let kept = Kept {
            key: key.to_string(),
            holder: holder.to_string(),
            renewed: granted,
            lost: false,
        };
        self.rows().insert(id, kept);
        id
    }

    /// Whether row `id` is still ours: the keeper runs, the row was ours at its last renewal, and that was within the TTL.
    fn holds(&self, id: u64) -> bool {
        self.alive.load(Ordering::Relaxed)
            && self
                .rows()
                .get(&id)
                .is_some_and(|k| k.fresh(k.renewed.elapsed(), self.ttl))
    }

    /// The `(id, key, holder)` of every row to renew.
    fn asked(&self) -> Vec<(u64, String, String)> {
        self.rows()
            .iter()
            .map(|(id, k)| (*id, k.key.clone(), k.holder.clone()))
            .collect()
    }

    /// Record one renewal sent at `sent`: an asked row among `ours` is fresh, any other asked row is lost.
    fn settle(
        &self,
        asked: &[(u64, String, String)],
        ours: &HashSet<(String, String)>,
        sent: Instant,
    ) {
        let mut rows = self.rows();
        for (id, key, holder) in asked {
            let Some(kept) = rows.get_mut(id) else {
                continue;
            };
            if ours.contains(&(key.clone(), holder.clone())) {
                kept.renewed = sent;
            } else if !kept.lost {
                kept.lost = true;
                log::error!(target: "rivet::state::load_lease", "state lease '{key}': lost — another process holds it now");
            }
        }
    }

    /// Renew every kept row in one statement.
    fn renew(&self, session: &PgSession) -> Result<()> {
        let asked = self.asked();
        if asked.is_empty() {
            return Ok(());
        }
        let keys: Vec<String> = asked.iter().map(|(_, k, _)| k.clone()).collect();
        let holders: Vec<String> = asked.iter().map(|(_, _, h)| h.clone()).collect();
        let ttl = format!("{} seconds", self.ttl);
        let sent = Instant::now();
        let rows = session
            .ask(true, move |client| {
                client.query(
                    "UPDATE state_lease AS l SET expires_at = now() + CAST($3::text AS INTERVAL) \
             FROM unnest($1::text[], $2::text[]) AS mine(lease_key, holder) \
             WHERE l.lease_key = mine.lease_key AND l.holder = mine.holder \
             RETURNING l.lease_key, l.holder",
                    &[&keys, &holders, &ttl],
                )
            })?
            .pg_as(&codes::STATE_BACKEND_FAILED)?;
        let ours = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        self.settle(&asked, &ours, sent);
        Ok(())
    }
}

/// Marks the keeper dead when its thread ends, a panic included.
struct Dead<'a>(&'a AtomicBool);

impl Drop for Dead<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// The keeper's thread: renew every third of the TTL until the keeper is dropped; a failed renewal is tried again each second, and a lease not renewed within the TTL is not held.
fn keep_alive(session: &PgSession, shared: &Shared, stopped: &mpsc::Receiver<()>) {
    let _dead = Dead(&shared.alive);
    let every = Duration::from_secs(shared.ttl.div_ceil(3));
    let mut next = every;
    while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(next) {
        next = match shared.renew(session) {
            Ok(()) => every,
            Err(e) => {
                log::warn!(target: "rivet::state::load_lease", "state lease keeper: renewal failed ({e:#}); retrying");
                Duration::from_secs(1)
            }
        };
    }
}

/// One connection and one thread that renew every Postgres lease this process holds on one state database.
struct Keeper {
    shared: Arc<Shared>,
    stop: Option<mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Keeper {
    /// Connect to `url` and start renewing; no lease is kept by a keeper that could not connect.
    fn start(url: &str, ttl: u64) -> Result<Self> {
        let session = PgSession::open(url)?;
        let shared = Arc::new(Shared {
            ttl,
            alive: AtomicBool::new(true),
            next_id: AtomicU64::new(0),
            rows: Mutex::new(HashMap::new()),
        });
        let (stop, stopped) = mpsc::channel();
        let thread = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("rivet-lease-keeper".into())
                .spawn(move || keep_alive(&session, &shared, &stopped))
                .or_code(&codes::STATE_LEASE_KEEPER_UNAVAILABLE)?
        };
        Ok(Self {
            shared,
            stop: Some(stop),
            thread: Some(thread),
        })
    }
}

impl Drop for Keeper {
    fn drop(&mut self) {
        drop(self.stop.take());
        if self.thread.take().is_some_and(|t| t.join().is_err()) {
            log::error!(target: "rivet::state::load_lease", "state lease keeper: its thread panicked; the leases it kept were lost");
        }
    }
}

/// The keepers of this process, one per state database URL.
static KEEPERS: Mutex<Vec<(String, Weak<Keeper>)>> = Mutex::new(Vec::new());

/// This process's running keeper for `url`, started first when there is none.
fn keeper_for(url: &str, ttl: u64) -> Result<Arc<Keeper>> {
    let mut keepers = KEEPERS.lock().unwrap_or_else(PoisonError::into_inner);
    let running = keepers
        .iter()
        .filter(|(u, _)| u == url)
        .filter_map(|(_, k)| k.upgrade())
        .find(|k| k.shared.alive.load(Ordering::Relaxed));
    if let Some(keeper) = running {
        return Ok(keeper);
    }
    let keeper = Arc::new(Keeper::start(url, ttl)?);
    keepers.retain(|(u, k)| u != url && k.strong_count() > 0);
    keepers.push((url.to_string(), Arc::downgrade(&keeper)));
    Ok(keeper)
}

/// The refusal of a lease whose keeper could not be started.
fn keeper_unavailable(key: &str, cause: &anyhow::Error) -> anyhow::Error {
    crate::error::coded_over(
        codes::STATE_LEASE_KEEPER_UNAVAILABLE,
        format!(
            "cannot take the lease on `{key}`: the connection that keeps this process's leases \
             alive could not be opened ({cause:#}). Nothing ran under the lease. rivet holds one \
             state connection per worker plus one for the lease keeper: free connections on the \
             state database (or raise its `max_connections`), raise the open-file limit \
             (`ulimit -n`), or lower `--pool`, then run again."
        ),
        cause,
    )
}

/// Seconds a Postgres lease outlives its last renewal (`RIVET_STATE_LEASE_TTL_S`, default 30).
fn lease_ttl_s() -> u64 {
    crate::host_env::EnvVar::StateLeaseTtlS
        .var()
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&t| t > 0)
        .unwrap_or(30)
}

/// A holder id (`host:pid:nonce:pid space`) as a sentence names it.
fn holder_text(holder: &str) -> String {
    let mut parts = holder.splitn(3, ':');
    match (parts.next(), parts.next()) {
        (Some(host), Some(pid)) => format!("pid {pid} on host {host}"),
        _ => format!("`{holder}`"),
    }
}

/// This host's name, the part of a holder id that says where its pid lives.
pub(super) fn host_name() -> String {
    let mut buf = [0u8; 256];
    #[expect(unsafe_code, reason = "gethostname has no safe spelling in std")]
    // SAFETY: `buf` is writable for the `buf.len()` bytes passed.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    let name = buf.split(|&b| b == 0).next().unwrap_or_default();
    if rc == 0 {
        String::from_utf8_lossy(name).into_owned()
    } else {
        String::new()
    }
}

/// The pid space this process runs in, one per container: the machine's boot id and the pid namespace on Linux, `None` when they cannot be read; empty where the OS has one pid space.
fn pid_space() -> Option<String> {
    if !cfg!(target_os = "linux") {
        return Some(String::new());
    }
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let namespace = std::fs::read_link("/proc/self/ns/pid").ok()?;
    Some(format!("{}/{}", boot.trim(), namespace.display()))
}

/// Where a lease holder runs: a pid can be probed only from its own place.
pub(super) struct Place {
    host: String,
    pid_space: Option<String>,
}

impl Place {
    /// The place of this process.
    pub(super) fn here() -> Self {
        Self {
            host: host_name(),
            pid_space: pid_space(),
        }
    }

    /// The holder id of process `pid` in this place: `host:pid:nonce`, then `:` and the pid space when it is known.
    pub(super) fn holder(&self, pid: u32, nonce: i64) -> String {
        let id = format!("{}:{pid}:{nonce}", self.host);
        match &self.pid_space {
            Some(space) => format!("{id}:{space}"),
            None => id,
        }
    }

    /// Whether a holder's `host` and `space` are this place; an unknown pid space on either side is not.
    fn is(&self, host: &str, space: Option<&str>) -> bool {
        host == self.host && space.is_some() && space == self.pid_space.as_deref()
    }
}

/// Whether `holder` (`host:pid:nonce:pid space`) names a process in THIS place that no longer exists.
fn holder_is_dead_here(holder: &str, here: &Place) -> bool {
    let mut parts = holder.splitn(4, ':');
    let (Some(host), Some(pid)) = (
        parts.next(),
        parts.next().and_then(|p| p.parse::<i32>().ok()),
    ) else {
        return false;
    };
    let ours = seeded!(
        "lease-of-another-container-taken",
        host == here.host,
        here.is(host, parts.nth(1))
    );
    if !(seeded!("foreign-lease-taken-before-expiry", true, ours) && pid > 0) {
        return false;
    }
    #[expect(unsafe_code, reason = "kill with signal 0 is the pid liveness probe")]
    // SAFETY: signal 0 only probes the pid and takes no pointer.
    let probe_failed = unsafe { libc::kill(pid, 0) } != 0;
    probe_failed && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

/// `s` as one safe file-name segment, anything outside `[A-Za-z0-9._-]` as `-`: the one sanitizer of the manifest copy, the SQLite load lease and the CDC part names.
pub fn file_token(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect()
}

/// The longest readable part of a lease file name; the hash after it keeps the name one per key.
const LEASE_TOKEN_CHARS: usize = 64;

/// A file-name token of the lease `key`: a readable part and a hash of the raw key, so two keys never share one lease file.
fn lease_file_token(key: &str) -> String {
    if seeded!("lease-file-named-by-a-lossy-token", true, false) {
        return file_token(key);
    }
    let readable: String = file_token(key).chars().take(LEASE_TOKEN_CHARS).collect();
    format!(
        "{readable}-{:016x}",
        xxhash_rust::xxh3::xxh3_64(key.as_bytes())
    )
}

/// The sidecar an SQLite-state lease locks: beside the DB file, one per lease key.
fn lease_path(db: &std::path::Path, key: &str) -> std::path::PathBuf {
    let token = lease_file_token(key);
    if db.to_string_lossy() == ":memory:" {
        return std::env::temp_dir().join(format!("rivet-{}-{token}.lease", std::process::id()));
    }
    let mut name = db.file_name().map(|n| n.to_os_string()).unwrap_or_default();
    name.push(format!(".lease-{token}"));
    db.with_file_name(name)
}

/// `path`, a lease file of the state `db`, opened and locked `how` (`LOCK_EX` / `LOCK_SH`) without waiting.
fn flocked(
    db: &std::path::Path,
    path: &std::path::Path,
    how: libc::c_int,
) -> Result<Option<std::fs::File>> {
    use std::os::unix::io::AsRawFd;
    let file = if seeded!("unwritable-state-run-exports", true, false) {
        crate::private_file::create_like(path, db)
            .or_else(|_| std::fs::File::open(path))
            .or_code(&codes::STATE_NOT_WRITABLE)?
    } else {
        crate::private_file::create_like(path, db).or_code(&codes::STATE_NOT_WRITABLE)?
    };
    #[expect(unsafe_code, reason = "the lease is a non-blocking flock on its file")]
    // SAFETY: `file` owns the open descriptor for the whole call.
    let locked = unsafe { libc::flock(file.as_raw_fd(), how | libc::LOCK_NB) } == 0;
    if locked {
        return Ok(Some(file));
    }
    let err = std::io::Error::last_os_error();
    if err.kind() == std::io::ErrorKind::WouldBlock {
        return Ok(None);
    }
    Err(anyhow::Error::surfaced(&codes::STATE_NOT_WRITABLE, err))
}

/// The lease file 0.32.1 locked for `key` (named by the lossy token alone), while a run of that release may still hold it.
fn legacy_lease_path(db: &std::path::Path, key: &str) -> Option<std::path::PathBuf> {
    if seeded!(
        "lease-upgrade-window-unguarded",
        db.to_string_lossy() != ":never:",
        db.to_string_lossy() == ":memory:"
    ) {
        return None;
    }
    let mut name = db.file_name().map(|n| n.to_os_string()).unwrap_or_default();
    name.push(format!(".lease-{}", file_token(key)));
    Some(db.with_file_name(name))
}

/// The first lease file beside the SQLite state `db`, by name, that another open file holds, as `(file name, holder)`.
pub(super) fn sqlite_lease_held(db: &std::path::Path) -> std::io::Result<Option<(String, String)>> {
    use std::os::unix::io::AsRawFd;
    let Some(name) = db.file_name() else {
        return Ok(None);
    };
    let prefix = format!("{}.lease-", name.to_string_lossy());
    let dir = db
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let mut leases: Vec<String> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(&prefix))
        .collect();
    leases.sort();
    for lease in leases {
        let file = std::fs::File::open(dir.join(&lease))?;
        #[expect(
            unsafe_code,
            reason = "the lease probe is a non-blocking flock on its file"
        )]
        // SAFETY: `file` owns the open descriptor for the whole call.
        let free = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0;
        if free {
            #[expect(
                unsafe_code,
                reason = "the probe's lock is released by an explicit flock unlock"
            )]
            // SAFETY: `file` owns the open descriptor for the whole call.
            unsafe {
                libc::flock(file.as_raw_fd(), libc::LOCK_UN)
            };
            continue;
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::WouldBlock {
            return Ok(Some((lease, lease_holder_on_sqlite())));
        }
        return Err(err);
    }
    Ok(None)
}

/// The holder of an SQLite-state lease as a sentence names it: the `flock` records no pid.
fn lease_holder_on_sqlite() -> String {
    "another rivet process on this host".to_string()
}

/// The first `state_lease` row, by key, a live holder keeps (unexpired, and not a dead pid in this place), as `(key, holder)`.
pub(super) fn pg_lease_held(
    tx: &mut impl postgres::GenericClient,
) -> std::result::Result<Option<(String, String)>, postgres::Error> {
    let present: bool = tx
        .query_one("SELECT to_regclass('state_lease') IS NOT NULL", &[])?
        .get(0);
    if !present {
        return Ok(None);
    }
    let here = Place::here();
    let rows = tx.query(
        "SELECT lease_key, holder FROM state_lease WHERE expires_at > now() ORDER BY lease_key",
        &[],
    )?;
    Ok(rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .find(|(_, holder)| !holder_is_dead_here(holder, &here))
        .map(|(key, holder)| (key, holder_text(&holder))))
}

/// How long a take of a lease another live process holds waits, in seconds (`--lock-wait`); 0 answers at once.
static LOCK_WAIT_S: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Set how long this process waits for a lease another live process holds (`--lock-wait`).
pub fn set_lock_wait(seconds: u64) {
    LOCK_WAIT_S.store(seconds, std::sync::atomic::Ordering::Relaxed);
}

/// How long this process waits for a lease another live process holds, in seconds.
pub fn lock_wait_s() -> u64 {
    LOCK_WAIT_S.load(std::sync::atomic::Ordering::Relaxed)
}

/// What a lease timeout says of the command before it, when the command changed nothing.
pub const NOTHING_DONE: &str = "nothing was done";

/// How often a waiting take says again that it is waiting.
pub(super) const WAIT_NOTE_EVERY: Duration = Duration::from_secs(60);

/// Whether a waiting take says again that it waits: the first time, then once per `every`.
pub(super) fn note_due(noted: Option<Instant>, every: Duration) -> bool {
    noted.is_none_or(|at| at.elapsed() >= every)
}

/// The longest pause between two attempts of a waiting take.
pub(super) const WAIT_POLL: Duration = Duration::from_secs(1);

/// The leases two loads of one table wait on.
pub struct Leases<'a> {
    pub(super) store: &'a StateStore,
}

impl<'a> Leases<'a> {
    /// Take `key`, trying again while another live process holds it for up to `--lock-wait`.
    pub fn take_lease_waiting(
        &self,
        key: &str,
        what: &dyn Fn() -> String,
    ) -> Result<Option<LoadLease<'a>>> {
        self.take_lease_waiting_saying(key, NOTHING_DONE, what)
    }

    /// [`Leases::take_lease_waiting`] whose timeout says `outcome` of what the command did before it, where the plain take says nothing was done.
    pub fn take_lease_waiting_saying(
        &self,
        key: &str,
        outcome: &str,
        what: &dyn Fn() -> String,
    ) -> Result<Option<LoadLease<'a>>> {
        self.take_lease_waiting_for(key, Duration::from_secs(lock_wait_s()), outcome, what)
    }

    /// [`Leases::take_lease_waiting`] for up to `wait`.
    fn take_lease_waiting_for(
        &self,
        key: &str,
        wait: Duration,
        outcome: &str,
        what: &dyn Fn() -> String,
    ) -> Result<Option<LoadLease<'a>>> {
        let started = Instant::now();
        let mut noted: Option<Instant> = None;
        loop {
            if let Some(lease) = self.try_load_lease(key)? {
                return Ok(Some(lease));
            }
            if wait.is_zero() {
                return Ok(None);
            }
            let waited = started.elapsed();
            let Some(left) = wait.checked_sub(waited).filter(|left| !left.is_zero()) else {
                crate::rivet_bail!(
                    crate::error::codes::STATE_LOCK_TIMEOUT,
                    "{}, held by {}, was still held after {} s (`--lock-wait {}`); {}. Retry \
                     once it ends, or give `--lock-wait` more seconds",
                    what(),
                    self.lease_holder(key)?,
                    waited.as_secs(),
                    wait.as_secs(),
                    outcome
                );
            };
            if note_due(noted, WAIT_NOTE_EVERY) {
                log::warn!(target: "rivet::state::load_lease",
                    "{} is held by {}: waiting up to {} s for it (`--lock-wait`)",
                    what(),
                    self.lease_holder(key)?,
                    wait.as_secs()
                );
                noted = Some(Instant::now());
            }
            std::thread::sleep(WAIT_POLL.min(left));
        }
    }

    /// Who holds `key`, as far as the state records: a PostgreSQL holder names its host and pid.
    fn lease_holder(&self, key: &str) -> Result<String> {
        if let StateRef::Sqlite(_) = &self.store.db.state_ref {
            return Ok(lease_holder_on_sqlite());
        }
        let holder = self.store.db.query_opt(
            "SELECT holder FROM state_lease WHERE lease_key = ?1",
            &[key.into()],
            |r| r.text(0),
        )?;
        Ok(holder.map_or_else(|| "another rivet process".to_string(), |h| holder_text(&h)))
    }

    /// Try to take the load lease for `key` (the target table); `None` when another process holds it.
    pub fn try_load_lease(&self, key: &str) -> Result<Option<LoadLease<'a>>> {
        let granted = self.grant(key)?;
        self.store.db.kept.forget();
        Ok(granted)
    }

    /// The lease for `key`, if no other process holds it.
    fn grant(&self, key: &str) -> Result<Option<LoadLease<'a>>> {
        match &self.store.db.state_ref {
            StateRef::Postgres(url) => {
                let ttl = lease_ttl_s();
                let here = Place::here();
                let made = keeper_for(url.expose(), ttl);
                let keeper = seeded!(
                    "lease-granted-without-a-keeper",
                    made.as_ref().ok().cloned(),
                    Some(made.map_err(|e| keeper_unavailable(key, &e))?)
                );
                let granted = Instant::now();
                let holder = here.holder(
                    std::process::id(),
                    chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default(),
                );
                let mut got = self.store.db.query_opt(
                    "INSERT INTO state_lease (lease_key, holder, expires_at) \
                     VALUES (?1, ?2, now() + CAST(CAST(?3 AS TEXT) AS INTERVAL)) \
                     ON CONFLICT (lease_key) DO UPDATE SET holder = EXCLUDED.holder, \
                     expires_at = EXCLUDED.expires_at WHERE state_lease.expires_at < now() \
                     RETURNING CAST(1 AS BIGINT)",
                    &[
                        key.into(),
                        holder.as_str().into(),
                        format!("{ttl} seconds").into(),
                    ],
                    |r| r.i64(0),
                )?;
                if got.is_none() {
                    let current = self.store.db.query_opt(
                        "SELECT holder FROM state_lease WHERE lease_key = ?1",
                        &[key.into()],
                        |r| r.text(0),
                    )?;
                    if let Some(dead) = current.filter(|h| holder_is_dead_here(h, &here)) {
                        got = self.store.db.query_opt(
                            "UPDATE state_lease SET holder = ?1, \
                             expires_at = now() + CAST(CAST(?2 AS TEXT) AS INTERVAL) \
                             WHERE lease_key = ?3 AND holder = ?4 RETURNING CAST(1 AS BIGINT)",
                            &[
                                holder.as_str().into(),
                                format!("{ttl} seconds").into(),
                                key.into(),
                                dead.as_str().into(),
                            ],
                            |r| r.i64(0),
                        )?;
                    }
                }
                if got.is_none() {
                    return Ok(None);
                }
                let kept = keeper.map(|k| {
                    let id = k.shared.keep(key, &holder, granted);
                    (k, id)
                });
                Ok(Some(LoadLease {
                    store: self.store,
                    key: key.to_string(),
                    holder,
                    _file: None,
                    _legacy: None,
                    kept,
                }))
            }
            StateRef::Sqlite(db) => {
                use std::os::unix::io::AsRawFd;
                let Some(file) = flocked(db, &lease_path(db, key), libc::LOCK_EX)? else {
                    return Ok(None);
                };
                let legacy = match legacy_lease_path(db, key) {
                    Some(old) => match flocked(db, &old, libc::LOCK_SH)? {
                        Some(f) => Some(f),
                        None => {
                            #[expect(
                                unsafe_code,
                                reason = "the lease is released by an explicit flock unlock"
                            )]
                            // SAFETY: `file` owns the open descriptor for the whole call.
                            unsafe {
                                libc::flock(file.as_raw_fd(), libc::LOCK_UN)
                            };
                            return Ok(None);
                        }
                    },
                    None => None,
                };
                let lease = LoadLease {
                    store: self.store,
                    key: key.to_string(),
                    holder: String::new(),
                    _file: Some(file),
                    _legacy: legacy,
                    kept: None,
                };
                crate::state::copied::refuse_a_copied_state(db).map(|()| Some(lease))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::load_lease::{
        Dead, Keeper, Kept, LoadLease, Place, Shared, holder_is_dead_here, host_name,
        keeper_unavailable,
    };
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};

    /// The pid of a process that ran here and is gone.
    fn dead_pid() -> u32 {
        let mut child = std::process::Command::new("true").spawn().unwrap();
        child.wait().unwrap();
        child.id()
    }

    /// Only a holder in THIS place whose process is gone may be taken over without the TTL.
    #[test]
    fn a_dead_holder_on_this_host_is_recognised_and_nothing_else_is() {
        let here = Place::here();
        let dead = dead_pid();
        assert!(holder_is_dead_here(&here.holder(dead, 1), &here));
        let me = std::process::id();
        assert!(
            !holder_is_dead_here(&here.holder(me, 1), &here),
            "a live holder"
        );
        let elsewhere = Place {
            host: "elsewhere".to_string(),
            pid_space: here.pid_space.clone(),
        };
        assert!(
            !holder_is_dead_here(&elsewhere.holder(dead, 1), &here),
            "another host"
        );
        assert!(
            !holder_is_dead_here("garbage", &here),
            "an unparseable holder"
        );
        let space = here.pid_space.clone().unwrap();
        assert!(
            !holder_is_dead_here(&format!("{}:-99999:1:{space}", here.host), &here),
            "a negative pid"
        );
    }

    /// A pid that is dead here says nothing of a holder in another container under the same host name, nor of one that names no pid space.
    #[test]
    fn a_holder_in_another_container_of_the_same_host_name_is_not_dead_here() {
        let here = Place::here();
        let dead = dead_pid();
        let in_space = |pid_space: Option<&str>| Place {
            host: here.host.clone(),
            pid_space: pid_space.map(str::to_string),
        };
        assert!(
            !holder_is_dead_here(&in_space(Some("boot/pid:[2]")).holder(dead, 1), &here),
            "another container"
        );
        let unnamed = in_space(None).holder(dead, 1);
        assert_eq!(unnamed, format!("{}:{dead}:1", here.host));
        assert!(
            !holder_is_dead_here(&unnamed, &here),
            "a holder of an older release"
        );
        assert!(
            !holder_is_dead_here(&unnamed, &in_space(None)),
            "neither pid space is known"
        );
    }

    /// The pid space names this machine's boot and this process's pid namespace, read independently of `pid_space`.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_pid_space_is_the_boot_and_the_pid_namespace() {
        use crate::state::load_lease::pid_space;
        let read = std::process::Command::new("sh")
            .args([
                "-c",
                "printf %s/%s \"$(cat /proc/sys/kernel/random/boot_id)\" \"$(readlink /proc/self/ns/pid)\"",
            ])
            .output()
            .unwrap();
        assert_eq!(pid_space().unwrap(), String::from_utf8_lossy(&read.stdout));
    }

    /// The host part of a holder id is the OS hostname, read independently of `host_name`.
    #[test]
    fn the_holder_host_is_the_os_hostname() {
        let os = std::process::Command::new("hostname").output().unwrap();
        assert_eq!(host_name(), String::from_utf8_lossy(&os.stdout).trim());
    }

    /// A keeper's shared state holding nothing, as a running keeper has it.
    fn shared(ttl: u64) -> Shared {
        Shared {
            ttl,
            alive: AtomicBool::new(true),
            next_id: AtomicU64::new(0),
            rows: Mutex::new(HashMap::new()),
        }
    }

    /// The `(key, holder)` pairs a renewal returned.
    fn ours(pairs: &[(&str, &str)]) -> HashSet<(String, String)> {
        pairs
            .iter()
            .map(|(k, h)| (k.to_string(), h.to_string()))
            .collect()
    }

    /// A kept row is held while the keeper runs, and not once the keeper's thread has ended.
    #[test]
    fn a_lease_is_held_only_while_its_keeper_runs() {
        let s = shared(30);
        let id = s.keep("p.d.orders", "h:1:1", Instant::now());
        assert!(s.holds(id));
        assert!(!s.holds(id + 1), "a row the keeper never kept");
        drop(Dead(&s.alive));
        assert!(!s.holds(id), "the keeper's thread ended");
    }

    /// A row last renewed a whole TTL ago is not held, whatever the keeper last heard.
    #[test]
    fn a_lease_not_renewed_within_its_ttl_is_not_held() {
        let s = shared(30);
        let now = Instant::now();
        let fresh = s.keep(
            "p.d.a",
            "h:1:1",
            now.checked_sub(Duration::from_secs(29)).unwrap(),
        );
        let stale = s.keep(
            "p.d.b",
            "h:1:2",
            now.checked_sub(Duration::from_secs(30)).unwrap(),
        );
        assert!(s.holds(fresh));
        assert!(!s.holds(stale));
    }

    /// The TTL boundary is exclusive: a row is ours up to, and not at, one whole TTL after its last renewal.
    #[test]
    fn a_lease_exactly_one_ttl_old_is_not_held() {
        let kept = |lost| Kept {
            key: "p.d.a".to_string(),
            holder: "h:1:1".to_string(),
            renewed: Instant::now(),
            lost,
        };
        let ttl = Duration::from_secs(30);
        assert!(kept(false).fresh(ttl.checked_sub(Duration::from_nanos(1)).unwrap(), 30));
        assert!(!kept(false).fresh(ttl, 30), "exactly one TTL old");
        assert!(!kept(true).fresh(Duration::ZERO, 30), "a lost row");
    }

    /// A lease a keeper keeps answers for its own row: held while the row is ours, not once a renewal lost it.
    #[test]
    fn a_kept_lease_is_held_until_its_keeper_loses_its_row() {
        let store = StateStore::open_in_memory().unwrap();
        let lease = LoadLease::kept_for_test(&store, "p.d.orders");
        let other = LoadLease::kept_for_test(&store, "p.d.other");
        assert!(lease.is_held());
        lease.lose_for_test();
        assert!(!lease.is_held(), "a renewal found another holder");
        assert!(other.is_held(), "another keeper's row is untouched");
    }

    /// A keeper whose thread needs no connection.
    fn keeper_with_thread(linger: Duration) -> Keeper {
        let shared = Arc::new(shared(30));
        let (stop, stopped) = mpsc::channel::<()>();
        let thread = {
            let shared = shared.clone();
            std::thread::spawn(move || {
                let _dead = Dead(&shared.alive);
                let _ = stopped.recv();
                std::thread::sleep(linger);
            })
        };
        Keeper {
            shared,
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    /// Dropping a keeper tells its thread to stop and returns only once the thread has ended.
    #[test]
    fn dropping_a_keeper_stops_its_thread_and_waits_for_it_to_end() {
        let keeper = keeper_with_thread(Duration::from_millis(300));
        let shared = keeper.shared.clone();
        let id = shared.keep("p.d.orders", "h:1:1", Instant::now());
        assert!(shared.holds(id), "the thread runs while the keeper lives");
        drop(keeper);
        assert!(
            !shared.holds(id),
            "the thread had ended when the drop returned"
        );
    }

    /// One renewal answers for every asked row: the rows that came back are fresh, the others are lost for good.
    #[test]
    fn one_renewal_settles_every_kept_row() {
        let s = shared(30);
        let granted = Instant::now().checked_sub(Duration::from_secs(20)).unwrap();
        let a = s.keep("p.d.a", "h:1:1", granted);
        let b = s.keep("p.d.b", "h:1:2", granted);
        let c = s.keep("p.d.c", "h:1:3", granted);
        let mut asked = s.asked();
        asked.sort();
        assert_eq!(
            asked,
            vec![
                (a, "p.d.a".to_string(), "h:1:1".to_string()),
                (b, "p.d.b".to_string(), "h:1:2".to_string()),
                (c, "p.d.c".to_string(), "h:1:3".to_string()),
            ]
        );
        let late = s.keep("p.d.late", "h:1:4", granted);
        s.rows().remove(&c);
        let sent = Instant::now();
        s.settle(
            &asked,
            &ours(&[("p.d.a", "h:1:1"), ("p.d.c", "h:1:3")]),
            sent,
        );
        let rows = s.rows();
        assert_eq!((rows[&a].renewed, rows[&a].lost), (sent, false));
        assert_eq!((rows[&b].renewed, rows[&b].lost), (granted, true));
        assert_eq!((rows[&late].renewed, rows[&late].lost), (granted, false));
        assert!(!rows.contains_key(&c), "a released row is not kept again");
        drop(rows);
        assert!(s.holds(a) && !s.holds(b));
        s.settle(
            &asked,
            &ours(&[("p.d.a", "h:1:1"), ("p.d.b", "h:1:2")]),
            sent,
        );
        assert!(
            !s.holds(b),
            "a lost row stays lost when the row is ours again"
        );
    }

    /// A row of the same key under another holder is not ours.
    #[test]
    fn a_row_renewed_for_another_holder_is_lost() {
        let s = shared(30);
        let id = s.keep("p.d.a", "h:1:1", Instant::now());
        s.settle(&s.asked(), &ours(&[("p.d.a", "h:2:9")]), Instant::now());
        assert!(!s.holds(id));
    }

    /// The refusal of a lease with no keeper carries its code, the cause and what frees a connection.
    #[test]
    fn a_lease_without_a_keeper_is_refused_by_code() {
        let e = keeper_unavailable("p.d.orders", &test_anyhow!("too many clients"));
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_STATE_LEASE_KEEPER_UNAVAILABLE")
        );
        assert_eq!(
            e.to_string(),
            "cannot take the lease on `p.d.orders`: the connection that keeps this process's \
             leases alive could not be opened (too many clients). Nothing ran under the lease. \
             rivet holds one state connection per worker plus one for the lease keeper: free \
             connections on the state database (or raise its `max_connections`), raise the \
             open-file limit (`ulimit -n`), or lower `--pool`, then run again."
        );
    }

    /// Two loads of one table: the second is refused while the first holds the lease, and admitted once it is dropped.
    #[test]
    fn a_second_load_of_the_same_table_waits_for_the_first_to_release() {
        let a = StateStore::open_in_memory().unwrap();
        let b = StateStore::open_in_memory().unwrap();
        let key = format!("p.d.orders_{}", std::process::id());
        let held = a
            .leases()
            .try_load_lease(&key)
            .unwrap()
            .expect("first holder");
        assert!(held.is_held(), "an flock is held until it is dropped");
        assert!(
            b.leases().try_load_lease(&key).unwrap().is_none(),
            "busy while held"
        );
        assert!(
            b.leases()
                .try_load_lease(&format!("{key}_other"))
                .unwrap()
                .is_some(),
            "another table is independent"
        );
        drop(held);
        assert!(
            b.leases().try_load_lease(&key).unwrap().is_some(),
            "free once released"
        );
    }

    /// A released lease is free at once even while another process holds a copy of its descriptor.
    #[test]
    fn a_released_lease_is_free_while_a_child_still_holds_a_copy_of_its_descriptor() {
        let a = StateStore::open_in_memory().unwrap();
        let key = format!("p.d.copied_{}", std::process::id());
        let held = a
            .leases()
            .try_load_lease(&key)
            .unwrap()
            .expect("first holder");
        let copy = held
            ._file
            .as_ref()
            .expect("a file lease")
            .try_clone()
            .unwrap();
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .stdin(std::process::Stdio::from(copy))
            .spawn()
            .unwrap();
        drop(held);
        let again = a.leases().try_load_lease(&key).unwrap().is_some();
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(again, "the lease must be free once its holder drops it");
    }
}

#[cfg(test)]
mod lease_path_tests {
    use crate::state::load_lease::{lease_file_token, lease_path};

    /// Where the SQLite lease sidecar lives: BESIDE the state DB for a real file, in the temp dir (per process) only for `:memory:`.
    #[test]
    fn the_lease_sidecar_sits_beside_the_state_db() {
        let beside = lease_path(
            std::path::Path::new("/tmp/rivet-x/.rivet_state.db"),
            "p.d.orders",
        );
        assert_eq!(
            beside,
            std::path::Path::new("/tmp/rivet-x/.rivet_state.db").with_file_name(format!(
                ".rivet_state.db.lease-{}",
                lease_file_token("p.d.orders")
            ))
        );
        assert!(
            beside.to_string_lossy().contains(".lease-p.d.orders-"),
            "the name stays readable: {beside:?}"
        );
        let mem = lease_path(std::path::Path::new(":memory:"), "p.d.orders");
        assert!(mem.starts_with(std::env::temp_dir()), "{mem:?}");
        assert!(
            mem.to_string_lossy()
                .contains(&std::process::id().to_string()),
            "an in-memory store leases per process: {mem:?}"
        );
    }
}

#[cfg(test)]
mod lease_file_tests {
    use crate::state::load_lease::{file_token, flocked, lease_path, legacy_lease_path};
    use crate::state::{StateRef, StateStore};

    /// Keys a lossy token reads alike get two lease files, and two stores holding them do not refuse each other.
    #[test]
    fn keys_that_read_alike_get_their_own_lease_file() {
        let pairs = [
            ("orders#1", "orders-1"),
            ("orders x", "orders-x"),
            ("заказы", "товары"), // allow-cyrillic
            (
                "chunk-run:a b@00000000000000ff",
                "chunk-run:a-b@00000000000000ff",
            ),
        ];
        let db = std::path::Path::new("/tmp/rivet-x/.rivet_state.db");
        for (a, b) in pairs {
            assert_eq!(
                file_token(a),
                file_token(b),
                "the pair collides under the lossy token: {a} / {b}"
            );
            assert_ne!(lease_path(db, a), lease_path(db, b), "{a} / {b}");
        }
        assert_eq!(lease_path(db, "orders#1"), lease_path(db, "orders#1"));
        let long = "x".repeat(500);
        let name = lease_path(db, &long);
        assert!(name.file_name().unwrap().len() < 120, "{name:?}");
        assert_ne!(name, lease_path(db, &"x".repeat(501)));

        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path().join("rivet.yaml").to_str().unwrap()).unwrap();
        for (a, b) in pairs {
            let held = store
                .leases()
                .try_load_lease(a)
                .unwrap()
                .expect("the first key");
            assert!(
                store.leases().try_load_lease(b).unwrap().is_some(),
                "a key that reads alike is another lease: {a} / {b}"
            );
            assert!(
                store.leases().try_load_lease(a).unwrap().is_none(),
                "{a} is held"
            );
            drop(held);
        }
    }

    /// A 0.32.1 run (an exclusive lock on the lossy-named file) and a run of this release on the same key exclude each other in both orders.
    #[test]
    fn a_holder_of_the_old_lease_name_and_this_release_exclude_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path().join("rivet.yaml").to_str().unwrap()).unwrap();
        let StateRef::Sqlite(db) = store.db.state_ref.clone() else {
            panic!("a SQLite state");
        };
        let old = legacy_lease_path(&db, "orders x").unwrap();
        let held_by_0_32_1 = flocked(&old, &old, libc::LOCK_EX)
            .unwrap()
            .expect("the old holder");
        assert!(
            store.leases().try_load_lease("orders x").unwrap().is_none(),
            "a 0.32.1 holder excludes"
        );
        assert!(
            store.leases().try_load_lease("orders x").unwrap().is_none(),
            "and keeps excluding"
        );
        held_by_0_32_1.unlock().unwrap();
        drop(held_by_0_32_1);
        let mine = store
            .leases()
            .try_load_lease("orders x")
            .unwrap()
            .expect("free again");
        assert!(
            flocked(&old, &old, libc::LOCK_EX).unwrap().is_none(),
            "this release holding the key excludes a 0.32.1 run of it"
        );
        let alike = store.leases().try_load_lease("orders-x").unwrap();
        assert!(
            alike.is_some(),
            "a key that reads alike is still another lease"
        );
        drop((mine, alike));
        assert!(
            flocked(&old, &old, libc::LOCK_EX).unwrap().is_some(),
            "both let go"
        );
    }
}

#[cfg(test)]
mod lock_wait_tests {
    use crate::state::StateStore;
    use crate::state::load_lease::{NOTHING_DONE, note_due};
    use std::time::{Duration, Instant};

    /// A timeout says what the command did before it.
    #[test]
    fn a_timeout_says_what_the_command_did_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path().join("rivet.yaml").to_str().unwrap()).unwrap();
        let _held = store
            .leases()
            .try_load_lease("t")
            .unwrap()
            .expect("the first take");
        let said = |outcome: &str| {
            format!(
                "{:#}",
                store
                    .leases()
                    .take_lease_waiting_for("t", Duration::from_millis(10), outcome, &|| "lease t"
                        .into())
                    .map(|_| ())
                    .unwrap_err()
            )
        };
        assert!(said(NOTHING_DONE).contains("; nothing was done. Retry once it ends"));
        let half = said("3 of 5 were reset");
        assert!(
            half.contains("; 3 of 5 were reset. Retry once it ends"),
            "{half}"
        );
        assert!(!half.contains("nothing was done"), "{half}");
    }

    /// A waiting take of a held lease stops by code once `wait` ran out, not before and not a poll later.
    #[test]
    fn a_waiting_take_times_out_by_code_when_the_wait_runs_out() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::open(dir.path().join("rivet.yaml").to_str().unwrap()).unwrap();
        let held = store
            .leases()
            .try_load_lease("t")
            .unwrap()
            .expect("the first take");
        let started = Instant::now();
        let err = store
            .leases()
            .take_lease_waiting_for("t", Duration::from_millis(1200), NOTHING_DONE, &|| {
                "lease t".into()
            })
            .map(|_| ())
            .unwrap_err();
        let took = started.elapsed();
        crate::error::assert_coded(&err, "RIVET_STATE_LOCK_TIMEOUT", 2);
        assert!(
            format!("{err:#}").contains("held by another rivet process on this host"),
            "{err:#}"
        );
        assert!(
            took >= Duration::from_millis(1150)
                && took < crate::test_budget::ceiling(Duration::from_millis(1800)),
            "waited {took:?} for a 1.2 s wait"
        );
        drop(held);
        assert!(
            store
                .leases()
                .take_lease_waiting_for("t", Duration::from_secs(5), NOTHING_DONE, &|| "lease t"
                    .into())
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_wait_note_is_due_first_and_then_once_per_period() {
        let every = Duration::from_secs(60);
        assert!(note_due(None, every));
        assert!(!note_due(Some(Instant::now()), every));
        let long_ago = Instant::now().checked_sub(Duration::from_secs(61)).unwrap();
        assert!(note_due(Some(long_ago), every));
    }
}

//! Shared test helpers for live-infrastructure integration tests.

#![allow(dead_code, unused_imports)]

use std::sync::atomic::{AtomicU64, Ordering};

mod bigquery;
mod canon;
mod cells;
mod clickhouse;
mod destination;
mod duckdb;
mod env;
mod forward;
mod mongo;
mod mongo_hold;
mod mssql;
mod mysql;
#[path = "../../src/test_num.rs"]
mod num;
#[cfg(feature = "oracle")]
mod oracle;
mod parquet;
mod pg;
mod refusal;
mod registry;
mod rig;
mod runner;
mod sf_reader;
mod snowflake;
mod sql_engine;
mod stand;
mod state;
mod state_db;
mod storage;
mod tls_stub;
mod toxi;
mod verify;
mod warehouse;

pub use bigquery::*;
pub use canon::*;
pub use cells::*;
pub use clickhouse::*;
pub use destination::*;
pub use duckdb::*;
pub use env::*;
pub use forward::*;
pub use mongo::*;
pub use mongo_hold::*;
pub use mssql::*;
pub use mysql::*;
pub use num::*;
#[cfg(feature = "oracle")]
pub use oracle::*;
pub use parquet::*;
pub use pg::*;
pub use refusal::{FAILED_RUN_LEAVES_ENV, Leftover};
pub use registry::*;
pub use rig::*;
pub use runner::*;
pub use snowflake::*;
pub use sql_engine::*;
pub use state::*;
pub use storage::*;
pub use tls_stub::*;
pub use toxi::*;
pub(crate) use verify::oracle_python;
pub use warehouse::*;

static NAME_COUNTER: AtomicU64 = AtomicU64::new(0);

/// What a live test needs that a hosted runner does not hold; the gate routes a test needing any of these to the devbox half.
#[derive(Clone, Copy, Debug)]
pub enum Need {
    Credential,
    MacOs,
    Stand,
    Timing,
}

impl Need {
    /// The tag a self-skip for this need carries in its reason.
    pub fn tag(self) -> &'static str {
        match self {
            Self::Credential => "credential",
            Self::MacOs => "macos",
            Self::Stand => "stand",
            Self::Timing => "timing",
        }
    }
}

/// Record the skip of a test that lacks `need`, tagged so the gate reads which kind of environment it was missing.
pub fn skip_needs(need: Need, why: &str) {
    skip_live(&format!("[needs {}] {why}", need.tag()));
}

/// Fail unless `measured` is within `bound`: the one place a live test grades wall-clock time, which routes it to the devbox half.
pub fn assert_wall_clock(measured: std::time::Duration, bound: std::time::Duration, what: &str) {
    let _timing = Need::Timing;
    assert!(
        measured <= bound,
        "{what}: took {measured:?}, bound {bound:?}"
    );
}

/// Record a live-test skip: print `RIVET-SKIP <test> — <why>` and append it to the skip log the gate grades.
pub fn skip_live(why: &str) {
    let who = std::thread::current()
        .name()
        .unwrap_or("<unnamed test>")
        .to_string();
    let line = format!("RIVET-SKIP {who} — {why}");
    eprintln!("{line}");
    let path = std::env::var("RIVET_SKIP_LOG").unwrap_or_else(|_| {
        format!(
            "{}/rivet-skips.log",
            std::env::var("CARGO_TARGET_DIR").unwrap_or_else(|_| "target".into())
        )
    });
    if let Some(dir) = std::path::Path::new(&path).parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    use std::io::Write as _;
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        let _ = f.write_all(format!("{line}\n").as_bytes());
    }
}

/// The Postgres state URL `RIVET_TEST_STATE_URL` names, or `None` after recording the skip.
pub fn pg_state_url() -> Option<String> {
    match std::env::var("RIVET_TEST_STATE_URL") {
        Ok(url) if StateBackend::of_url(&url) == StateBackend::Postgres => Some(url),
        Ok(_) => {
            skip_live("RIVET_TEST_STATE_URL is not a postgres URL");
            None
        }
        Err(_) => {
            skip_live("RIVET_TEST_STATE_URL unset");
            None
        }
    }
}

/// The re-baseline remedy every CDC data-loss message prints.
pub const REBASELINE_REMEDY: &str = "Re-baseline the stream in one run: delete the checkpoint \
     file if there is one; move every file out of the export's destination (for a `tables:` \
     export, every table's directory under it): the parts there still hold rows the source may \
     no longer have, and each table's snapshot/_SUCCESS marker goes with them; delete the \
     export's `cdc_snapshot` rows (one per table) from the state DB; give the export \
     `cdc.initial: snapshot` if it has none; and if a warehouse load consumes this stream, \
     truncate its `<table>__changes` table before the next load. That run anchors FIRST and \
     re-reads every table after, so nothing falls between the two. A separate `mode: full` \
     export does not re-baseline the stream.";

/// Edit the JSON checkpoint at `ckpt` in place.
pub fn rewrite_checkpoint(ckpt: &std::path::Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let mut v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(ckpt).expect("a checkpoint to edit"))
            .expect("a JSON checkpoint");
    edit(&mut v);
    std::fs::write(ckpt, v.to_string()).expect("write the edited checkpoint");
}

/// Follow [`REBASELINE_REMEDY`] on a rig with a local destination, step by step as printed.
pub fn follow_rebaseline_remedy(rig: &mut Rig, has_baseline: bool) {
    apply_rebaseline_remedy(rig, has_baseline);
    rig.run_ok();
}

/// The steps of [`REBASELINE_REMEDY`] as printed, up to the run.
pub fn apply_rebaseline_remedy(rig: &mut Rig, has_baseline: bool) {
    let _ = std::fs::remove_file(rig.checkpoint());
    let out = rig.out_dir();
    std::fs::rename(&out, out.with_extension("pre-rebaseline"))
        .expect("move the destination's files aside");
    std::fs::create_dir_all(&out).expect("recreate the destination");
    let cleared = clear_cdc_snapshot(
        &rig.config_path(),
        rig.export_name(),
        &out.to_string_lossy(),
    );
    assert_eq!(
        cleared > 0,
        has_baseline,
        "fixture: {cleared} `cdc_snapshot` row(s) for an export whose baseline is {has_baseline}"
    );
    if !has_baseline {
        rig.amend_cdc_line("initial: snapshot");
    }
}

/// Assert the lost-checkpoint refusal by code with the re-baseline remedy and `says`.
fn assert_lost_checkpoint_refusal(rig: &Rig, says: &[&str]) {
    let out = rig.run_args(&[]);
    assert_refused(
        &out,
        Refused::by_code("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5),
    );
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        says.iter().all(|p| said.contains(p)) && said.contains(REBASELINE_REMEDY),
        "the refusal says {says:?} and names the re-baseline remedy:\n{said}"
    );
}

/// Phrases of the refusal proven by the state DB's anchor record.
fn lost_anchor_phrases(rig: &Rig) -> Vec<String> {
    vec![
        "is missing, but the state DB records that export".to_string(),
        format!("`rivet state reset -c {}", rig.config_path().display()),
    ]
}

/// A checkpoint lost after a delivered run is refused on every later run with nothing written.
pub fn assert_a_lost_checkpoint_is_refused_not_reanchored(s: &mut CdcScenario, baseline: bool) {
    let phrases = match baseline {
        true => vec!["is missing but prior-run evidence exists".to_string()],
        false => lost_anchor_phrases(&s.rig),
    };
    let says: Vec<&str> = phrases.iter().map(String::as_str).collect();
    s.rig.run_ok();
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    let delivered = files_under(&s.rig.out_dir());
    std::fs::remove_file(s.rig.checkpoint()).expect("the checkpoint the run wrote");
    s.insert(2);
    s.settle();
    assert_lost_checkpoint_refusal(&s.rig, &says);
    s.insert(3);
    s.settle();
    assert_lost_checkpoint_refusal(&s.rig, &says);
    assert!(
        !s.rig.checkpoint().exists(),
        "a refused run leaves no checkpoint behind"
    );
    assert_eq!(
        files_under(&s.rig.out_dir()),
        delivered,
        "a refused run writes nothing"
    );
}

/// `rivet state reset` accepts the loss and the stream delivers from the current position.
pub fn assert_state_reset_lifts_a_lost_checkpoint_refusal(s: &mut CdcScenario) {
    let phrases = lost_anchor_phrases(&s.rig);
    let says: Vec<&str> = phrases.iter().map(String::as_str).collect();
    s.rig.run_ok();
    s.insert(1);
    s.settle();
    s.rig.run_ok();
    std::fs::remove_file(s.rig.checkpoint()).expect("the checkpoint the run wrote");
    assert_lost_checkpoint_refusal(&s.rig, &says);
    let reset = s
        .rig
        .cli(&["state", "reset", "--export", s.rig.export_name()]);
    assert!(
        reset.status.success(),
        "`rivet state reset` runs from the refused state:\n{}",
        String::from_utf8_lossy(&reset.stderr)
    );
    s.rig.run_ok();
    s.insert(2);
    s.settle();
    s.rig.run_ok();
}

/// One source write on an `(id, v)` table, engine-neutral.
#[derive(Clone, Copy)]
pub enum Churn {
    Insert(i64),
    Update(i64),
    Delete(i64),
}

impl Churn {
    /// The statement for a SQL engine.
    pub fn sql(self, table: &str) -> String {
        match self {
            Churn::Insert(id) => format!("INSERT INTO {table} (id, v) VALUES ({id}, {id}0)"),
            Churn::Update(id) => format!("UPDATE {table} SET v = 99 WHERE id = {id}"),
            Churn::Delete(id) => format!("DELETE FROM {table} WHERE id = {id}"),
        }
    }
}

/// The text of a run's `RIVET_STATE_CDC_TABLE_REJOINED` refusal, from its code to the end.
pub fn rejoin_refusal(said: String) -> String {
    let at = said
        .find("[RIVET_STATE_CDC_TABLE_REJOINED]")
        .unwrap_or_else(|| panic!("the run names its refusal:\n{said}"));
    said[at..].to_string()
}

/// Every file under `dir`, recursively.
pub fn files_under(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for e in std::fs::read_dir(dir)
        .expect("read the directory")
        .flatten()
    {
        if e.path().is_dir() {
            found.extend(files_under(&e.path()));
        } else {
            found.push(e.path());
        }
    }
    found.sort();
    found
}

/// `tb` leaves `tables:`, changes, and comes back.
pub fn a_table_put_back_is_refused_until_rebaselined(
    mut rig: Rig,
    [ta, tb, tc]: [&str; 3],
    exec: &mut dyn FnMut(&str, Churn),
) {
    for t in [ta, tb, tc] {
        exec(t, Churn::Insert(1));
        exec(t, Churn::Insert(3));
    }
    rig = rig.tables(&[ta, tb, tc]).cdc_line("initial: snapshot");
    rig.run_ok();
    rig = rig.tables(&[ta, tc]);
    exec(tb, Churn::Insert(2));
    exec(tb, Churn::Update(1));
    exec(tb, Churn::Delete(3));
    exec(ta, Churn::Insert(2));
    rig.run_ok();
    rig = rig.tables(&[ta, tb, tc]);
    let dir = rig.out_dir().join(tb);
    let aside = dir.with_extension("before-rejoin");
    let files_out = {
        let (dir, aside) = (dir.clone(), aside.clone());
        move || std::fs::rename(&dir, &aside).expect("move the table's files out")
    };
    let first = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_STATE_CDC_TABLE_REJOINED", 5),
        vec![
            Remedy::wrong(
                "moves the table's files out and keeps its `cdc_snapshot` row",
                Then::Refuses(Refused::by_code("RIVET_STATE_CDC_TABLE_REJOINED", 5)),
                {
                    let files_out = files_out.clone();
                    move |_| files_out()
                },
            ),
            Remedy::new(
                &format!("move every file out of `file://{}`", dir.display()),
                Then::DeliversTheSource,
                {
                    let dir = dir.clone();
                    move |r| {
                        files_out();
                        let cleared = clear_cdc_snapshot(
                            &r.config_path(),
                            r.export_name(),
                            &dir.to_string_lossy(),
                        );
                        assert_eq!(
                            cleared, 1,
                            "fixture: the one `cdc_snapshot` row of the table put back"
                        );
                    }
                },
            ),
        ],
    );
    for said in [
        format!(
            "table `{tb}` is not among the tables this stream captured on its last run ({ta}, {tc})"
        ),
        format!(
            "delete the `cdc_snapshot` row of export '{}', table `{tb}`",
            rig.export_name()
        ),
    ] {
        assert!(first.contains(&said), "the refusal says `{said}`:\n{first}");
    }
    if !first.every_remedy_applied() {
        return;
    }
    assert!(
        dir.join("snapshot").join("_SUCCESS").exists(),
        "the remedy's run took the table's baseline again"
    );
    exec(tb, Churn::Insert(4));
    rig.run_ok();
}

/// `table:` pointed at `tb` over `ta`'s baseline is refused twice.
pub fn a_table_switched_over_a_baseline_is_refused_and_switched_back_continues(
    mut rig: Rig,
    [ta, tb]: [&str; 2],
    repoint: &dyn Fn(Rig, &str) -> Rig,
    exec: &mut dyn FnMut(&str, Churn),
) {
    for t in [ta, tb] {
        exec(t, Churn::Insert(1));
    }
    rig = repoint(rig, ta).cdc_line("initial: snapshot");
    rig.run_ok();
    exec(ta, Churn::Insert(2));
    rig = repoint(rig, tb);
    let before = files_under(&rig.out_dir());
    let first = rejoin_refusal(rig.run_expect_fail());
    assert!(
        first.contains(&format!(
            "table `{tb}` is not among the tables this stream captured on its last run ({ta})"
        )),
        "the refusal names the table and the last capture:\n{first}"
    );
    assert_eq!(
        rejoin_refusal(rig.run_expect_fail()),
        first,
        "the second run refuses for the same reason"
    );
    assert_eq!(
        files_under(&rig.out_dir()),
        before,
        "a refused run writes nothing"
    );
    rig = repoint(rig, ta);
    rig.run_ok();
    assert!(
        files_under(&rig.out_dir()).len() > before.len(),
        "pointed back: the row written before the switch arrives as a change part"
    );
}

/// The sentence a PostgreSQL value refusal names as its remedy for `column`, as the product writes it.
pub fn text_remedy(column: &str) -> String {
    rivet::types::text_remedy(column)
}

/// Whether `said` holds the text remedy for `column`, whitespace-flattened.
pub fn says_text_remedy(said: &str, column: &str) -> bool {
    let flat = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    flat(said).contains(&flat(&text_remedy(column)))
}

pub fn unique_name(prefix: &str) -> String {
    let c = NAME_COUNTER.fetch_add(1, Ordering::SeqCst);
    let pid = std::process::id();
    format!("{prefix}_{pid}_{c}")
}

/// The 8-hex FNV-1a tag of `host`, the value `dev/pytools/registry.py::host_tag` computes for this machine.
fn host_tag_of(host: &[u8]) -> String {
    let hash = host.iter().fold(0x811c_9dc5_u32, |h, &b| {
        (h ^ u32::from(b)).wrapping_mul(0x0100_0193)
    });
    format!("{hash:08x}")
}

/// `f` with its fraction cut off, as an `i64`; panics when it is not finite or does not fit.
pub fn i64_trunc(f: f64) -> i64 {
    format!("{:.0}", f.trunc()).parse().unwrap()
}

/// A `unique_name` that also carries this machine's tag, `<prefix>_h<tag>_<pid>_<n>`, so only a sweep on this machine may judge its pid dead.
pub fn host_unique_name(prefix: &str) -> String {
    let mut buf = [0u8; 256];
    // SAFETY: buf is a writable 256-byte buffer and its length is passed.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    assert_eq!(rc, 0, "gethostname failed");
    let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    unique_name(&format!("{prefix}_h{}", host_tag_of(&buf[..len])))
}

/// RAII cross-process lock for the suite's QUIET WINDOW.
pub struct QuietWindowGuard {
    _file: std::fs::File,
}

/// Cross-PROCESS serialization keyed by `name`.
pub fn cross_process_serial(name: &str) -> QuietWindowGuard {
    use std::os::unix::io::AsRawFd;
    let path = std::env::temp_dir().join(format!("rivet_qa_serial_{name}.lock"));
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)
        .unwrap_or_else(|e| panic!("open serial lock {}: {e}", path.display()));
    // SAFETY: the fd belongs to the File alive in this scope and flock reads no memory.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        panic!(
            "flock(LOCK_EX) on {} failed: {}",
            path.display(),
            std::io::Error::last_os_error()
        );
    }
    QuietWindowGuard { _file: file }
}

/// The stand's pgBouncer (one server connection) for one cell alone.
pub fn pgbouncer_alone() -> QuietWindowGuard {
    require_alive(LiveService::PgBouncer);
    cross_process_serial("pgbouncer")
}

/// Make the pooler's one server connection forget every prepared statement.
pub fn forget_pooled_statements() {
    postgres::Client::connect(PGBOUNCER_URL, postgres::NoTls)
        .expect("pgbouncer")
        .batch_execute("DEALLOCATE ALL")
        .expect("DEALLOCATE ALL through pgbouncer");
}

/// The backend behind the transaction pooler and every setting of its session with where it was set.
pub fn pooled_session() -> (i32, Vec<(String, String, String)>) {
    let mut c = postgres::Client::connect(PGBOUNCER_URL, postgres::NoTls).expect("pgbouncer");
    let pid = c.query_one("SELECT pg_backend_pid()", &[]).unwrap().get(0);
    let settings = c
        .query(
            "SELECT name, setting, source FROM pg_settings ORDER BY name",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    (pid, settings)
}

/// The pooled session after the pooler's one server connection gave back the text formats an earlier client set on it.
pub fn pooled_session_without_set_formats() -> (i32, Vec<(String, String, String)>) {
    postgres::Client::connect(PGBOUNCER_URL, postgres::NoTls)
        .expect("pgbouncer")
        .batch_execute(
            "RESET TimeZone; RESET DateStyle; RESET IntervalStyle; RESET bytea_output; \
             RESET extra_float_digits",
        )
        .expect("RESET through pgbouncer");
    let session = pooled_session();
    let formats = [
        "TimeZone",
        "DateStyle",
        "IntervalStyle",
        "bytea_output",
        "extra_float_digits",
    ];
    let set: Vec<_> = (session.1.iter())
        .filter(|(name, _, source)| formats.contains(&name.as_str()) && source == "session")
        .collect();
    assert!(
        set.is_empty(),
        "fixture: the pooled connection still carries a session SET: {set:?}"
    );
    session
}

/// RAII background-writer.
pub struct BgWriter {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl BgWriter {
    pub fn spawn<F>(body: F) -> Self
    where
        F: FnOnce(&std::sync::atomic::AtomicBool) + Send + 'static,
    {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s2 = stop.clone();
        let handle = std::thread::spawn(move || body(&s2));
        Self {
            stop,
            handle: Some(handle),
        }
    }

    /// Stop + join now (idempotent).
    pub fn stop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for BgWriter {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

pub fn quiet_window_guard() -> QuietWindowGuard {
    use std::os::unix::io::AsRawFd;
    let path = std::env::temp_dir().join("rivet_qa_quiet_window.lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)
        .unwrap_or_else(|e| panic!("open quiet-window lock {}: {e}", path.display()));
    // SAFETY: the fd belongs to the File alive in this scope and flock reads no memory.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        panic!(
            "flock(LOCK_EX) on {} failed: {}",
            path.display(),
            std::io::Error::last_os_error()
        );
    }
    QuietWindowGuard { _file: file }
}

/// Peak resident memory of any child process this test binary has reaped, in bytes.
#[cfg(unix)]
pub fn peak_child_rss_bytes() -> u64 {
    // SAFETY: zeroed is a valid value of this plain C struct.
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: ru is a writable rusage the call fills.
    if unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut ru) } != 0 {
        return 0;
    }
    let raw = u64::try_from(ru.ru_maxrss.max(0)).unwrap();
    if cfg!(target_os = "macos") {
        raw
    } else {
        raw * 1024
    }
}

#[cfg(not(unix))]
pub fn peak_child_rss_bytes() -> u64 {
    0
}

#[cfg(test)]
mod unique_name_tests {
    use super::*;

    /// A name is `<prefix>_<pid>_<n>` and nothing more: Oracle (30 bytes) and a MySQL user (32) leave no room for a third part.
    #[test]
    fn a_name_is_the_prefix_plus_pid_and_counter_only() {
        let prefix = "pm_check_equals_run_u";
        let name = unique_name(prefix);
        let rest = name
            .strip_prefix(prefix)
            .and_then(|r| r.strip_prefix('_'))
            .unwrap();
        let parts: Vec<&str> = rest.split('_').collect();
        assert_eq!(parts.len(), 2, "{name}");
        assert_eq!(parts[0], std::process::id().to_string(), "{name}");
        assert!(parts[1].parse::<u64>().is_ok(), "{name}");
        assert!(prefix.len() + "_99999_999".len() <= 32, "{name}");
    }

    /// The tag is the FNV-1a of the hostname, the value the Python sweep pins for the same bytes.
    #[test]
    fn the_host_tag_is_the_fnv_1a_the_sweep_recomputes() {
        assert_eq!(host_tag_of(b"rivet-host"), "a715c858");
        let name = host_unique_name("hints_xe");
        let parts: Vec<&str> = name.split('_').collect();
        assert_eq!(parts.len(), 5, "{name}");
        assert!(parts[2].starts_with('h') && parts[2].len() == 9, "{name}");
        assert_eq!(parts[3], std::process::id().to_string(), "{name}");
    }
}

//! Shared test helpers for live-infrastructure integration tests.

#![allow(dead_code, unused_imports)]

mod bigquery;
mod canon;
mod cells;
pub mod child_process;
mod clickhouse;
mod destination;
mod driven;
mod duckdb;
mod env;
mod forward;
mod held_lock;
mod made_query;
mod mongo;
mod mongo_hold;
mod mssql;
mod mysql;
pub mod need;
use rivet_core::facade::test_num as num;
#[cfg(feature = "oracle")]
mod oracle;
mod parquet;
mod pg;
mod refusal;
mod registry;
mod rig;
mod runner;
mod sf_reader;
mod shaped;
pub mod signal;
mod skip;
mod snowflake;
mod sql_engine;
mod stand;
mod stand_lock;
mod state;
mod state_db;
mod storage;
mod tls_stub;
mod toxi;
pub mod type_legs;
mod verify;
pub use verify::Watch;
mod warehouse;

pub use bigquery::*;
pub use canon::*;
pub use cells::*;
pub use clickhouse::*;
pub use destination::*;
pub use driven::{Driven, drove, drove_key, drove_url, reach_second_service, require_gate_only};
pub use duckdb::*;
pub use env::*;
pub use forward::*;
pub use made_query::{From as QueryFrom, MadeQuery};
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
pub use shaped::*;
pub use skip::skip_live;
pub use snowflake::*;
pub use sql_engine::*;
pub use stand::readiness::{require_open, tcp_open};
pub use state::*;
pub use storage::*;
pub use tls_stub::*;
pub use toxi::*;
pub(crate) use verify::{begin_raw, oracle_python};
pub use warehouse::*;

/// What a live test needs that a machine may not hold; dev/release_oracle/halves.py names the half of the gate that holds it.
#[derive(Clone, Copy, Debug)]
pub enum Need {
    Credential,
    Stand,
    Timing,
    Volume,
}

impl Need {
    /// The tag a self-skip for this need carries in its reason.
    pub fn tag(self) -> &'static str {
        match self {
            Self::Credential => "credential",
            Self::Stand => "stand",
            Self::Timing => "timing",
            Self::Volume => "volume",
        }
    }
}

/// Record the skip of a test that lacks `need`, tagged so the gate reads which kind of environment it was missing.
pub fn skip_needs(need: Need, why: &str) {
    skip_live(&format!("[needs {}] {why}", need.tag()));
}

/// Fail unless `measured` is within `bound`: the one place a live test grades wall-clock time, which routes it to the devbox half.
pub fn assert_wall_clock(measured: std::time::Duration, bound: std::time::Duration, what: &str) {
    let _: Need = Need::Timing;
    assert!(
        measured <= bound,
        "{what}: took {measured:?}, bound {bound:?}"
    );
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

/// `rig` over three baselined tables, the second of them out of `tables:` for one run with changes and then back.
pub fn with_a_table_put_back(
    rig: Rig,
    [ta, tb, tc]: [&str; 3],
    exec: &mut dyn FnMut(&str, Churn),
) -> Rig {
    for t in [ta, tb, tc] {
        exec(t, Churn::Insert(1));
        exec(t, Churn::Insert(3));
    }
    let rig = rig.tables(&[ta, tb, tc]).cdc_line("initial: snapshot");
    rig.run_ok();
    let rig = rig.tables(&[ta, tc]);
    exec(tb, Churn::Insert(2));
    exec(tb, Churn::Update(1));
    exec(tb, Churn::Delete(3));
    exec(ta, Churn::Insert(2));
    rig.run_ok();
    rig.tables(&[ta, tb, tc])
}

/// `tb` leaves `tables:`, changes, and comes back.
pub fn a_table_put_back_is_refused_until_rebaselined(
    rig: Rig,
    [ta, tb, tc]: [&str; 3],
    exec: &mut dyn FnMut(&str, Churn),
) {
    let mut rig = with_a_table_put_back(rig, [ta, tb, tc], exec);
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
    rivet_core::facade::types::text_remedy(column)
}

/// Whether `said` holds the text remedy for `column`, whitespace-flattened.
pub fn says_text_remedy(said: &str, column: &str) -> bool {
    let flat = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    flat(said).contains(&flat(&text_remedy(column)))
}

pub use rivet_core::facade::object_name::unique_name;

/// Whether the stand registry's object-name grammar reads `name` as minted by this process, the owner a stand sweep can judge.
pub fn minted_here(name: &str) -> bool {
    static GRAMMAR: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    GRAMMAR
        .get_or_init(|| regex::Regex::new(registry::stand_object_name()).unwrap())
        .captures(name)
        .is_some_and(|c| c["pid"] == std::process::id().to_string())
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

/// A `unique_name` that also carries this machine's tag, `<prefix>_h<tag>_<pid>r<n>`, so only a sweep on this machine may judge its pid dead.
pub fn host_unique_name(prefix: &str) -> String {
    let nodename = rustix::system::uname();
    unique_name(&format!(
        "{prefix}_h{}",
        host_tag_of(nodename.nodename().to_bytes())
    ))
}

/// The stand's pgBouncer (one server connection) and the PostgreSQL behind it, held by one cell alone.
pub struct Pooled {
    postgres: need::Held<need::Postgres>,
    pooler: need::Sole<need::PgBouncer>,
}

impl Pooled {
    /// The PostgreSQL behind the pooler, reached directly.
    pub fn postgres(&self) -> &need::Held<need::Postgres> {
        &self.postgres
    }

    /// The pooler's DSN.
    pub fn url(&self) -> String {
        self.pooler.url()
    }

    /// A client of the pooler.
    fn connect(&self) -> postgres::Client {
        postgres::Client::connect(&self.url(), postgres::NoTls).expect("pgbouncer")
    }
}

/// The one declaration of a pooler cell: PostgreSQL, and pgBouncer alone.
pub fn pgbouncer_alone() -> Pooled {
    let (postgres, pooler) = need::needs::<(need::Postgres, need::Alone<need::PgBouncer>)>();
    Pooled { postgres, pooler }
}

/// Make the pooler's one server connection forget every prepared statement.
pub fn forget_pooled_statements(pooled: &Pooled) {
    pooled
        .connect()
        .batch_execute("DEALLOCATE ALL")
        .expect("DEALLOCATE ALL through pgbouncer");
}

/// The backend behind the transaction pooler and every setting of its session with where it was set.
pub fn pooled_session(pooled: &Pooled) -> (i32, Vec<(String, String, String)>) {
    let mut c = pooled.connect();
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
pub fn pooled_session_without_set_formats(pooled: &Pooled) -> (i32, Vec<(String, String, String)>) {
    pooled
        .connect()
        .batch_execute(
            "RESET TimeZone; RESET DateStyle; RESET IntervalStyle; RESET bytea_output; \
             RESET extra_float_digits",
        )
        .expect("RESET through pgbouncer");
    let session = pooled_session(pooled);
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

pub fn quiet_window_guard() -> held_lock::HeldLock {
    held_lock::HeldLock::take("rivet_qa_quiet_window.lock")
}

#[cfg(test)]
mod unique_name_tests {
    use super::{host_tag_of, host_unique_name, registry, unique_name};

    /// The owner the registry's object-name grammar reads from `name`: the whole match's start, the pid and the host tag.
    fn owner(name: &str) -> (usize, String, Option<String>) {
        let grammar = regex::Regex::new(registry::stand_object_name()).unwrap();
        let m = grammar.captures(name).unwrap();
        (
            m.get(0).unwrap().start(),
            m["pid"].to_string(),
            m.name("host").map(|h| h.as_str().to_string()),
        )
    }

    /// A name is `<prefix>_<pid>r<n>` in the registry's grammar and nothing more: Oracle (30 bytes) and a MySQL user (32) leave no room for a third part.
    #[test]
    fn a_name_is_the_prefix_plus_pid_and_counter_only() {
        let prefix = "pm_check_equals_run_u";
        let name = unique_name(prefix);
        let (start, pid, host) = owner(&name);
        assert_eq!(&name[..start], prefix, "{name}");
        assert_eq!(pid, std::process::id().to_string(), "{name}");
        assert_eq!(host, None, "{name}");
        assert!(prefix.len() + "_99999r999".len() <= 32, "{name}");
    }

    /// The grammar reads no owner from a name it did not mint: no counter, an unmarked counter, a fixed name or a suffix after the counter.
    #[test]
    fn the_grammar_reads_no_owner_from_a_name_it_did_not_mint() {
        let grammar = regex::Regex::new(registry::stand_object_name()).unwrap();
        let pid = std::process::id();
        for name in [
            format!("perf_pg_{pid}"),
            format!("perf_pg_{pid}r"),
            format!("rivet_x_{pid}_0"),
            "app_2024_1".to_string(),
            "perf_pg".to_string(),
            format!("{}_other", unique_name("oc_ckshare_slot")),
        ] {
            assert!(!grammar.is_match(&name), "`{name}` was read as minted");
        }
        assert!(
            grammar.is_match(&unique_name("perf_pg").to_uppercase()),
            "a name an engine folded to upper case is still minted"
        );
    }

    /// The tag is the FNV-1a of the hostname, the value the Python sweep pins for the same bytes, and the grammar reads it back.
    #[test]
    fn the_host_tag_is_the_fnv_1a_the_sweep_recomputes() {
        assert_eq!(host_tag_of(b"rivet-host"), "a715c858");
        let name = host_unique_name("hints_xe");
        let (start, pid, host) = owner(&name);
        assert_eq!(&name[..start], "hints_xe", "{name}");
        assert_eq!(pid, std::process::id().to_string(), "{name}");
        assert_eq!(
            host,
            Some(host_tag_of(rustix::system::uname().nodename().to_bytes())),
            "{name}"
        );
    }
}

//! A command that rewrites an export's stored progress, against a LIVE checkpointed run of
//! that export: it is refused while the run holds the export's run lease, the run delivers
//! every row, and the command works once the holder is gone (finished, or SIGKILLed).
//!
//! Oracles: the source's own ids, the parts the Success manifests declare read back with
//! Arrow, and the state DB re-read by the test.

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;

const ROWS: i64 = 500;
const RANGE: &str = "chunk_column: id";
const KEYSET: &str = "chunk_by_key: id";
const REFUSAL: &str = "[RIVET_STATE_RUN_IN_PROGRESS]";

/// The state backend a scenario runs on, re-read by the test itself.
enum State {
    Sqlite,
    Postgres(ScratchStateDb),
}

impl State {
    /// A fresh database on the Postgres state server (:5433), dropped with the scenario.
    fn postgres(tag: &str) -> Self {
        State::Postgres(ScratchStateDb::new(tag))
    }

    /// The `RIVET_STATE_URL` every rivet of the scenario gets; empty selects SQLite beside the config.
    fn url(&self) -> String {
        match self {
            State::Sqlite => String::new(),
            State::Postgres(db) => db.url(),
        }
    }

    /// One integer read from the state DB; 0 while the table is not there yet.
    fn count(&self, cfg: &std::path::Path, sql: &str) -> i64 {
        match self {
            State::Sqlite => sqlite(cfg)
                .query_row(sql, [], |r| r.get::<_, i64>(0))
                .unwrap_or(0),
            State::Postgres(db) => db
                .client()
                .query_one(sql, &[])
                .map(|r| r.get::<_, i64>(0))
                .unwrap_or(0),
        }
    }

    /// The newest `running` run-status row of `export`.
    fn running_run_id(&self, cfg: &std::path::Path, export: &str) -> String {
        let sql = format!(
            "SELECT run_id FROM run_status WHERE export_name = '{export}' AND status = 'running' \
             ORDER BY started_at DESC LIMIT 1"
        );
        match self {
            State::Sqlite => sqlite(cfg)
                .query_row(&sql, [], |r| r.get::<_, String>(0))
                .expect("a running run-status row"),
            State::Postgres(db) => db
                .client()
                .query_one(&sql, &[])
                .expect("a running run-status row")
                .get(0),
        }
    }

    /// Run statements on the state DB behind rivet's back.
    fn exec(&self, cfg: &std::path::Path, sql: &str) {
        match self {
            State::Sqlite => sqlite(cfg).execute_batch(sql).expect("state DB write"),
            State::Postgres(db) => db.client().batch_execute(sql).expect("state DB write"),
        }
    }
}

/// The SQLite state DB beside `cfg`, waiting out rivet's own writes.
fn sqlite(cfg: &std::path::Path) -> rusqlite::Connection {
    let c = rusqlite::Connection::open(cfg.parent().unwrap().join(".rivet_state.db"))
        .expect("open the state DB");
    c.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
    c
}

/// One live scenario: a slow checkpointed export of `ROWS` rows, its source table and its state.
struct Scenario {
    engine: SqlEngine,
    table: String,
    rig: Rig,
    state: State,
    url: String,
    _guard: Box<dyn std::any::Any>,
}

impl Scenario {
    /// Seed the table and build the export, chunked by `key_line`, one batch every 400 ms.
    fn new(engine: SqlEngine, key_line: &str, state: State) -> Self {
        engine.alive();
        let (id, v) = (engine.col("id"), engine.col("v"));
        let int = engine.int64();
        let (table, guard) =
            engine.create("reset_live", &format!("{id} {int} PRIMARY KEY, {v} {int}"));
        let rows: Vec<String> = (1..=ROWS).map(|i| format!("({i}, {})", i * 7)).collect();
        engine.exec(&format!(
            "INSERT INTO {table} ({id}, {v}) VALUES {}",
            rows.join(", ")
        ));
        let rig = engine
            .rig(&table)
            .mode("chunked")
            .export_line(key_line)
            .export_line("chunk_size: 20")
            .export_line("chunk_checkpoint: true")
            .source_line("tuning:")
            .source_line("  batch_size: 10")
            .source_line("  throttle_ms: 400");
        let url = state.url();
        Self {
            engine,
            table,
            rig,
            state,
            url,
            _guard: guard,
        }
    }

    fn env(&self) -> [(&str, &str); 1] {
        [("RIVET_STATE_URL", self.url.as_str())]
    }

    /// The tasks the state holds for this export's chunk runs.
    fn chunk_tasks(&self) -> i64 {
        self.count(&format!(
            "SELECT COUNT(*) FROM chunk_task WHERE run_id IN \
             (SELECT run_id FROM chunk_run WHERE export_name = '{}')",
            self.rig.export_name()
        ))
    }

    fn count(&self, sql: &str) -> i64 {
        self.state.count(&self.rig.config_path(), sql)
    }

    /// Chunk-run rows the state holds for this export.
    fn chunk_runs(&self) -> i64 {
        self.count(&format!(
            "SELECT COUNT(*) FROM chunk_run WHERE export_name = '{}'",
            self.rig.export_name()
        ))
    }

    /// Start the run and return once it is mid-export: its ledger row is `running` and a part is on disk.
    fn spawn_mid_run(&self) -> Spawned<'_> {
        self.spawn_mid_run_with(&[])
    }

    /// [`Self::spawn_mid_run`] with `extra` beside the state URL in the run's environment.
    fn spawn_mid_run_with(&self, extra: &[(&str, &str)]) -> Spawned<'_> {
        let mut envs = self.env().to_vec();
        envs.extend_from_slice(extra);
        let mut owner = self.rig.spawn_args_env(&[], &envs);
        let t0 = std::time::Instant::now();
        let running = format!(
            "SELECT COUNT(*) FROM run_status WHERE status = 'running' AND export_name = '{}'",
            self.rig.export_name()
        );
        while self.count(&running) == 0 || !has_a_part(&self.rig.out_dir()) {
            assert!(
                owner.try_wait().unwrap().is_none(),
                "fixture: the run exited before it was seen mid-export"
            );
            assert!(
                t0.elapsed().as_secs() < 60,
                "fixture: the run never reached its first part"
            );
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        owner
    }

    /// `rivet state <args>` on this scenario's state: exit code, stdout, and stdout + stderr.
    fn state_cmd(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let mut argv = vec!["state"];
        argv.extend_from_slice(args);
        let out = self.rig.cli_env(&argv, &self.env());
        let stdout = String::from_utf8_lossy(&out.stdout).to_string();
        let said = format!("{stdout}{}", String::from_utf8_lossy(&out.stderr));
        (out.status.code(), stdout, said)
    }

    /// A state command must be refused, naming the live `owner` and the way out.
    fn assert_refused(&self, args: &[&str], owner: &mut Spawned<'_>, live_run: &str) {
        let (code, _, said) = self.state_cmd(args);
        assert!(
            owner.try_wait().unwrap().is_none(),
            "fixture: the run must still be alive when `state {args:?}` answers"
        );
        assert_eq!(
            code,
            Some(2),
            "`state {args:?}` against a live run must be a busy stop (exit 2, retryable):\n{said}"
        );
        assert!(
            said.contains(REFUSAL)
                && said.contains(&format!(
                    "run '{live_run}' is in progress in a live rivet process, which holds the \
                     export's run lease. Wait for it to finish, or stop that process (its pid \
                     ends the run id), then repeat this command."
                ))
                && live_run.ends_with(&format!("_{}", owner.id())),
            "the refusal must carry its code, name the live run (whose id ends in its pid) and \
             say how to proceed:\n{said}"
        );
    }

    /// With no live run both resets answer exactly as they did before the lease check (exit 0, the same line).
    fn assert_uncontested_resets_answer_as_before(&self, chunk_runs: i64) {
        let export = self.rig.export_name();
        assert_eq!(
            self.chunk_runs(),
            chunk_runs,
            "fixture: chunk runs to remove"
        );
        let (code, answer, _) = self.state_cmd(&["reset-chunks", "--export", export]);
        assert_eq!(
            (code, answer.trim()),
            (
                Some(0),
                format!("Removed {chunk_runs} chunk run record(s) for export '{export}'.").as_str()
            ),
            "reset-chunks with no live run"
        );
        assert_eq!(self.chunk_runs(), 0, "reset-chunks removed the chunk run");
        let (code, answer, _) = self.state_cmd(&["reset", "--export", export]);
        assert_eq!(
            (code, answer.trim()),
            (
                Some(0),
                format!("State reset for export '{export}'").as_str()
            ),
            "reset with no live run"
        );
    }

    /// The source ids against the ids in the parts the Success manifests declare.
    fn assert_every_row_delivered_once(&self, what: &str) {
        let source: Vec<i64> = self
            .engine
            .id_v_pairs(&self.table)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let mut delivered: Vec<i64> = declared_parquet_parts(&self.rig.out_dir())
            .iter()
            .flat_map(|p| parquet_ids(p))
            .collect();
        delivered.sort_unstable();
        assert_eq!(
            i64::try_from(source.len()).unwrap(),
            ROWS,
            "fixture: the source row count"
        );
        assert_eq!(
            delivered.len(),
            source.len(),
            "{what}: manifest-declared rows against source rows"
        );
        assert_eq!(delivered, source, "{what}: every source id exactly once");
    }
}

/// Whether `dir` holds a parquet part yet.
fn has_a_part(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|rd| {
        rd.flatten()
            .any(|e| e.path().extension().is_some_and(|x| x == "parquet"))
    })
}

/// While the run is alive every reset is refused, twice over; it then delivers every row,
/// and once it has ended the same resets go through. Fix cell of #2126.
fn a_reset_is_refused_while_the_run_is_alive_and_works_after_it(
    engine: SqlEngine,
    key_line: &str,
    state: State,
) {
    let s = Scenario::new(engine, key_line, state);
    let export = s.rig.export_name().to_string();
    let mut owner = s.spawn_mid_run();
    let held = s.rig.held_still(owner.id(), &s.url);
    let live_run = s.state.running_run_id(&s.rig.config_path(), &export);
    let runs_before = s.chunk_runs();

    for cycle in 0..2 {
        s.assert_refused(
            &["reset-chunks", "--export", &export],
            &mut owner,
            &live_run,
        );
        s.assert_refused(&["reset", "--export", &export], &mut owner, &live_run);
        s.assert_refused(
            &["finish-run", "--run-id", &live_run],
            &mut owner,
            &live_run,
        );
        assert_eq!(
            s.chunk_runs(),
            runs_before,
            "cycle {cycle}: a refused reset must leave the chunk run in place"
        );
    }
    let (code, _, said) = s.state_cmd(&["reset-chunks", "--stuck-checkpoints"]);
    assert!(
        owner.try_wait().unwrap().is_none(),
        "fixture: the run must still be alive when --stuck-checkpoints answers"
    );
    assert_eq!(code, Some(0), "{said}");
    assert!(
        !said.contains(&format!("for export '{export}'")),
        "--stuck-checkpoints must not clear a live run's checkpoint:\n{said}"
    );
    assert_eq!(
        s.chunk_runs(),
        runs_before,
        "--stuck-checkpoints must leave a live run's chunk run in place"
    );
    if key_line == RANGE {
        assert_eq!(runs_before, 1, "fixture: a range run keeps one chunk run");
        assert!(
            said.contains(&format!(
                "Skipping '{export}': run '{live_run}' is in progress in a live rivet process, \
                 so its checkpoint is not stuck."
            )),
            "--stuck-checkpoints must say why it left the export alone:\n{said}"
        );
    }

    drop(held);
    assert!(
        owner.wait().unwrap().success(),
        "the run the resets were refused for must finish"
    );
    assert!(s.rig.out_dir().join("_SUCCESS").exists());
    s.assert_every_row_delivered_once("after the refused resets");

    s.assert_uncontested_resets_answer_as_before(runs_before);
}

const SOURCE_VAR: &str = "RIVET_RESET_CHUNKS_SOURCE_URL";

/// While a checkpointed run is alive on a Postgres state, `reset-chunks` (both forms) from a config of the same export name on another source, or from the run's own config with its source unresolved, removes nothing and the run delivers every row.
fn a_reset_that_does_not_name_the_runs_source_leaves_its_checkpoint(
    engine: SqlEngine,
    other_source: bool,
) {
    let _state = engine.alive_with::<PostgresState>();
    let mut s = Scenario::new(engine, RANGE, State::postgres("reset_chunks"));
    s.rig = s.rig.source_url_env(SOURCE_VAR);
    let export = s.rig.export_name().to_string();
    let mut owner = s.spawn_mid_run_with(&[(SOURCE_VAR, engine.url())]);
    let held = s.rig.held_still(owner.id(), &s.url);
    let (runs, tasks) = (s.chunk_runs(), s.chunk_tasks());
    assert_eq!(runs, 1, "fixture: a range run keeps one chunk run");
    assert!(tasks > 1, "fixture: the run holds its chunk tasks");

    let (server, _) = engine.url().rsplit_once('/').expect("a database path");
    let elsewhere = engine
        .rig(&s.table)
        .export_named(&export)
        .mode("chunked")
        .export_line(RANGE)
        .export_line("chunk_size: 20")
        .export_line("chunk_checkpoint: true")
        .source_url(&format!("{server}/rivet_other_source"));
    let reset = |args: &[&str]| {
        let mut argv = vec!["state", "reset-chunks"];
        argv.extend_from_slice(args);
        let out = match other_source {
            true => elsewhere.cli_env(&argv, &s.env()),
            false => s.rig.cli_env(&argv, &s.env()),
        };
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.code(), said)
    };

    for args in [
        vec!["--export", export.as_str()],
        vec!["--stuck-checkpoints"],
    ] {
        let (code, said) = reset(&args);
        assert!(
            owner.try_wait().unwrap().is_none(),
            "fixture: the run must still be alive when `reset-chunks {args:?}` answers"
        );
        match other_source {
            true => {
                assert_eq!(
                    code,
                    Some(0),
                    "reset-chunks {args:?} on another source:\n{said}"
                );
                assert!(
                    !said.contains(&format!("{runs} chunk run record(s)")),
                    "reset-chunks {args:?} on another source reports a removal:\n{said}"
                );
            }
            false => {
                assert_eq!(
                    code,
                    Some(1),
                    "reset-chunks {args:?}, source unresolved:\n{said}"
                );
                assert!(
                    said.contains("[RIVET_CONFIG_SECRET_UNSET]")
                        && said.contains("the source did not resolve — nothing was removed"),
                    "reset-chunks {args:?}, source unresolved:\n{said}"
                );
            }
        }
        assert_eq!(
            (s.chunk_runs(), s.chunk_tasks()),
            (runs, tasks),
            "reset-chunks {args:?} removed the checkpoint of a live run it does not own"
        );
    }

    drop(held);
    let out = owner.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "the run whose checkpoint a reset of another source (or of an unresolved one) must leave alone:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(s.rig.out_dir().join("_SUCCESS").exists());
    s.assert_every_row_delivered_once("after the resets that did not name its source");
}

/// A SIGKILLed holder does not keep the lease: the reset works at once, and the next run delivers every row.
fn a_killed_run_does_not_block_the_reset(engine: SqlEngine, key_line: &str, state: State) {
    let s = Scenario::new(engine, key_line, state);
    let export = s.rig.export_name().to_string();
    let mut owner = s.spawn_mid_run();
    let held = s.rig.held_still(owner.id(), &s.url);
    let live_run = s.state.running_run_id(&s.rig.config_path(), &export);
    s.assert_refused(
        &["reset-chunks", "--export", &export],
        &mut owner,
        &live_run,
    );
    owner.kill().expect("SIGKILL the run");
    drop(held);
    assert!(
        !owner.wait().unwrap().success(),
        "fixture: the run was killed"
    );
    let (code, said, err) = s.state_cmd(&["finish-run", "--run-id", &live_run]);
    assert_eq!(code, Some(0), "{said}{err}");
    assert!(said.contains("stamped `interrupted`"), "{said}{err}");

    s.assert_uncontested_resets_answer_as_before(1);

    let rerun = s.rig.run_args_env(&[], &s.env());
    assert!(
        rerun.status.success(),
        "the run after the reset: {}",
        String::from_utf8_lossy(&rerun.stderr)
    );
    s.assert_every_row_delivered_once("the run after a killed run and a reset");
}

pub(crate) trait LeavesPagesBesideAReleasedClaim: Sized {
    /// Declares what a run that fails after its pages are written leaves: the pages beside its released claim.
    fn leaving_its_pages_beside_a_released_claim(self) -> Self;
}

impl LeavesPagesBesideAReleasedClaim for Rig {
    fn leaving_its_pages_beside_a_released_claim(self) -> Self {
        self.a_failed_run_may_leave(
            &[
                Leftover::OrphanPart,
                Leftover::FileLog,
                Leftover::ChunkCheckpoint,
            ],
            "the run fails after writing its pages (its checkpoint rows were removed, or its pages read one column as two types) and leaves them beside its released claim",
        )
    }
}

/// A run whose chunk-checkpoint rows are deleted under it fails; it does not publish an empty success.
fn a_run_whose_checkpoint_rows_vanish_fails_loudly(engine: SqlEngine, state: State) {
    let mut s = Scenario::new(engine, RANGE, state);
    s.rig = s.rig.leaving_its_pages_beside_a_released_claim();
    let export = s.rig.export_name().to_string();
    let mut owner = s.spawn_mid_run();
    let held = s.rig.held_still(owner.id(), &s.url);
    s.state.exec(
        &s.rig.config_path(),
        &format!(
            "DELETE FROM chunk_task WHERE run_id IN \
               (SELECT run_id FROM chunk_run WHERE export_name = '{export}'); \
             DELETE FROM chunk_run WHERE export_name = '{export}';"
        ),
    );
    assert!(
        owner.try_wait().unwrap().is_none(),
        "fixture: the run must still be alive when its checkpoint rows go"
    );
    drop(held);
    let out = owner.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(5),
        "a run that lost its checkpoint rows must refuse to finish: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !s.rig.out_dir().join("_SUCCESS").exists(),
        "no success marker for a run whose checkpoint rows vanished"
    );
    assert!(
        declared_parquet_parts(&s.rig.out_dir()).is_empty(),
        "no Success manifest for a run whose checkpoint rows vanished"
    );
    let rerun = s.rig.run_args_env(&[], &s.env());
    assert!(
        rerun.status.success(),
        "the remedy the refusal names, running the export again: {}",
        String::from_utf8_lossy(&rerun.stderr)
    );
    s.assert_every_row_delivered_once("the run after one that lost its checkpoint rows");
}

/// How a chunk run's checkpoint rows go while it runs.
#[derive(Clone, Copy)]
enum Vanish {
    /// A transaction holds their deletion open while the run reaches its end, and commits it afterwards.
    HeldDelete,
    /// A trigger removes the `chunk_run` row only, the tasks stay.
    RunRowOnly,
    /// A trigger removes the tasks only, the `chunk_run` row stays.
    TasksOnly,
}

/// The run ends with `RIVET_STATE_CHUNK_CHECKPOINT_GONE` (exit 5) and no success marker, and the export run again delivers every row.
fn a_run_that_loses_its_checkpoint_rows_ends_gone(
    engine: SqlEngine,
    state: State,
    how: Vanish,
    parallel: bool,
) {
    let mut s = Scenario::new(engine, RANGE, state);
    if parallel {
        s.rig = s.rig.export_line("parallel: 3");
    }
    s.rig = s.rig.leaving_its_pages_beside_a_released_claim();
    let export = s.rig.export_name().to_string();
    let mut owner = s.spawn_mid_run();
    let still = s.rig.held_still(owner.id(), &s.url);
    let mut held = None;
    match how {
        Vanish::HeldDelete => {
            let State::Postgres(db) = &s.state else {
                panic!("a held deletion needs the Postgres state");
            };
            let mut c = db.client();
            c.batch_execute(&format!(
                "BEGIN; \
                 DELETE FROM chunk_task WHERE status = 'pending' AND run_id IN \
                   (SELECT run_id FROM chunk_run WHERE export_name = '{export}'); \
                 DELETE FROM chunk_run WHERE export_name = '{export}'"
            ))
            .expect("hold the deletion open");
            held = Some(c);
        }
        Vanish::RunRowOnly | Vanish::TasksOnly => {
            let table = match how {
                Vanish::RunRowOnly => "chunk_run",
                Vanish::HeldDelete | Vanish::TasksOnly => "chunk_task",
            };
            s.state.exec(
                &s.rig.config_path(),
                &format!(
                    "CREATE TRIGGER vanish AFTER UPDATE OF status ON chunk_task \
                     WHEN NEW.status = 'completed' AND NEW.chunk_index = {} BEGIN \
                     DELETE FROM {table} WHERE run_id = NEW.run_id; END",
                    if parallel { 12 } else { 2 }
                ),
            );
        }
    }
    drop(still);
    if let Some(c) = held.as_mut() {
        let t0 = std::time::Instant::now();
        while t0.elapsed().as_secs() < 8 && owner.try_wait().unwrap().is_none() {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert!(
            owner.try_wait().unwrap().is_none(),
            "the run ended while a writer was still removing its checkpoint rows, before it could tell they are gone: {:?}",
            owner.try_wait().unwrap()
        );
        c.batch_execute("COMMIT").expect("commit the deletion");
    }
    let out = owner.wait_with_output().unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(5),
        "a run that lost its checkpoint rows must end as a refusal:\n{said}"
    );
    assert!(
        said.contains("[RIVET_STATE_CHUNK_CHECKPOINT_GONE]"),
        "the refusal must carry its code:\n{said}"
    );
    assert!(
        !s.rig.out_dir().join("_SUCCESS").exists(),
        "no success marker for a run whose checkpoint rows vanished"
    );
    if !matches!(how, Vanish::HeldDelete) {
        s.state.exec(&s.rig.config_path(), "DROP TRIGGER vanish");
    }
    s.state.exec(
        &s.rig.config_path(),
        &format!(
            "DELETE FROM chunk_task WHERE run_id IN \
               (SELECT run_id FROM chunk_run WHERE export_name = '{export}'); \
             DELETE FROM chunk_run WHERE export_name = '{export}'"
        ),
    );
    let rerun = s.rig.run_args_env(&[], &s.env());
    assert!(
        rerun.status.success(),
        "the remedy the refusal names, running the export again: {}",
        String::from_utf8_lossy(&rerun.stderr)
    );
    s.assert_every_row_delivered_once("the run after one that lost its checkpoint rows");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_state_a_range_run_ends_gone_while_a_writer_still_holds_the_deletion() {
    let (_postgres, _postgres_state) = needs::<(Postgres, PostgresState)>();
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Pg,
        State::postgres("reset_held"),
        Vanish::HeldDelete,
        false,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_state_a_parallel_range_run_ends_gone_while_a_writer_still_holds_the_deletion() {
    let (_postgres, _postgres_state) = needs::<(Postgres, PostgresState)>();
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Pg,
        State::postgres("reset_held_par"),
        Vanish::HeldDelete,
        true,
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn pg_a_range_run_whose_chunk_run_row_alone_vanishes_ends_gone() {
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Pg,
        State::Sqlite,
        Vanish::RunRowOnly,
        false,
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn pg_a_parallel_range_run_whose_chunk_run_row_alone_vanishes_ends_gone() {
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Pg,
        State::Sqlite,
        Vanish::RunRowOnly,
        true,
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn pg_a_range_run_whose_tasks_alone_vanish_ends_gone() {
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Pg,
        State::Sqlite,
        Vanish::TasksOnly,
        false,
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn pg_a_parallel_range_run_whose_tasks_alone_vanish_ends_gone() {
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Pg,
        State::Sqlite,
        Vanish::TasksOnly,
        true,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_state_a_range_run_ends_gone_while_a_writer_still_holds_the_deletion() {
    let (_mysql, _postgres_state) = needs::<(Mysql, PostgresState)>();
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Mysql,
        State::postgres("reset_held_mysql"),
        Vanish::HeldDelete,
        false,
    );
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn mysql_a_range_run_whose_chunk_run_row_alone_vanishes_ends_gone() {
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Mysql,
        State::Sqlite,
        Vanish::RunRowOnly,
        false,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_state_a_range_run_ends_gone_while_a_writer_still_holds_the_deletion() {
    let (_mssql, _postgres_state) = needs::<(Mssql, PostgresState)>();
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Mssql,
        State::postgres("reset_held_mssql"),
        Vanish::HeldDelete,
        false,
    );
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn mssql_a_range_run_whose_chunk_run_row_alone_vanishes_ends_gone() {
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Mssql,
        State::Sqlite,
        Vanish::RunRowOnly,
        false,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_state_a_range_run_ends_gone_while_a_writer_still_holds_the_deletion() {
    let (_oracle, _postgres_state) = needs::<(Oracle, PostgresState)>();
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Oracle,
        State::postgres("reset_held_oracle"),
        Vanish::HeldDelete,
        false,
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn oracle_a_range_run_whose_chunk_run_row_alone_vanishes_ends_gone() {
    a_run_that_loses_its_checkpoint_rows_ends_gone(
        SqlEngine::Oracle,
        State::Sqlite,
        Vanish::RunRowOnly,
        false,
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn pg_a_reset_is_refused_while_a_range_run_is_alive_and_works_after_it() {
    a_reset_is_refused_while_the_run_is_alive_and_works_after_it(
        SqlEngine::Pg,
        RANGE,
        State::Sqlite,
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn pg_a_reset_is_refused_while_a_keyset_run_is_alive_and_works_after_it() {
    a_reset_is_refused_while_the_run_is_alive_and_works_after_it(
        SqlEngine::Pg,
        KEYSET,
        State::Sqlite,
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn pg_a_killed_range_run_does_not_block_the_reset() {
    a_killed_run_does_not_block_the_reset(SqlEngine::Pg, RANGE, State::Sqlite);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn pg_a_range_run_whose_checkpoint_rows_vanish_fails_loudly() {
    a_run_whose_checkpoint_rows_vanish_fails_loudly(SqlEngine::Pg, State::Sqlite);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_state_a_reset_is_refused_while_a_range_run_is_alive_and_works_after_it() {
    let (_postgres, _postgres_state) = needs::<(Postgres, PostgresState)>();
    a_reset_is_refused_while_the_run_is_alive_and_works_after_it(
        SqlEngine::Pg,
        RANGE,
        State::postgres("reset_live"),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_state_a_killed_range_run_does_not_block_the_reset() {
    let (_postgres, _postgres_state) = needs::<(Postgres, PostgresState)>();
    a_killed_run_does_not_block_the_reset(SqlEngine::Pg, RANGE, State::postgres("reset_kill"));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_state_a_range_run_whose_checkpoint_rows_vanish_fails_loudly() {
    let (_postgres, _postgres_state) = needs::<(Postgres, PostgresState)>();
    a_run_whose_checkpoint_rows_vanish_fails_loudly(SqlEngine::Pg, State::postgres("reset_vanish"));
}

/// `reset-chunks` removes the checkpoint of a run recorded under a respelling of this config's source (default port left out) together with its resume anchor.
fn a_reset_removes_a_respelled_runs_checkpoint_and_its_anchor(engine: SqlEngine, state: State) {
    let s = Scenario::new(engine, RANGE, state);
    let export = s.rig.export_name().to_string();
    let mut owner = s.spawn_mid_run();
    owner.kill().expect("SIGKILL the run");
    assert!(
        !owner.wait().unwrap().success(),
        "fixture: the run was killed"
    );

    let port = engine.url().rsplit_once(':').expect("a port").1;
    let port = port.split('/').next().unwrap();
    let anchors = format!(
        "SELECT COUNT(*) FROM export_state WHERE export_name = '{export}' AND resume_run_id IS NOT NULL"
    );
    assert_eq!(
        s.chunk_runs(),
        1,
        "fixture: the killed run left its chunk run"
    );
    assert_eq!(
        s.count(&anchors),
        1,
        "fixture: the killed run left its resume anchor"
    );
    s.state.exec(
        &s.rig.config_path(),
        &format!(
            "UPDATE chunk_run SET source = replace(source, ':{port}', '') WHERE export_name = '{export}'; \
             UPDATE export_state SET prefix = replace(prefix, ':{port}', '') WHERE export_name = '{export}' AND resume_run_id IS NOT NULL"
        ),
    );
    let respelled = format!(
        "SELECT COUNT(*) FROM chunk_run WHERE export_name = '{export}' AND source NOT LIKE '%:{port}%'"
    );
    assert_eq!(
        s.count(&respelled),
        1,
        "fixture: the run is recorded under a respelled source"
    );

    let (code, _, said) = s.state_cmd(&["reset-chunks", "--export", &export]);
    assert_eq!(code, Some(0), "reset-chunks of a respelled source:\n{said}");
    assert_eq!(
        s.chunk_runs(),
        0,
        "the respelled run's chunk run stays:\n{said}"
    );
    assert_eq!(
        s.count(&anchors),
        0,
        "the respelled run's resume anchor stays after its chunk run is gone:\n{said}"
    );
}

#[test]
#[ignore = "live: requires postgres"]
fn pg_a_reset_removes_a_respelled_runs_checkpoint_and_its_anchor() {
    a_reset_removes_a_respelled_runs_checkpoint_and_its_anchor(SqlEngine::Pg, State::Sqlite);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_state_a_reset_removes_a_respelled_runs_checkpoint_and_its_anchor() {
    let (_postgres, _postgres_state) = needs::<(Postgres, PostgresState)>();
    a_reset_removes_a_respelled_runs_checkpoint_and_its_anchor(
        SqlEngine::Pg,
        State::postgres("reset_respelled"),
    );
}

/// A live range run read under one spelling of its server: `state accept` under another spelling is refused twice and moves nothing, and the run delivers every row.
fn an_accept_under_another_host_spelling_leaves_the_live_run(state: State) {
    let engine = SqlEngine::Pg;
    let mut s = Scenario::new(engine, RANGE, state);
    s.rig = s.rig.source_url_env(SOURCE_VAR);
    let export = s.rig.export_name().to_string();
    let mut owner = s.spawn_mid_run_with(&[(SOURCE_VAR, engine.url())]);
    let held = s.rig.held_still(owner.id(), &s.url);
    let live_run = s.state.running_run_id(&s.rig.config_path(), &export);
    let (_forward, other) = respelled_source(engine.url());
    let mut envs = s.env().to_vec();
    envs.push((SOURCE_VAR, &other));
    for _ in 0..2 {
        let out = s
            .rig
            .cli_env(&["state", "accept", "--export", &export], &envs);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            owner.try_wait().unwrap().is_none(),
            "fixture: the run must still be alive when `state accept` answers"
        );
        assert!(
            out.status.code() == Some(2) && said.contains(REFUSAL) && said.contains(&live_run),
            "`state accept` moved a live run, exit {:?}:\n{said}",
            out.status.code()
        );
    }
    drop(held);
    assert!(owner.wait().unwrap().success(), "the run must finish");
    s.assert_every_row_delivered_once("after the refused accepts");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_an_accept_under_another_host_spelling_leaves_the_live_run() {
    an_accept_under_another_host_spelling_leaves_the_live_run(State::Sqlite);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_state_an_accept_under_another_host_spelling_leaves_the_live_run() {
    let _state = SqlEngine::Pg.alive_with::<PostgresState>();
    an_accept_under_another_host_spelling_leaves_the_live_run(State::postgres("accept_respelled"));
}

/// The sabotage row `reset_chunks_other_source_beside_live_run` on the source `engine`.
fn a_reset_from_another_source_leaves_the_live_runs_checkpoint(engine: SqlEngine) {
    a_reset_that_does_not_name_the_runs_source_leaves_its_checkpoint(engine, true);
}

/// The sabotage row `reset_chunks_unresolved_source_beside_live_run` on the source `engine`.
fn a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint(engine: SqlEngine) {
    a_reset_that_does_not_name_the_runs_source_leaves_its_checkpoint(engine, false);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_reset_from_another_source_leaves_the_live_runs_checkpoint_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_reset_from_another_source_leaves_the_live_runs_checkpoint(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_reset_from_another_source_leaves_the_live_runs_checkpoint_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_reset_from_another_source_leaves_the_live_runs_checkpoint(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_reset_from_another_source_leaves_the_live_runs_checkpoint_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_reset_from_another_source_leaves_the_live_runs_checkpoint(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_reset_from_another_source_leaves_the_live_runs_checkpoint_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_reset_from_another_source_leaves_the_live_runs_checkpoint(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_reset_with_an_unresolved_source_leaves_the_live_runs_checkpoint(sql(SourceType::Oracle))
}

// @generated end

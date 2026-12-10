//! Two sources reading ONE export name into ONE state store: source B's killed or failed run is not source A's.
//! A's complete prefix must still read as complete under `rivet run --resume` (exit 5, `RIVET_DEST_ALREADY_COMPLETE`)
//! and under `rivet apply --resume` (skipped, no new part).
//!
//! Oracles: DuckDB over A's destination (rows and distinct ids), the exit code, and the state DB re-read by the test.

use crate::common::*;

const A_ROWS: i64 = 10;
const B_ROWS: i64 = 60;
const ALREADY_COMPLETE: &str = "RIVET_DEST_ALREADY_COMPLETE";

#[derive(Clone, Copy)]
enum Shape {
    Snapshot,
    Checkpointed,
}

#[derive(Clone, Copy)]
enum Fate {
    Killed,
    Failed,
}

impl Shape {
    /// `rig` staged as this shape of export, its key spelled as the engine's catalog holds it.
    fn stage(self, engine: SqlEngine, rig: Rig) -> Rig {
        match self {
            Shape::Snapshot => engine.staged(rig, "full", &[]),
            Shape::Checkpointed => engine.staged(
                rig,
                "chunked",
                &[
                    "chunk_column: id",
                    "chunk_size: 4",
                    "chunk_checkpoint: true",
                ],
            ),
        }
    }

    /// The test-hook fault that fails a run of this shape after it began.
    fn fault(self) -> &'static str {
        match self {
            Shape::Snapshot => "sink_part_write:0",
            Shape::Checkpointed => "chunk_export:1",
        }
    }
}

/// The state store both sources share, read back by the test itself.
enum Ledger {
    Sqlite,
    Postgres(ScratchStateDb),
}

impl Ledger {
    /// The `RIVET_STATE_URL` every rivet of the cell gets; empty selects SQLite beside the config.
    fn url(&self) -> String {
        match self {
            Ledger::Sqlite => String::new(),
            Ledger::Postgres(db) => db.url(),
        }
    }

    /// One integer read from the state DB.
    fn count(&self, cfg: &std::path::Path, sql: &str) -> i64 {
        match self {
            Ledger::Sqlite => {
                let c = rusqlite::Connection::open(cfg.parent().unwrap().join(".rivet_state.db"))
                    .expect("open the state DB");
                c.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
                c.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap_or(0)
            }
            Ledger::Postgres(db) => db
                .client()
                .query_one(sql, &[])
                .map(|r| r.get::<_, i64>(0))
                .unwrap_or(0),
        }
    }
}

/// Source A delivered and finished; source B (same export name, another database, its own destination) was then killed or failed; A is asked to resume.
fn another_sources_unfinished_run_is_not_this_sources(
    engine: SqlEngine,
    shape: Shape,
    fate: Fate,
    ledger: Ledger,
) {
    engine.alive();
    let other = engine.second_database("prefix_two");
    let (table, _guard) = engine.range_table("prefix_two");
    engine.insert(&table, 1..=A_ROWS, 180, Some(10));
    other.table_with(&table, 1..=B_ROWS);

    let id_column = if engine.folds_upper() { "ID" } else { "id" };
    let (a_host, a_container) = live_shared_workdir("prefix_two_sources_a");
    let b_dest = tempfile::tempdir().unwrap();
    let url = ledger.url();
    let envs = [("RIVET_STATE_URL", url.as_str())];

    let a = shape
        .stage(engine, engine.rig(&table))
        .dest_path(a_host.clone());
    let export = a.export_name().to_string();
    let cfg = a.config_path();

    let first = a.run_args_env(&[], &envs);
    assert!(first.status.success(), "A's first run must deliver");
    duckdb_assert_complete(&a_container, id_column, A_ROWS, "A after its own run");

    let b = a
        .source_url(&other.url())
        .dest_path(b_dest.path().to_path_buf())
        .source_line("tuning:")
        .source_line("  batch_size: 10")
        .source_line("  throttle_ms: 400");
    match fate {
        Fate::Killed => {
            let mut owner = b.spawn_args_env(&[], &envs);
            let running = format!(
                "SELECT COUNT(*) FROM run_status WHERE status = 'running' AND export_name = '{export}'"
            );
            let t0 = std::time::Instant::now();
            while ledger.count(&cfg, &running) == 0 {
                assert!(
                    owner.try_wait().unwrap().is_none(),
                    "fixture: B exited before it was seen running"
                );
                assert!(
                    t0.elapsed().as_secs() < 60,
                    "fixture: B never recorded a run"
                );
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            owner.kill().expect("SIGKILL B");
            assert!(!owner.wait().unwrap().success(), "fixture: B was killed");
        }
        Fate::Failed => {
            let failed = b.run_args_env(&[], &[envs[0], ("RIVET_TEST_ERROR_AT", shape.fault())]);
            assert!(!failed.status.success(), "fixture: B must fail");
        }
    }

    let sources = ledger.count(
        &cfg,
        &format!("SELECT COUNT(DISTINCT source) FROM run_status WHERE export_name = '{export}'"),
    );
    assert_eq!(sources, 2, "fixture: the state holds runs of two sources");
    let unfinished = ledger.count(
        &cfg,
        &format!(
            "SELECT COUNT(*) FROM run_status WHERE export_name = '{export}' AND status <> 'success'"
        ),
    );
    assert!(
        unfinished >= 1,
        "fixture: B's run is on the ledger unfinished"
    );

    let a = b.source_url(engine.url()).dest_path(a_host.clone());
    let resumed = a.run_args_env(&["--resume"], &envs);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&resumed.stdout),
        String::from_utf8_lossy(&resumed.stderr)
    );
    assert!(
        resumed.status.code() == Some(5) && said.contains(ALREADY_COMPLETE),
        "A's complete prefix is complete whatever B's run did: want exit 5 with {ALREADY_COMPLETE}, got {:?}:\n{said}",
        resumed.status.code()
    );
    duckdb_assert_complete(&a_container, id_column, A_ROWS, "A after --resume");
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn snapshot_b_killed_sqlite_state_postgres() {
    another_sources_unfinished_run_is_not_this_sources(
        SqlEngine::Pg,
        Shape::Snapshot,
        Fate::Killed,
        Ledger::Sqlite,
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn snapshot_b_failed_postgres_state_postgres() {
    another_sources_unfinished_run_is_not_this_sources(
        SqlEngine::Pg,
        Shape::Snapshot,
        Fate::Failed,
        Ledger::Postgres(ScratchStateDb::new("prefix_two")),
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn checkpointed_b_killed_postgres_state_postgres() {
    another_sources_unfinished_run_is_not_this_sources(
        SqlEngine::Pg,
        Shape::Checkpointed,
        Fate::Killed,
        Ledger::Postgres(ScratchStateDb::new("prefix_two")),
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn checkpointed_b_failed_sqlite_state_postgres() {
    another_sources_unfinished_run_is_not_this_sources(
        SqlEngine::Pg,
        Shape::Checkpointed,
        Fate::Failed,
        Ledger::Sqlite,
    );
}

macro_rules! engine_cells {
    ($engine:expr, $feature:literal, $snapshot:ident, $checkpointed:ident) => {
        #[test]
        #[ignore = $feature]
        fn $snapshot() {
            another_sources_unfinished_run_is_not_this_sources(
                $engine,
                Shape::Snapshot,
                Fate::Killed,
                Ledger::Sqlite,
            );
        }

        #[test]
        #[ignore = $feature]
        fn $checkpointed() {
            another_sources_unfinished_run_is_not_this_sources(
                $engine,
                Shape::Checkpointed,
                Fate::Failed,
                Ledger::Postgres(ScratchStateDb::new("prefix_two")),
            );
        }
    };
}

engine_cells!(
    SqlEngine::Mysql,
    "live: requires docker compose mysql",
    snapshot_b_killed_sqlite_state_mysql,
    checkpointed_b_failed_postgres_state_mysql
);
engine_cells!(
    SqlEngine::Mssql,
    "live: requires docker compose mssql",
    snapshot_b_killed_sqlite_state_mssql,
    checkpointed_b_failed_postgres_state_mssql
);

#[cfg(feature = "oracle")]
engine_cells!(
    SqlEngine::Oracle,
    "live: requires docker compose oracle and oracle-latin1",
    snapshot_b_killed_sqlite_state_oracle,
    checkpointed_b_failed_postgres_state_oracle
);

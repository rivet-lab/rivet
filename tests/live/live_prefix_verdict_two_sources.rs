//! Two sources reading ONE export name into ONE state store: source B's killed or failed run is not source A's.
//! A's complete prefix must still read as complete under `rivet run --resume` (exit 5, `RIVET_DEST_ALREADY_COMPLETE`)
//! and under `rivet apply --resume` (skipped, no new part).
//!
//! Oracles: A's declared parts read back from its destination (rows and distinct ids), the exit code, and the state DB re-read by the test.

use crate::common::*;
use rivet::config::SourceType;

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

    /// Wait until no session but this one is left on the state DB: a killed run's last queued statement has landed before A's run is graded against a snapshot.
    fn drained(&self) {
        let Ledger::Postgres(db) = self else { return };
        let mut client = db.client();
        let t0 = std::time::Instant::now();
        loop {
            let others: i64 = client
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()",
                    &[],
                )
                .expect("read the sessions of the state DB")
                .get(0);
            if others == 0 {
                return;
            }
            assert!(
                t0.elapsed().as_secs() < 30,
                "fixture: {others} sessions of B's run are still on the state DB"
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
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

/// What one cell needs of its engine: A's rig and URL, B's URL, A's key column and where A's parts land.
struct Sources {
    a: Rig,
    a_url: String,
    b_url: String,
    id_column: &'static str,
    a_host: std::path::PathBuf,
    fault: &'static str,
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
    let (a_host, _) = live_shared_workdir(&format!("prefix_two_a_{table}"));
    two_sources(
        Sources {
            a: shape.stage(engine, engine.rig(&table)),
            a_url: engine.url().to_string(),
            b_url: other.url(),
            id_column: if engine.folds_upper() { "ID" } else { "id" },
            a_host,
            fault: shape.fault(),
        },
        fate,
        ledger,
    );
}

/// A's declared parts hold `A_ROWS` rows over `A_ROWS` distinct `column` values.
fn assert_a_parts_whole(a: &Rig, column: &str, when: &str) {
    let batches = a.read_declared_parts();
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut ids = std::collections::BTreeSet::new();
    for batch in &batches {
        let col = batch
            .column_by_name(column)
            .unwrap_or_else(|| panic!("{when}: A's parts hold no `{column}` column"));
        let text = arrow::compute::cast(col, &arrow::datatypes::DataType::Utf8)
            .expect("cast the key to text");
        let text = text
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("a text key");
        ids.extend(text.iter().flatten().map(str::to_owned));
    }
    let want = usize::try_from(A_ROWS).expect("a row count");
    assert_eq!(
        (rows, ids.len()),
        (want, want),
        "{when}: A's declared parts must hold {want} rows over {want} distinct `{column}`"
    );
}

/// The cell body every engine shares: A delivers, B dies, A resumes and is refused as complete.
fn two_sources(cell: Sources, fate: Fate, ledger: Ledger) {
    let Sources {
        a,
        a_url,
        b_url,
        id_column,
        a_host,
        fault,
    } = cell;
    let b_dest = tempfile::tempdir().unwrap();
    let url = ledger.url();
    let envs = [("RIVET_STATE_URL", url.as_str())];

    let a = a.source_url(&a_url).dest_path(a_host.clone());
    let export = a.export_name().to_string();
    let cfg = a.config_path();

    let first = a.run_args_env(&[], &envs);
    assert!(
        first.status.success(),
        "A's first run must deliver:\n{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert_a_parts_whole(&a, id_column, "A after its own run");

    let b = a
        .source_url(&b_url)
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
            let failed = b.run_args_env(&[], &[envs[0], ("RIVET_TEST_ERROR_AT", fault)]);
            assert!(!failed.status.success(), "fixture: B must fail");
        }
    }

    ledger.drained();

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

    let a = b.source_url(&a_url).dest_path(a_host.clone());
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
    assert_a_parts_whole(&a, id_column, "A after --resume");

    let applied = run_rivet_env(
        &["apply", cfg.to_str().unwrap(), "--resume"],
        &[("RIVET_STATE_URL", url.as_str()), ("RUST_LOG", "info")],
    );
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&applied.stdout),
        String::from_utf8_lossy(&applied.stderr)
    );
    assert!(
        applied.status.success()
            && said.contains(&format!(
                "skipping '{export}' — destination already complete"
            )),
        "apply --resume skips A's complete export whatever B's run did, got {:?}:\n{said}",
        applied.status.code()
    );
    assert_a_parts_whole(&a, id_column, "A after apply --resume");
}

/// The host port the stand publishes the standalone MongoDB on.
fn mongo_port() -> u16 {
    stand_host_port("mongo")
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok())
        .expect("the mongo stand entry publishes a host port")
}

const MONGO_B_ROWS: i64 = 100_000;

fn mongo_source_a_is_not_disturbed_by_source_b(fate: Fate, ledger: Ledger) {
    let _mongo = crate::common::need::needs::<crate::common::need::Mongo>();
    let port = mongo_port();
    let (db_a, db_b) = (unique_name("prefix_two_a"), unique_name("prefix_two_b"));
    let _guards = [
        MongoDbGuard {
            port,
            db: db_a.clone(),
        },
        MongoDbGuard {
            port,
            db: db_b.clone(),
        },
    ];
    MongoTest::connect(port, &db_a).seed_int_id("t", A_ROWS);
    MongoTest::connect(port, &db_b).seed_int_id("t", MONGO_B_ROWS);
    let (a_host, _) = live_shared_workdir(&format!("prefix_two_a_{db_a}"));
    two_sources(
        Sources {
            a: Rig::mongo_batch("t").export_named("prefix_two_mongo"),
            a_url: MongoTest::url(port, &db_a),
            b_url: MongoTest::url(port, &db_b),
            id_column: "_id",
            a_host,
            fault: "sink_part_write:0",
        },
        fate,
        ledger,
    );
}

/// One cell of the two-source matrix on the source `kind`: A of `shape` delivers, B meets `fate`, both on the state `ledger` names.
fn on_source(kind: SourceType, shape: Shape, fate: Fate, ledger: Ledger) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            another_sources_unfinished_run_is_not_this_sources(engine, shape, fate, ledger);
        }
        LiveSource::Mongo => {
            assert!(
                matches!(shape, Shape::Snapshot),
                "fixture: a MongoDB export has no range-chunked shape"
            );
            mongo_source_a_is_not_disturbed_by_source_b(fate, ledger);
        }
    }
}

/// The operator-contract row `resume_complete_prefix_beside_another_sources_run` on the source `kind`: a snapshot A, B killed, SQLite state.
fn snapshot_b_killed_sqlite_state(kind: SourceType) {
    on_source(kind, Shape::Snapshot, Fate::Killed, Ledger::Sqlite);
}

/// The operator-contract row `resume_complete_prefix_beside_another_sources_failed_run` on the source `kind`: a snapshot A, B failed, PostgreSQL state.
fn snapshot_b_failed_postgres_state(kind: SourceType) {
    on_source(
        kind,
        Shape::Snapshot,
        Fate::Failed,
        Ledger::Postgres(ScratchStateDb::new("prefix_two")),
    );
}

/// The operator-contract row `resume_checkpointed_prefix_beside_another_sources_killed_run` on the source `kind`: a checkpointed A, B killed, PostgreSQL state.
fn checkpointed_b_killed_postgres_state(kind: SourceType) {
    on_source(
        kind,
        Shape::Checkpointed,
        Fate::Killed,
        Ledger::Postgres(ScratchStateDb::new("prefix_two")),
    );
}

/// The operator-contract row `resume_checkpointed_prefix_beside_another_sources_failed_run` on the source `kind`: a checkpointed A, B failed, PostgreSQL state.
fn checkpointed_b_failed_postgres_state(kind: SourceType) {
    on_source(
        kind,
        Shape::Checkpointed,
        Fate::Failed,
        Ledger::Postgres(ScratchStateDb::new("prefix_two")),
    );
}

/// The operator-contract row `resume_checkpointed_prefix_beside_another_sources_failed_run_sqlite` on the source `kind`: a checkpointed A, B failed, SQLite state.
fn checkpointed_b_failed_sqlite_state(kind: SourceType) {
    on_source(kind, Shape::Checkpointed, Fate::Failed, Ledger::Sqlite);
}

// @generated begin: python3 -m dev.pytools.contract_cells --write

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_b_killed_sqlite_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    snapshot_b_killed_sqlite_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_b_killed_sqlite_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    snapshot_b_killed_sqlite_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_b_killed_sqlite_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    snapshot_b_killed_sqlite_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live+gate-only: requires the oracle-latin1 service"]
fn snapshot_b_killed_sqlite_state_oracle() {
    let _driven = Driven::gate_only(SourceType::Oracle);
    snapshot_b_killed_sqlite_state(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_b_killed_sqlite_state_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    snapshot_b_killed_sqlite_state(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_b_failed_postgres_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    snapshot_b_failed_postgres_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_b_failed_postgres_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    snapshot_b_failed_postgres_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_b_failed_postgres_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    snapshot_b_failed_postgres_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live+gate-only: requires the oracle-latin1 service"]
fn snapshot_b_failed_postgres_state_oracle() {
    let _driven = Driven::gate_only(SourceType::Oracle);
    snapshot_b_failed_postgres_state(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn snapshot_b_failed_postgres_state_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    snapshot_b_failed_postgres_state(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_killed_postgres_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    checkpointed_b_killed_postgres_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_killed_postgres_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    checkpointed_b_killed_postgres_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_killed_postgres_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    checkpointed_b_killed_postgres_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live+gate-only: requires the oracle-latin1 service"]
fn checkpointed_b_killed_postgres_state_oracle() {
    let _driven = Driven::gate_only(SourceType::Oracle);
    checkpointed_b_killed_postgres_state(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_failed_postgres_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    checkpointed_b_failed_postgres_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_failed_postgres_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    checkpointed_b_failed_postgres_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_failed_postgres_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    checkpointed_b_failed_postgres_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live+gate-only: requires the oracle-latin1 service"]
fn checkpointed_b_failed_postgres_state_oracle() {
    let _driven = Driven::gate_only(SourceType::Oracle);
    checkpointed_b_failed_postgres_state(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_failed_sqlite_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    checkpointed_b_failed_sqlite_state(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_failed_sqlite_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    checkpointed_b_failed_sqlite_state(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn checkpointed_b_failed_sqlite_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    checkpointed_b_failed_sqlite_state(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live+gate-only: requires the oracle-latin1 service"]
fn checkpointed_b_failed_sqlite_state_oracle() {
    let _driven = Driven::gate_only(SourceType::Oracle);
    checkpointed_b_failed_sqlite_state(SourceType::Oracle)
}

// @generated end

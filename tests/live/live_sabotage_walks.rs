//! The derived rows of docs/sabotage-matrix.yaml: each state table without its rows, and each command beside a live run.

use crate::common::need::{PostgresState, needs, needs_stream};
use crate::common::*;
use crate::live_sabotage::*;
use rivet::cli_for_tests::Leaf;
use rivet::config::SourceType;
use rivet_scenarios::sabotage::{Lost, Stage, StateTable};
use std::ops::RangeInclusive;
use std::time::{Duration, Instant};

/// Take an export of `kind` to `stage` and hand it to `act` with the ids its destination must then declare, a stream's baseline aside.
fn at(kind: SourceType, stage: Stage, act: impl FnOnce(&Rig, RangeInclusive<i64>)) {
    match stage {
        Stage::Continued | Stage::Together => {
            let mut export = continuing(kind, "sab_lost");
            if stage == Stage::Together {
                let table = export.rig.cdc_table().to_string();
                let beside = |rig: Rig| rig.also_batch_export("beside_it", &table, "full");
                export.rig.rebuilt(beside);
            }
            export.rig.run_ok();
            (export.grow)(N + 1..=N + 3);
            act(&export.rig, 1..=N + 3);
        }
        Stage::KilledChunks => {
            let (_table, rig, _guard) = shaped(sql(kind), "sab_lost", Shape::RangeCheckpoint);
            let rig = stopped_mid_run(rig, &[]);
            crashed_at(&rig, "after_chunk_complete:2");
            act(&rig, 1..=LIVE_ROWS);
        }
        Stage::KilledRanges => {
            let shape = Shape::KeysetCheckpointParallel;
            let (_table, rig, _guard) = shaped(sql(kind), "sab_lost", shape);
            let rig = stopped_mid_run(rig, &[]);
            rig.crash_as_the_last_keyset_range_commits();
            act(&rig, 1..=LIVE_ROWS);
        }
        Stage::Streamed => {
            needs_stream::<()>(kind);
            let baseline = |rig: Rig, _: &str| rig.cdc("initial: snapshot");
            let mut scn = CdcScenario::seeded(kind, "sab_lost", 10, &baseline);
            scn.rig.run_ok();
            scn.insert(11);
            scn.settle();
            act(&scn.rig, 11..=11);
        }
    }
}

/// Every row of the state table `table` lost at the stage its row names: the next run delivers, or is refused by code twice until the state is put back, as the table says.
fn a_state_table_loses_its_rows(kind: SourceType, table: StateTable) {
    let Some(Lost::After(stage)) = table.lost() else {
        panic!("{table:?} has no derived row")
    };
    if not_sqlite_state("a state database whose tables only this export writes") {
        return;
    }
    at(kind, stage, |rig, ids| {
        let name = table.name();
        let held = rig.state_count(&format!("SELECT COUNT(*) FROM {name}"));
        assert!(held > 0, "{stage:?} leaves no row in {name}");
        let kept = tempfile::tempdir().expect("a directory for the state");
        let kept = kept.path().join("state.db");
        rig.edit_state(&format!("VACUUM INTO '{}'", kept.display()), 0);
        rig.edit_state(&format!("DELETE FROM {name}"), held.unsigned_abs());
        let out = rig.delivers_or_refuses(&["run"], &[]);
        eprintln!("sabotage: {kind:?} without {name}: {out:?}");
        let refused = out != Survived::Delivered;
        assert_eq!(
            refused,
            table.stops_the_run(kind),
            "without {name}: {out:?}"
        );
        if refused {
            std::fs::copy(&kept, state_file(rig)).expect("put the state back");
        }
        recovers(rig, &[]);
        let (declared, _) = ids_and_rows(&rig.read_declared_parts());
        assert_eq!(declared, ids.collect(), "the declared ids without {name}");
    });
}

/// The run id the state records for the live run of `rig`.
fn live_run_id(rig: &Rig) -> String {
    let sql = "SELECT run_id FROM run_status WHERE status = 'running'";
    let row = rig.state_db(&[]).row(sql, &[]);
    row.expect("the live run's row").get(0)
}

/// The command line of `leaf` about the export of `rig`, with files of its own in `dir`; `copy` is an empty state to copy into.
fn words(leaf: Leaf, rig: &Rig, dir: &std::path::Path, copy: &str) -> Vec<String> {
    let path = |name: &str| dir.join(name).display().to_string();
    let export = rig.export_name();
    let run = (leaf == Leaf::StateFinishRun).then(|| live_run_id(rig));
    let (plan, beside, init) = (path("plan.json"), path("beside.json"), path("init.yaml"));
    let more: &[&str] = if leaf == Leaf::StateMoveTarget {
        &["--from", "127.0.0.1:1", "--to", "127.0.0.1:2"]
    } else if leaf == Leaf::StateCopy {
        &["--to", copy]
    } else if leaf == Leaf::Plan {
        &["--format", "json", "--output", &beside]
    } else if leaf == Leaf::Apply {
        &[&plan]
    } else if leaf == Leaf::Init {
        &["--source-env", URL, "--table", rig.cdc_table(), "-o", &init]
    } else if let Some(run) = &run {
        &["--run-id", run]
    } else if NAMES_ITS_EXPORT.contains(&leaf) {
        &["--export", export]
    } else {
        &[]
    };
    let more = more.iter().copied();
    leaf.path()
        .split(' ')
        .chain(more)
        .map(String::from)
        .collect()
}

/// The commands that take the export's name.
const NAMES_ITS_EXPORT: [Leaf; 4] = [
    Leaf::StateAccept,
    Leaf::StateMoveSlot,
    Leaf::StateChunks,
    Leaf::Journal,
];

/// The commands that only read: each must answer beside a live run.
const ANSWERS: [Leaf; 12] = [
    Leaf::Check,
    Leaf::Doctor,
    Leaf::Plan,
    Leaf::Init,
    Leaf::StateShow,
    Leaf::StateFiles,
    Leaf::StateChunks,
    Leaf::StateProgression,
    Leaf::StateRuns,
    Leaf::StateLoads,
    Leaf::Metrics,
    Leaf::Journal,
];

/// The commands that read the source's catalog before they answer: the run beside them reads its 20 batches slower, so that it outlives them on a busy server.
const ASKS_THE_SOURCE: [Leaf; 4] = [Leaf::Check, Leaf::Doctor, Leaf::Plan, Leaf::Init];

/// The variable the live exports read their source from, so that a plan can be applied.
const URL: &str = "RIVET_SAB_URL";

/// `leaf` beside a live checkpointed run: a command that only reads answers, any other delivers or is refused by code; the run delivers or is refused by code, and a run then delivers the source.
fn a_command_meets_a_live_run(kind: SourceType, leaf: Leaf) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (_table, rig, _guard) = shaped(engine, "sab_beside", Shape::RangeCheckpoint);
            let pause_ms = if ASKS_THE_SOURCE.contains(&leaf) {
                600
            } else {
                150
            };
            let rig = stopped_mid_run(rig, &[]).slowed(pause_ms);
            met_by(rig, engine.url(), leaf);
        }
        LiveSource::Mongo => {
            let (rig, _mongo, guard) = mongo_live("sab_beside");
            met_by(rig, &MongoTest::url(MONGO_PORT, &guard.db), leaf);
        }
    }
}

/// [`a_command_meets_a_live_run`] over `rig`, whose source is at `url`.
fn met_by(rig: Rig, url: &str, leaf: Leaf) {
    let rig = rig.source_url_env(URL);
    let envs = [(URL, url)];
    let dir = tempfile::tempdir().expect("a directory for the command's files");
    let copy = (leaf == Leaf::StateCopy).then(|| {
        let _state = needs::<PostgresState>();
        ScratchStateDb::new("sab_copy")
    });
    let copy = copy.as_ref().map(ScratchStateDb::url).unwrap_or_default();
    if leaf == Leaf::Apply {
        let planned = rig.plan_json_env(&dir.path().join("plan.json"), &[], &envs);
        let said = String::from_utf8_lossy(&planned.stderr);
        assert!(planned.status.success(), "{said}");
    }
    let met = rig.beside_a_run_that_waits(&envs, 5, |r| {
        let argv = words(leaf, r, dir.path(), &copy);
        let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
        r.cli_env(&argv, &envs)
    });
    let what = format!("`rivet {}` beside a live run", leaf.path());
    let (run, acted) = met.answered_while_alive();
    let ended = Rig::delivered_or_refused(&what, &acted);
    if ANSWERS.contains(&leaf) {
        assert_eq!(ended, Survived::Delivered, "{what} answers");
    }
    Rig::delivered_or_refused("the live run a command met", &run);
    recovers(&rig, &envs);
}

/// `doctor`, `check` and `plan` over an interrupted run wait for the state another writer holds, and answer once it lets go. Fix cell of #2099.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_command_waits_for_a_state_another_writer_holds() {
    if not_sqlite_state("the write lock of a SQLite state") {
        return;
    }
    at(SourceType::Postgres, Stage::KilledChunks, |rig, _| {
        for command in ["doctor", "check", "plan"] {
            let writer = rusqlite::Connection::open(state_file(rig)).expect("open the state");
            writer.execute_batch("BEGIN IMMEDIATE").expect("hold it");
            let (hold, asked) = (Duration::from_secs(4), Instant::now());
            let held = std::thread::spawn(move || {
                std::thread::sleep(hold);
                writer.execute_batch("ROLLBACK").expect("let it go");
            });
            let out = rig.cli(&[command]);
            let waited = asked.elapsed();
            held.join().expect("the writer");
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success(), "`rivet {command}`: {said}");
            assert!(waited >= hold, "`rivet {command}` answered in {waited:?}");
        }
    });
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_metrics_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("export_metrics"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_metrics_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("export_metrics"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_metrics_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("export_metrics"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_metrics_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("export_metrics"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_metrics_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("export_metrics"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_status_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("run_status"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_status_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("run_status"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_status_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("run_status"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_status_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("run_status"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_status_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("run_status"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_journal_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("run_journal"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_journal_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("run_journal"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_journal_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("run_journal"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_journal_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("run_journal"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_journal_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("run_journal"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_aggregate_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("run_aggregate"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_aggregate_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("run_aggregate"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_aggregate_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("run_aggregate"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_aggregate_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("run_aggregate"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_aggregate_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("run_aggregate"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_harm_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("export_harm"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_harm_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("export_harm"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_harm_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("export_harm"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_harm_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("export_harm"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_harm_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("export_harm"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_shape_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("export_shape"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_shape_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("export_shape"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_shape_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("export_shape"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_shape_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("export_shape"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_shape_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("export_shape"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_schema_version_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("schema_version"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_schema_version_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("schema_version"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_schema_version_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("schema_version"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_schema_version_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("schema_version"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_schema_version_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("schema_version"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_file_log_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("file_log"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_file_log_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("file_log"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_file_log_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("file_log"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_file_log_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("file_log"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_file_log_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("file_log"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_schema_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("export_schema"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_schema_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("export_schema"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_schema_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("export_schema"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_schema_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("export_schema"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_schema_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("export_schema"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_keyset_range_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("keyset_range"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_keyset_range_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("keyset_range"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_keyset_range_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("keyset_range"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_keyset_range_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("keyset_range"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_shape_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("run_shape"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_shape_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("run_shape"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_shape_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("run_shape"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_run_shape_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("run_shape"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_state_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("export_state"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_state_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("export_state"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_state_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("export_state"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_state_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("export_state"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_state_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("export_state"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_progression_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(
        SourceType::Postgres,
        StateTable::named("export_progression"),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_progression_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("export_progression"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_progression_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("export_progression"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_progression_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("export_progression"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_progression_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("export_progression"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_snapshot_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("cdc_snapshot"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_snapshot_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("cdc_snapshot"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_snapshot_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("cdc_snapshot"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_snapshot_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("cdc_snapshot"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_snapshot_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("cdc_snapshot"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_position_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("cdc_position"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_position_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("cdc_position"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_position_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("cdc_position"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_position_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("cdc_position"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_cdc_position_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("cdc_position"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("export_load_spec"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("export_load_spec"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("export_load_spec"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("export_load_spec"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("export_load_spec"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(
        SourceType::Postgres,
        StateTable::named("export_load_spec_run"),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("export_load_spec_run"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("export_load_spec_run"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(
        SourceType::Oracle,
        StateTable::named("export_load_spec_run"),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_export_load_spec_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("export_load_spec_run"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_load_spec_version_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_table_loses_its_rows(SourceType::Postgres, StateTable::named("load_spec_version"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_load_spec_version_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_table_loses_its_rows(SourceType::Mysql, StateTable::named("load_spec_version"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_load_spec_version_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_table_loses_its_rows(SourceType::Mssql, StateTable::named("load_spec_version"))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_load_spec_version_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_table_loses_its_rows(SourceType::Oracle, StateTable::named("load_spec_version"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn lost_load_spec_version_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_table_loses_its_rows(SourceType::Mongo, StateTable::named("load_spec_version"))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_check_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::Check)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_check_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::Check)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_check_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::Check)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_check_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::Check)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_check_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::Check)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_doctor_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::Doctor)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_doctor_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::Doctor)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_doctor_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::Doctor)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_doctor_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::Doctor)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_doctor_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::Doctor)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_compact_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::Compact)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_compact_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::Compact)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_compact_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::Compact)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_compact_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::Compact)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_compact_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::Compact)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_show_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateShow)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_show_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateShow)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_show_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateShow)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_show_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateShow)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_show_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateShow)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_accept_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateAccept)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_accept_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateAccept)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_accept_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateAccept)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_accept_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateAccept)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_accept_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateAccept)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_slot_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateMoveSlot)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_slot_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateMoveSlot)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_slot_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateMoveSlot)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_slot_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateMoveSlot)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_slot_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateMoveSlot)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_target_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateMoveTarget)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_target_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateMoveTarget)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_target_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateMoveTarget)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_target_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateMoveTarget)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_move_target_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateMoveTarget)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_files_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateFiles)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_files_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateFiles)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_files_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateFiles)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_files_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateFiles)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_files_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateFiles)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_chunks_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateChunks)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_chunks_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateChunks)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_chunks_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateChunks)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_chunks_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateChunks)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_chunks_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateChunks)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_progression_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateProgression)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_progression_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateProgression)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_progression_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateProgression)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_progression_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateProgression)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_progression_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateProgression)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_runs_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateRuns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_runs_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateRuns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_runs_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateRuns)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_runs_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateRuns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_runs_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateRuns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_finish_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateFinishRun)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_finish_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateFinishRun)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_finish_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateFinishRun)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_finish_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateFinishRun)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_finish_run_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateFinishRun)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_copy_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateCopy)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_copy_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateCopy)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_copy_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateCopy)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_copy_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateCopy)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_copy_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateCopy)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_vacuum_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateVacuum)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_vacuum_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateVacuum)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_vacuum_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateVacuum)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_vacuum_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateVacuum)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_vacuum_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateVacuum)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_loads_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::StateLoads)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_loads_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::StateLoads)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_loads_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::StateLoads)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_loads_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::StateLoads)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_state_loads_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::StateLoads)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_init_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::Init)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_init_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::Init)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_init_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::Init)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_init_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::Init)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_init_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::Init)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_plan_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::Plan)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_plan_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::Plan)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_plan_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::Plan)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_plan_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::Plan)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_plan_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::Plan)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_apply_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::Apply)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_apply_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::Apply)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_apply_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::Apply)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_apply_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::Apply)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_apply_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::Apply)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_metrics_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::Metrics)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_metrics_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::Metrics)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_metrics_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::Metrics)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_metrics_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::Metrics)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_metrics_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::Metrics)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_journal_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_command_meets_a_live_run(SourceType::Postgres, Leaf::Journal)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_journal_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_command_meets_a_live_run(SourceType::Mysql, Leaf::Journal)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_journal_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_command_meets_a_live_run(SourceType::Mssql, Leaf::Journal)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_journal_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_command_meets_a_live_run(SourceType::Oracle, Leaf::Journal)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn beside_journal_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_command_meets_a_live_run(SourceType::Mongo, Leaf::Journal)
}

// @generated end

//! A run that published its manifest and stopped before the state recorded its end is over: a load takes it, and the rows of the next run reach ClickHouse under a run of their own.

use crate::common::*;
use crate::live_load_missing_table::Served;
use rivet::config::SourceType;

/// Take back what the state of `s` recorded of the end of its last run, as a kill right after the manifest leaves it once the operator closed the run; the run's id.
fn forget_the_end_of_the_last_run(s: &Served, cursor: &str) -> String {
    let rig = s.export_rig();
    let (state, name) = (rig.state_db(&[]), rig.export_name());
    let run = state.latest_run_id(name);
    let anchored = state.execute(
        "UPDATE export_state SET resume_run_id = $1, resume_owner = 'keyset', \
         last_cursor_value = $2 WHERE export_name = $3",
        &[&run, cursor, name],
    );
    let closed = state.execute(
        "UPDATE run_status SET status = 'interrupted' WHERE run_id = $1",
        &[&run],
    );
    assert_eq!((anchored, closed), (1, 1), "fixture: the run is on record");
    run
}

/// A run whose end the state lost is loaded, and the rows of the next run are served too, with the staged files kept and removed, on both states.
fn a_loaded_run_is_not_added_to(served: impl Fn() -> Option<Served>) {
    for backend in StateBackend::ALL {
        for cleanup in [false, true] {
            let cell = StateCell::new(backend);
            cell.needs::<()>();
            let Some(mut s) = served() else { return };
            if !cleanup {
                s.keep_staged_files();
            }
            s.export_rig_mut().rebuilt(|r| cell.rig(r));
            let db = s.w.database().to_string();
            s.export_a_round();
            s.w.load(s.export_rig());
            let state = s.export_rig().state_db(&[]);
            let cursor = state
                .cursor_value(s.export_rig().export_name())
                .expect("the first run stored its cursor");
            s.export_a_round();
            let ended = forget_the_end_of_the_last_run(&s, &cursor);
            s.w.load(s.export_rig());
            assert_eq!(s.served_by(&db), s.source_keys(), "the run was loaded");

            s.export_a_round();
            s.w.load(s.export_rig());
            assert_eq!(
                s.served_by(&db),
                s.source_keys(),
                "{backend:?} state, cleanup_source: {cleanup}: the rows of the next run"
            );
            let next = state.latest_run_id(s.export_rig().export_name());
            assert_ne!(next, ended, "the next run is a run of its own");
        }
    }
}

/// The run of a `keyset_incremental` export read by one worker. Fix cell of #2107.
fn a_loaded_keyset_incremental_run_is_not_added_to(kind: SourceType) {
    a_loaded_run_is_not_added_to(|| Served::keyset_export(kind, "parallel: 1"));
}

/// The run of a `keyset_incremental` export read by three workers. Fix cell of #2107.
fn a_loaded_parallel_keyset_run_is_not_added_to(kind: SourceType) {
    a_loaded_run_is_not_added_to(|| Served::keyset_export(kind, "parallel: 3"));
}

/// The run of a MongoDB `resume: true` export. Fix cell of #2107.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_resume_run_is_not_added_to() {
    a_loaded_run_is_not_added_to(Served::resume_export::<()>);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_keyset_incremental_run_is_not_added_to_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_loaded_keyset_incremental_run_is_not_added_to(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_keyset_incremental_run_is_not_added_to_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_loaded_keyset_incremental_run_is_not_added_to(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_keyset_incremental_run_is_not_added_to_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_loaded_keyset_incremental_run_is_not_added_to(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_keyset_incremental_run_is_not_added_to_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_loaded_keyset_incremental_run_is_not_added_to(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_parallel_keyset_run_is_not_added_to_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_loaded_parallel_keyset_run_is_not_added_to(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_parallel_keyset_run_is_not_added_to_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_loaded_parallel_keyset_run_is_not_added_to(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_parallel_keyset_run_is_not_added_to_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_loaded_parallel_keyset_run_is_not_added_to(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_loaded_parallel_keyset_run_is_not_added_to_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_loaded_parallel_keyset_run_is_not_added_to(SourceType::Oracle)
}

// @generated end

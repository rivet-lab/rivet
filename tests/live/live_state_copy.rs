//! `rivet state copy` hands the runs over to the copy: beside a live run it is refused, and a command that would go on from the copied file is refused too.

use crate::common::need::{DuckDb, PostgresState, needs_source};
use crate::common::*;
use crate::live_sabotage::{live_export, not_sqlite_state};
use rivet::config::SourceType;

const COPIED: Refused<'_> = Refused::by_code("RIVET_STATE_COPIED_AWAY", 5);

/// The sabotage row `refusal_state_copy_beside_live_run` on the source `kind`.
fn a_state_copy_beside_a_live_run_is_refused_and_walked_out(kind: SourceType) {
    needs_source::<PostgresState>(kind);
    if not_sqlite_state("the SQLite state `state copy` reads") {
        return;
    }
    let (_, rig, _guard) = live_export(kind, "copy_live");
    let (mut rig, front) = rig.behind_a_forward();
    let twin = rig.twin();
    let held = front.hold_reads_once(twin.parts_counter());
    let mut run = twin.spawn_mid_run(&[], |_| held.reached());
    let (one, other) = (
        ScratchStateSchema::new("copy_live"),
        ScratchStateSchema::new("copy_live_other"),
    );
    let (to, to_other) = (one.url(), other.url());
    let busy = Refused::by_code("RIVET_STATE_COPY_BESIDE_LIVE_RUN", 2);
    rig.refuses_twice_and_walks_out(
        &["state", "copy", "--to", &to],
        &[],
        busy,
        vec![
            Remedy::wrong("copies into another state", Then::Refuses(busy), |_| {})
                .rerun_as(&["state", "copy", "--to", &to_other]),
            Remedy::new(
                "Wait for it or stop it, then copy again",
                Then::DeliversTheSource,
                |_| {
                    front.let_answers_through();
                    assert!(run.wait().expect("reap").success(), "the live run finishes");
                },
            )
            .in_place(),
        ],
    );
    assert_refused(&rig.run(), COPIED);
    rig.on_state(to).run_ok();
}

/// The sabotage row `refusal_state_copied_away` on the source `kind`: a copy that failed leaves the file in use, one that finished takes it out.
fn a_run_on_a_copied_state_is_refused_and_walked_out(kind: SourceType) {
    let (mut seeded, _held) = seeded_full_with::<(DuckDb, PostgresState)>(kind, 200);
    if not_sqlite_state("the SQLite state `state copy` reads") {
        return;
    }
    let rig = &mut seeded.rig;
    rig.run_ok();
    let target = ScratchStateDb::new("copied_away");
    let url = target.url();
    let session = target.client();
    target.cut_off();
    let failed = rig.cli(&["state", "copy", "--to", &url]);
    assert_refused(&failed, Refused::by_code("RIVET_STATE_BACKEND_FAILED", 1));
    drop(session);
    target.let_in();
    rig.run_ok();

    let copied = rig.cli(&["state", "copy", "--to", &url]);
    let said = String::from_utf8_lossy(&copied.stderr).into_owned();
    assert_eq!(copied.status.code(), Some(0), "state copy:\n{said}");
    let file = rig.config_path().with_file_name(".rivet_state.db");
    let by_url = format!("sqlite:{}", file.display());
    rig.refused_by_every_command(&[], COPIED);
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        COPIED,
        vec![
            Remedy::wrong(
                "names the same file in RIVET_STATE_URL",
                Then::Refuses(COPIED),
                |_| {},
            )
            .rerun_env(&[("RIVET_STATE_URL", &by_url)]),
            Remedy::new(
                "Set RIVET_STATE_URL to that state",
                Then::DeliversTheSource,
                |_| {},
            )
            .rerun_env(&[("RIVET_STATE_URL", &url)]),
            Remedy::new(
                "To go back to the file, delete",
                Then::DeliversTheSource,
                |r| {
                    let mark = r.config_path().with_file_name(".rivet_state.db.copied");
                    std::fs::remove_file(mark).expect("the mark the refusal names");
                },
            ),
        ],
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_copy_beside_a_live_run_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_state_copy_beside_a_live_run_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_copy_beside_a_live_run_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_state_copy_beside_a_live_run_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_copy_beside_a_live_run_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_state_copy_beside_a_live_run_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_copy_beside_a_live_run_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_state_copy_beside_a_live_run_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_state_copy_beside_a_live_run_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_state_copy_beside_a_live_run_is_refused_and_walked_out(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_on_a_copied_state_is_refused_and_walked_out_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_run_on_a_copied_state_is_refused_and_walked_out(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_on_a_copied_state_is_refused_and_walked_out_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_run_on_a_copied_state_is_refused_and_walked_out(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_on_a_copied_state_is_refused_and_walked_out_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_run_on_a_copied_state_is_refused_and_walked_out(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_on_a_copied_state_is_refused_and_walked_out_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_run_on_a_copied_state_is_refused_and_walked_out(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_run_on_a_copied_state_is_refused_and_walked_out_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_run_on_a_copied_state_is_refused_and_walked_out(SourceType::Mongo)
}

// @generated end

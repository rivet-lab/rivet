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
    let (_, mut rig, _guard) = live_export(kind, "copy_live");
    let twin = rig.twin();
    let mut run = twin.spawn_mid_run(&[], Rig::has_a_part);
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
                |_| assert!(run.wait().expect("reap").success(), "the live run finishes"),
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
    let nowhere = "postgresql://rivet:rivet@127.0.0.1:1/rivet";
    let failed = rig.cli(&["state", "copy", "--to", nowhere]);
    assert!(!failed.status.success(), "no server listens there");
    rig.run_ok();

    let target = ScratchStateSchema::new("copied_away");
    let url = target.url();
    let copied = rig.cli(&["state", "copy", "--to", &url]);
    let said = String::from_utf8_lossy(&copied.stderr).into_owned();
    assert!(copied.status.success(), "state copy:\n{said}");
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
// @generated end

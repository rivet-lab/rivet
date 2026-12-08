//! The parts a dead snapshot run left in the destination, removed by the run that proves it dead.

use std::collections::BTreeMap;

use crate::destination::Destination;
use crate::error::Result;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::state::StateStore;

fn unremovable(export: &str, what: &str, cause: &anyhow::Error) -> anyhow::Error {
    crate::error::coded_over(
        crate::error::codes::DEST_DEAD_RUN_PART_UNREMOVABLE,
        format!(
            "export '{export}': {what} ({cause:#}); a snapshot re-reads every row, so the parts a \
             dead run left would be delivered twice. The dead run stays recorded as running until \
             its parts are gone."
        ),
        cause,
    )
}

/// The dead run each listed object belongs to, by the run-scoped prefix its file name starts with.
fn dead_parts(
    dest: &dyn Destination,
    export: &str,
    dead: &[String],
) -> Result<BTreeMap<String, Vec<String>>> {
    let prefixes: Vec<(String, &String)> = dead
        .iter()
        .map(|id| (super::summary::run_part_prefix(id, export), id))
        .collect();
    let listing = dest
        .list_prefix("")
        .map_err(|e| unremovable(export, "the destination could not be listed", &e))?;
    let mut found: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for object in listing {
        let base = object.key.rsplit('/').next().unwrap_or(&object.key);
        if let Some((_, id)) = prefixes.iter().find(|(p, _)| base.starts_with(p.as_str())) {
            found.entry((*id).clone()).or_default().push(object.key);
        }
    }
    Ok(found)
}

/// Remove the parts of every dead run of a snapshot export before this run writes its own; an unreadable state is left to the ledger write that follows.
pub(super) fn remove_dead_snapshot_parts(state: &StateStore, plan: &ResolvedRunPlan) -> Result<()> {
    if !matches!(plan.strategy, ExtractionStrategy::Snapshot)
        || seeded!("dead-snapshot-parts-kept", true, false)
    {
        return Ok(());
    }
    let Ok(dead) = state.dead_run_ids(&plan.export_name, &plan.source.state_key()) else {
        return Ok(());
    };
    if dead.is_empty() {
        return Ok(());
    }
    let dest = crate::destination::create_destination(&plan.destination)?;
    if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
        return Ok(());
    }
    for (run_id, keys) in dead_parts(dest.as_ref(), &plan.export_name, &dead)? {
        for key in &keys {
            dest.remove(key).map_err(|e| {
                unremovable(
                    &plan.export_name,
                    &format!("the part {key} could not be removed"),
                    &e,
                )
            })?;
        }
        let names: Vec<String> = keys
            .iter()
            .map(|k| k.rsplit('/').next().unwrap_or(k).to_string())
            .collect();
        if let Err(e) = state.forget_parts(&run_id, &names) {
            log::warn!(
                "export '{}': forgetting the removed parts of dead run {run_id}: {e:#}",
                plan.export_name
            );
        }
        log::warn!(
            "export '{}': removed {} part(s) of dead run {run_id} before this run re-reads the same rows",
            plan.export_name,
            keys.len()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::test_support::test_plan;

    fn plan_into(dir: &std::path::Path) -> ResolvedRunPlan {
        let mut plan = test_plan();
        plan.destination.path = Some(dir.to_string_lossy().into_owned());
        plan
    }

    fn part_of(run_id: &str, plan: &ResolvedRunPlan, tail: &str) -> String {
        format!(
            "{}{tail}.parquet",
            super::super::summary::run_part_prefix(run_id, &plan.export_name)
        )
    }

    fn begin(state: &StateStore, plan: &ResolvedRunPlan, run_id: &str) {
        state
            .begin_run_under_lease(
                run_id,
                &plan.export_name,
                &plan.source.state_key(),
                "file:///out",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
    }

    fn names(dir: &std::path::Path) -> Vec<String> {
        let mut out: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        out.sort();
        out
    }

    #[test]
    fn the_parts_of_a_dead_snapshot_run_are_removed_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let dead = "orders_20260101T000000.123_4242";
        let finished = "orders_20250101T000000.123_4242";
        begin(&state, &plan, finished);
        state
            .finish_run(finished, "success", "2026-01-01T00:00:01Z")
            .unwrap();
        begin(&state, &plan, dead);
        let dead_part = part_of(dead, &plan, "1a2b3c4d5e6f7a8b");
        let finished_part = part_of(finished, &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&dead_part), b"x").unwrap();
        std::fs::write(dir.path().join(&finished_part), b"x").unwrap();
        std::fs::write(dir.path().join("orders_other.parquet"), b"x").unwrap();
        std::fs::write(dir.path().join("_manifest.json"), b"{}").unwrap();

        remove_dead_snapshot_parts(&state, &plan).unwrap();

        assert_eq!(
            names(dir.path()),
            vec![
                "_manifest.json".to_string(),
                finished_part,
                "orders_other.parquet".to_string()
            ]
        );
    }

    #[test]
    fn only_a_snapshot_export_removes_the_parts_of_a_dead_run() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = plan_into(dir.path());
        plan.strategy = ExtractionStrategy::Incremental(crate::plan::IncrementalCursorPlan {
            primary_column: "id".into(),
            fallback_column: None,
            mode: Default::default(),
            settle: None,
        });
        let state = StateStore::open_in_memory().unwrap();
        let dead = "orders_20260101T000000.123_4242";
        begin(&state, &plan, dead);
        let part = part_of(dead, &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&part), b"x").unwrap();

        remove_dead_snapshot_parts(&state, &plan).unwrap();

        assert_eq!(names(dir.path()), vec![part]);
    }

    #[test]
    fn a_run_with_no_dead_predecessor_lists_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(&dir.path().join("never-created"));
        let state = StateStore::open_in_memory().unwrap();
        remove_dead_snapshot_parts(&state, &plan).unwrap();
        assert!(!dir.path().join("never-created").exists());
    }

    #[test]
    fn a_dead_run_of_another_source_keeps_its_parts() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let dead = "orders_20260101T000000.123_4242";
        state
            .begin_run_under_lease(
                dead,
                &plan.export_name,
                "pg://another-host/db",
                "file:///out",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        let part = part_of(dead, &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&part), b"x").unwrap();

        remove_dead_snapshot_parts(&state, &plan).unwrap();

        assert_eq!(names(dir.path()), vec![part]);
    }

    #[cfg(unix)]
    #[test]
    fn a_part_that_cannot_be_removed_refuses_by_code_and_keeps_the_dead_run_running() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let dead = "orders_20260101T000000.123_4242";
        begin(&state, &plan, dead);
        let part = part_of(dead, &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&part), b"x").unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        if std::fs::write(dir.path().join("probe"), b"x").is_ok() {
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            return;
        }

        let err = remove_dead_snapshot_parts(&state, &plan).unwrap_err();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();

        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_DEST_DEAD_RUN_PART_UNREMOVABLE")
        );
        assert!(err.to_string().contains(&part), "{err:#}");
        assert_eq!(
            state
                .dead_run_ids(&plan.export_name, &plan.source.state_key())
                .unwrap(),
            vec![dead.to_string()]
        );
    }
}

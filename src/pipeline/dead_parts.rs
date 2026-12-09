//! The parts a dead snapshot run left in the destination, removed only where no published manifest names them.

use std::collections::{BTreeMap, BTreeSet};

use crate::destination::Destination;
use crate::error::Result;
use crate::manifest::{
    MANIFEST_FILENAME, ManifestStatus, RunManifest, SUCCESS_FILENAME, run_unique_manifest_name,
};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::state::{LoadLease, StateStore};

/// Why a part of a dead run stays at the destination.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Keep {
    NamedByManifest,
    RunPublished,
    EvidenceUnreadable(String),
}

impl std::fmt::Display for Keep {
    /// The reason in words, for the warning that names a kept part.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NamedByManifest => f.write_str("a published manifest names it"),
            Self::RunPublished => f.write_str("its run published a manifest"),
            Self::EvidenceUnreadable(why) => {
                write!(f, "what was published could not be read: {why}")
            }
        }
    }
}

/// What the destination shows of a part: nothing publishes it, or a reason it stays.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Verdict {
    Remove,
    Keep(Keep),
}

/// What the manifests at the destination say was published.
#[derive(Debug, Default)]
struct Evidence {
    named: BTreeSet<String>,
    published: BTreeSet<String>,
    unreadable: Option<String>,
    unreadable_runs: BTreeMap<String, String>,
}

/// The parts of dead runs found at the destination that nothing publishes, with the run each belongs to.
#[derive(Debug, Default)]
pub(super) struct Debris {
    removals: BTreeMap<String, Vec<String>>,
}

/// The final path segment of an object key.
fn base(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

/// The refusal for debris that cannot be listed or removed, naming what was left and how to clear it.
fn unremovable(export: &str, what: &str, cause: &anyhow::Error) -> anyhow::Error {
    crate::error::coded_over(
        crate::error::codes::DEST_DEAD_RUN_PART_UNREMOVABLE,
        format!(
            "export '{export}': {what} ({cause:#}); a snapshot re-reads every row, so a part a dead \
             run left would be delivered twice. Nothing of this run was delivered."
        ),
        cause,
    )
}

/// Decide one part of `run_id` from the evidence: it goes only when nothing published it.
fn verdict(evidence: &Evidence, run_id: &str, key: &str) -> Verdict {
    if seeded!("dead-run-evidence-ignored", true, false) {
        return Verdict::Remove;
    }
    if let Some(why) = evidence
        .unreadable
        .as_ref()
        .or_else(|| evidence.unreadable_runs.get(run_id))
    {
        return Verdict::Keep(Keep::EvidenceUnreadable(why.clone()));
    }
    if evidence.published.contains(run_id) {
        return Verdict::Keep(Keep::RunPublished);
    }
    if evidence.named.contains(base(key)) {
        return Verdict::Keep(Keep::NamedByManifest);
    }
    Verdict::Remove
}

/// Read and parse the manifest at `key` within the control-artifact cap.
fn read_manifest(dest: &dyn Destination, key: &str) -> std::result::Result<RunManifest, String> {
    let bytes = super::validate_manifest::read_capped(
        dest,
        key,
        super::validate_manifest::MANIFEST_MAX_BYTES,
    )
    .map_err(|e| format!("{key} could not be read: {e:#}"))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("{key} does not parse: {e}"))
}

/// Fold the manifest at `key` into the evidence; a `running` manifest publishes nothing.
fn record_manifest(
    dest: &dyn Destination,
    key: &str,
    run: Option<&String>,
    evidence: &mut Evidence,
) {
    match read_manifest(dest, key) {
        Ok(m) if m.status == ManifestStatus::Running => {}
        Ok(m) => {
            evidence.published.insert(m.run_id);
            evidence
                .named
                .extend(m.parts.iter().map(|p| base(&p.path).to_string()));
        }
        Err(why) => match run {
            Some(run) => {
                evidence.unreadable_runs.insert(run.clone(), why);
            }
            None => evidence.unreadable = Some(why),
        },
    }
}

/// Read the canonical manifest, the `_SUCCESS` marker and each candidate run's own manifest from the listing.
fn gather_evidence(dest: &dyn Destination, listed: &BTreeSet<&str>, runs: &[&String]) -> Evidence {
    let mut evidence = Evidence::default();
    if listed.contains(MANIFEST_FILENAME) {
        record_manifest(dest, MANIFEST_FILENAME, None, &mut evidence);
    } else if listed.contains(SUCCESS_FILENAME) {
        evidence.unreadable = Some(format!(
            "{SUCCESS_FILENAME} is published and {MANIFEST_FILENAME} is not listed"
        ));
    }
    for run in runs {
        let name = run_unique_manifest_name(run);
        if listed.contains(name.as_str()) {
            record_manifest(dest, &name, Some(run), &mut evidence);
        }
    }
    evidence
}

/// The parts of `runs` listed at the destination, by the run-scoped prefix their file name starts with.
fn candidates<'r>(keys: &[String], export: &str, runs: &'r [String]) -> Vec<(&'r String, String)> {
    let prefixes: Vec<(String, &String)> = runs
        .iter()
        .map(|id| (super::summary::run_part_prefix(id, export), id))
        .collect();
    keys.iter()
        .filter_map(|key| {
            let name = base(key);
            prefixes
                .iter()
                .find(|(p, _)| name.starts_with(p.as_str()))
                .map(|(_, id)| (*id, key.clone()))
        })
        .collect()
}

impl Debris {
    /// Read the destination and decide which parts of `runs` nothing publishes; removes nothing.
    fn of_runs(plan: &ResolvedRunPlan, runs: &[String]) -> Result<Self> {
        if runs.is_empty() {
            return Ok(Self::default());
        }
        let dest = crate::destination::create_destination(&plan.destination)?;
        if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
            return Ok(Self::default());
        }
        let keys: Vec<String> = dest
            .list_prefix("")
            .map_err(|e| {
                unremovable(
                    &plan.export_name,
                    "the destination could not be listed; the dead run stays recorded as running, so the next run looks again",
                    &e,
                )
            })?
            .into_iter()
            .map(|o| o.key)
            .collect();
        let found = candidates(&keys, &plan.export_name, runs);
        if found.is_empty() {
            return Ok(Self::default());
        }
        let listed: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
        let owners: Vec<&String> = found.iter().map(|(run, _)| *run).collect();
        let evidence = gather_evidence(dest.as_ref(), &listed, &owners);
        let mut debris = Self::default();
        for (run, key) in found {
            match verdict(&evidence, run, &key) {
                Verdict::Remove => debris.removals.entry(run.clone()).or_default().push(key),
                Verdict::Keep(why) => log::warn!(
                    "export '{}': kept {key} of run {run}, ({why}); a re-read can deliver its rows twice",
                    plan.export_name
                ),
            }
        }
        Ok(debris)
    }

    /// Remove the planned parts and forget them in the ledger; every part that stays is named in the refusal.
    pub(super) fn apply(&self, state: &StateStore, plan: &ResolvedRunPlan) -> Result<()> {
        if self.removals.is_empty() {
            return Ok(());
        }
        let dest = crate::destination::create_destination(&plan.destination)?;
        let mut left: Vec<(&str, anyhow::Error)> = Vec::new();
        for (run_id, keys) in &self.removals {
            let mut removed: Vec<String> = Vec::new();
            for key in keys {
                match dest.remove(key) {
                    Ok(()) => removed.push(base(key).to_string()),
                    Err(e) => left.push((key.as_str(), e)),
                }
            }
            if let Err(e) = state.forget_parts(run_id, &removed) {
                log::warn!(
                    "export '{}': forgetting the removed parts of dead run {run_id}: {e:#}",
                    plan.export_name
                );
            }
            log::warn!(
                "export '{}': removed {} part(s) of dead run {run_id} before this run re-reads the same rows",
                plan.export_name,
                removed.len()
            );
        }
        match left.first() {
            None => Ok(()),
            Some((_, cause)) => {
                let names: Vec<&str> = left.iter().map(|(k, _)| *k).collect();
                Err(unremovable(
                    &plan.export_name,
                    &format!(
                        "these parts could not be removed and the next run does not look for them again, so delete them by hand: {}",
                        names.join(", ")
                    ),
                    cause,
                ))
            }
        }
    }
}

/// The dead snapshot runs' parts to remove, read before this run's row closes theirs; removes nothing.
pub(super) fn plan_dead_snapshot_removal(
    state: &StateStore,
    plan: &ResolvedRunPlan,
) -> Result<Debris> {
    if !matches!(plan.strategy, ExtractionStrategy::Snapshot)
        || seeded!("dead-snapshot-parts-kept", true, false)
    {
        return Ok(Debris::default());
    }
    let dead = state
        .dead_run_ids(&plan.export_name, &plan.source.state_key())
        .map_err(|e| {
            crate::error::coded_over(
                crate::error::codes::STATE_BACKEND_FAILED,
                format!(
                    "export '{}': the runs the state records as running could not be read ({e:#}); nothing was removed or delivered",
                    plan.export_name
                ),
                &e,
            )
        })?;
    Debris::of_runs(plan, &dead)
}

/// The parts a run that lost its lease wrote and never published, to remove.
pub(super) fn plan_own_parts_removal(plan: &ResolvedRunPlan, run_id: &str) -> Result<Debris> {
    if !matches!(plan.strategy, ExtractionStrategy::Snapshot) {
        return Ok(Debris::default());
    }
    Debris::of_runs(plan, &[run_id.to_string()])
}

/// A run that no longer holds its export lease publishes nothing, and removes the parts it wrote.
fn refuse_a_lost_run_lease(
    lease_held: bool,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run_id: &str,
) -> Result<()> {
    if lease_held || seeded!("lost-run-lease-publishes", true, false) {
        return Ok(());
    }
    if let Err(e) = plan_own_parts_removal(plan, run_id).and_then(|own| own.apply(state, plan)) {
        log::warn!("{e:#}");
    }
    crate::rivet_bail!(
        crate::error::codes::STATE_RUN_LEASE_LOST,
        "export '{}': another run took over this export's lease while this one was stalled, so this run publishes no manifest and no `_SUCCESS`; the parts it wrote were removed, or are named in the log when they could not be. Run the export again.",
        plan.export_name
    )
}

/// The run's result checked against its export lease, and whether the lease was lost.
pub(super) fn settle_run_lease(
    result: Result<()>,
    lease: &LoadLease<'_>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run_id: &str,
) -> (Result<()>, bool) {
    let lease = refuse_a_lost_run_lease(lease.is_held(), state, plan, run_id);
    let lost = lease.is_err();
    (result.and(lease), lost)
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

    fn remove(state: &StateStore, plan: &ResolvedRunPlan) -> Result<()> {
        plan_dead_snapshot_removal(state, plan)?.apply(state, plan)
    }

    fn manifest(run_id: &str, status: ManifestStatus, parts: &[&str]) -> Vec<u8> {
        let paths: Vec<(&str, i64)> = parts.iter().map(|p| (*p, 1)).collect();
        let mut m = RunManifest::for_test(run_id, &paths);
        m.status = status;
        serde_json::to_vec(&m).unwrap()
    }

    fn dead_run_with_a_part(
        dir: &std::path::Path,
        plan: &ResolvedRunPlan,
    ) -> (StateStore, String, String) {
        let state = StateStore::open_in_memory().unwrap();
        let dead = "orders_20260101T000000.123_4242".to_string();
        begin(&state, plan, &dead);
        let part = part_of(&dead, plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.join(&part), b"x").unwrap();
        (state, dead, part)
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

        remove(&state, &plan).unwrap();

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

        remove(&state, &plan).unwrap();

        assert_eq!(names(dir.path()), vec![part]);
    }

    #[test]
    fn a_run_with_no_dead_predecessor_lists_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(&dir.path().join("never-created"));
        let state = StateStore::open_in_memory().unwrap();
        remove(&state, &plan).unwrap();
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

        remove(&state, &plan).unwrap();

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

        let err = remove(&state, &plan).unwrap_err();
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

    #[test]
    fn a_part_the_canonical_manifest_names_stays_though_its_run_is_recorded_running() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, dead, part) = dead_run_with_a_part(dir.path(), &plan);
        let body = manifest(&dead, ManifestStatus::Success, &[&part]);
        std::fs::write(dir.path().join("manifest.json"), &body).unwrap();
        std::fs::write(
            dir.path().join("_SUCCESS"),
            crate::manifest::success_marker_body(&body),
        )
        .unwrap();

        remove(&state, &plan).unwrap();

        assert_eq!(
            names(dir.path()),
            vec!["_SUCCESS".to_string(), "manifest.json".to_string(), part]
        );
    }

    #[test]
    fn a_run_whose_own_manifest_was_published_keeps_every_part_when_the_canonical_manifest_is_another_runs()
     {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, dead, part) = dead_run_with_a_part(dir.path(), &plan);
        let own = crate::manifest::run_unique_manifest_name(&dead);
        std::fs::write(
            dir.path().join(&own),
            manifest(&dead, ManifestStatus::Failed, &[]),
        )
        .unwrap();
        std::fs::write(
            dir.path().join("manifest.json"),
            manifest(
                "another_run",
                ManifestStatus::Success,
                &["another_part.parquet"],
            ),
        )
        .unwrap();

        remove(&state, &plan).unwrap();

        let mut kept = vec!["manifest.json".to_string(), own, part];
        kept.sort();
        assert_eq!(names(dir.path()), kept);
    }

    #[test]
    fn a_running_marker_publishes_nothing_so_its_runs_part_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, dead, part) = dead_run_with_a_part(dir.path(), &plan);
        let own = crate::manifest::run_unique_manifest_name(&dead);
        std::fs::write(
            dir.path().join(&own),
            manifest(&dead, ManifestStatus::Running, &[&part]),
        )
        .unwrap();

        remove(&state, &plan).unwrap();

        assert_eq!(names(dir.path()), vec![own]);
    }

    #[test]
    fn a_manifest_that_does_not_parse_keeps_every_part() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, _, part) = dead_run_with_a_part(dir.path(), &plan);
        std::fs::write(dir.path().join("manifest.json"), b"{ not json").unwrap();

        remove(&state, &plan).unwrap();

        assert_eq!(names(dir.path()), vec!["manifest.json".to_string(), part]);
    }

    #[test]
    fn a_success_marker_without_its_manifest_keeps_every_part() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, _, part) = dead_run_with_a_part(dir.path(), &plan);
        std::fs::write(dir.path().join("_SUCCESS"), b"xxh3:0").unwrap();

        remove(&state, &plan).unwrap();

        assert_eq!(names(dir.path()), vec!["_SUCCESS".to_string(), part]);
    }

    #[test]
    fn a_row_recorded_before_sources_were_keeps_its_parts() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let legacy = "orders_20260101T000000.123_4242";
        state
            .begin_run(
                legacy,
                &plan.export_name,
                "file:///out",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        let part = part_of(legacy, &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&part), b"x").unwrap();

        remove(&state, &plan).unwrap();

        assert_eq!(names(dir.path()), vec![part]);
    }

    #[test]
    fn a_run_that_lost_its_lease_removes_the_parts_it_wrote_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, part) = dead_run_with_a_part(dir.path(), &plan);
        let other = part_of("orders_20260101T000001.123_4343", &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&other), b"x").unwrap();

        plan_own_parts_removal(&plan, &own)
            .unwrap()
            .apply(&state, &plan)
            .unwrap();

        assert_eq!(names(dir.path()), vec![other]);
        assert!(!dir.path().join(part).exists());
    }

    #[test]
    fn a_dead_run_is_read_before_this_runs_row_closes_it() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, dead, part) = dead_run_with_a_part(dir.path(), &plan);

        let debris = plan_dead_snapshot_removal(&state, &plan).unwrap();
        begin(&state, &plan, "orders_20260102T000000.123_4343");

        assert_eq!(names(dir.path()), vec![part], "planning removes nothing");
        assert!(
            state
                .dead_run_ids(&plan.export_name, &plan.source.state_key())
                .unwrap()
                == ["orders_20260102T000000.123_4343"]
        );
        debris.apply(&state, &plan).unwrap();
        assert!(names(dir.path()).is_empty(), "{dead}");
    }

    #[test]
    fn a_lease_this_run_lost_refuses_by_code_and_removes_only_its_own_parts() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, _part) = dead_run_with_a_part(dir.path(), &plan);
        let other = part_of("orders_20260101T000001.123_4343", &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&other), b"x").unwrap();

        let err = refuse_a_lost_run_lease(false, &state, &plan, &own).unwrap_err();

        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(crate::error::codes::STATE_RUN_LEASE_LOST.id)
        );
        assert_eq!(names(dir.path()), vec![other]);
    }

    #[test]
    fn a_settled_run_lease_keeps_an_earlier_failure_and_reports_a_loss() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, part) = dead_run_with_a_part(dir.path(), &plan);
        let lease = LoadLease::kept_for_test(&state, "orders");

        let (held, lost) = settle_run_lease(Ok(()), &lease, &state, &plan, &own);
        assert!(held.is_ok() && !lost);
        assert_eq!(names(dir.path()), vec![part]);

        lease.lose_for_test();
        let (earlier, lost) = settle_run_lease(
            Err(anyhow::anyhow!("source read failed")),
            &lease,
            &state,
            &plan,
            &own,
        );
        assert!(lost);
        assert_eq!(earlier.unwrap_err().to_string(), "source read failed");
        assert!(names(dir.path()).is_empty());

        let (clean, lost) = settle_run_lease(Ok(()), &lease, &state, &plan, &own);
        assert!(lost);
        assert_eq!(
            crate::error::code_of(&clean.unwrap_err()).map(|c| c.id),
            Some(crate::error::codes::STATE_RUN_LEASE_LOST.id)
        );
    }

    #[test]
    fn a_lease_this_run_still_holds_removes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, part) = dead_run_with_a_part(dir.path(), &plan);

        refuse_a_lost_run_lease(true, &state, &plan, &own).unwrap();

        assert_eq!(names(dir.path()), vec![part]);
    }
}

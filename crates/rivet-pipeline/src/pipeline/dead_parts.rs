//! The parts a dead or failed run left in the destination, removed where the next run reads their rows again and no published manifest names them.

use std::collections::{BTreeMap, BTreeSet};

use crate::config::DestinationConfig;
use crate::destination::Destination;
use crate::error::Result;
use crate::manifest::{
    MANIFEST_FILENAME, ManifestStatus, RunManifest, SUCCESS_FILENAME, run_unique_manifest_name,
};
use crate::pipeline::{finalize, validate_manifest};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::state::{LoadLease, OnLeaseLoss, RecordedRun, RunScope, StateStore, UnfinishedRuns};

/// Why a part of a dead run stays at the destination.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Keep {
    LeaseLossNotRecorded,
    NamedByManifest,
    RunPublished,
    EvidenceUnreadable(Unreadable),
}

/// What of the published evidence could not be read, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Unreadable {
    Read { key: String, cause: String },
    Parse { key: String, cause: String },
    SuccessWithoutManifest,
}

impl std::fmt::Display for Unreadable {
    /// The unreadable evidence in words.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read { key, cause } => write!(f, "{key} could not be read: {cause}"),
            Self::Parse { key, cause } => write!(f, "{key} does not parse: {cause}"),
            Self::SuccessWithoutManifest => write!(
                f,
                "{SUCCESS_FILENAME} is published and {MANIFEST_FILENAME} is not listed"
            ),
        }
    }
}

impl std::fmt::Display for Keep {
    /// The reason in words, for the warning that names a kept part.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LeaseLossNotRecorded => f.write_str(
                "the run was written by a release that does not stop on a lost lease, so it can still publish a manifest naming its parts",
            ),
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
    unreadable: Option<Unreadable>,
    unreadable_runs: BTreeMap<String, Unreadable>,
}

/// Whether the run a removal belongs to stays recorded as unfinished, so that a later run looks again for what stays.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Recorded {
    #[default]
    Unfinished,
    Closed,
}

impl Recorded {
    /// What happens to a part that stays, in words, for the refusal that names it.
    fn left_over(self) -> &'static str {
        match self {
            Self::Unfinished => {
                "the dead run stays recorded as unfinished, so the next run looks again"
            }
            Self::Closed => "the next run does not look for them again, so delete them by hand",
        }
    }
}

/// The parts of dead runs found at the destination that nothing publishes, with the run each belongs to.
#[derive(Debug, Default)]
pub(super) struct Debris {
    removals: BTreeMap<String, Vec<String>>,
    recorded: Recorded,
}

/// The final path segment of an object key.
fn base(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

/// Whether `key` stands under the quarantine prefix, which no reader of the destination counts.
pub(super) fn is_quarantined(key: &str) -> bool {
    key.split_once('/')
        .is_some_and(|(dir, _)| dir == crate::manifest::QUARANTINE_PREFIX)
}

/// The refusal for debris that cannot be listed or removed, naming what was left and how to clear it.
fn unremovable(export: &str, what: &str, cause: &anyhow::Error) -> anyhow::Error {
    crate::error::coded_over(
        crate::error::codes::DEST_DEAD_RUN_PART_UNREMOVABLE,
        format!(
            "export '{export}': {what} ({cause:#}); this run reads the rows of a dead run again, so a \
             part that run left would be delivered twice. Nothing of this run was delivered."
        ),
        cause,
    )
}

/// Decide one part of `run`: the evidence keeps it, and so does a run that does not stop on a lost lease, which can still publish a manifest naming it.
fn verdict(evidence: &Evidence, run: &RecordedRun, key: &str) -> Verdict {
    let decided = published_verdict(evidence, &run.run_id, key);
    let unmarked = run.on_lease_loss == OnLeaseLoss::NotRecorded
        && !seeded!("dead-run-without-lease-stop-removed", true, false);
    if unmarked && matches!(decided, Verdict::Remove) {
        Verdict::Keep(Keep::LeaseLossNotRecorded)
    } else {
        decided
    }
}

/// Decide one part of `run_id` from the evidence: it goes only when nothing published it.
fn published_verdict(evidence: &Evidence, run_id: &str, key: &str) -> Verdict {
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
fn read_manifest(
    dest: &dyn Destination,
    key: &str,
) -> std::result::Result<RunManifest, Unreadable> {
    let bytes = validate_manifest::read_capped(dest, key, validate_manifest::MANIFEST_MAX_BYTES)
        .map_err(|e| Unreadable::Read {
            key: key.to_string(),
            cause: format!("{e:#}"),
        })?;
    serde_json::from_slice(&bytes).map_err(|e| Unreadable::Parse {
        key: key.to_string(),
        cause: e.to_string(),
    })
}

/// Whether a manifest of `status` tells a reader that the parts it names are delivered.
pub(super) fn publishes(status: ManifestStatus) -> bool {
    match status {
        ManifestStatus::Success => true,
        ManifestStatus::Failed | ManifestStatus::Interrupted => {
            seeded!("failed-manifest-keeps-its-parts", true, false)
        }
        ManifestStatus::Running => false,
    }
}

/// Fold the manifest at `key` into the evidence; only the manifest of a run that succeeded publishes.
fn record_manifest(
    dest: &dyn Destination,
    key: &str,
    run: Option<&String>,
    evidence: &mut Evidence,
) {
    match read_manifest(dest, key) {
        Ok(m) if !publishes(m.status) => {}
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
        evidence.unreadable = Some(Unreadable::SuccessWithoutManifest);
    }
    for run in runs {
        let name = run_unique_manifest_name(run);
        if listed.contains(name.as_str()) {
            record_manifest(dest, &name, Some(run), &mut evidence);
        }
    }
    evidence
}

/// Whether the part `name` was written by `run_id` of `export`, by the run its name carries, under this name of the export or the one the run began with.
pub(super) fn written_by(name: &str, export: &str, run_id: &str) -> bool {
    use crate::pipeline::commit::{chunk_part_of_run, run_mark};
    use crate::pipeline::summary::{export_at_start, run_part_prefix, run_scoped_tag};
    std::iter::once(export)
        .chain(export_at_start(run_id))
        .any(|export| {
            name.starts_with(&run_part_prefix(run_id, export))
                || name.starts_with(&format!("{export}_{}_", run_scoped_tag(run_id, export)))
                || chunk_part_of_run(name, export, run_mark(run_id))
        })
}

/// The parts of `runs` listed at the destination.
fn candidates<'r>(
    keys: &[String],
    export: &str,
    runs: &'r [RecordedRun],
) -> Vec<(&'r RecordedRun, String)> {
    keys.iter()
        .filter_map(|key| {
            runs.iter()
                .find(|run| written_by(base(key), export, &run.run_id))
                .map(|run| (run, key.clone()))
        })
        .collect()
}

/// The names of `keys` for a log line: the first twenty, and whether there are more.
fn shown(keys: &[String]) -> String {
    const SHOWN: usize = 20;
    let mut names: Vec<&str> = keys.iter().take(SHOWN).map(|k| base(k)).collect();
    if keys.len() > SHOWN {
        names.push("and more");
    }
    names.join(", ")
}

/// The WARN text for the parts of `run_id` that stay for the reason `why`: one line, however many they are.
fn kept_as_published(export: &str, run_id: &str, why: &str, keys: &[String]) -> String {
    format!(
        "export '{export}': kept {} part(s) of run {run_id} ({why}): {}; a re-read can deliver their rows twice",
        keys.len(),
        shown(keys),
    )
}

/// The WARN text for the parts of a run an older release wrote: kept outside this run's manifest, with how to clear them.
fn kept_beside_an_older_release(export: &str, run_id: &str, keys: &[String]) -> String {
    format!(
        "export '{export}': kept {} part(s) of run {run_id}: {}; {}, and removing them could leave that manifest naming a part that is gone. They stay outside this run's manifest: a reader that follows manifest.json is whole, a reader that globs the directory sees their rows twice. Finish or stop every run of the older release on this export; running the export again publishes a whole manifest, and once no run of the older release is live these parts can be deleted by hand",
        keys.len(),
        shown(keys),
        Keep::LeaseLossNotRecorded,
    )
}

impl Debris {
    /// Read the destination and decide which parts of `runs` nothing publishes; removes nothing.
    fn of_runs(plan: &ResolvedRunPlan, runs: &[RecordedRun], recorded: Recorded) -> Result<Self> {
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
                    &format!(
                        "the destination could not be listed; {}",
                        recorded.left_over()
                    ),
                    &e,
                )
            })?
            .into_iter()
            .map(|o| o.key)
            .filter(|key| !is_quarantined(key))
            .collect();
        let found = candidates(&keys, &plan.export_name, runs);
        if found.is_empty() {
            return Ok(Self::default());
        }
        let listed: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
        let owners: Vec<&String> = found.iter().map(|(run, _)| &run.run_id).collect();
        let evidence = gather_evidence(dest.as_ref(), &listed, &owners);
        let mut debris = Self {
            recorded,
            ..Self::default()
        };
        let mut unrecorded: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        let mut published: BTreeMap<(&str, String), Vec<String>> = BTreeMap::new();
        for (run, key) in found {
            match verdict(&evidence, run, &key) {
                Verdict::Remove => debris
                    .removals
                    .entry(run.run_id.clone())
                    .or_default()
                    .push(key),
                Verdict::Keep(Keep::LeaseLossNotRecorded) => {
                    unrecorded.entry(&run.run_id).or_default().push(key)
                }
                Verdict::Keep(
                    why
                    @ (Keep::NamedByManifest | Keep::RunPublished | Keep::EvidenceUnreadable(_)),
                ) => published
                    .entry((&run.run_id, why.to_string()))
                    .or_default()
                    .push(key),
            }
        }
        for ((run_id, why), keys) in &published {
            log::warn!(
                "{}",
                kept_as_published(&plan.export_name, run_id, why, keys)
            );
        }
        for (run_id, keys) in &unrecorded {
            log::warn!(
                "{}",
                kept_beside_an_older_release(&plan.export_name, run_id, keys)
            );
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
            if let Err(e) = state.parts().forget_parts(run_id, &removed) {
                log::warn!(
                    "export '{}': forgetting the removed parts of unfinished run {run_id}: {e:#}",
                    plan.export_name
                );
            }
            log::warn!(
                "export '{}': removed {} part(s) of unfinished run {run_id} before this run re-reads the same rows",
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
                        "these parts could not be removed ({}): {}",
                        self.recorded.left_over(),
                        names.join(", ")
                    ),
                    cause,
                ))
            }
        }
    }
}

/// Whether a run of `strategy` reads the rows of an unfinished earlier run again, whenever that run was; a time window moves on with the day.
fn reads_a_dead_runs_rows_again(strategy: &ExtractionStrategy) -> bool {
    match strategy {
        ExtractionStrategy::Snapshot => !seeded!("dead-snapshot-parts-kept", true, false),
        ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::Chunked(_)
        | ExtractionStrategy::Keyset(_) => !seeded!("dead-cursor-or-chunk-parts-kept", true, false),
        ExtractionStrategy::TimeWindow { .. } => false,
    }
}

/// Whether a run of `plan` reads every row the earlier run `run_id` of its export read: a time window does when that run read a window too (`windowed`) and counted back from the same day.
pub(super) fn reads_the_rows_of(plan: &ResolvedRunPlan, run_id: &str, windowed: bool) -> bool {
    let same_window = || {
        windowed
            && matches!(plan.strategy, ExtractionStrategy::TimeWindow { .. })
            && !seeded!("window-run-keeps-the-parts-of-its-day", true, false)
            && crate::pipeline::summary::run_day(run_id, &plan.export_name)
                .is_some_and(|day| plan.window_day.get() <= day)
    };
    reads_a_dead_runs_rows_again(&plan.strategy) || same_window()
}

/// The labels of the modes whose run can leave a dead run's parts where they are: a time window and a change stream.
const KEEP_A_DEAD_RUNS_PARTS: [&str; 2] = [
    ExtractionStrategy::TIME_WINDOW_LABEL,
    crate::pipeline::cdc_job::MODE_LABEL,
];

/// The unfinished runs of `plan`'s export, read before this run's row closes them; a state that does not answer stops the run.
pub(super) fn unfinished_runs(
    state: &StateStore,
    plan: &ResolvedRunPlan,
) -> Result<UnfinishedRuns> {
    let source = plan.source.state_key();
    let scope = RunScope::new(&plan.export_name, &source);
    let runs = state.runs();
    runs.unfinished_runs(scope, &plan.destination.uri())
        .map_err(|e| {
            crate::error::coded_over(
                crate::error::codes::STATE_BACKEND_FAILED,
                format!(
                    "export '{}': the runs the state records as dead could not be read ({e:#}); nothing was removed or delivered",
                    plan.export_name
                ),
                &e,
            )
        })
}

/// The runs of `found` that died or failed and whose parts no run has looked for since: those still recorded as running, those that recorded a failure, and those a run that keeps parts or an operator closed, here or in a folder the destination named on an earlier day.
fn dead_runs(
    found: &UnfinishedRuns,
    plan: &ResolvedRunPlan,
    family: &str,
) -> Result<Vec<RecordedRun>> {
    let mut dead: Vec<RecordedRun> = found.running().cloned().collect();
    if !seeded!("dead-run-closed-by-another-forgotten", true, false) {
        let keeps = &KEEP_A_DEAD_RUNS_PARTS;
        dead.extend(found.nobody_cleaned_after(keeps).cloned());
        for run in found.left_elsewhere(keeps) {
            if finalize::folder_of_run(plan, family, run)?.is_some() {
                dead.push(run.clone());
            }
        }
    }
    Ok(dead)
}

/// Remove the unpublished parts of the dead runs `found`, before this run's row closes theirs, so a refusal leaves them recorded as running; the parts of `continued`, the run this one goes on with, stay.
pub(super) fn remove_dead_parts(
    found: &UnfinishedRuns,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    family: &str,
    continued: Option<&str>,
) -> Result<()> {
    for (folder, debris) in plan_dead_parts_removal(found, plan, family, continued)? {
        debris.apply(state, &folder)?;
    }
    Ok(())
}

/// The parts of the dead runs `found` to remove, with `plan` over the folder each run wrote to; removes nothing.
fn plan_dead_parts_removal(
    found: &UnfinishedRuns,
    plan: &ResolvedRunPlan,
    family: &str,
    continued: Option<&str>,
) -> Result<Vec<(ResolvedRunPlan, Debris)>> {
    let mut folders: Vec<(ResolvedRunPlan, Vec<RecordedRun>)> = Vec::new();
    for run in dead_runs(found, plan, family)? {
        let windowed = run.mode.as_deref() == Some(ExtractionStrategy::TIME_WINDOW_LABEL);
        if Some(run.run_id.as_str()) == continued || !reads_the_rows_of(plan, &run.run_id, windowed)
        {
            continue;
        }
        let own = finalize::folder_of_run(plan, family, &run)?;
        let own = own.unwrap_or_else(|| plan.destination.clone());
        let uri = crate::manifest::destination_uri_for_manifest(&own);
        let at = |(p, _): &&mut (ResolvedRunPlan, Vec<RecordedRun>)| {
            crate::manifest::destination_uri_for_manifest(&p.destination) == uri
        };
        match folders.iter_mut().find(at) {
            Some((_, runs)) => runs.push(run),
            None => folders.push((
                ResolvedRunPlan {
                    destination: own,
                    ..plan.clone()
                },
                vec![run],
            )),
        }
    }
    folders
        .into_iter()
        .map(|(folder, runs)| {
            let debris = Debris::of_runs(&folder, &runs, Recorded::Unfinished)?;
            Ok((folder, debris))
        })
        .collect()
}

/// The parts a run that lost its lease wrote and never published, to remove; a checkpointed run's stay, because the run that took over goes on with them.
pub(super) fn plan_own_parts_removal(plan: &ResolvedRunPlan, run_id: &str) -> Result<Debris> {
    if !reads_a_dead_runs_rows_again(&plan.strategy) || plan.strategy.is_resumable() {
        return Ok(Debris::default());
    }
    let own = RecordedRun {
        run_id: run_id.to_string(),
        on_lease_loss: OnLeaseLoss::Stops,
        prefix: plan.destination.uri(),
        mode: None,
        started_at: None,
    };
    Debris::of_runs(plan, &[own], Recorded::Closed)
}

/// Remove the unpublished parts of `run_id`, an interrupted run this one does not go on with.
pub(super) fn remove_abandoned_parts(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run_id: &str,
) -> Result<()> {
    let abandoned = RecordedRun {
        run_id: run_id.to_string(),
        on_lease_loss: OnLeaseLoss::Stops,
        prefix: plan.destination.uri(),
        mode: None,
        started_at: None,
    };
    Debris::of_runs(plan, &[abandoned], Recorded::Closed)?.apply(state, plan)
}

/// `destination` at `uri`, where a run of it once wrote, up to the first placeholder left in it; `None` when that is another bucket.
fn place_at(destination: &DestinationConfig, uri: &str) -> Option<DestinationConfig> {
    let mut place = destination.clone();
    place.path = None;
    place.prefix = Some(String::new());
    let under = uri.strip_prefix(&place.uri())?;
    let fixed = under.split_once('{').map_or(under, |(before, _)| {
        before.rsplit_once('/').map_or("", |(dir, _)| dir)
    });
    place.prefix = Some(fixed.to_string());
    Some(place)
}

/// The dead and failed runs `found` whose unfinished uploads no run has looked for since, by the place they wrote to; one that does not stop on a lost lease may still be uploading.
fn uploaders(found: &UnfinishedRuns) -> BTreeMap<&str, Vec<&str>> {
    let mut by_place: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for run in found.running().chain(found.nobody_cleaned_after(&[])) {
        if run.on_lease_loss != OnLeaseLoss::NotRecorded {
            let here = by_place.entry(&run.prefix).or_default();
            here.push(&run.run_id);
        }
    }
    by_place
}

/// Whether the object `name` is a part `run_id` of `export` writes, of a batch run or of a change stream.
fn uploaded_by(name: &str, export: &str, run_id: &str) -> bool {
    written_by(name, export, run_id)
        || name.starts_with(&crate::pipeline::cdc::sink::part_prefix(run_id))
}

/// [`abort_dead_uploads`] of the unfinished runs of `scope`; a state that cannot name them stops nothing.
pub(super) fn abort_dead_uploads_of(
    state: &StateStore,
    scope: RunScope<'_>,
    destination: &DestinationConfig,
) {
    match state.runs().unfinished_runs(scope, &destination.uri()) {
        Ok(found) => abort_dead_uploads(&found, scope.export, destination),
        Err(e) => log::warn!(
            "export '{}': the runs that may have left an unfinished upload could not be read: {e:#}",
            scope.export
        ),
    }
}

/// Abort the uploads the dead runs `found` of `export` left unfinished, which no listing of the bucket shows, before this run's row closes theirs. They hold nobody's rows, so what cannot be aborted is told and stops nothing.
pub(super) fn abort_dead_uploads(
    found: &UnfinishedRuns,
    export: &str,
    destination: &DestinationConfig,
) {
    if seeded!("dead-run-upload-left-open", true, false) {
        return;
    }
    for (uri, runs) in uploaders(found) {
        let Some(place) = place_at(destination, uri) else {
            continue;
        };
        let owned = |name: &str| runs.iter().any(|run| uploaded_by(name, export, run));
        match crate::destination::create_destination(&place)
            .and_then(|dest| dest.abort_unfinished_uploads(&owned))
        {
            Ok(0) => {}
            Ok(n) => log::warn!(
                "export '{export}': aborted {n} unfinished upload(s) an interrupted run left under {uri}"
            ),
            Err(e) => log::warn!(
                "export '{export}': uploads an interrupted run left unfinished under {uri} may stay in the bucket, where they are billed and no listing shows them ({e:#}). Allow those requests, or set a lifecycle rule on the bucket that aborts incomplete multipart uploads"
            ),
        }
    }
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
        "export '{}': this run no longer holds this export's lease (another run took it over while this one was stalled, or the state did not answer until the lease expired), so it publishes no manifest and no `_SUCCESS`; the parts it wrote were removed, or are named in the log when they could not be. Run the export again.",
        plan.export_name
    )
}

/// The run's result checked against its export lease.
pub(super) enum Settled {
    Held(Result<()>),
    Lost(anyhow::Error),
}

impl Settled {
    /// Whether the export lease was taken over.
    pub(super) fn lost(&self) -> bool {
        matches!(self, Self::Lost(_))
    }

    /// The error the run ends with, or its own result when the lease held.
    pub(super) fn into_result(self) -> Result<()> {
        match self {
            Self::Held(result) => result,
            Self::Lost(e) => Err(e),
        }
    }
}

/// The run's result checked against its export lease: a lost lease keeps the run's own earlier failure over its refusal.
pub(super) fn settle_run_lease(
    result: Result<()>,
    lease: &LoadLease<'_>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run_id: &str,
) -> Settled {
    match refuse_a_lost_run_lease(lease.is_held(), state, plan, run_id) {
        Ok(()) => Settled::Held(result),
        Err(refusal) => Settled::Lost(result.err().unwrap_or(refusal)),
    }
}

/// Publish only while the run still holds its export lease, checked again at the write; a lost lease writes nothing.
pub(super) fn publish_under_lease<T>(
    lease: &LoadLease<'_>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run_id: &str,
    publish: impl FnOnce() -> T,
) -> Result<T> {
    let held = lease.is_held() || seeded!("lost-lease-publishes-after-reconcile", true, false);
    refuse_a_lost_run_lease(held, state, plan, run_id)?;
    Ok(publish())
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::manifest::{ManifestStatus, RunManifest};
    use crate::pipeline::dead_parts::{
        Unreadable, abort_dead_uploads_of, dead_runs, is_quarantined, kept_as_published,
        kept_beside_an_older_release, place_at, plan_own_parts_removal, publish_under_lease,
        refuse_a_lost_run_lease, remove_abandoned_parts, remove_dead_parts, settle_run_lease,
        unfinished_runs, uploaded_by, uploaders, written_by,
    };
    use crate::pipeline::{commit, job, summary};
    use crate::plan::test_support::test_plan;
    use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
    use crate::state::{LoadLease, RunScope, StateStore};
    use crate::test_stub::http::Stand;

    fn plan_into(dir: &std::path::Path) -> ResolvedRunPlan {
        let mut plan = test_plan();
        plan.destination.path = Some(dir.to_string_lossy().into_owned());
        plan
    }

    fn part_of(run_id: &str, plan: &ResolvedRunPlan, tail: &str) -> String {
        format!(
            "{}{tail}.parquet",
            summary::run_part_prefix(run_id, &plan.export_name)
        )
    }

    fn begin(state: &StateStore, plan: &ResolvedRunPlan, run_id: &str) {
        state
            .runs()
            .begin_run_under_lease(
                run_id,
                &plan.export_name,
                &plan.source.state_key(),
                "file:///out",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
    }

    fn dead_run(state: &StateStore, plan: &ResolvedRunPlan, run_id: &str) {
        state
            .runs()
            .begin_run(
                run_id,
                &plan.export_name,
                "file:///out",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        state
            .runs()
            .record_run_source(run_id, &plan.source.state_key())
            .unwrap();
    }

    fn start(state: &StateStore, plan: &ResolvedRunPlan, run_id: &str) -> Result<()> {
        job::ledger::begin_batch_run(state, plan, "orders", run_id, None)
    }

    fn dead_ids(state: &StateStore, plan: &ResolvedRunPlan) -> Vec<String> {
        let found = unfinished_runs(state, plan).unwrap();
        found.running().map(|r| r.run_id.clone()).collect()
    }

    fn remove(state: &StateStore, plan: &ResolvedRunPlan) -> Result<()> {
        remove_dead_parts(&unfinished_runs(state, plan)?, state, plan, "orders", None)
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
        dead_run(&state, plan, &dead);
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
            .runs()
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
    fn a_dead_run_without_the_lease_stop_mark_keeps_its_parts_and_a_marked_one_beside_it_loses_them()
     {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, older, older_part) = dead_run_with_a_part(dir.path(), &plan);
        state.runs().forget_lease_stop_mark(&older).unwrap();
        let current = "orders_20260101T000001.123_4343";
        dead_run(&state, &plan, current);
        let current_part = part_of(current, &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&current_part), b"x").unwrap();
        assert_eq!(dead_ids(&state, &plan).len(), 2, "fixture: both rows run");

        remove(&state, &plan).unwrap();

        assert_eq!(names(dir.path()), vec![older_part]);
    }

    #[test]
    fn the_warning_for_the_parts_of_an_older_release_names_them_and_the_remedy() {
        let keys: Vec<String> = (0..3)
            .map(|i| format!("sub/orders_x_{i}.parquet"))
            .collect();
        let text = kept_beside_an_older_release("orders", "orders_run", &keys);
        assert!(
            text.contains("kept 3 part(s) of run orders_run: orders_x_0.parquet, orders_x_1.parquet, orders_x_2.parquet;"),
            "{text}"
        );
        assert!(
            text.contains("does not stop on a lost lease")
                && text.contains("Finish or stop every run of the older release on this export")
                && text.contains("running the export again publishes a whole manifest"),
            "{text}"
        );
        let many: Vec<String> = (0..25).map(|i| format!("p{i}.parquet")).collect();
        let text = kept_beside_an_older_release("orders", "r", &many);
        assert!(
            text.contains("kept 25 part(s)")
                && text.contains("p19.parquet, and more;")
                && !text.contains("p20.parquet"),
            "{text}"
        );
    }

    /// Every batch strategy whose next run reads from the start or from the stored cursor.
    fn re_reading_strategies() -> [ExtractionStrategy; 3] {
        [
            ExtractionStrategy::Incremental(crate::plan::IncrementalCursorPlan {
                primary_column: "id".into(),
                fallback_column: None,
                mode: Default::default(),
                settle: None,
            }),
            ExtractionStrategy::Chunked(crate::plan::ChunkedPlan {
                column: "id".into(),
                chunk_size: 10,
                chunk_count: None,
                parallel: 1,
                by_days: None,
                checkpoint: false,
                max_attempts: 1,
            }),
            ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
                key_column: "id".into(),
                chunk_size: 10,
                checkpoint: false,
                incremental: false,
                parallel: 1,
                key_rest: Vec::new(),
            }),
        ]
    }

    /// The names a dead run's part can have, one per runner.
    fn part_names(run_id: &str) -> [String; 3] {
        let tag = summary::run_scoped_tag(run_id, "orders");
        let mark = commit::run_mark(run_id);
        [
            format!("orders_{tag}_keyset_start.parquet"),
            commit::chunk_part_filename(mark, "orders", 3, "parquet"),
            format!(
                "{}1a2b3c4d5e6f7a8b.parquet",
                summary::run_part_prefix(run_id, "orders")
            ),
        ]
    }

    /// Every runner's part is known by its run after the export is renamed, and no part of another run is.
    #[test]
    fn a_renamed_exports_run_still_owns_the_parts_it_began_with() {
        let dead = "orders_20260101T000000.123_4242";
        let owns = |export: &str, of: &str| part_names(of).map(|n| written_by(&n, export, dead));
        assert_eq!(owns("renamed", dead), [true; 3]);
        assert_eq!(owns("orders", dead), [true; 3]);
        for other in ["orders_20260101T000000.123_4343", "r-1"] {
            assert_eq!(owns("renamed", other), [false; 3], "{other}");
        }
        assert!(!written_by(&part_names("r-1")[2], "renamed", "r-1"));
    }

    #[test]
    fn every_re_reading_strategy_removes_the_parts_of_a_dead_run_but_not_of_the_run_it_continues() {
        let dead = "orders_20260101T000000.123_4242";
        for strategy in re_reading_strategies() {
            let dir = tempfile::tempdir().unwrap();
            let mut plan = plan_into(dir.path());
            plan.strategy = strategy;
            let state = StateStore::open_in_memory().unwrap();
            begin(&state, &plan, dead);
            let mut parts = part_names(dead).to_vec();
            parts.sort();
            let other = part_names("orders_20260101T000000.123_4343");
            for name in parts.iter().chain(&other) {
                std::fs::write(dir.path().join(name), b"x").unwrap();
            }

            remove_dead_parts(
                &unfinished_runs(&state, &plan).unwrap(),
                &state,
                &plan,
                "orders",
                Some(dead),
            )
            .unwrap();
            assert_eq!(
                names(dir.path()).len(),
                6,
                "a continued run keeps its parts"
            );

            remove(&state, &plan).unwrap();
            let mut left = other.to_vec();
            left.sort();
            assert_eq!(names(dir.path()), left, "{:?}", plan.strategy);
        }
    }

    /// A run continued after a second one died or failed keeps the parts it goes on with.
    #[test]
    fn a_run_continued_twice_keeps_the_parts_of_the_first() {
        let dead = "orders_20260101T000000.123_4242";
        for (strategy, ended) in re_reading_strategies()
            .into_iter()
            .flat_map(|s| [(s.clone(), "interrupted"), (s, "failed")])
        {
            let dir = tempfile::tempdir().unwrap();
            let plan = plan_of(dir.path(), strategy);
            let state = StateStore::open_in_memory().unwrap();
            start(&state, &plan, dead).unwrap();
            let part = part_of(dead, &plan, "1a2b3c4d5e6f7a8b");
            std::fs::write(dir.path().join(&part), b"x").unwrap();
            for run in ["orders_second", "orders_third"] {
                job::ledger::begin_batch_run(&state, &plan, "orders", run, Some(dead)).unwrap();
                state.runs().finish_run(run, ended, "t").unwrap();
                assert_eq!(names(dir.path()), [&*part], "{run} after one {ended}");
            }
            remove(&state, &plan).unwrap();
            assert_eq!(names(dir.path()), [""; 0], "nobody goes on with it");
        }
    }

    #[test]
    fn a_time_window_keeps_the_parts_of_a_dead_run() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = plan_into(dir.path());
        plan.strategy = ExtractionStrategy::TimeWindow {
            column: "at".into(),
            column_type: crate::config::TimeColumnType::Timestamp,
            days_window: 7,
        };
        let (state, _, part) = dead_run_with_a_part(dir.path(), &plan);
        remove(&state, &plan).unwrap();
        assert_eq!(names(dir.path()), vec![part]);
    }

    /// A time window removes the parts of a dead window run of its own day, which read the same window, and keeps those of the day before and of another mode.
    #[test]
    fn a_time_window_removes_the_parts_of_a_dead_run_of_the_same_day() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_of(dir.path(), time_window());
        let state = StateStore::open_in_memory().unwrap();
        let today = plan.window_day.get();
        let yesterday = today.pred_opt().unwrap();
        let window = ExtractionStrategy::TIME_WINDOW_LABEL;
        let runs = [
            (yesterday, window, 1),
            (today, "full", 2),
            (today, window, 3),
        ];
        let parts = runs.map(|(day, mode, n)| {
            let run = format!("orders_{}T00000{n}.123_4242", day.format("%Y%m%d"));
            start(&state, &plan, &run).unwrap();
            state
                .metrics()
                .project_running_aggregate(&run, &plan.export_name, mode, "parquet")
                .unwrap();
            let part = part_of(&run, &plan, "1a2b3c4d5e6f7a8b");
            std::fs::write(dir.path().join(&part), b"x").unwrap();
            part
        });
        remove(&state, &plan).unwrap();
        let mut left = names(dir.path());
        left.retain(|n| n.ends_with(".parquet"));
        assert_eq!(left, [&*parts[0], &*parts[1]]);
    }

    /// A plan of `strategy` into `dir`.
    fn plan_of(dir: &std::path::Path, strategy: ExtractionStrategy) -> ResolvedRunPlan {
        ResolvedRunPlan {
            strategy,
            ..plan_into(dir)
        }
    }

    fn time_window() -> ExtractionStrategy {
        ExtractionStrategy::TimeWindow {
            column: "at".into(),
            column_type: crate::config::TimeColumnType::Timestamp,
            days_window: 7,
        }
    }

    /// Start `run_id` of `plan`, record the metric of its mode, and end it as `status`.
    fn whole_run(state: &StateStore, plan: &ResolvedRunPlan, run_id: &str, status: &str) {
        start(state, plan, run_id).unwrap();
        state
            .metrics()
            .project_running_aggregate(
                run_id,
                &plan.export_name,
                plan.strategy.mode_label(),
                "parquet",
            )
            .unwrap();
        state
            .runs()
            .finish_run(run_id, status, "2026-01-01T00:00:01Z")
            .unwrap();
    }

    #[test]
    fn the_parts_of_a_dead_run_another_closed_are_removed_by_the_next_re_reading_run() {
        for strategy in re_reading_strategies()
            .into_iter()
            .chain([ExtractionStrategy::Snapshot])
        {
            let dir = tempfile::tempdir().unwrap();
            let window = plan_of(dir.path(), time_window());
            let state = StateStore::open_in_memory().unwrap();
            let dead = "orders_20260101T000000.123_4242";
            let plan = plan_of(dir.path(), strategy);
            start(&state, &plan, dead).unwrap();
            let part = part_of(dead, &plan, "1a2b3c4d5e6f7a8b");
            std::fs::write(dir.path().join(&part), b"x").unwrap();

            whole_run(&state, &window, "orders_w1", "success");
            whole_run(&state, &window, "orders_w2", "success");
            assert!(dead_ids(&state, &plan).is_empty(), "fixture: a closed row");
            assert_eq!(names(dir.path()), [part], "a window keeps the parts");

            remove(&state, &plan).unwrap();
            assert!(names(dir.path()).is_empty(), "{:?}", plan.strategy);
        }
    }

    #[test]
    fn a_dead_run_closed_before_a_re_reading_run_is_not_looked_for_again() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        start(&state, &plan, "orders_dead").unwrap();
        state.runs().finish_run_checked("orders_dead", "t").unwrap();
        let ids = |state: &StateStore| -> Vec<String> {
            let runs = dead_runs(&unfinished_runs(state, &plan).unwrap(), &plan, "orders").unwrap();
            runs.into_iter().map(|r| r.run_id).collect()
        };
        assert_eq!(ids(&state), ["orders_dead"]);
        whole_run(&state, &plan, "orders_cut_off", "failed");
        let mut both = ids(&state);
        both.sort();
        assert_eq!(both, ["orders_cut_off", "orders_dead"], "cleaned nothing");
        whole_run(&state, &plan, "orders_next", "success");
        assert!(ids(&state).is_empty());
        whole_run(&state, &plan, "orders_later", "failed");
        assert_eq!(ids(&state), ["orders_later"]);
    }

    #[test]
    fn a_dead_run_closed_at_another_destination_is_looked_for_where_it_wrote() {
        let (here, there) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (plan, moved) = (plan_into(here.path()), plan_into(there.path()));
        let state = StateStore::open_in_memory().unwrap();
        start(&state, &plan, "orders_dead").unwrap();
        whole_run(&state, &moved, "orders_moved", "success");
        assert!(
            dead_runs(&unfinished_runs(&state, &moved).unwrap(), &moved, "orders")
                .unwrap()
                .is_empty()
        );
        let runs = dead_runs(&unfinished_runs(&state, &plan).unwrap(), &plan, "orders").unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].run_id, "orders_dead");
    }

    #[test]
    fn a_dead_run_of_the_day_before_is_cleaned_in_its_own_folder() {
        for closed_as in [None, Some("failed"), Some("interrupted")] {
            let root = tempfile::tempdir().unwrap();
            let day = |ago: i64| {
                let day = chrono::DateTime::parse_from_rfc3339("2026-01-02T00:00:00Z").unwrap()
                    - chrono::Duration::days(ago);
                let dir = root.path().join(day.format("%Y-%m-%d").to_string());
                std::fs::create_dir_all(&dir).unwrap();
                dir
            };
            let written = format!("file://{}/{{date}}", root.path().display());
            let on = |ago: i64| ResolvedRunPlan {
                destination_written: Some(written.clone()),
                ..plan_into(&day(ago))
            };
            let state = StateStore::open_in_memory().unwrap();
            let dead = "orders_20260101T000000.123_4242";
            let uri = crate::manifest::destination_uri_for_manifest(&on(1).destination);
            let (source, at) = (on(1).source.state_key(), "2026-01-01T00:00:00Z");
            let runs = state.runs();
            runs.begin_run_under_lease(dead, &on(1).export_name, &source, &uri, at)
                .unwrap();
            let part = part_of(dead, &on(1), "1a2b3c4d5e6f7a8b");
            std::fs::write(day(1).join(&part), b"x").unwrap();
            std::fs::write(day(1).join("another_file.parquet"), b"x").unwrap();
            if let Some(status) = closed_as {
                runs.finish_run(dead, status, at).unwrap();
            }
            remove(&state, &on(0)).unwrap();
            assert_eq!(names(&day(1)), ["another_file.parquet"], "{closed_as:?}");
        }
    }

    #[test]
    fn a_key_under_the_quarantine_prefix_is_not_a_part() {
        assert!(is_quarantined("_quarantine/r/orders_1.parquet"));
        assert!(!is_quarantined("orders_1.parquet"));
        assert!(!is_quarantined("region=eu/orders_1.parquet"));
    }

    #[test]
    fn an_abandoned_runs_parts_are_removed_by_its_id() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, dead, _) = dead_run_with_a_part(dir.path(), &plan);
        std::fs::write(dir.path().join("another_file.parquet"), b"x").unwrap();
        remove_abandoned_parts(&state, &plan, &dead).unwrap();
        assert_eq!(names(dir.path()), ["another_file.parquet"]);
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
            .runs()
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
        dead_run(&state, &plan, dead);
        let part = part_of(dead, &plan, "1a2b3c4d5e6f7a8b");
        std::fs::write(dir.path().join(&part), b"x").unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        if std::fs::write(dir.path().join("probe"), b"x").is_ok() {
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            return;
        }

        let err = start(&state, &plan, "orders_20260102T000000.123_4343").unwrap_err();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();

        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_DEST_DEAD_RUN_PART_UNREMOVABLE")
        );
        assert!(err.to_string().contains(&part), "{err:#}");
        assert!(
            err.to_string()
                .contains("the dead run stays recorded as unfinished, so the next run looks again"),
            "{err:#}"
        );
        assert_eq!(dead_ids(&state, &plan), vec![dead.to_string()]);
        assert_eq!(
            state
                .runs()
                .newest_running_run(&plan.export_name, &plan.source.state_key())
                .unwrap()
                .as_deref(),
            Some(dead),
            "the refused run opened no row"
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
            manifest(&dead, ManifestStatus::Success, &[]),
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

    /// A failed or interrupted manifest delivers nothing, whether it is the canonical one or the run's own.
    #[test]
    fn a_failed_manifest_publishes_nothing_so_its_runs_parts_are_removed() {
        for status in [ManifestStatus::Failed, ManifestStatus::Interrupted] {
            let dir = tempfile::tempdir().unwrap();
            let plan = plan_into(dir.path());
            let (state, dead, part) = dead_run_with_a_part(dir.path(), &plan);
            let own = crate::manifest::run_unique_manifest_name(&dead);
            for name in ["manifest.json", &own] {
                let body = manifest(&dead, status, &[&part]);
                std::fs::write(dir.path().join(name), body).unwrap();
            }

            remove(&state, &plan).unwrap();

            let mut left = vec!["manifest.json".to_string(), own];
            left.sort();
            assert_eq!(names(dir.path()), left);
        }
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
            .runs()
            .begin_run(
                legacy,
                &plan.export_name,
                "file:///out",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        state.runs().forget_lease_stop_mark(legacy).unwrap();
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
    fn a_time_window_run_that_lost_its_lease_keeps_its_parts() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = plan_into(dir.path());
        plan.strategy = ExtractionStrategy::TimeWindow {
            column: "at".into(),
            column_type: crate::config::TimeColumnType::Timestamp,
            days_window: 7,
        };
        let (state, own, part) = dead_run_with_a_part(dir.path(), &plan);

        plan_own_parts_removal(&plan, &own)
            .unwrap()
            .apply(&state, &plan)
            .unwrap();

        assert_eq!(names(dir.path()), vec![part]);
    }

    #[test]
    fn a_dead_runs_parts_go_when_the_next_run_begins_whatever_refuses_it_after() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, _dead, _part) = dead_run_with_a_part(dir.path(), &plan);

        start(&state, &plan, "orders_20260102T000000.123_4343").unwrap();

        let left: Vec<String> = names(dir.path())
            .into_iter()
            .filter(|n| n.ends_with(".parquet"))
            .collect();
        assert!(
            left.is_empty(),
            "the dead run's part survived the begin: {left:?}"
        );
        assert_eq!(
            dead_ids(&state, &plan),
            vec!["orders_20260102T000000.123_4343".to_string()]
        );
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

    #[cfg(unix)]
    #[test]
    fn a_lost_runs_own_part_that_cannot_be_removed_says_to_delete_it_by_hand() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, part) = dead_run_with_a_part(dir.path(), &plan);
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        if std::fs::write(dir.path().join("probe"), b"x").is_ok() {
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            return;
        }

        let err = plan_own_parts_removal(&plan, &own)
            .and_then(|debris| debris.apply(&state, &plan))
            .unwrap_err();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();

        assert!(err.to_string().contains(&part), "{err:#}");
        assert!(
            err.to_string()
                .contains("the next run does not look for them again, so delete them by hand"),
            "{err:#}"
        );
    }

    #[test]
    fn a_settled_run_lease_keeps_an_earlier_failure_and_reports_a_loss() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, part) = dead_run_with_a_part(dir.path(), &plan);
        let lease = LoadLease::kept_for_test(&state, "orders");

        let held = settle_run_lease(Ok(()), &lease, &state, &plan, &own);
        assert!(!held.lost() && held.into_result().is_ok());
        assert_eq!(names(dir.path()), vec![part]);

        lease.lose_for_test();
        let earlier = settle_run_lease(
            Err(test_anyhow!("source read failed")),
            &lease,
            &state,
            &plan,
            &own,
        );
        assert!(earlier.lost());
        assert_eq!(
            earlier.into_result().unwrap_err().to_string(),
            "source read failed"
        );
        assert!(names(dir.path()).is_empty());

        let clean = settle_run_lease(Ok(()), &lease, &state, &plan, &own);
        assert!(clean.lost());
        assert_eq!(
            crate::error::code_of(&clean.into_result().unwrap_err()).map(|c| c.id),
            Some(crate::error::codes::STATE_RUN_LEASE_LOST.id)
        );
    }

    #[test]
    fn a_lease_lost_after_the_first_check_publishes_nothing_and_removes_the_runs_parts() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, _part) = dead_run_with_a_part(dir.path(), &plan);
        let lease = LoadLease::kept_for_test(&state, "orders");
        assert!(!settle_run_lease(Ok(()), &lease, &state, &plan, &own).lost());

        lease.lose_for_test();
        let mut published = false;
        let err =
            publish_under_lease(&lease, &state, &plan, &own, || published = true).unwrap_err();

        assert!(!published, "the manifest was written under a lost lease");
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(crate::error::codes::STATE_RUN_LEASE_LOST.id)
        );
        assert!(names(dir.path()).is_empty());
    }

    #[test]
    fn a_lease_the_run_still_holds_publishes_and_removes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, part) = dead_run_with_a_part(dir.path(), &plan);
        let lease = LoadLease::kept_for_test(&state, "orders");

        let published = publish_under_lease(&lease, &state, &plan, &own, || 7).unwrap();

        assert_eq!(published, 7);
        assert_eq!(names(dir.path()), vec![part]);
    }

    #[test]
    fn a_lease_this_run_still_holds_removes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan_into(dir.path());
        let (state, own, part) = dead_run_with_a_part(dir.path(), &plan);

        refuse_a_lost_run_lease(true, &state, &plan, &own).unwrap();

        assert_eq!(names(dir.path()), vec![part]);
    }

    /// Each way the evidence can be unreadable reads as its own sentence.
    #[test]
    fn unreadable_evidence_reads_as_one_exact_sentence_per_cause() {
        let key = || "manifest.json".to_string();
        let cause = || "boom".to_string();
        assert_eq!(
            Unreadable::Read {
                key: key(),
                cause: cause()
            }
            .to_string(),
            "manifest.json could not be read: boom"
        );
        assert_eq!(
            Unreadable::Parse {
                key: key(),
                cause: cause()
            }
            .to_string(),
            "manifest.json does not parse: boom"
        );
        assert_eq!(
            Unreadable::SuccessWithoutManifest.to_string(),
            "_SUCCESS is published and manifest.json is not listed"
        );
    }

    /// The parts that stay as published are told in one line per run, with the reason and up to twenty names.
    #[test]
    fn parts_kept_as_published_are_told_in_one_line() {
        let keys: Vec<String> = (0..21).map(|i| format!("out/p{i:02}.parquet")).collect();
        assert_eq!(
            kept_as_published("orders", "run-1", "why", &keys[..2]),
            "export 'orders': kept 2 part(s) of run run-1 (why): p00.parquet, p01.parquet; a re-read can deliver their rows twice"
        );
        let many = kept_as_published("orders", "run-1", "why", &keys);
        assert!(
            many.contains("kept 21 part(s)") && many.contains("p19.parquet, and more;"),
            "{many}"
        );
    }

    /// The warning lists up to twenty part names and says "and more" only past twenty.
    #[test]
    fn the_older_release_warning_names_twenty_parts_and_says_more_only_past_twenty() {
        let keys =
            |n: usize| -> Vec<String> { (0..n).map(|i| format!("out/p{i:02}.parquet")).collect() };

        let twenty = kept_beside_an_older_release("orders", "run-1", &keys(20));
        let twenty_one = kept_beside_an_older_release("orders", "run-1", &keys(21));

        assert!(
            twenty.contains("kept 20 part(s) of run run-1: p00.parquet, "),
            "{twenty}"
        );
        assert!(twenty.contains("p19.parquet; "), "{twenty}");
        assert!(!twenty.contains("and more"), "{twenty}");
        assert!(
            twenty_one.contains("kept 21 part(s) of run run-1: "),
            "{twenty_one}"
        );
        assert!(
            twenty_one.contains("p19.parquet, and more; "),
            "{twenty_one}"
        );
        assert!(!twenty_one.contains("p20.parquet"), "{twenty_one}");
    }

    /// A place keeps the bucket, ends at the last directory before a placeholder, and is none in another bucket.
    #[test]
    fn a_place_is_the_recorded_prefix_in_the_same_bucket() {
        let now = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::S3,
            bucket: Some("b".into()),
            prefix: Some("new/{date}/".into()),
            ..Default::default()
        };
        let at = |uri: &str| place_at(&now, uri).map(|place| place.prefix.unwrap());
        assert_eq!(at("s3://b/old/2026/"), Some("old/2026/".into()));
        assert_eq!(at("s3://b/old/day={date}/x/"), Some("old".into()));
        assert_eq!(at("s3://b/{table}/"), Some(String::new()));
        assert_eq!(at("s3://other/old/"), None);
        assert_eq!(at("gs://b/old/"), None);
        assert_eq!(at(""), None);
    }

    const DEAD: &str = "orders_20260101T000000.000_1";
    const LIVE: &str = "orders_20260102T000000.000_2";

    /// A run owns the parts its own batch or stream names carry, and no other run's or export's.
    #[test]
    fn an_upload_is_owned_by_the_run_its_name_carries() {
        let batch = |run: &str| format!("{}.parquet", summary::run_part_prefix(run, "orders"));
        let stream = |run: &str| {
            let begins = crate::pipeline::cdc::sink::part_prefix(run);
            format!("{begins}000000.parquet")
        };
        for name in [batch, stream].map(|of: fn(&str) -> String| (of(DEAD), of(LIVE))) {
            assert!(uploaded_by(&name.0, "orders", DEAD), "{}", name.0);
            assert!(!uploaded_by(&name.1, "orders", DEAD), "{}", name.1);
        }
        assert!(!uploaded_by("orders.parquet", "orders", DEAD));
    }

    /// The dead and the failed runs are looked after at the place each wrote to; a run of a release that goes on without its lease is not, and neither is a run of another export.
    #[test]
    fn the_uploads_looked_for_are_those_of_runs_that_are_over() {
        let plan = test_plan();
        let state = StateStore::open_in_memory().unwrap();
        let of = || unfinished_runs(&state, &plan).unwrap();
        assert!(uploaders(&of()).is_empty());
        begin(&state, &plan, DEAD);
        dead_run(&state, &plan, "of-an-older-release");
        state
            .runs()
            .forget_lease_stop_mark("of-an-older-release")
            .unwrap();
        let mut other = test_plan();
        other.export_name = "another".into();
        begin(&state, &other, "of-another-export");
        let found = of();
        let found: Vec<_> = uploaders(&found).into_iter().collect();
        assert_eq!(found, [("file:///out", vec![DEAD])]);
    }

    /// Of the uploads in the bucket only the one a dead run began goes, under the prefix that run wrote to.
    #[test]
    fn a_dead_runs_upload_is_aborted_and_the_others_stay() {
        let mut plan = test_plan();
        let part = |run: &str| format!("/exports/old/{}", part_of(run, &plan, "1a2b"));
        let open = [(part(DEAD), "dead"), (part(LIVE), "live")];
        let open = open.each_ref().map(|(path, id)| (path.as_str(), *id));
        let (stand, held) = Stand::uploads(&open, None);
        plan.destination = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Gcs,
            bucket: Some("exports".into()),
            prefix: Some("new/".into()),
            allow_anonymous: true,
            endpoint: Some(stand.endpoint().into()),
            ..Default::default()
        };
        let state = StateStore::open_in_memory().unwrap();
        let source = plan.source.state_key();
        let (export, began) = (plan.export_name.as_str(), "2026-01-01T00:00:00Z");
        state
            .runs()
            .begin_run_under_lease(DEAD, export, &source, "gs://exports/old/", began)
            .unwrap();
        abort_dead_uploads_of(&state, RunScope::new(export, &source), &plan.destination);
        let left: Vec<_> = held.lock().unwrap().iter().map(|u| u.1.clone()).collect();
        assert_eq!(left, ["live"]);
    }
}

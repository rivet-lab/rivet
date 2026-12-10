//! **Layer: Execution** (reads the prefix and the state once, then asks `prefix_verdict`)

use std::collections::BTreeMap;

use crate::config::{Config, DestinationConfig, ExportConfig, ExportMode};
use crate::error::Result;
use crate::error::retry::RetryClass;
use crate::manifest::{MANIFEST_FILENAME, MANIFEST_MAX_BYTES, RunManifest, SUCCESS_FILENAME};
use crate::state::StateStore;

use super::prefix_verdict::{
    Foreign, GonePart, ModeClass, PartRange, PrefixEvidence, PrefixInspection, PrefixVerdict, Read,
    Refusal, ResumeAction, StateView, inspect, resume_action,
};

/// The verdict of one export's prefix and what `--resume` does about it.
pub(crate) struct ResumeVerdict {
    pub inspection: PrefixInspection,
    pub action: ResumeAction,
    pub read_cause: Option<RetryClass>,
    pub state_error: Option<anyhow::Error>,
}

/// The mode class of an export: one column of the resume table; a continued-key export (`keyset_incremental`, Mongo `resume`) is a cursor.
pub(crate) fn mode_class(config: &Config, export: &ExportConfig) -> ModeClass {
    if crate::plan::build::continued_key(config, export).is_some() {
        return ModeClass::Cursor;
    }
    match export.mode {
        ExportMode::Cdc => ModeClass::Cdc,
        ExportMode::Incremental => ModeClass::Cursor,
        ExportMode::Chunked if export.chunk_checkpoint => ModeClass::CheckpointedPaging,
        ExportMode::Chunked => ModeClass::UncheckpointedPaging,
        ExportMode::Full | ExportMode::TimeWindow => ModeClass::Snapshot,
    }
}

/// Inspect `dest` for `export` and look up the resume table.
pub(crate) fn resume_verdict(
    config: &Config,
    dest: &DestinationConfig,
    export: &ExportConfig,
    state: &StateStore,
    force: bool,
) -> ResumeVerdict {
    let class = mode_class(config, export);
    let (evidence, read_cause, state_error) =
        read_evidence(dest, export, state, class == ModeClass::Cursor);
    let inspection = inspect(&evidence);
    let action = resume_action(inspection.verdict.kind(), class, force);
    ResumeVerdict {
        inspection,
        action,
        read_cause,
        state_error,
    }
}

/// Read the prefix and the state for `export` once (ADR-0041 R2), with the typed verdict of the first prefix read that failed and the first state read that failed.
fn read_evidence(
    dest_config: &DestinationConfig,
    export: &ExportConfig,
    state: &StateStore,
    cursor: bool,
) -> (PrefixEvidence, Option<RetryClass>, Option<anyhow::Error>) {
    let mut ev = base_evidence(export);
    let uri = super::finalize::destination_uri_for_manifest(dest_config);
    let (view, last_success, mut state_error) = state_view(state, &export.name, &uri);
    ev.state = view;
    let mut cause = None;
    let dest = match crate::destination::create_destination(dest_config) {
        Ok(d) => d,
        Err(e) => {
            ev.marker = read(Err(e), &mut cause);
            return (ev, cause, state_error);
        }
    };
    if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
        ev.inspectable = false;
        return (ev, cause, state_error);
    }
    ev.marker = read(dest.head(SUCCESS_FILENAME).map(|m| m.is_some()), &mut cause);
    ev.manifest = read(read_manifest(dest.as_ref()), &mut cause);
    if let Read::Done(Some(m)) = &ev.manifest {
        ev.part_ranges = page_ranges(state, m);
    }
    let target = if cursor {
        state
            .newest_delivering_run(&export.name, &uri)
            .unwrap_or_else(|e| {
                state_error.get_or_insert(e);
                None
            })
            .or(last_success)
    } else {
        last_success
    };
    if let Some(run) = target.filter(|run| !canonical_is(&ev.manifest, run)) {
        ev.last_delivery = read(read_copy(dest.as_ref(), &run), &mut cause);
        if let (Read::Done(None), Read::Done(Some(m))) = (&ev.last_delivery, &ev.manifest) {
            match logged_delivery(state, m, &run) {
                Ok(logged) => ev.last_delivery = Read::Done(logged),
                Err(e) => {
                    state_error.get_or_insert(e);
                }
            }
        }
    }
    if let Read::Done(Some(copy)) = &ev.last_delivery {
        ev.part_ranges.extend(page_ranges(state, copy));
    }
    ev.part_ranges
        .extend(chunk_part_ranges(state, &export.name));
    ev.listing = read(dest.list_prefix(""), &mut cause);
    (ev, cause, state_error)
}

/// Evidence with nothing read yet: every read `Done` as empty, the destination inspectable.
fn base_evidence(export: &ExportConfig) -> PrefixEvidence {
    let manifest_mode = if export.mode == ExportMode::Cdc {
        "cdc"
    } else {
        "batch"
    };
    PrefixEvidence {
        inspectable: true,
        export_family: export.family(),
        manifest_mode: manifest_mode.into(),
        marker: Read::Done(false),
        manifest: Read::Done(None),
        listing: Read::Done(Vec::new()),
        last_delivery: Read::Done(None),
        state: StateView::default(),
        part_ranges: BTreeMap::new(),
    }
}

/// The verdict of the parts the last run that delivered a part left at the prefix, and what a cursor export does about it.
pub(crate) struct LastDelivery {
    pub run_id: String,
    pub cursor_high: Option<String>,
    pub inspection: PrefixInspection,
    pub action: ResumeAction,
    pub read_cause: Option<RetryClass>,
    pub denied: bool,
}

/// Check the parts of `export`'s last delivering run (the state's newest `success` run that logged a part and moved the stored `cursor` to its own high) with one HEAD per part and no listing; `None` when there is no such run or the destination keeps no objects. A run whose high is past the stored cursor held it (`--validate` failed), so its rows are read again and the run before it is the one checked.
pub(crate) fn last_delivery_verdict(
    config: &Config,
    dest_config: &DestinationConfig,
    export: &ExportConfig,
    state: &StateStore,
    cursor: Option<&str>,
) -> Result<Option<LastDelivery>> {
    let uri = super::finalize::destination_uri_for_manifest(dest_config);
    let runs = state.delivering_runs(&export.name, &uri)?;
    for run_id in runs {
        let Some(last) = delivery_of(config, dest_config, export, state, run_id)? else {
            return Ok(None);
        };
        let held = matches!(
            (&last.cursor_high, cursor),
            (Some(high), Some(stored)) if super::single::cursor_is_past(high, stored) == Some(true)
        );
        if !held {
            return Ok(Some(last));
        }
    }
    Ok(None)
}

/// The verdict of the parts `run_id` delivered; `None` when the destination keeps no objects.
fn delivery_of(
    config: &Config,
    dest_config: &DestinationConfig,
    export: &ExportConfig,
    state: &StateStore,
    run_id: String,
) -> Result<Option<LastDelivery>> {
    let mut cause = None;
    let mut denied = false;
    let mut ev = base_evidence(export);
    ev.state.recorded_success = true;
    ev.state.last_run_id = Some(run_id.clone());
    match crate::destination::create_destination(dest_config) {
        Err(e) => ev.marker = read(Err(e), &mut cause),
        Ok(dest) if !dest.capabilities().commit_protocol.leaves_objects_at_rest() => {
            return Ok(None);
        }
        Ok(dest) => denied = read_delivery(dest.as_ref(), state, &run_id, &mut ev, &mut cause),
    }
    let inspection = inspect(&ev);
    let action = resume_action(inspection.verdict.kind(), mode_class(config, export), false);
    let cursor_high = match &ev.manifest {
        Read::Done(Some(m)) => m
            .source
            .extraction
            .as_ref()
            .and_then(|x| x.cursor_high.clone()),
        _ => None,
    };
    Ok(Some(LastDelivery {
        run_id,
        cursor_high,
        inspection,
        action,
        read_cause: cause,
        denied,
    }))
}

/// Read `run`'s manifest and HEAD each part it names into `ev`; whether the manifest read was refused for lack of permission (a HEAD refused on a part is not: S3 answers a missing key that way to a role without `ListBucket`).
fn read_delivery(
    dest: &dyn crate::destination::Destination,
    state: &StateStore,
    run: &str,
    ev: &mut PrefixEvidence,
    cause: &mut Option<RetryClass>,
) -> bool {
    ev.marker = Read::Done(true);
    let manifest = read_run_manifest(dest, run).and_then(|m| match m {
        Some(m) => Ok(Some(m)),
        None => logged_without_copy(dest, state, run),
    });
    let denied = manifest
        .as_ref()
        .is_err_and(crate::error::retry::is_permission_denied);
    ev.manifest = read(manifest, cause);
    if let Read::Done(Some(m)) = &ev.manifest {
        ev.part_ranges = page_ranges(state, m);
        ev.listing = read(head_parts(dest, m), cause);
    }
    denied
}

/// The parts `run` logged in the state, when neither `manifest.json` nor its copy is that run's (a release before run-unique copies, or a removed copy); the cursor bounds of another run's manifest are not taken for its own.
fn logged_without_copy(
    dest: &dyn crate::destination::Destination,
    state: &StateStore,
    run: &str,
) -> Result<Option<RunManifest>> {
    let Some(canonical) = read_manifest(dest)? else {
        return Ok(None);
    };
    Ok(logged_delivery(state, &canonical, run)?.map(|mut m| {
        m.source.extraction = None;
        m
    }))
}

/// The manifest of `run`: the canonical `manifest.json` when it is that run's success, else the run's own copy.
fn read_run_manifest(
    dest: &dyn crate::destination::Destination,
    run: &str,
) -> Result<Option<RunManifest>> {
    match read_manifest(dest)? {
        Some(m) if m.run_id == run && m.status == crate::manifest::ManifestStatus::Success => {
            Ok(Some(m))
        }
        _ => read_copy(dest, run),
    }
}

/// What a HEAD finds of each committed part `m` names, as a listing.
fn head_parts(
    dest: &dyn crate::destination::Destination,
    m: &RunManifest,
) -> Result<Vec<crate::destination::ObjectMeta>> {
    let mut found = Vec::new();
    for part in &m.parts {
        found.extend(dest.head(&part.path)?);
    }
    Ok(found)
}

/// The cursor a rewind moves back to: the low bound of the first gone part, `None` when a gone part's range is not recorded.
pub(crate) fn rewind_bound(parts: &[GonePart]) -> Option<Option<String>> {
    let mut bound = None;
    for part in parts {
        match &part.range {
            PartRange::Unrecorded => return None,
            PartRange::Part { lo, .. } | PartRange::RunOnly { lo, .. } => {
                bound.get_or_insert_with(|| lo.clone());
            }
        }
    }
    bound
}

/// One read as the verdict takes it; the first failure's typed verdict is kept in `cause`.
fn read<T>(r: Result<T>, cause: &mut Option<RetryClass>) -> Read<T> {
    match r {
        Ok(v) => Read::Done(v),
        Err(e) => {
            cause.get_or_insert(crate::error::retry::classify_error(&e));
            Read::Failed(format!("{e:#}"))
        }
    }
}

/// The parts `run` logged in the state, as the delivery to check when its `manifest-<run_id>.json` copy is gone; `None` when it logged none.
fn logged_delivery(
    state: &StateStore,
    canonical: &RunManifest,
    run: &str,
) -> Result<Option<RunManifest>> {
    let files = state.list_files_for_run(run)?;
    if files.is_empty() {
        return Ok(None);
    }
    let parts = (0u32..)
        .zip(files.iter())
        .map(|(part_id, f)| crate::manifest::ManifestPart {
            part_id,
            path: f.file_name.clone(),
            rows: f.row_count,
            size_bytes: u64::try_from(f.bytes).unwrap_or_default(),
            content_fingerprint: String::new(),
            content_md5: String::new(),
            status: crate::manifest::PartStatus::Committed,
        })
        .collect();
    Ok(Some(RunManifest {
        run_id: run.to_string(),
        status: crate::manifest::ManifestStatus::Success,
        parts,
        ..canonical.clone()
    }))
}

/// Whether the canonical manifest read is the delivered success of `run`.
fn canonical_is(manifest: &Read<Option<RunManifest>>, run: &str) -> bool {
    matches!(manifest, Read::Done(Some(m)) if m.run_id == run && m.status == crate::manifest::ManifestStatus::Success)
}

/// The run-unique manifest copy `run` left at the prefix, `None` when it is gone.
fn read_copy(dest: &dyn crate::destination::Destination, run: &str) -> Result<Option<RunManifest>> {
    read_manifest_at(dest, &crate::manifest::run_unique_manifest_name(run))
}

/// The prefix's `manifest.json`, `None` when there is none; one that does not parse is a failed read.
fn read_manifest(dest: &dyn crate::destination::Destination) -> Result<Option<RunManifest>> {
    read_manifest_at(dest, MANIFEST_FILENAME)
}

/// The manifest at `key`, `None` when there is none; one that does not parse is a failed read.
fn read_manifest_at(
    dest: &dyn crate::destination::Destination,
    key: &str,
) -> Result<Option<RunManifest>> {
    if dest.head(key)?.is_none() {
        return Ok(None);
    }
    let bytes = super::validate_manifest::read_capped(dest, key, MANIFEST_MAX_BYTES)?;
    match serde_json::from_slice(&bytes) {
        Ok(m) => Ok(Some(m)),
        Err(e) => crate::rivet_bail!(
            crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
            "{key} does not parse: {e}"
        ),
    }
}

/// What the state records about `export`'s runs at `uri`, its newest successful run there, and the first state read that failed.
fn state_view(
    state: &StateStore,
    export: &str,
    uri: &str,
) -> (StateView, Option<String>, Option<anyhow::Error>) {
    let mut error = None;
    let mut keep = |e: anyhow::Error| {
        error.get_or_insert(e);
    };
    let newest = state.newest_run(export).unwrap_or_else(|e| {
        keep(e);
        None
    });
    let failed = last_run_failed(state, export).unwrap_or_else(|e| {
        keep(e);
        false
    });
    let last_success = state.newest_success_run(export, uri).unwrap_or_else(|e| {
        keep(e);
        None
    });
    let unfinished_run = match &newest {
        Some((id, status)) if matches!(status.as_str(), "running" | "interrupted") => {
            Some(id.clone())
        }
        _ => None,
    };
    let view = StateView {
        unfinished_run,
        last_run_failed: failed,
        last_run_id: newest.map(|(id, _)| id),
        recorded_success: last_success.is_some(),
    };
    (view, last_success, error)
}

/// Whether the export's newest journaled run failed.
fn last_run_failed(state: &StateStore, export_name: &str) -> Result<bool> {
    let newest = state.get_metrics(Some(export_name), 1)?;
    Ok(newest.first().is_some_and(|m| m.status == "failed"))
}

/// The key range of each keyset page the manifest's run logged: from the previous page's high to its own; the first page's low is the run's low only when it is the high of the last page logged before the run, since a first pass records its first row's own key there and a crash-resumed run its own mid-run high.
fn page_ranges(state: &StateStore, m: &RunManifest) -> BTreeMap<String, PartRange> {
    let pages = state.page_cursor_highs(&m.run_id).unwrap_or_default();
    if pages.iter().all(|(_, hi)| hi.is_none()) {
        return BTreeMap::new();
    }
    let mut lo = m
        .source
        .extraction
        .as_ref()
        .and_then(|x| x.cursor_low.clone())
        .filter(|low| {
            state
                .last_page_high_before(&m.export_name, &m.run_id)
                .ok()
                .flatten()
                .as_deref()
                == Some(low.as_str())
        });
    pages
        .into_iter()
        .map(|(file, hi)| {
            let range = PartRange::Part {
                lo: lo.clone(),
                hi: hi.clone(),
            };
            lo = hi;
            (file, range)
        })
        .collect()
}

/// The recorded key range of each part the newest chunk run wrote.
fn chunk_part_ranges(state: &StateStore, export: &str) -> BTreeMap<String, PartRange> {
    let Ok(Some((run_id, ..))) = state.get_latest_chunk_run(export) else {
        return BTreeMap::new();
    };
    state
        .list_chunk_tasks_for_run(&run_id)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|t| {
            let file = t.file_name?;
            Some((
                file,
                PartRange::Part {
                    lo: Some(t.start_key),
                    hi: Some(t.end_key),
                },
            ))
        })
        .collect()
}

/// Which entry point refuses, and for which mode class.
#[derive(Clone, Copy)]
pub(crate) struct Gate {
    pub class: ModeClass,
    pub resume: bool,
}

/// How a refusal opens: the flag that was refused, or the plain run.
fn lead(gate: Gate) -> &'static str {
    if gate.resume {
        "--resume refused"
    } else {
        "run refused"
    }
}

/// The remedy for gone parts: a declared cursor export whose gone ranges are recorded rewinds its cursor; any other, a `partition_by` child among them, resets and re-exports.
fn parts_gone_remedy(gate: Gate, declared: &str, parts: &[GonePart], own: bool) -> String {
    match rewind_bound(parts) {
        Some(lo) if gate.class == ModeClass::Cursor && own => format!(
            "Run `rivet state rewind -c <config> --export {declared}`: it moves the stored cursor \
             back to {} so that the next plain run (`rivet run -c <config> --export {declared}`) \
             reads the gone range again. Parts of the same run that are still at the prefix are \
             delivered a second time by that run.",
            lo.as_deref()
                .map_or("the start".to_string(), |v| format!("`{v}`"))
        ),
        _ => format!(
            "Run `rivet state reset -c <config> --export {declared}`, then `rivet run -c <config> \
             --export {declared}` without --resume; that run reads every row again beside the \
             parts already at the prefix, so to keep one copy of each row point the export at a \
             different destination prefix first."
        ),
    }
}

/// The refusal an entry point raises for `export`, naming the verdict's evidence and the remedy (R4, R6).
pub(crate) fn refusal_error(
    export: &ExportConfig,
    verdict: &PrefixVerdict,
    why: Refusal,
    cause: Option<RetryClass>,
    gate: Gate,
) -> anyhow::Error {
    let name = &export.name;
    let declared = export.declared_name();
    let lead = lead(gate);
    let text = match (why, verdict) {
        (Refusal::PartsGone, PrefixVerdict::CompleteGone { parts }) => format!(
            "export '{name}': {lead}: the destination prefix holds the parts of the last run that \
             delivered, but {} part(s) its manifest names are gone or changed: {}. {}",
            parts.len(),
            describe_gone(parts),
            parts_gone_remedy(gate, declared, parts, name == declared)
        ),
        (Refusal::DeliveryLost, _) => format!(
            "export '{name}': {lead}: the state records a successful run of this export \
             at this prefix, but the prefix holds no manifest.json, so its delivery is gone. Run \
             `rivet state reset -c <config> --export {declared}`, then `rivet run -c <config> \
             --export {declared}` without --resume, or use a different destination prefix."
        ),
        (Refusal::AlreadyComplete, _) => already_complete(name),
        (Refusal::NoCheckpoint, _) => format!(
            "export '{name}': --resume has nothing to continue: this export keeps no checkpoint. \
             Run `rivet run -c <config> --export {declared}` without --resume for a full pass, or \
             set chunk_checkpoint: true so a later run can resume."
        ),
        (Refusal::ForeignMode, PrefixVerdict::Foreign(Foreign::Mode { mode, run_id })) => format!(
            "export '{name}': {lead}: the destination prefix holds a manifest.json of a \
             {mode} run ('{run_id}'), not of this export's mode. Give the export its own \
             destination prefix."
        ),
        (Refusal::ForeignExport, PrefixVerdict::Foreign(Foreign::Export { family, run_id })) => {
            format!(
                "export '{name}': {lead}: the destination prefix holds the manifest.json \
                 of export '{family}' (run '{run_id}'), not of this export. Give the export its \
                 own destination prefix."
            )
        }
        (Refusal::Unreadable, PrefixVerdict::Unreadable { step, cause }) => format!(
            "export '{name}': {lead}: the destination prefix could not be read \
             ({step:?}: {cause}), so what it holds is unknown. Restore read and list access to \
             the prefix and retry the resume."
        ),
        (_, v) => format!(
            "export '{name}': {lead}: the destination prefix reads {:?}.",
            v.kind()
        ),
    };
    let stop = crate::error::CodedError::new(why.code(), text);
    anyhow::Error::new(match cause {
        Some(class) if why == Refusal::Unreadable => stop.over(class),
        _ => stop,
    })
}

/// The refusal text of a prefix whose verdict is `Complete`.
fn already_complete(name: &str) -> String {
    format!(
        "export '{name}': --resume refused: the destination prefix already holds a complete \
         export (_SUCCESS present). Pass --force to go on: the run continues an interrupted \
         run of this export if there is one, else it runs as a plain run does. What it \
         exports lands in new parts beside the old ones (nothing is overwritten) and \
         manifest.json then describes only the new run. Or use a different destination \
         prefix."
    )
}

/// The gone parts, each with its recorded range.
fn describe_gone(parts: &[GonePart]) -> String {
    parts
        .iter()
        .map(|p| {
            let range = match &p.range {
                PartRange::Part { lo, hi } => {
                    format!("key range {} .. {}", or_open(lo), or_open(hi))
                }
                PartRange::RunOnly { lo, hi } => format!(
                    "part range not recorded; its run covered cursor {} .. {}",
                    or_open(lo),
                    or_open(hi)
                ),
                PartRange::Unrecorded => "range not recorded".into(),
            };
            format!("'{}' ({:?}, {range})", p.path, p.presence)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// A recorded bound, or `-` when none was recorded.
fn or_open(b: &Option<String>) -> &str {
    b.as_deref().unwrap_or("-")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::prefix_verdict::ReadStep;

    /// An unreadable prefix keeps its cause's typed verdict: a transient read exits 2, a permanent one 1.
    #[test]
    fn an_unreadable_prefix_keeps_the_exit_class_of_its_cause() {
        let export: ExportConfig = serde_yaml_ng::from_str(
            "name: orders\nquery: \"SELECT 1\"\nformat: parquet\ndestination:\n  type: local\n  path: /unused\n",
        )
        .unwrap();
        let verdict = PrefixVerdict::Unreadable {
            step: ReadStep::Listing,
            cause: "timed out".into(),
        };
        let transient = RetryClass::Transient {
            needs_reconnect: false,
            extra_delay_ms: 0,
        };
        let exit = |cause| {
            crate::error::classify_exit(&refusal_error(
                &export,
                &verdict,
                Refusal::Unreadable,
                cause,
                Gate {
                    class: ModeClass::Snapshot,
                    resume: true,
                },
            ))
        };
        assert_eq!(exit(Some(transient)), 2);
        assert_eq!(exit(Some(RetryClass::Permanent)), 1);
    }

    fn gone(path: &str, range: PartRange) -> GonePart {
        GonePart {
            path: path.into(),
            presence: crate::pipeline::manifest_reconcile::PartPresence::Missing,
            range,
        }
    }

    fn bounds(lo: Option<&str>) -> PartRange {
        PartRange::Part {
            lo: lo.map(str::to_string),
            hi: Some("9".into()),
        }
    }

    /// The rewind goes to the first gone part's low bound, and to nowhere when any gone part's range is not recorded.
    #[test]
    fn the_rewind_bound_is_the_first_gone_parts_low_bound_unless_a_range_is_unrecorded() {
        let first = gone("a", bounds(Some("10")));
        let second = gone("b", bounds(Some("20")));
        let run = gone(
            "c",
            PartRange::RunOnly {
                lo: None,
                hi: Some("9".into()),
            },
        );
        assert_eq!(rewind_bound(&[first, second]), Some(Some("10".into())));
        assert_eq!(rewind_bound(&[run]), Some(None));
        let lost = gone("d", PartRange::Unrecorded);
        assert_eq!(rewind_bound(&[gone("a", bounds(Some("10"))), lost]), None);
        assert_eq!(rewind_bound(&[]), None);
    }

    fn export_named(name: &str) -> ExportConfig {
        serde_yaml_ng::from_str(&format!(
            "name: {name}\nquery: \"SELECT 1\"\nformat: parquet\ndestination:\n  type: local\n  path: /unused\n"
        ))
        .unwrap()
    }

    /// A cursor export's refusal prints `state rewind`, a snapshot's and an unrecorded range's print `state reset`; a plain run says `run refused`.
    #[test]
    fn the_remedy_follows_the_mode_class_and_the_entry_point() {
        let export = export_named("orders");
        let said = |class, resume, range| {
            let verdict = PrefixVerdict::CompleteGone {
                parts: vec![gone("p.parquet", range)],
            };
            let gate = Gate { class, resume };
            format!(
                "{:#}",
                refusal_error(&export, &verdict, Refusal::PartsGone, None, gate)
            )
        };
        let rewind = "rivet state rewind -c <config> --export orders";
        let plain = said(ModeClass::Cursor, false, bounds(Some("40")));
        assert!(plain.contains(rewind) && plain.contains("`40`"), "{plain}");
        assert!(plain.contains("run refused") && !plain.contains("--resume refused"));
        let resumed = said(ModeClass::Cursor, true, bounds(None));
        assert!(resumed.contains(rewind) && resumed.contains("--resume refused"));
        assert!(resumed.contains("back to the start"), "{resumed}");
        let snapshot = said(ModeClass::Snapshot, true, bounds(Some("40")));
        assert!(snapshot.contains("rivet state reset -c <config> --export orders"));
        assert!(!snapshot.contains("state rewind"));
        let unrecorded = said(ModeClass::Cursor, false, PartRange::Unrecorded);
        assert!(unrecorded.contains("state reset") && !unrecorded.contains("state rewind"));
    }

    /// Wraps a local destination and refuses `refused` keys for lack of permission, as S3 does a missing key to a role without `ListBucket`.
    struct Refuses(crate::destination::local::LocalDestination, &'static str);
    impl crate::destination::Destination for Refuses {
        fn write(&self, p: &std::path::Path, k: &str) -> Result<crate::destination::WriteOutcome> {
            self.0.write(p, k)
        }
        fn capabilities(&self) -> crate::destination::DestinationCapabilities {
            self.0.capabilities()
        }
        fn head(&self, k: &str) -> Result<Option<crate::destination::ObjectMeta>> {
            if k.ends_with(self.1) {
                return Err(
                    opendal::Error::new(opendal::ErrorKind::PermissionDenied, "403").into(),
                );
            }
            self.0.head(k)
        }
        fn read(&self, k: &str) -> Result<Vec<u8>> {
            self.0.read(k)
        }
        fn list_prefix(&self, p: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
            self.0.list_prefix(p)
        }
    }

    /// Only a refused manifest read lets a plain run warn and go on; a part HEAD refused after the manifest was read is unreadable, so the run is refused.
    #[test]
    fn only_a_refused_manifest_read_counts_as_a_role_that_may_not_read() {
        use crate::manifest::ManifestStatus;
        let dir = tempfile::tempdir().unwrap();
        let m = crate::pipeline::prefix_verdict::tests::manifest(
            ManifestStatus::Success,
            &[("a.parquet", 10)],
        );
        std::fs::write(
            dir.path().join(MANIFEST_FILENAME),
            serde_json::to_vec(&m).unwrap(),
        )
        .unwrap();
        let local = || {
            crate::destination::local::LocalDestination::new(&DestinationConfig {
                destination_type: crate::config::DestinationType::Local,
                path: Some(dir.path().to_string_lossy().into_owned()),
                ..Default::default()
            })
            .unwrap()
        };
        let export: ExportConfig = serde_yaml_ng::from_str(
            "name: orders\nquery: \"SELECT 1\"\nformat: parquet\ndestination:\n  type: local\n  path: /unused\n",
        )
        .unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let mut cause = None;
        let mut ev = base_evidence(&export);
        let denied = read_delivery(
            &Refuses(local(), "a.parquet"),
            &state,
            "r1",
            &mut ev,
            &mut cause,
        );
        assert!(
            !denied,
            "a refused part HEAD is not a role that may not read"
        );
        assert!(matches!(ev.listing, Read::Failed(_)), "{:?}", ev.listing);
        let mut ev = base_evidence(&export);
        let denied = read_delivery(
            &Refuses(local(), MANIFEST_FILENAME),
            &state,
            "r1",
            &mut ev,
            &mut cause,
        );
        assert!(denied, "a refused manifest read is");
    }
}

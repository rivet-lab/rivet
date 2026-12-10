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
    let manifest_mode = if export.mode == ExportMode::Cdc {
        "cdc"
    } else {
        "batch"
    };
    let mut ev = PrefixEvidence {
        inspectable: true,
        export_family: export.family(),
        manifest_mode: manifest_mode.into(),
        marker: Read::Done(false),
        manifest: Read::Done(None),
        listing: Read::Done(Vec::new()),
        last_delivery: Read::Done(None),
        state: StateView::default(),
        part_ranges: BTreeMap::new(),
    };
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

/// The key range of each keyset page the manifest's run logged: from the previous page's high (the run's own low for the first) to its own.
fn page_ranges(state: &StateStore, m: &RunManifest) -> BTreeMap<String, PartRange> {
    let pages = state.page_cursor_highs(&m.run_id).unwrap_or_default();
    if pages.iter().all(|(_, hi)| hi.is_none()) {
        return BTreeMap::new();
    }
    let mut lo = m
        .source
        .extraction
        .as_ref()
        .and_then(|x| x.cursor_low.clone());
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

/// The refusal `--resume` raises for `export`, naming the verdict's evidence and the remedy (R4, R6).
pub(crate) fn refusal_error(
    export: &ExportConfig,
    verdict: &PrefixVerdict,
    why: Refusal,
    cause: Option<RetryClass>,
) -> anyhow::Error {
    let name = &export.name;
    let declared = export.declared_name();
    let text = match (why, verdict) {
        (Refusal::PartsGone, PrefixVerdict::CompleteGone { parts }) => format!(
            "export '{name}': --resume refused: the destination prefix holds _SUCCESS, but {} \
             part(s) its manifest.json names are gone or changed: {}. Run `rivet state reset -c \
             <config> --export {declared}`, then `rivet run -c <config> --export {declared}` \
             without --resume; that run reads every row again beside the parts already at the \
             prefix, so to keep one copy of each row point the export at a different \
             destination prefix first.",
            parts.len(),
            describe_gone(parts)
        ),
        (Refusal::DeliveryLost, _) => format!(
            "export '{name}': --resume refused: the state records a successful run of this export \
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
            "export '{name}': --resume refused: the destination prefix holds a manifest.json of a \
             {mode} run ('{run_id}'), not of this export's mode. Give the export its own \
             destination prefix."
        ),
        (Refusal::ForeignExport, PrefixVerdict::Foreign(Foreign::Export { family, run_id })) => {
            format!(
                "export '{name}': --resume refused: the destination prefix holds the manifest.json \
                 of export '{family}' (run '{run_id}'), not of this export. Give the export its \
                 own destination prefix."
            )
        }
        (Refusal::Unreadable, PrefixVerdict::Unreadable { step, cause }) => format!(
            "export '{name}': --resume refused: the destination prefix could not be read \
             ({step:?}: {cause}), so what it holds is unknown. Restore read and list access to \
             the prefix and retry the resume."
        ),
        (_, v) => format!(
            "export '{name}': --resume refused: the destination prefix reads {:?}.",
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
            ))
        };
        assert_eq!(exit(Some(transient)), 2);
        assert_eq!(exit(Some(RetryClass::Permanent)), 1);
    }
}

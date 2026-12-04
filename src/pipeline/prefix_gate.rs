//! **Layer: Execution** (reads the prefix and the state once, then asks `prefix_verdict`)

use std::collections::BTreeMap;

use crate::config::{Config, DestinationConfig, ExportConfig, ExportMode};
use crate::error::Result;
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
    let inspection = inspect(&read_evidence(dest, export, state));
    let action = resume_action(inspection.verdict.kind(), mode_class(config, export), force);
    ResumeVerdict { inspection, action }
}

/// Read the prefix and the state for `export` once (ADR-0041 R2).
fn read_evidence(
    dest_config: &DestinationConfig,
    export: &ExportConfig,
    state: &StateStore,
) -> PrefixEvidence {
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
        state: state_view(
            state,
            &export.name,
            &super::finalize::destination_uri_for_manifest(dest_config),
        ),
        part_ranges: BTreeMap::new(),
    };
    let dest = match crate::destination::create_destination(dest_config) {
        Ok(d) => d,
        Err(e) => {
            ev.marker = Read::Failed(format!("{e:#}"));
            return ev;
        }
    };
    if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
        ev.inspectable = false;
        return ev;
    }
    ev.marker = read(dest.head(SUCCESS_FILENAME).map(|m| m.is_some()));
    ev.manifest = read(read_manifest(dest.as_ref()));
    if let Read::Done(Some(m)) = &ev.manifest {
        ev.part_ranges = page_ranges(state, &m.run_id);
    }
    ev.part_ranges
        .extend(chunk_part_ranges(state, &export.name));
    ev.listing = read(dest.list_prefix(""));
    ev
}

/// One read as the verdict takes it.
fn read<T>(r: Result<T>) -> Read<T> {
    r.map_or_else(|e| Read::Failed(format!("{e:#}")), Read::Done)
}

/// The prefix's `manifest.json`, `None` when there is none; one that does not parse is a failed read.
fn read_manifest(dest: &dyn crate::destination::Destination) -> Result<Option<RunManifest>> {
    if dest.head(MANIFEST_FILENAME)?.is_none() {
        return Ok(None);
    }
    let bytes = super::validate_manifest::read_capped(dest, MANIFEST_FILENAME, MANIFEST_MAX_BYTES)?;
    match serde_json::from_slice(&bytes) {
        Ok(m) => Ok(Some(m)),
        Err(e) => crate::rivet_bail!(
            crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
            "{MANIFEST_FILENAME} does not parse: {e}"
        ),
    }
}

/// What the state records about `export`'s runs at `uri`; a row the state cannot read lifts no refusal.
fn state_view(state: &StateStore, export: &str, uri: &str) -> StateView {
    let newest = state.newest_run(export);
    let unfinished_run = match &newest {
        Ok(Some((id, status))) if matches!(status.as_str(), "running" | "interrupted") => {
            Some(id.clone())
        }
        _ => None,
    };
    StateView {
        unfinished_run,
        last_run_failed: last_run_failed(state, export).unwrap_or(false),
        last_run_id: newest.ok().flatten().map(|(id, _)| id),
        recorded_success: state.has_recorded_success(export, uri).unwrap_or(false),
    }
}

/// Whether the export's newest journaled run failed.
fn last_run_failed(state: &StateStore, export_name: &str) -> Result<bool> {
    let newest = state.get_metrics(Some(export_name), 1)?;
    Ok(newest.first().is_some_and(|m| m.status == "failed"))
}

/// The key range of each keyset page `run_id` logged: from the previous page's high to its own.
fn page_ranges(state: &StateStore, run_id: &str) -> BTreeMap<String, PartRange> {
    let pages = state.page_cursor_highs(run_id).unwrap_or_default();
    if pages.iter().all(|(_, hi)| hi.is_none()) {
        return BTreeMap::new();
    }
    let mut lo = None;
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
    anyhow::Error::new(crate::error::CodedError::new(why.code(), text))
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

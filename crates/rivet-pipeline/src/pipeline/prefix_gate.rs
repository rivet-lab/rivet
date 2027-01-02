//! **Layer: Execution** (reads the prefix and the state once, then asks `prefix_verdict`)

use std::collections::BTreeMap;

use crate::config::{Config, DestinationConfig, ExportConfig, ExportMode};
use crate::error::Result;
use crate::error::retry::RetryClass;
use crate::manifest::{MANIFEST_FILENAME, MANIFEST_MAX_BYTES, RunManifest, SUCCESS_FILENAME};
use crate::pipeline::commit;
use crate::pipeline::finalize;
use crate::pipeline::validate_manifest;
use crate::state::{RunScope, RunsAt, StateStore};

use crate::pipeline::prefix_verdict::{
    Foreign, GonePart, ModeClass, PartRange, PrefixEvidence, PrefixVerdict, Read, ReadStep,
    Refusal, ResumeAction, StateView, inspect, inspect_without_manifest, resume_action,
};

/// The verdict of one export's prefix and what `--resume` does about it.
pub(crate) struct ResumeVerdict {
    pub verdict: PrefixVerdict,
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
    let source = config.source.state_key();
    let scope = RunScope::new(&export.name, &source);
    let (evidence, read_cause, state_error) =
        read_evidence(dest, export, state, scope, class == ModeClass::Cursor);
    let verdict = inspect(&evidence);
    let action = resume_action(verdict.kind(), class, force);
    ResumeVerdict {
        verdict,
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
    scope: RunScope<'_>,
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
    let uri = finalize::destination_uri_for_manifest(dest_config);
    let (view, last_success, mut state_error) = state_view(state, scope, &uri);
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
    let target = if cursor {
        state
            .runs()
            .newest_delivering_run(scope, &uri)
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
    let paged = [&ev.manifest, &ev.last_delivery].map(|read| match read {
        Read::Done(Some(m)) => page_ranges(state, m),
        Read::Done(None) | Read::Failed(_) => Ok(BTreeMap::new()),
    });
    for ranges in paged.into_iter().chain([chunk_part_ranges(state, scope)]) {
        match ranges {
            Ok(ranges) => ev.part_ranges.extend(ranges),
            Err(e) => {
                state_error.get_or_insert(e);
            }
        }
    }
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
    let files = state.parts().list_files_for_run(run)?;
    if files.is_empty() {
        return Ok(None);
    }
    let parts = (0u32..)
        .zip(files)
        .map(|(part_id, f)| commit::logged_part(part_id, f))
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
    let bytes = validate_manifest::read_capped(dest, key, MANIFEST_MAX_BYTES)?;
    match serde_json::from_slice(&bytes) {
        Ok(m) => Ok(Some(m)),
        Err(e) => crate::rivet_bail!(
            crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
            "{key} does not parse: {e}"
        ),
    }
}

/// What the state records about `scope`'s runs at `uri`, its newest successful run there, and the first state read that failed.
fn state_view(
    state: &StateStore,
    scope: RunScope<'_>,
    uri: &str,
) -> (StateView, Option<String>, Option<anyhow::Error>) {
    let mut error = None;
    let mut keep = |e: anyhow::Error| {
        error.get_or_insert(e);
    };
    let newest = state.runs().newest_run(scope).unwrap_or_else(|e| {
        keep(e);
        None
    });
    let failed = state.runs().last_run_failed(scope).unwrap_or_else(|e| {
        keep(e);
        false
    });
    let last_success = state
        .runs()
        .newest_success_run(scope, uri)
        .unwrap_or_else(|e| {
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

/// The verdict of a prefix read to hold no manifest and no `_SUCCESS`, by the newest run of the export, or an unfinished `--split` unit of it, that `state` records at exactly that destination.
pub(crate) fn unmanifested_verdict(
    dest: &DestinationConfig,
    state: &StateStore,
    scope: RunScope<'_>,
) -> Result<PrefixVerdict> {
    let uri = finalize::destination_uri_for_manifest(dest);
    let here = RunsAt::new(state, scope, &uri);
    let newest = here.newest()?;
    let ended = |wanted: &[&str]| {
        newest
            .as_ref()
            .filter(|(_, status)| wanted.contains(&status.as_str()))
            .map(|(run, _)| run.clone())
    };
    let open = ended(&["running", "interrupted"]);
    let view = StateView {
        unfinished_run: match open {
            Some(run) => Some(run),
            None => here.unfinished_unit()?,
        },
        last_run_failed: ended(&["failed"]).is_some(),
        last_run_id: ended(&["failed"]),
        recorded_success: state.runs().has_recorded_success(scope, &uri)?,
    };
    let listed = crate::destination::create_destination(dest).and_then(|d| d.list_prefix(""));
    Ok(match listed {
        Ok(listing) => inspect_without_manifest(&view, false, &listing),
        Err(e) => PrefixVerdict::Unreadable {
            step: ReadStep::Listing,
            cause: format!("{e:#}"),
        },
    })
}

/// Whether nothing at all lies at `dest`.
pub(crate) fn holds_nothing(dest: &DestinationConfig) -> Result<bool> {
    let listing = crate::destination::create_destination(dest)?.list_prefix("")?;
    Ok(listing.is_empty())
}

/// The key range of each keyset page the manifest's run logged: from the previous page's high (the run's own low for the first) to its own.
fn page_ranges(state: &StateStore, m: &RunManifest) -> Result<BTreeMap<String, PartRange>> {
    let pages = state.parts().page_cursor_highs(&m.run_id)?;
    if pages.iter().all(|(_, hi)| hi.is_none()) {
        return Ok(BTreeMap::new());
    }
    let mut lo = m
        .source
        .extraction
        .as_ref()
        .and_then(|x| x.cursor_low.clone());
    Ok(pages
        .into_iter()
        .map(|(file, hi)| {
            let range = PartRange::Part {
                lo: lo.clone(),
                hi: hi.clone(),
            };
            lo = hi;
            (file, range)
        })
        .collect())
}

/// The recorded key range of each part the newest chunk run wrote.
fn chunk_part_ranges(
    state: &StateStore,
    scope: RunScope<'_>,
) -> Result<BTreeMap<String, PartRange>> {
    let Some((run_id, ..)) = state.chunk_runs().get_latest_chunk_run(scope)? else {
        return Ok(BTreeMap::new());
    };
    let tasks = state.chunk_tasks().list_chunk_tasks_for_run(&run_id)?;
    Ok(tasks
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
        .collect())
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
            "export '{name}': --resume refused: {} part(s) the last successful run delivered to \
             this prefix are gone or changed: {}. Run `rivet state reset -c <config> --export \
             {declared}`, then `rivet run -c <config> --export {declared}` without --resume; that \
             run reads every row again beside the parts still at the prefix, so to keep one copy \
             of each row point the export at a different destination prefix first.",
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
    use crate::config::{Config, ExportConfig};
    use crate::error::retry::RetryClass;
    use crate::manifest::{
        MANIFEST_FILENAME, ManifestStatus, RunManifest, SUCCESS_FILENAME, run_unique_manifest_name,
    };
    use crate::pipeline::prefix_gate::{chunk_part_ranges, refusal_error, resume_verdict};
    use crate::pipeline::prefix_verdict::{
        PartRange, PrefixVerdict, ReadStep, Refusal, VerdictKind,
    };
    use crate::state::{FilePart, RunScope, StateStore};
    use std::collections::BTreeMap;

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

    /// An incremental export reads past an empty newest success to the run that delivered parts; every other mode reads the newest success as the delivery.
    #[test]
    fn a_cursor_export_reads_the_last_run_that_delivered_parts() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir_all(&out).unwrap();
        let verdict_of = |mode: &str| {
            let yaml = format!(
                "source: {{ type: postgres, url: \"postgres://u:p@127.0.0.1:1/db\" }}\n\
                 exports:\n  - name: orders\n    table: orders\n    mode: {mode}\n\
                 \x20   cursor_column: id\n    format: parquet\n\
                 \x20   destination: {{ type: local, path: \"{}\" }}\n",
                out.display()
            );
            let path = dir.path().join("rivet.yaml");
            std::fs::write(&path, yaml).unwrap();
            let config = Config::load_with_params(path.to_str().unwrap(), None).unwrap();
            let export = &config.exports[0];
            let dest = export.destination.clone();
            let source = config.source.state_key();
            let state = StateStore::open_in_memory().unwrap();
            for (run, at, parts) in [
                ("a1", "2026-01-01T00:00:00Z", vec![("a.parquet", 10)]),
                ("a2", "2026-01-02T00:00:00Z", vec![]),
            ] {
                state
                    .runs()
                    .begin_run(run, "orders", &dest.uri(), at)
                    .unwrap();
                state.runs().record_run_source(run, &source).unwrap();
                state.runs().finish_run(run, "success", at).unwrap();
                for (file, rows) in &parts {
                    state
                        .parts()
                        .record_file(FilePart {
                            run_id: run,
                            export_name: "orders",
                            file_name: file,
                            rows: *rows,
                            bytes: 1,
                            format: "parquet",
                            compression: None,
                            cursor_high: None,
                            content_fingerprint: "",
                            content_md5: "",
                        })
                        .unwrap();
                }
                let m = RunManifest {
                    export_name: "orders".into(),
                    export_family: "orders".into(),
                    mode: "batch".into(),
                    status: ManifestStatus::Success,
                    ..RunManifest::for_test(run, &parts)
                };
                let body = serde_json::to_vec(&m).unwrap();
                std::fs::write(out.join(run_unique_manifest_name(run)), &body).unwrap();
                if run == "a2" {
                    std::fs::write(out.join(MANIFEST_FILENAME), &body).unwrap();
                    std::fs::write(out.join(SUCCESS_FILENAME), "").unwrap();
                }
            }
            resume_verdict(&config, &dest, export, &state, false)
                .verdict
                .kind()
        };
        assert_eq!(verdict_of("incremental"), VerdictKind::CompleteGone);
        assert_eq!(verdict_of("full"), VerdictKind::Complete);
    }

    /// The key range of each part the newest chunk run completed is read back; a task that wrote no part names none.
    #[test]
    fn the_chunk_part_ranges_are_those_of_the_newest_chunk_runs_completed_parts() {
        let state = StateStore::open_in_memory().unwrap();
        let scope = RunScope::new("orders", "pg://a/db");
        assert!(chunk_part_ranges(&state, scope).unwrap().is_empty());
        state
            .chunk_runs()
            .create_chunk_run("c1", "orders", "ph", 3)
            .unwrap();
        state
            .chunk_tasks()
            .insert_chunk_tasks("c1", &[(1, 10), (11, 20)])
            .unwrap();
        state
            .chunk_tasks()
            .complete_chunk_task("c1", 0, 10, Some("a.parquet"))
            .unwrap();
        state
            .chunk_tasks()
            .complete_chunk_task("c1", 1, 0, None)
            .unwrap();
        let expected = BTreeMap::from([(
            "a.parquet".to_string(),
            PartRange::Part {
                lo: Some("1".into()),
                hi: Some("10".into()),
            },
        )]);
        assert_eq!(chunk_part_ranges(&state, scope).unwrap(), expected);
    }
}

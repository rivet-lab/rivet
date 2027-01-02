//! `rivet repair` — targeted re-export of reconcile mismatches (Epic H).

use crate::error::codes;
use crate::pipeline::chunked;
use crate::pipeline::commit;
use crate::pipeline::finalize;
use crate::pipeline::incarnation;
use crate::pipeline::job;
use crate::pipeline::manifest_writer;
use crate::pipeline::open_columns;
use crate::pipeline::planning;
use crate::scalar::to_u32;
use anyhow::{Context as _, OrCode as _};
use std::collections::BTreeMap;
use std::path::Path;

use crate::config::Config;
use crate::error::Result;
use crate::manifest::{MANIFEST_FILENAME, ManifestPart, ManifestStatus, PartStatus, RunManifest};
use crate::plan::{
    ExtractionStrategy, ReconcileReport, RepairAction, RepairOutcome, RepairPlan, RepairReport,
    ResolvedRunPlan,
};
use crate::state::{REPAIR_MODE, StateStore};

use crate::pipeline::RunSummary;
use crate::pipeline::chunked::{ChunkSource, run_chunked_sequential};
use crate::pipeline::reconcile_cmd;
use crate::pipeline::single;

/// Output format for the repair plan / report.
pub enum RepairOutputFormat {
    /// Human-readable summary to stdout.
    Pretty,
    /// Pretty-printed JSON to the given path (or stdout if `None`).
    Json(Option<String>),
}

/// Source of the reconcile report used to derive the repair plan.
pub enum RepairReportSource {
    /// Read a reconcile report JSON from disk.
    File(String),
    /// Run reconcile in-process against the latest chunk run.
    Auto,
}

pub fn run_repair_command(
    assembly: crate::pipeline::Assembly,
    config_path: &str,
    export_name: &str,
    params: Option<&BTreeMap<String, String>>,
    report_source: RepairReportSource,
    execute: bool,
    format: RepairOutputFormat,
) -> Result<()> {
    let engines = assembly.engines;
    let config = Config::load_with_params(config_path, params)?;
    let config_dir = Path::new(config_path)
        .parent()
        .unwrap_or_else(|| Path::new("."));

    let export = &crate::pipeline::run_set::RunSet::one(&config, export_name)?;

    let mut plan = planning::build_plan_coded(engines, &config, export, config_dir, params)?;
    if !matches!(plan.strategy, ExtractionStrategy::Chunked(_)) {
        crate::rivet_bail!(
            crate::error::codes::CLI_OPTION_UNSUPPORTED,
            "repair: '{}' mode — only chunked exports are supported in v1 (Epic H)",
            plan.strategy.mode_label()
        );
    }

    let reads_the_source = execute || matches!(report_source, RepairReportSource::Auto);
    if reads_the_source {
        plan = incarnation::bound_to_source(engines, &plan)?.unwrap_or(plan);
    }
    let state_path = config_dir.join(".rivet_state.db");
    let state = StateStore::open(state_path.to_str().unwrap_or(".rivet_state.db"))?;

    reconcile_cmd::latest_chunk_run_under_this_plan(&plan, &state, "repair", config_path)?;
    if execute {
        finalize::mark_unmarked_runs(&state, &plan, export_name).stop()?;
    }
    let reconcile_report =
        load_or_build_reconcile(engines, &plan, &state, report_source, config_path)?;
    let repair_plan = RepairPlan::from_reconcile(&reconcile_report);

    if !execute {
        if !repair_plan.is_empty() {
            let dest = crate::destination::create_destination(&plan.destination)?;
            require_finished_export(&plan, &state, config_path, &*dest)?;
        }
        emit_plan(&repair_plan, &format)?;
        return Ok(());
    }

    if repair_plan.is_empty() {
        println!(
            "repair: nothing to repair for '{}' (reconcile report is clean)",
            export_name
        );
        return Ok(());
    }

    let (report, every_chunk) =
        execute_repair(assembly, &mut plan, &state, repair_plan, config_path)?;
    emit_report(&report, &format)?;
    if seeded!("repair-of-a-failed-chunk-exits-0", true, false) {
        return Ok(());
    }
    every_chunk.with_context(|| {
        format!(
            "repair: {} of {} chunks of '{export_name}' could not be exported again and are still owed: repair again without `--report`, or from a new `rivet reconcile` report; the first error",
            report.summary.failed, report.summary.planned
        )
    })
}

/// Refuse an export whose latest chunk run is unfinished (as a plain run does), then one whose prefix has no manifest.
fn require_finished_export(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    config_path: &str,
    dest: &dyn crate::destination::Destination,
) -> Result<()> {
    if let Some((run_id, _)) = state.progress().claim(plan.progress_key())?.chunk_run()? {
        return Err(chunked::chunk_run_unfinished(
            &plan.export_name,
            &run_id,
            config_path,
            false,
        ));
    }
    require_destination_manifest(dest)
}

/// Refuse when the destination prefix holds no `manifest.json`, before any chunk is re-exported or part written.
fn require_destination_manifest(dest: &dyn crate::destination::Destination) -> Result<()> {
    if dest.head(MANIFEST_FILENAME)?.is_none() {
        crate::rivet_bail!(
            crate::error::codes::DEST_MANIFEST_MISSING,
            "no manifest.json at the destination prefix — repair re-exports chunks and records \
             them in the manifest, so the destination must hold the manifest of a \
             finished export (run the export again to write it); nothing was written"
        );
    }
    Ok(())
}

fn load_or_build_reconcile(
    engines: crate::source::engine_interface::Engines,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    source: RepairReportSource,
    config_path: &str,
) -> Result<ReconcileReport> {
    match source {
        RepairReportSource::File(path) => {
            let raw = std::fs::read_to_string(&path).map_err(|e| {
                crate::error::coded(
                    crate::error::codes::CLI_INPUT_UNREADABLE,
                    format!("cannot read reconcile report '{}': {}", path, e),
                )
            })?;
            let r: ReconcileReport = serde_json::from_str(&raw).map_err(|e| {
                crate::error::coded(
                    crate::error::codes::CLI_REPORT_INVALID,
                    format!("invalid reconcile report '{}': {}", path, e),
                )
            })?;
            if r.export_name != plan.export_name {
                crate::rivet_bail!(
                    crate::error::codes::CLI_REPORT_INVALID,
                    "repair: reconcile report is for export '{}' but config targets '{}'",
                    r.export_name,
                    plan.export_name
                );
            }
            Ok(r)
        }
        RepairReportSource::Auto => {
            reconcile_cmd::reconcile_chunked_fresh(engines, plan, state, config_path)
        }
    }
}

/// Rename the `parts` a repair wrote, so that each carries the index of the chunk it stands for; a file that keeps its name is durable all the same.
fn carry_chunk_index(
    dest: &dyn crate::destination::Destination,
    parts: &mut [ManifestPart],
    chunk_index: i64,
) {
    for p in parts {
        let Some(renamed) = relabel_repair_chunk_index(&p.path, chunk_index) else {
            continue;
        };
        match dest.r#move(&p.path, &renamed) {
            Ok(()) => p.path = renamed,
            Err(e) => log::warn!(
                "repair: chunk {} re-exported but could not rename \
                 '{}' → '{}' to carry the original chunk index \
                 (the file is durable under its chunk0 name): {:#}",
                chunk_index,
                p.path,
                renamed,
                e
            ),
        }
    }
}

/// Export the chunks of `repair_plan` again and record them: the report, and the first error of a chunk that failed while the others were repaired.
pub fn execute_repair(
    assembly: crate::pipeline::Assembly,
    plan: &mut ResolvedRunPlan,
    state: &StateStore,
    repair_plan: RepairPlan,
    config_path: &str,
) -> Result<(RepairReport, Result<()>)> {
    let engines = assembly.engines;
    let _run_lease = if seeded!("repair-rewrites-chunks-beside-a-live-run", false, true) {
        Some(chunked::claim_export_progress(
            state,
            &plan.export_name,
            &plan.source.state_key(),
            "repair its chunks",
        )?)
    } else {
        None
    };
    state
        .metrics()
        .interrupt_open_rows(&plan.export_name, &plan.source.state_key())?;
    let run_id = state
        .progress()
        .claim(plan.progress_key())?
        .latest_chunk_run()?;

    let dest = crate::destination::create_destination(&plan.destination)?;
    require_finished_export(plan, state, config_path, &*dest)?;

    let mut src = engines.create_source(&plan.source)?;
    let mut results = Vec::with_capacity(repair_plan.actions.len());
    let mut every_chunk = Ok(());
    job::metrics::recorded(state, plan, REPAIR_MODE, |summary| {
        let repaired = export_chunks_again(
            (plan, state, &*dest),
            (assembly, &mut src),
            &repair_plan.actions,
            summary,
            (&mut results, &mut every_chunk),
        )?;
        if repaired.is_empty() {
            if let Some((_, RepairOutcome::Skipped { reason })) = results.last()
                && summary.error_message.is_none()
            {
                summary.status = "skipped".into();
                summary.skip_reason = Some(reason.clone());
            }
            return Ok(());
        }
        crate::test_hook::maybe_panic_at("repair_after_parts");
        settle_repair(
            plan,
            state,
            &repaired,
            run_id.as_deref(),
            &summary.ledger.integrity,
        )
    })?;

    let report = RepairReport::new(
        repair_plan,
        format!("repair-{}", chrono::Utc::now().format("%Y%m%dT%H%M%S")),
        results,
    );
    Ok((report, every_chunk))
}

/// The parts of one chunk a repair exported again, under the index of that chunk.
type RepairedChunk = (i64, Vec<ManifestPart>);

/// Export the chunk range of every action again; `results` takes how each ended, `every_chunk` and `summary` the first error.
fn export_chunks_again(
    (plan, state, dest): (
        &ResolvedRunPlan,
        &StateStore,
        &dyn crate::destination::Destination,
    ),
    (assembly, src): (
        crate::pipeline::Assembly,
        &mut Box<dyn crate::source::Source>,
    ),
    actions: &[RepairAction],
    summary: &mut RunSummary,
    (results, every_chunk): (&mut Vec<(RepairAction, RepairOutcome)>, &mut Result<()>),
) -> Result<Vec<RepairedChunk>> {
    let mut repaired = Vec::new();
    for a in actions {
        let (Ok(start), Ok(end)) = (a.start_key.parse::<i64>(), a.end_key.parse::<i64>()) else {
            let reason = format!("unparseable chunk keys [{}..{}]", a.start_key, a.end_key);
            results.push((a.clone(), RepairOutcome::Skipped { reason }));
            continue;
        };

        let parts_before = summary.manifest_parts.len();
        let outcome = run_chunked_sequential(
            single::Reader {
                assembly,
                src,
                types: open_columns::TypesFrom::Question,
            },
            plan,
            summary,
            Some(state),
            ChunkSource::Precomputed(vec![(start, end)]),
        );
        if let Err(e) = outcome {
            let error = crate::redact::redact_error(&e);
            results.push((a.clone(), RepairOutcome::Failed { error }));
            if every_chunk.is_ok() {
                summary.status = "failed".into();
                summary.stopped_by(&e);
                *every_chunk = Err(e);
            }
            continue;
        }
        let mut parts = summary
            .manifest_parts
            .get(parts_before..)
            .ok_or_else(|| missing_part(parts_before, summary.manifest_parts.len()))?
            .to_vec();
        carry_chunk_index(dest, &mut parts, a.chunk_index);
        let rows_written = parts.iter().map(|part| part.rows).sum();
        repaired.push((a.chunk_index, parts));
        results.push((a.clone(), RepairOutcome::Executed { rows_written }));
    }
    Ok(repaired)
}

/// Record the repair in the manifest and only then in the chunk state, so a repair the manifest does not name is still owed.
fn settle_repair(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    repaired: &[(i64, Vec<ManifestPart>)],
    chunk_run_id: Option<&str>,
    integrity: &crate::pipeline::commit::Integrity,
) -> Result<()> {
    let recorded = finish_repair_manifest(
        &plan.destination,
        repaired,
        chunk_run_id,
        &integrity.column_checksums,
        integrity.checksum_key_column.as_deref(),
    );
    crate::test_hook::maybe_panic_at("repair_after_manifest");
    if crate::pipeline::manifest_writer::landed(&recorded)
        || seeded!(
            "repair-completes-a-chunk-the-manifest-does-not-name",
            true,
            false
        )
    {
        complete_repaired_chunks(state, chunk_run_id, &plan.export_name, repaired);
    }
    recorded.inspect_err(|e| {
        crate::pipeline::finalize::note_an_unmarked_prefix(state, &plan.destination, e)
    })
}

/// Record the repaired chunks as done with the rows their new parts hold, which is what `reconcile` compares with the source.
fn complete_repaired_chunks(
    state: &StateStore,
    chunk_run_id: Option<&str>,
    export: &str,
    repaired: &[(i64, Vec<ManifestPart>)],
) {
    for (chunk, parts) in repaired {
        let Some(rid) = chunk_run_id else {
            log::warn!(
                "repair: chunk {chunk} re-exported but no chunk run is recorded for export \
                 '{export}' — chunk_task could not be updated; reconcile will not converge"
            );
            continue;
        };
        let rows = parts.iter().map(|p| p.rows).sum();
        let file_name = parts.last().map(|p| p.path.as_str());
        if let Err(e) = state
            .chunk_tasks()
            .complete_chunk_task(rid, *chunk, rows, file_name)
        {
            log::warn!(
                "repair: chunk {chunk} re-exported but chunk_task update failed — \
                 reconcile will still report the old mismatch: {e:#}"
            );
        }
    }
}

/// Record the repair parts in the manifest; a failure is a coded error, never a reported success.
fn finish_repair_manifest(
    destination: &crate::config::DestinationConfig,
    repaired: &[(i64, Vec<ManifestPart>)],
    chunk_run_id: Option<&str>,
    repair_checksums: &BTreeMap<String, u64>,
    repair_key: Option<&str>,
) -> Result<()> {
    record_repair_parts_in_manifest(
        destination,
        repaired,
        chunk_run_id,
        repair_checksums,
        repair_key,
    )
    .map_err(|e| match manifest_writer::is_unmarked_stop(&e) {
        true => e,
        false => manifest_update_failure(e, repaired.len()),
    })
}

/// The coded error for a failed manifest update: a non-retryable inner code is kept, any other failure becomes DEST_MANIFEST_NOT_WRITTEN, so it never exits 2.
fn manifest_update_failure(e: anyhow::Error, chunks: usize) -> anyhow::Error {
    let message = format!(
        "repair: {chunks} chunk(s) were re-exported and their parts are durable at the \
         destination, but manifest.json could not be updated, so they are untracked and the \
         chunks still count as not repaired: once the cause below is gone, run `rivet repair \
         --execute` again: {e:#}"
    );
    let coded = |code| {
        anyhow::Error::new(
            crate::error::CodedError::new(code, message.clone())
                .over(crate::error::retry::RetryClass::Permanent),
        )
    };
    let kept =
        coded(crate::error::code_of(&e).unwrap_or(crate::error::codes::DEST_MANIFEST_NOT_WRITTEN));
    if crate::error::classify_exit(&kept) == crate::error::ExitClass::Retryable.code() {
        return coded(crate::error::codes::DEST_MANIFEST_NOT_WRITTEN);
    }
    kept
}

/// Mark the parts of `manifest` at `superseded` as replaced, append `new` as committed under ids of their own, and count again.
pub(super) fn replace_parts(
    manifest: &mut RunManifest,
    superseded: &[usize],
    new: &[ManifestPart],
) -> Result<()> {
    for &i in superseded {
        let held = manifest.parts.len();
        let part = manifest.parts.get_mut(i);
        part.ok_or_else(|| missing_part(i, held))?.status = PartStatus::Superseded;
    }

    let unusable = |why: crate::manifest::ManifestInconsistency| {
        crate::error::coded(
            crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
            format!("destination manifest.json cannot take the repaired parts: {why}"),
        )
    };
    let last_id = manifest.parts.iter().map(|p| p.part_id).max().unwrap_or(0);
    let next_id = crate::manifest::part_id_after(last_id).map_err(unusable)?;
    for (part_id, p) in (next_id..).zip(new) {
        manifest.parts.push(ManifestPart {
            part_id,
            path: p.path.clone(),
            rows: p.rows,
            size_bytes: p.size_bytes,
            content_fingerprint: p.content_fingerprint.clone(),
            content_md5: p.content_md5.clone(),
            status: PartStatus::Committed,
        });
    }

    manifest.row_count = manifest.committed_rows().map_err(unusable)?;
    let part_count = to_u32(manifest.committed_part_count());
    manifest.part_count = part_count;
    Ok(())
}

/// Read the destination `manifest.json`, mark each repaired chunk's original parts `Superseded`, append the repair-written parts as committed, and rewrite it.
fn record_repair_parts_in_manifest(
    destination: &crate::config::DestinationConfig,
    repaired: &[(i64, Vec<ManifestPart>)],
    chunk_run_id: Option<&str>,
    repair_checksums: &BTreeMap<String, u64>,
    repair_key: Option<&str>,
) -> Result<()> {
    let dest = crate::destination::create_destination(destination)?;

    let raw = match dest.head(MANIFEST_FILENAME)? {
        Some(_) => crate::pipeline::validate_manifest::read_capped(
            &*dest,
            MANIFEST_FILENAME,
            crate::pipeline::validate_manifest::MANIFEST_MAX_BYTES,
        )?,
        None => crate::rivet_bail!(
            crate::error::codes::DEST_MANIFEST_MISSING,
            "no manifest.json at the destination prefix — cannot record repair parts \
             (was the original export finalized?)"
        ),
    };
    let mut manifest: RunManifest = serde_json::from_slice(&raw).map_err(|e| {
        crate::error::coded(
            crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
            format!("destination manifest.json is unparseable: {e}"),
        )
    })?;

    let superseded = superseded_parts(&manifest, repaired, chunk_run_id);
    let removed = superseded_checksums(&*dest, &manifest, &superseded);
    let new: Vec<ManifestPart> = repaired.iter().flat_map(|(_, p)| p).cloned().collect();
    replace_parts(&mut manifest, &superseded, &new)?;
    manifest.finished_at = chrono::Utc::now().to_rfc3339();
    fold_repair_checksums(
        &mut manifest,
        repair_checksums,
        repair_key,
        removed.as_ref(),
    );

    clear_a_settled_reconcile_failure(&mut manifest);
    crate::pipeline::manifest_writer::write_manifest(&*dest, &manifest)?.stop()?;
    Ok(())
}

/// Turn a run failed by `--reconcile` into a success once its committed rows equal the count it failed on; only a run that read every row holds a count.
fn clear_a_settled_reconcile_failure(manifest: &mut RunManifest) {
    let counted = manifest
        .source
        .extraction
        .as_ref()
        .and_then(|x| x.source_row_count);
    match (manifest.status, counted) {
        (ManifestStatus::Failed, Some(count)) if count == manifest.row_count => {
            manifest.status = ManifestStatus::Success;
        }
        (ManifestStatus::Failed, _) => log::warn!(
            "repair: run {} stays recorded failed, so `rivet load` does not read it: {} rows are committed and its \
             `--reconcile` counted {}; run the export again",
            manifest.run_id,
            manifest.row_count,
            counted.map_or_else(|| "nothing".to_string(), |c| c.to_string())
        ),
        (ManifestStatus::Success | ManifestStatus::Interrupted | ManifestStatus::Running, _) => {}
    }
}

/// Indexes of the committed manifest parts the repaired chunks replace.
fn superseded_parts(
    manifest: &RunManifest,
    repaired: &[(i64, Vec<ManifestPart>)],
    chunk_run_id: Option<&str>,
) -> Vec<usize> {
    let additive = |why: &str| {
        log::warn!(
            "repair: {why} — keeping the original part(s) declared beside the repair part \
             (additive); a manifest reader will see the chunk's unchanged rows twice"
        )
    };
    if chunk_run_id != Some(manifest.run_id.as_str()) {
        additive(&format!(
            "the destination manifest is run '{}', not the repaired chunk run {chunk_run_id:?}",
            manifest.run_id
        ));
        return Vec::new();
    }
    let own_prefix = format!("{}_", manifest.export_name);
    let chunk_of = |path: &str| -> Option<i64> {
        let base = path.rsplit('/').next().unwrap_or(path);
        base.strip_prefix(&own_prefix)?;
        commit::chunk_index_of(base)?.parse().ok()
    };
    let committed = || {
        manifest
            .parts
            .iter()
            .enumerate()
            .filter(|(_, p)| p.status == PartStatus::Committed)
    };
    if let Some((_, p)) = committed().find(|(_, p)| chunk_of(&p.path).is_none()) {
        additive(&format!(
            "committed part '{}' carries no chunk index of export '{}'",
            p.path, manifest.export_name
        ));
        return Vec::new();
    }
    let mut chunks = std::collections::BTreeSet::new();
    for (chunk, parts) in repaired {
        match parts.iter().find(|p| chunk_of(&p.path) != Some(*chunk)) {
            Some(p) => additive(&format!(
                "repair part '{}' is not named for chunk {chunk}",
                p.path
            )),
            None => {
                chunks.insert(*chunk);
            }
        }
    }
    committed()
        .filter(|(_, p)| chunk_of(&p.path).is_some_and(|c| chunks.contains(&c)))
        .map(|(i, _)| i)
        .collect()
}

/// The refusal of a repair that points at the part `at` of a list of `held`.
fn missing_part(at: usize, held: usize) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::INTERNAL_RUN_INVARIANT,
        format!("repair: part {at} is not among the {held} parts held"),
    )
}

/// The superseded parts' Form-B contribution, re-read with the manifest's own render and key.
fn superseded_checksums(
    dest: &dyn crate::destination::Destination,
    manifest: &RunManifest,
    superseded: &[usize],
) -> Option<BTreeMap<String, u64>> {
    if superseded.is_empty() || manifest.column_checksums.is_none() {
        return Some(Default::default());
    }
    let mut tmps = Vec::with_capacity(superseded.len());
    for &i in superseded {
        let path = &manifest.parts.get(i)?.path;
        let written = dest.read(path).and_then(|body| {
            crate::destination::ScratchFile::holding(&body).or_code(&codes::RUN_PART_NOT_WRITTEN)
        });
        match written {
            Ok(tmp) => tmps.push(tmp),
            Err(e) => {
                log::warn!("repair: cannot re-read superseded part '{path}': {e:#}");
                return None;
            }
        }
    }
    let paths: Vec<std::path::PathBuf> = tmps.iter().map(|t| t.path().to_path_buf()).collect();
    let fold =
        crate::source::value_checksum::Fold::from_render_id(manifest.checksum_render.as_deref());
    match crate::source::value_checksum::reread_column_checksums(
        &paths,
        manifest.checksum_key_column.as_deref(),
        fold,
    ) {
        Ok(Ok(sums)) => Some(sums),
        Ok(Err(detail)) => {
            log::warn!("repair: {detail}");
            None
        }
        Err(e) => {
            log::warn!("repair: cannot re-read the superseded parts: {e:#}");
            None
        }
    }
}

/// Fold the repair parts' Form-B checksums into the manifest, or drop the record when it cannot cover them truthfully.
fn fold_repair_checksums(
    manifest: &mut RunManifest,
    repair: &BTreeMap<String, u64>,
    repair_key: Option<&str>,
    superseded: Option<&BTreeMap<String, u64>>,
) {
    let Some(recorded) = manifest.column_checksums.as_mut() else {
        return;
    };
    let foldable = manifest.checksum_render.as_deref()
        == Some(crate::source::value_checksum::CHECKSUM_RENDER_ID)
        && manifest.checksum_key_column.as_deref() == repair_key
        && recorded.len() == repair.len()
        && recorded
            .iter()
            .all(|c| repair.contains_key(&c.name) && c.checksum.parse::<u64>().is_ok())
        && superseded
            .is_some_and(|s| s.is_empty() || recorded.iter().all(|c| s.contains_key(&c.name)));
    if !foldable {
        log::warn!(
            "repair: the manifest's value checksums cannot be extended to cover the repaired \
             parts (different fold, key column or column set, or a superseded part could not \
             be re-read) — dropping them; `validate --depth full` will skip the value re-read \
             for this prefix"
        );
        manifest.column_checksums = None;
        manifest.checksum_render = None;
        manifest.checksum_key_column = None;
        return;
    }
    for c in recorded.iter_mut() {
        let sum = c
            .checksum
            .parse::<u64>()
            .unwrap_or(0)
            .wrapping_add(repair[&c.name])
            .wrapping_sub(
                superseded
                    .and_then(|s| s.get(&c.name))
                    .copied()
                    .unwrap_or(0),
            );
        c.checksum = sum.to_string();
    }
}

/// Rewrite a repair-written part filename so it carries the ORIGINAL chunk index (L15).
fn relabel_repair_chunk_index(path: &str, original_chunk_index: i64) -> Option<String> {
    if original_chunk_index == 0 {
        return None;
    }
    let (head, tail) = path.rsplit_once("_chunk0_")?;
    Some(format!("{head}_chunk{original_chunk_index}_{tail}"))
}

fn emit_plan(plan: &RepairPlan, format: &RepairOutputFormat) -> Result<()> {
    match format {
        RepairOutputFormat::Pretty => print!("{}", plan_text(plan)),
        RepairOutputFormat::Json(None) => println!("{}", plan.to_json_pretty()?),
        RepairOutputFormat::Json(Some(path)) => {
            crate::private_file::write(std::path::Path::new(path), plan.to_json_pretty()?)
                .map_err(|e| {
                    crate::error::coded(
                        crate::error::codes::CLI_OUTPUT_UNWRITABLE,
                        format!("cannot write repair plan '{}': {}", path, e),
                    )
                })?;
            println!("Repair plan written to: {}", path);
        }
    }
    Ok(())
}

fn emit_report(report: &RepairReport, format: &RepairOutputFormat) -> Result<()> {
    match format {
        RepairOutputFormat::Pretty => print_report_pretty(report),
        RepairOutputFormat::Json(None) => println!("{}", report.to_json_pretty()?),
        RepairOutputFormat::Json(Some(path)) => {
            crate::private_file::write(std::path::Path::new(path), report.to_json_pretty()?)
                .map_err(|e| {
                    crate::error::coded(
                        crate::error::codes::CLI_OUTPUT_UNWRITABLE,
                        format!("cannot write repair report '{}': {}", path, e),
                    )
                })?;
            println!("Repair report written to: {}", path);
        }
    }
    Ok(())
}

/// A repair plan as text: the export, the reconcile run and each action or skipped range.
fn plan_text(plan: &RepairPlan) -> String {
    let mut out = format!(
        "\n  Export            : {}\n  Reconcile run     : {}\n  Actions           : {}\n",
        crate::redact::one_line(&plan.export_name),
        crate::redact::one_line(&plan.reconcile_run_id),
        plan.actions.len()
    );
    for a in &plan.actions {
        out.push_str(&format!(
            "    • chunk {} [{}..{}] — {}\n",
            a.chunk_index, a.start_key, a.end_key, a.reason
        ));
    }
    if !plan.skipped.is_empty() {
        out.push_str("  Skipped           :\n");
        for s in &plan.skipped {
            out.push_str(&format!("    • {s}\n"));
        }
    }
    if plan.is_empty() && plan.skipped.is_empty() {
        out.push_str("  (nothing to repair)\n");
    }
    out.push('\n');
    out
}

fn print_report_pretty(report: &RepairReport) {
    println!();
    println!(
        "  Export       : {}",
        crate::redact::one_line(&report.plan.export_name)
    );
    println!(
        "  Repair run   : {}",
        crate::redact::one_line(&report.repair_run_id)
    );
    println!(
        "  Summary      : planned {} · executed {} · skipped {} · failed {} · rows {}",
        report.summary.planned,
        report.summary.executed,
        report.summary.skipped,
        report.summary.failed,
        report.summary.rows_written,
    );
    for (a, out) in &report.results {
        let tag = match out {
            RepairOutcome::Executed { rows_written } => format!("executed ({rows_written} rows)"),
            RepairOutcome::Skipped { reason } => format!("skipped ({reason})"),
            RepairOutcome::Failed { error } => format!("failed ({error})"),
        };
        println!(
            "    • chunk {} [{}..{}] — {tag}",
            a.chunk_index, a.start_key, a.end_key
        );
    }
    println!();
}

#[cfg(any(test, feature = "testkit"))]
/// Fixtures the repair tests share with the tests that grade a repair over the real engines.
pub mod test_support {
    use crate::error::Result;
    use crate::manifest::{MANIFEST_FILENAME, ManifestPart, PartStatus, RunManifest};
    use crate::pipeline::commit::chunk_part_filename;
    use crate::pipeline::repair_cmd::record_repair_parts_in_manifest;
    use crate::plan::{ExtractionStrategy, RepairAction, RepairPlan, ResolvedRunPlan};
    use crate::state::StateStore;
    use anyhow::OrCode as _;

    /// Write an `(id BIGINT, v TEXT)` parquet part at `dir/name` and return its write-side keyed checksums.
    pub fn write_part(
        dir: &std::path::Path,
        name: &str,
        ids: std::ops::RangeInclusive<i64>,
    ) -> Result<Vec<u64>> {
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Utf8, false),
        ]));
        let ids: Vec<i64> = ids.collect();
        let vs: Vec<String> = ids.iter().map(|i| format!("v{i}")).collect();
        let batch = arrow::array::RecordBatch::try_new(
            schema.clone(),
            vec![
                std::sync::Arc::new(Int64Array::from(ids)),
                std::sync::Arc::new(StringArray::from(vs)),
            ],
        )
        .or_code(&crate::error::codes::INTERNAL_TYPE_BUILDER)?;
        let f = std::fs::File::create(dir.join(name)).map_err(anyhow::Error::uncoded)?;
        let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, None)
            .map_err(anyhow::Error::uncoded)?;
        w.write(&batch).map_err(anyhow::Error::uncoded)?;
        w.close().map_err(anyhow::Error::uncoded)?;
        Ok(crate::source::value_checksum::arrow_batch_checksums_keyed(
            &batch, 0,
        ))
    }

    pub fn sum(parts: &[&Vec<u64>]) -> Vec<String> {
        (0..2)
            .map(|c| {
                parts
                    .iter()
                    .fold(0u64, |a, p| {
                        a.wrapping_add(p.get(c).copied().unwrap_or_default())
                    })
                    .to_string()
            })
            .collect()
    }

    pub fn mpart(id: u32, path: &str, rows: i64) -> ManifestPart {
        ManifestPart {
            part_id: id,
            path: path.into(),
            rows,
            size_bytes: 1,
            content_fingerprint: "xxh3:0000000000000000".into(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }
    }

    /// A finalized chunked run of `orders` (run `r1`): chunk 0 = ids 1..=3, chunk 1 = ids 4..=5 (id 6 missing).
    pub struct Fixture {
        pub dir: tempfile::TempDir,
        pub chunk0: String,
        pub chunk1: String,
        pub sums0: Vec<u64>,
    }

    pub fn fixture() -> Result<Fixture> {
        use crate::source::value_checksum::CHECKSUM_RENDER_ID;
        let dir = tempfile::tempdir().map_err(anyhow::Error::uncoded)?;
        let exp = dir.path().join("exp");
        std::fs::create_dir_all(&exp).map_err(anyhow::Error::uncoded)?;
        let chunk0 = chunk_part_filename(0, "orders", 0, "parquet");
        let chunk1 = chunk_part_filename(0, "orders", 1, "parquet");
        let sums0 = write_part(&exp, &chunk0, 1..=3)?;
        let sums1 = write_part(&exp, &chunk1, 4..=5)?;
        let m = RunManifest {
            export_name: "orders".into(),
            export_family: "orders".into(),
            mode: "chunked".into(),
            column_checksums: Some(
                ["id", "v"]
                    .iter()
                    .zip(sum(&[&sums0, &sums1]))
                    .map(|(n, c)| crate::manifest::ColumnChecksum {
                        name: (*n).into(),
                        checksum: c,
                    })
                    .collect(),
            ),
            checksum_render: Some(CHECKSUM_RENDER_ID.into()),
            checksum_key_column: Some("id".into()),
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
            ..RunManifest::for_test("r1", &[(&chunk0, 3), (&chunk1, 2)])
        };
        crate::pipeline::manifest_writer::write_manifest(
            &*crate::destination::create_destination(&dest_cfg(&exp))?,
            &m,
        )?;
        Ok(Fixture {
            dir,
            chunk0,
            chunk1,
            sums0,
        })
    }

    pub fn dest_cfg(exp: &std::path::Path) -> crate::config::DestinationConfig {
        crate::config::DestinationConfig {
            path: Some(exp.to_string_lossy().into_owned()),
            ..Default::default()
        }
    }

    impl Fixture {
        pub fn exp(&self) -> std::path::PathBuf {
            self.dir.path().join("exp")
        }
        /// Write the repair part of chunk 1 (ids 4..=6) and record it; returns (its name, its checksums).
        pub fn repair(&self, run: &str, name: Option<String>) -> Result<(String, Vec<u64>)> {
            let name = name.unwrap_or_else(|| chunk_part_filename(0, "orders", 1, "parquet"));
            let sums = write_part(&self.exp(), &name, 4..=6)?;
            let names = ["id", "v"].map(str::to_string);
            let repair = names.into_iter().zip(sums.iter().copied()).collect();
            record_repair_parts_in_manifest(
                &dest_cfg(&self.exp()),
                &[(1, vec![mpart(0, &name, 3)])],
                Some(run),
                &repair,
                Some("id"),
            )?;
            Ok((name, sums))
        }
        pub fn manifest(&self) -> Result<RunManifest> {
            serde_json::from_slice(
                &std::fs::read(self.exp().join(MANIFEST_FILENAME))
                    .map_err(anyhow::Error::uncoded)?,
            )
            .or_code(&crate::error::codes::INTERNAL_RUN_INVARIANT)
        }
        pub fn status_of(&self, path: &str) -> Result<PartStatus> {
            self.manifest()?
                .parts
                .iter()
                .find(|p| p.path == path)
                .map(|p| p.status)
                .ok_or_else(|| test_anyhow!("no part {path} in the manifest"))
        }
    }

    /// The test plan with its destination at `prefix` and a state store whose export has a chunk run, finished or not.
    pub fn repair_setup(
        dir: &std::path::Path,
        finished: bool,
    ) -> Result<(ResolvedRunPlan, StateStore, std::path::PathBuf)> {
        let prefix = dir.join("prefix");
        std::fs::create_dir_all(&prefix).map_err(anyhow::Error::uncoded)?;
        let state = StateStore::open_at_path(&dir.join("state.db"))?;
        let mut plan = crate::plan::test_support::test_plan();
        plan.destination = dest_cfg(&prefix);
        plan.strategy = ExtractionStrategy::Chunked(crate::plan::ChunkedPlan {
            column: "id".into(),
            chunk_size: 10,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            checkpoint: true,
            max_attempts: 1,
        });
        state
            .chunk_runs()
            .open_chunk_run(&plan.progress_key(), "run2", "h", 1, &[(1, 10)])?;
        if finished {
            state.chunk_runs().finalize_chunk_run_completed("run2")?;
        }
        Ok((plan, state, prefix))
    }

    pub fn one_action(plan: &ResolvedRunPlan, start: &str) -> RepairPlan {
        RepairPlan {
            rivet_version: String::new(),
            export_name: plan.export_name.clone(),
            reconcile_run_id: String::new(),
            strategy: "chunked".into(),
            actions: vec![RepairAction {
                chunk_index: 0,
                start_key: start.into(),
                end_key: "10".into(),
                reason: String::new(),
            }],
            skipped: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::manifest::{
        MANIFEST_FILENAME, ManifestPart, ManifestStatus, PartStatus, RunManifest,
    };
    use crate::pipeline::chunked;
    use crate::pipeline::commit::chunk_part_filename;
    use crate::pipeline::repair_cmd::emit_plan;
    use crate::pipeline::repair_cmd::plan_text;
    use crate::pipeline::repair_cmd::test_support::*;
    use crate::pipeline::repair_cmd::{
        RepairOutputFormat, RepairReportSource, clear_a_settled_reconcile_failure, execute_repair,
        finish_repair_manifest, fold_repair_checksums, load_or_build_reconcile,
        manifest_update_failure, record_repair_parts_in_manifest, relabel_repair_chunk_index,
        require_destination_manifest, require_finished_export, run_repair_command, settle_repair,
        superseded_parts,
    };
    use crate::plan::{PartitionKind, PartitionResult, ReconcileReport, RepairPlan};
    use crate::state::StateStore;
    use std::collections::BTreeMap;

    #[test]
    fn a_plan_that_cannot_be_written_is_refused_by_code() {
        let plan = one_action(&crate::plan::test_support::test_plan(), "1");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let err = emit_plan(&plan, &RepairOutputFormat::Json(Some(path))).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_OUTPUT_UNWRITABLE", 1);
    }

    #[test]
    fn a_plan_is_shown_with_what_it_repairs_and_skips() {
        let mut plan = one_action(&crate::plan::test_support::test_plan(), "1");
        plan.export_name = "a\nb".into();
        plan.reconcile_run_id = "a\nb_1".into();
        let head = |n| {
            format!(
                "\n  Export            : a\\nb\n  Reconcile run     : a\\nb_1\n  Actions           : {n}\n"
            )
        };
        let action = "    • chunk 0 [1..10] — \n";
        assert_eq!(plan_text(&plan), format!("{}{action}\n", head(1)));
        plan.skipped = vec!["p1".into()];
        let skipped = "  Skipped           :\n    • p1\n";
        assert_eq!(plan_text(&plan), format!("{}{action}{skipped}\n", head(1)));
        plan.actions.clear();
        assert_eq!(plan_text(&plan), format!("{}{skipped}\n", head(0)));
        plan.skipped.clear();
        assert_eq!(
            plan_text(&plan),
            format!("{}  (nothing to repair)\n\n", head(0))
        );
    }

    /// The command refuses an export the config does not name, before any report, source or state is opened.
    #[test]
    fn repair_of_an_unknown_export_is_refused_by_code() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        std::fs::write(
            &path,
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
             exports:\n\
             \x20 - name: orders\n    table: orders\n    mode: chunked\n    chunk_column: id\n\
             \x20   chunk_size: 10\n    chunk_checkpoint: true\n    format: parquet\n\
             \x20   destination: { type: local, path: ./out/orders }\n",
        )
        .unwrap();
        let err = run_repair_command(
            crate::pipeline::TEST_ASSEMBLY,
            path.to_str().unwrap(),
            "absent",
            None,
            RepairReportSource::Auto,
            false,
            RepairOutputFormat::Pretty,
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_EXPORT_UNKNOWN", 1);
    }

    /// A repair is refused by code while a live run holds the export's lease, before it opens a source or reads the state.
    #[test]
    fn a_repair_beside_a_live_run_is_refused_before_it_touches_anything() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = dir.path().join("state.db");
        let (run, repair) = (
            StateStore::open_at_path(&db).unwrap(),
            StateStore::open_at_path(&db).unwrap(),
        );
        let mut plan = crate::plan::test_support::test_plan();
        let prefix = dir.path().join("prefix");
        std::fs::create_dir_all(&prefix).unwrap();
        plan.destination = dest_cfg(&prefix);
        let export = plan.export_name.clone();
        let actions = || RepairPlan {
            rivet_version: String::new(),
            export_name: export.clone(),
            reconcile_run_id: String::new(),
            strategy: "chunked".into(),
            actions: Vec::new(),
            skipped: Vec::new(),
        };
        let held = chunked::try_run_lease(&run, &export, &plan.source.state_key())
            .unwrap()
            .expect("the live run's lease");
        let err = execute_repair(
            crate::pipeline::TEST_ASSEMBLY,
            &mut plan,
            &repair,
            actions(),
            "",
        )
        .expect_err("refused beside the live run");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_RUN_IN_PROGRESS")
        );
        assert!(
            err.to_string().contains("cannot repair its chunks"),
            "{err:#}"
        );
        drop(held);
        let after = execute_repair(
            crate::pipeline::TEST_ASSEMBLY,
            &mut plan,
            &repair,
            actions(),
            "",
        );
        assert_ne!(
            after.err().as_ref().and_then(crate::error::error_code),
            Some("RIVET_STATE_RUN_IN_PROGRESS"),
            "the lease is free once the run ended"
        );
    }

    #[test]
    fn plan_from_auto_would_derive_actions_from_reconcile() {
        let partitions = vec![
            PartitionResult::classify(
                PartitionKind::Chunk,
                "chunk 0 [1..100]".into(),
                Some(100),
                Some(100),
            ),
            PartitionResult::classify(
                PartitionKind::Chunk,
                "chunk 1 [101..200]".into(),
                Some(100),
                Some(90),
            ),
        ];
        let r = ReconcileReport::new(
            "orders".into(),
            "rec-1".into(),
            "chunked".into(),
            partitions,
        );
        let plan = RepairPlan::from_reconcile(&r);
        assert_eq!(plan.actions.len(), 1);
        assert_eq!(plan.actions[0].chunk_index, 1);
    }

    #[test]
    fn relabel_repair_chunk_index_rewrites_chunk0_to_original() {
        let written = "orders_20260611_120000_chunk0_a1b2c3d4e5f6a7b8.parquet";
        let renamed = relabel_repair_chunk_index(written, 2)
            .expect("a non-zero chunk index must produce a renamed path");
        assert_eq!(
            renamed,
            "orders_20260611_120000_chunk2_a1b2c3d4e5f6a7b8.parquet"
        );
        assert!(!renamed.contains("_chunk0_"), "no chunk0 token survives");
    }

    #[test]
    fn relabel_repair_chunk_index_handles_rotated_part_suffix() {
        let written = "orders_20260611_120000_chunk0_a1b2c3d4e5f6a7b8_p1.parquet";
        let renamed = relabel_repair_chunk_index(written, 3).unwrap();
        assert_eq!(
            renamed,
            "orders_20260611_120000_chunk3_a1b2c3d4e5f6a7b8_p1.parquet"
        );
    }

    #[test]
    fn relabel_repair_chunk_index_is_noop_for_chunk_zero() {
        let written = "orders_20260611_120000_chunk0_a1b2c3d4e5f6a7b8.parquet";
        assert!(relabel_repair_chunk_index(written, 0).is_none());
    }

    #[test]
    fn relabel_repair_chunk_index_leaves_unexpected_shapes_untouched() {
        assert!(relabel_repair_chunk_index("orders_no_chunk_token.parquet", 5).is_none());
    }

    fn formb_manifest(render: Option<&str>, key: Option<&str>) -> RunManifest {
        serde_json::from_value(serde_json::json!({
            "manifest_version": crate::manifest::MANIFEST_VERSION,
            "run_id": "r", "export_name": "e", "mode": "chunked",
            "started_at": "t", "finished_at": "t", "status": "success",
            "source": {"engine": "postgres"},
            "destination": {"kind": "local", "uri": "/x"},
            "format": "parquet", "compression": "zstd", "schema_fingerprint": "f",
            "row_count": 0, "part_count": 0, "parts": [],
            "column_checksums": [{"name": "id", "checksum": u64::MAX.to_string()},
                                 {"name": "v", "checksum": "10"}],
            "checksum_render": render, "checksum_key_column": key,
        }))
        .unwrap()
    }

    #[test]
    fn repair_checksums_fold_by_wrapping_sum_into_a_v2_manifest() {
        use crate::source::value_checksum::CHECKSUM_RENDER_ID;
        let repair = [("id".to_string(), 2u64), ("v".to_string(), 5u64)].into();
        let mut m = formb_manifest(Some(CHECKSUM_RENDER_ID), Some("id"));
        fold_repair_checksums(&mut m, &repair, Some("id"), Some(&Default::default()));
        let got: Vec<(String, String)> = m
            .column_checksums
            .unwrap()
            .into_iter()
            .map(|c| (c.name, c.checksum))
            .collect();
        assert_eq!(
            got,
            vec![("id".into(), "1".into()), ("v".into(), "15".into())]
        );
        assert_eq!(m.checksum_render.as_deref(), Some(CHECKSUM_RENDER_ID));
    }

    #[test]
    fn repair_checksums_are_dropped_when_they_cannot_be_folded_truthfully() {
        use crate::source::value_checksum::CHECKSUM_RENDER_ID;
        let full = [("id".to_string(), 2u64), ("v".to_string(), 5u64)].into();
        let partial = [("id".to_string(), 2u64)].into();
        for (render, key, repair) in [
            (None, Some("id"), &full),
            (Some(CHECKSUM_RENDER_ID), None, &full),
            (Some(CHECKSUM_RENDER_ID), Some("id"), &partial),
        ] {
            let mut m = formb_manifest(render, key);
            fold_repair_checksums(&mut m, repair, Some("id"), Some(&Default::default()));
            assert!(
                m.column_checksums.is_none(),
                "{render:?} {key:?} {repair:?}"
            );
        }
    }

    /// Only a run failed by `--reconcile` whose rows now equal the count it failed on becomes a success.
    #[test]
    fn a_repair_clears_only_a_reconcile_failure_it_settled() {
        let after = |status: ManifestStatus, count: Option<i64>| {
            let mut m = formb_manifest(None, None);
            m.status = status;
            m.parts = vec![mpart(1, "a.parquet", 3), mpart(2, "b.parquet", 4)];
            m.row_count = 7;
            m.source.extraction = Some(crate::manifest::ExtractionMetadata {
                strategy: "chunked".into(),
                cursor_column: None,
                cursor_type: None,
                cursor_low: None,
                cursor_high: None,
                source_row_count: count,
                from_first_key: None,
            });
            clear_a_settled_reconcile_failure(&mut m);
            m.status
        };
        assert_eq!(
            after(ManifestStatus::Failed, Some(7)),
            ManifestStatus::Success
        );
        assert_eq!(
            after(ManifestStatus::Failed, Some(8)),
            ManifestStatus::Failed
        );
        assert_eq!(after(ManifestStatus::Failed, None), ManifestStatus::Failed);
        for kept in [
            ManifestStatus::Success,
            ManifestStatus::Interrupted,
            ManifestStatus::Running,
        ] {
            assert_eq!(after(kept, Some(7)), kept);
        }
    }

    /// A committed part of `rows` rows.
    fn orders_part(id: u32, rows: i64) -> ManifestPart {
        ManifestPart {
            part_id: id,
            path: format!("orders_{id}.parquet"),
            rows,
            size_bytes: 100,
            content_fingerprint: "xxh3:0000000000000000".into(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }
    }

    /// The manifest of a successful chunked run `run_id` that holds `parts`.
    fn orders_manifest(run_id: &str, parts: Vec<ManifestPart>) -> RunManifest {
        use crate::manifest::{MANIFEST_VERSION, ManifestDestination, ManifestSource};
        RunManifest {
            split_window: None,
            checksum_render: None,
            row_hash: None,
            manifest_version: MANIFEST_VERSION,
            run_id: run_id.into(),
            export_name: "public.orders".into(),
            export_family: String::new(),
            mode: "chunked".into(),
            started_at: "2026-07-22T12:00:00Z".into(),
            finished_at: "2026-07-22T12:00:10Z".into(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: Some("public".into()),
                table: Some("orders".into()),
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "local".into(),
                uri: "out".into(),
            },
            format: "parquet".into(),
            compression: "zstd".into(),
            schema_fingerprint: "xxh3:0123456789abcdef".into(),
            row_count: 0,
            part_count: 0,
            parts,
            column_checksums: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
        }
    }

    #[test]
    fn repair_updates_the_run_unique_manifest_copy_not_just_the_canonical() {
        use crate::config::{DestinationConfig, DestinationType};
        use crate::manifest::run_unique_manifest_name;

        let dir = tempfile::tempdir().unwrap();
        let dpath = dir.path().to_str().unwrap().to_string();
        let run_id = "orders_20260722T120000.000";
        let manifest = RunManifest {
            row_count: 20,
            part_count: 2,
            ..orders_manifest(run_id, vec![orders_part(1, 10), orders_part(2, 10)])
        };
        let bytes = serde_json::to_vec_pretty(&manifest).unwrap();
        std::fs::write(dir.path().join(MANIFEST_FILENAME), &bytes).unwrap();
        std::fs::write(dir.path().join(run_unique_manifest_name(run_id)), &bytes).unwrap();

        let dest_cfg = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(dpath),
            ..Default::default()
        };
        record_repair_parts_in_manifest(
            &dest_cfg,
            &[(3, vec![orders_part(8, 3), orders_part(9, 4)])],
            Some(run_id),
            &Default::default(),
            None,
        )
        .unwrap();

        let read = |name: String| -> RunManifest {
            serde_json::from_slice(&std::fs::read(dir.path().join(name)).unwrap()).unwrap()
        };
        let run_unique = read(run_unique_manifest_name(run_id));
        assert_eq!(
            run_unique
                .parts
                .iter()
                .map(|p| p.part_id)
                .collect::<Vec<_>>(),
            [1, 2, 3, 4],
            "the loader-authoritative run-unique copy must list the repair parts, numbered on from its own"
        );
        assert_eq!(
            run_unique.row_count, 27,
            "run-unique row_count must reflect the recovered rows (20 + 7)"
        );
        assert_eq!(read(MANIFEST_FILENAME.to_string()).parts.len(), 4);
    }

    /// A manifest with no id or no count left for the repaired part is refused, and stays as it was.
    #[test]
    fn a_repair_refuses_a_manifest_with_no_room_for_the_repaired_part() {
        use crate::config::{DestinationConfig, DestinationType};
        for held in [orders_part(u32::MAX, 10), orders_part(1, i64::MAX)] {
            let dir = tempfile::tempdir().unwrap();
            let at = dir.path().join(MANIFEST_FILENAME);
            let bytes = serde_json::to_vec_pretty(&orders_manifest("r1", vec![held])).unwrap();
            std::fs::write(&at, &bytes).unwrap();
            let dest = DestinationConfig {
                destination_type: DestinationType::Local,
                path: Some(dir.path().to_str().unwrap().to_string()),
                ..Default::default()
            };
            let repaired = [(3, vec![orders_part(8, 3)])];
            let err =
                record_repair_parts_in_manifest(&dest, &repaired, None, &Default::default(), None)
                    .unwrap_err();
            crate::error::assert_coded(&err, "RIVET_DEST_CONTROL_ARTIFACT_INVALID", 5);
            assert_eq!(std::fs::read(&at).unwrap(), bytes);
        }
    }

    #[test]
    fn repair_supersedes_the_chunks_original_part_and_keeps_its_file() {
        let f = fixture().unwrap();
        let (repair, repair_sums) = f.repair("r1", None).unwrap();
        let m = f.manifest().unwrap();
        assert_eq!(f.status_of(&f.chunk1).unwrap(), PartStatus::Superseded);
        assert_eq!(f.status_of(&f.chunk0).unwrap(), PartStatus::Committed);
        assert_eq!(f.status_of(&repair).unwrap(), PartStatus::Committed);
        assert_eq!(
            (m.row_count, m.part_count),
            (6, 2),
            "3 + 3, the replaced 2 gone"
        );
        assert!(
            f.exp().join(&f.chunk1).exists(),
            "RR5: the superseded file stays"
        );
        let got: Vec<String> = m
            .column_checksums
            .expect("the checksums can be recomputed truthfully, so they must survive")
            .into_iter()
            .map(|c| c.checksum)
            .collect();
        assert_eq!(
            got,
            sum(&[&f.sums0, &repair_sums]),
            "the manifest must attest exactly the committed parts, written-side"
        );
        let dest = crate::destination::create_destination(&dest_cfg(&f.exp())).unwrap();
        assert!(
            crate::pipeline::value_readback::validate_manifest_checksums(&*dest, "", &[])
                .unwrap()
                .faults
                .is_empty()
        );
    }

    #[test]
    fn repair_drops_the_checksums_when_a_superseded_part_cannot_be_reread() {
        let f = fixture().unwrap();
        std::fs::write(f.exp().join(&f.chunk1), b"not parquet").unwrap();
        f.repair("r1", None).unwrap();
        assert_eq!(f.status_of(&f.chunk1).unwrap(), PartStatus::Superseded);
        assert!(
            f.manifest().unwrap().column_checksums.is_none(),
            "never left stale"
        );
    }

    #[test]
    fn repair_stays_additive_when_the_mapping_is_ambiguous() {
        let f = fixture().unwrap();
        let (repair, _) = f.repair("r-other", None).unwrap();
        assert_eq!(f.status_of(&f.chunk1).unwrap(), PartStatus::Committed);
        assert_eq!(f.status_of(&repair).unwrap(), PartStatus::Committed);
        assert_eq!(f.manifest().unwrap().row_count, 8);

        let f = fixture().unwrap();
        f.repair("r1", Some(chunk_part_filename(0, "orders", 0, "parquet")))
            .unwrap();
        assert_eq!(f.status_of(&f.chunk1).unwrap(), PartStatus::Committed);
        assert_eq!(f.status_of(&f.chunk0).unwrap(), PartStatus::Committed);

        let m = RunManifest {
            export_name: "orders".into(),
            ..RunManifest::for_test(
                "r1",
                &[
                    (&chunk_part_filename(0, "orders", 1, "parquet"), 2),
                    ("orders_stray.parquet", 1),
                ],
            )
        };
        let repaired = [(
            1,
            vec![mpart(0, &chunk_part_filename(0, "orders", 1, "parquet"), 3)],
        )];
        assert!(superseded_parts(&m, &repaired, Some("r1")).is_empty());

        let m = RunManifest {
            export_name: "orders".into(),
            ..RunManifest::for_test("r1", &[(&chunk_part_filename(0, "items", 1, "parquet"), 2)])
        };
        assert!(superseded_parts(&m, &repaired, Some("r1")).is_empty());
    }

    #[test]
    fn a_superseded_part_is_neither_loaded_nor_kept_by_gc() {
        use crate::destination::gcs::GcsStore;
        use crate::load::reconcile::{fetch_manifests_keyed, gc_orphans, select_load_keys};

        let f = fixture().unwrap();
        let (repair, _) = f.repair("r1", None).unwrap();
        let store = GcsStore::open_fs(f.dir.path().to_str().unwrap()).unwrap();
        let keyed = fetch_manifests_keyed(&store, "gs://bucket/exp").unwrap();
        let all: Vec<String> = [&f.chunk0, &f.chunk1, &repair]
            .iter()
            .map(|n| format!("exp/{n}"))
            .collect();
        let mut want = vec![format!("exp/{}", f.chunk0), format!("exp/{repair}")];
        want.sort();
        assert_eq!(
            select_load_keys(&keyed, &all),
            want,
            "the load reads each row once"
        );

        gc_orphans(&store, "gs://bucket/exp", &keyed, true, &Default::default()).unwrap();
        assert!(f.exp().join(&f.chunk1).exists());
        let (removed, _) = gc_orphans(
            &store,
            "gs://bucket/exp",
            &keyed,
            false,
            &Default::default(),
        )
        .unwrap();
        assert_eq!(removed, 1);
        assert!(!f.exp().join(&f.chunk1).exists());
        assert!(f.exp().join(&f.chunk0).exists() && f.exp().join(&repair).exists());
    }

    #[test]
    fn validate_claims_a_superseded_part_instead_of_calling_it_untracked() {
        let f = fixture().unwrap();
        f.repair("r1", None).unwrap();
        let dest = crate::destination::create_destination(&dest_cfg(&f.exp())).unwrap();
        let rec = crate::pipeline::manifest_reconcile::reconcile_manifest_against_listing(
            crate::pipeline::TEST_ASSEMBLY.warehouses,
            &f.manifest().unwrap(),
            &dest.list_prefix("").unwrap(),
            "",
        );
        assert!(rec.untracked.is_empty(), "{:?}", rec.untracked);
        assert_eq!(
            rec.per_part.len(),
            2,
            "no presence verdict for the superseded part"
        );
    }

    #[test]
    fn a_missing_or_invalid_report_and_a_prefix_without_a_manifest_are_refused_by_code() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let plan = crate::plan::test_support::test_plan();
        let missing = dir.path().join("absent.json").to_str().unwrap().to_string();
        let err = load_or_build_reconcile(
            crate::pipeline::TEST_ENGINES,
            &plan,
            &state,
            RepairReportSource::File(missing),
            "rivet.yaml",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_INPUT_UNREADABLE", 1);
        let garbage = dir.path().join("garbage.json");
        std::fs::write(&garbage, b"not json").unwrap();
        let err = load_or_build_reconcile(
            crate::pipeline::TEST_ENGINES,
            &plan,
            &state,
            RepairReportSource::File(garbage.to_str().unwrap().to_string()),
            "rivet.yaml",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_REPORT_INVALID", 1);

        let prefix = dir.path().join("prefix");
        std::fs::create_dir_all(&prefix).unwrap();
        let empty = BTreeMap::new();
        let err = record_repair_parts_in_manifest(&dest_cfg(&prefix), &[], None, &empty, None)
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_MISSING", 1);
        std::fs::write(prefix.join(MANIFEST_FILENAME), b"{not a manifest").unwrap();
        let err = record_repair_parts_in_manifest(&dest_cfg(&prefix), &[], None, &empty, None)
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_CONTROL_ARTIFACT_INVALID", 5);
    }

    #[test]
    fn repair_refuses_a_prefix_without_a_manifest_and_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("prefix");
        std::fs::create_dir_all(&prefix).unwrap();
        std::fs::write(prefix.join("orders_chunk0.parquet"), b"part").unwrap();
        let before = listing(&prefix);
        let dest = crate::destination::create_destination(&dest_cfg(&prefix)).unwrap();
        let err = require_destination_manifest(&*dest).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_MISSING", 1);
        assert_eq!(listing(&prefix), before);
        std::fs::write(prefix.join(MANIFEST_FILENAME), b"{}").unwrap();
        require_destination_manifest(&*dest).unwrap();
    }

    /// `execute_repair` itself refuses a prefix without a manifest, once the lease is free and before any source is opened or part written.
    #[test]
    fn execute_repair_refuses_a_prefix_without_a_manifest_after_the_lease() {
        let dir = tempfile::TempDir::new().unwrap();
        let prefix = dir.path().join("prefix");
        std::fs::create_dir_all(&prefix).unwrap();
        let state = StateStore::open_at_path(&dir.path().join("state.db")).unwrap();
        let mut plan = crate::plan::test_support::test_plan();
        plan.destination = dest_cfg(&prefix);
        let actions = RepairPlan {
            rivet_version: String::new(),
            export_name: plan.export_name.clone(),
            reconcile_run_id: String::new(),
            strategy: "chunked".into(),
            actions: Vec::new(),
            skipped: Vec::new(),
        };
        let err = execute_repair(
            crate::pipeline::TEST_ASSEMBLY,
            &mut plan,
            &state,
            actions,
            "",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_MISSING", 1);
        assert!(listing(&prefix).is_empty());
    }

    /// A repair of an export whose latest chunk run is unfinished is refused as a plain run is, whether or not the prefix holds a manifest, and writes nothing.
    #[test]
    fn a_repair_refuses_an_unfinished_chunk_run_before_the_manifest_check() {
        for manifest in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (mut plan, state, prefix) = repair_setup(dir.path(), false).unwrap();
            if manifest {
                std::fs::write(prefix.join(MANIFEST_FILENAME), b"{}").unwrap();
            }
            let before = listing(&prefix);
            let actions = one_action(&plan, "1");
            let err = execute_repair(
                crate::pipeline::TEST_ASSEMBLY,
                &mut plan,
                &state,
                actions,
                "c.yaml",
            )
            .unwrap_err();
            crate::error::assert_coded(&err, "RIVET_STATE_CHUNK_RUN_UNFINISHED", 5);
            let said = err.to_string();
            assert!(
                said.contains("'run2'") && said.contains("--resume"),
                "{said}"
            );
            assert!(said.contains("--config c.yaml"), "{said}");
            assert_eq!(listing(&prefix), before);
            let dest = crate::destination::create_destination(&plan.destination).unwrap();
            let err = require_finished_export(&plan, &state, "", &*dest).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_STATE_CHUNK_RUN_UNFINISHED", 5);
        }
    }

    /// A finished run with no manifest is still refused as MANIFEST_MISSING, and one with a manifest is accepted.
    #[test]
    fn a_finished_run_with_no_manifest_is_refused_by_the_manifest_check() {
        let dir = tempfile::tempdir().unwrap();
        let (plan, state, prefix) = repair_setup(dir.path(), true).unwrap();
        let dest = crate::destination::create_destination(&plan.destination).unwrap();
        let err = require_finished_export(&plan, &state, "", &*dest).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_MISSING", 1);
        std::fs::write(prefix.join(MANIFEST_FILENAME), b"{}").unwrap();
        require_finished_export(&plan, &state, "", &*dest).unwrap();
    }

    /// The plan without `--execute` gives `--execute`'s verdict: refused without a manifest when there are chunks to repair, printed once there is one or nothing to repair.
    #[test]
    fn the_dry_run_refuses_a_prefix_without_a_manifest_when_chunks_need_repair() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("prefix");
        std::fs::create_dir_all(&prefix).unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(
            &cfg,
            format!(
                "source: {{ type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }}\n\
                 exports:\n\
                 \x20 - name: orders\n    table: orders\n    mode: chunked\n    chunk_column: id\n\
                 \x20   chunk_size: 10\n    chunk_checkpoint: true\n    format: parquet\n\
                 \x20   destination: {{ type: local, path: {} }}\n",
                prefix.display()
            ),
        )
        .unwrap();
        let report = |counts: Option<i64>| {
            let partition = PartitionResult::classify(
                PartitionKind::Chunk,
                "chunk 1 [11..20]".into(),
                Some(10),
                counts,
            );
            let r = ReconcileReport::new(
                "orders".into(),
                "r".into(),
                "chunked".into(),
                vec![partition],
            );
            let path = dir.path().join("report.json");
            std::fs::write(&path, serde_json::to_string(&r).unwrap()).unwrap();
            path.to_str().unwrap().to_string()
        };
        let repair = |report: String, execute: bool| {
            run_repair_command(
                crate::pipeline::TEST_ASSEMBLY,
                cfg.to_str().unwrap(),
                "orders",
                None,
                RepairReportSource::File(report),
                execute,
                RepairOutputFormat::Pretty,
            )
        };
        let dry = |report: String| repair(report, false);
        let err = dry(report(Some(9))).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_MISSING", 1);
        dry(report(Some(10))).unwrap();
        assert!(
            repair(report(Some(10)), true).is_err(),
            "a repair that writes asks the source which table it reads, a stored report or not"
        );
        std::fs::write(prefix.join(MANIFEST_FILENAME), b"{}").unwrap();
        dry(report(Some(9))).unwrap();
    }

    /// A failed manifest update keeps a non-retryable coded inner error's code and gives an uncoded or retryable one DEST_MANIFEST_NOT_WRITTEN, all naming the repair to run again, and none exiting 2.
    #[test]
    fn a_manifest_update_failure_keeps_inner_codes_codes_the_rest_and_is_never_retryable() {
        let coded = crate::error::coded(
            crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
            "bad manifest",
        );
        let uncoded = test_anyhow!("write refused");
        let vanished = crate::error::coded(
            crate::error::codes::DEST_OBJECT_NOT_FOUND,
            "manifest.json vanished",
        );
        let token_down = crate::error::coded(
            crate::error::codes::DEST_TOKEN_ENDPOINT_UNAVAILABLE,
            "token endpoint down",
        );
        for (inner, code) in [
            (coded, "RIVET_DEST_CONTROL_ARTIFACT_INVALID"),
            (vanished, "RIVET_DEST_MANIFEST_NOT_WRITTEN"),
            (token_down, "RIVET_DEST_MANIFEST_NOT_WRITTEN"),
            (uncoded, "RIVET_DEST_MANIFEST_NOT_WRITTEN"),
            (
                anyhow::Error::uncoded(std::io::Error::from(std::io::ErrorKind::TimedOut)),
                "RIVET_DEST_MANIFEST_NOT_WRITTEN",
            ),
        ] {
            let err = manifest_update_failure(inner, 2);
            assert_eq!(crate::error::error_code(&err), Some(code));
            assert_ne!(crate::error::classify_exit(&err), 2, "{err:#}");
            let said = format!("{err:#}");
            assert!(
                said.contains("2 chunk(s)") && said.contains("untracked"),
                "{said}"
            );
            assert!(
                said.contains("run `rivet repair --execute` again"),
                "{said}"
            );
        }
    }

    /// A chunk counts as repaired only once the manifest names its new part: a failed update leaves the chunk task as it was, and the repair run again settles both.
    #[test]
    fn a_chunk_is_repaired_only_once_the_manifest_names_its_part() {
        let dir = tempfile::tempdir().unwrap();
        let (plan, state, prefix) = repair_setup(dir.path(), true).unwrap();
        let task = || {
            let tasks = state
                .chunk_tasks()
                .list_chunk_tasks_for_run("run2")
                .unwrap();
            (tasks[0].status.clone(), tasks[0].rows_written)
        };
        let before = task();
        let repaired = vec![(
            0,
            vec![
                mpart(0, "orders_chunk0_a.parquet", 3),
                mpart(1, "orders_chunk0_b.parquet", 4),
            ],
        )];
        let settle = || settle_repair(&plan, &state, &repaired, Some("run2"), &Default::default());
        let manifest = prefix.join(MANIFEST_FILENAME);
        std::fs::write(&manifest, b"{not a manifest").unwrap();
        settle().unwrap_err();
        assert_eq!(task(), before, "the manifest does not name the new parts");
        let fx = fixture().unwrap();
        std::fs::copy(fx.exp().join(MANIFEST_FILENAME), &manifest).unwrap();
        settle().unwrap();
        assert_eq!(task(), ("completed".to_string(), Some(7)));
    }

    #[test]
    fn a_failed_manifest_update_after_the_parts_are_written_is_a_coded_error() {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("prefix");
        std::fs::create_dir_all(&prefix).unwrap();
        std::fs::write(prefix.join(MANIFEST_FILENAME), b"{not a manifest").unwrap();
        let empty = BTreeMap::new();
        let parts = vec![(1, vec![mpart(0, "orders_chunk1.parquet", 3)])];
        let err =
            finish_repair_manifest(&dest_cfg(&prefix), &parts, None, &empty, None).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_CONTROL_ARTIFACT_INVALID", 5);
        let said = format!("{err:#}");
        assert!(said.contains("untracked") && said.contains("run `rivet repair --execute` again"));
        std::fs::remove_file(prefix.join(MANIFEST_FILENAME)).unwrap();
        let err =
            finish_repair_manifest(&dest_cfg(&prefix), &parts, None, &empty, None).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_MISSING", 1);
    }

    fn listing(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }
}

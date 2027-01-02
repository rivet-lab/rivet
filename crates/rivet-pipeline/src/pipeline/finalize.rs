//! **Layer: Coordinator** (post-run finalization steps)

use crate::config::capability::{TableNames, table_names};
use crate::error::Result;
use crate::error::codes;
use crate::pipeline::commit;
use crate::pipeline::manifest_writer;
use crate::pipeline::prefix_gate;
use crate::pipeline::validate_manifest;
use crate::pipeline::{changed_columns, schema_drift};
use crate::plan::ResolvedRunPlan;
use crate::state::StateStore;
use anyhow::OrCode as _;

use crate::pipeline::manifest_writer::{Commit, Delivery, Lack, Marker, write_manifest_as};
use crate::pipeline::quality_readback::{SplitQuality, measure_parts};
use crate::pipeline::restore::Restore;
use crate::pipeline::summary::{FailedAfterDelivery, RunSummary};

/// ADR-0028: THE export tail — the one place the per-export post-write features are applied, called by the dispatcher (`job.rs`) on runner success, before `finalize_manifest`.
pub(super) fn finalize_export(
    plan: &ResolvedRunPlan,
    state: Option<&StateStore>,
    split: Option<&SplitQuality>,
    summary: &mut RunSummary,
) -> Result<()> {
    let ledger = std::mem::take(&mut summary.ledger);
    let adopted: Vec<_> =
        crate::pipeline::commit::adopted_parts(&summary.manifest_parts, &ledger.integrity)
            .cloned()
            .collect();

    if let Some(schema) = &ledger.observed.drift_schema {
        manifest_writer::record_run_schema_fingerprint(summary, schema);
    }
    commit::harvest_column_checksums(summary, ledger.integrity);

    if let (Some(schema), Some(st)) = (&ledger.observed.drift_schema, state) {
        schema_drift::check_from_sink_schema(
            st,
            &plan.export_name,
            schema,
            plan.schema_drift_policy,
            summary,
        )?;
    }

    if let Some(st) = state {
        changed_columns::hold_for_the_next(plan, st, summary);
    }

    if plan.shape_drift_warn_factor > 0.0
        && !ledger.observed.column_max_bytes.is_empty()
        && let Some(st) = state
    {
        match st.schemas().detect_shape_drift(
            &summary.pending_baselines.stored_key(&plan.export_name),
            &ledger.observed.column_max_bytes,
            plan.shape_drift_warn_factor,
        ) {
            Ok(warnings) => {
                for w in &warnings {
                    log::warn!(
                        "export '{}': shape drift in column '{}' — \
                         max byte length grew {:.1}× ({} → {} bytes); \
                         set `shape_drift_warn_factor` to a higher value to suppress",
                        plan.export_name,
                        w.column,
                        w.growth_factor,
                        w.stored_max_bytes,
                        w.current_max_bytes,
                    );
                    summary.journal.record(crate::journal::RunEvent::Warning {
                        context: format!("shape_drift:{}", w.column),
                        message: format!(
                            "column '{}' max byte length grew {:.1}× ({} → {} bytes)",
                            w.column, w.growth_factor, w.stored_max_bytes, w.current_max_bytes
                        ),
                    });
                }
            }
            Err(e) => log::warn!(
                "export '{}': shape tracking error: {:#}",
                plan.export_name,
                e
            ),
        }
    }

    grade_quality(plan, split, ledger.observed.quality, &adopted, summary)
}

/// Grade the `quality:` rules over every row of the export: this run's, those of the parts it `adopted`, and for the last unit of a split those of the other units.
fn grade_quality(
    plan: &ResolvedRunPlan,
    split: Option<&SplitQuality>,
    mut measured: crate::quality::QualityTracker,
    adopted: &[crate::manifest::ManifestPart],
    summary: &mut RunSummary,
) -> Result<()> {
    if plan.quality.is_none() {
        return Ok(());
    }
    let reopen = || crate::destination::create_destination(&plan.destination);
    measure_parts(plan, &reopen, adopted.iter(), &mut measured)?;
    let split = split.filter(|_| seeded!("split-unit-grades-itself", false, plan.is_split_unit));
    let Some(split) = split else {
        let rows = summary.total_rows;
        return apply_quality_gate(plan, &plan.export_name, &measured, rows, summary);
    };
    split
        .finish_unit(plan, &reopen, measured, summary.total_rows)
        .and_then(|whole| match whole {
            Some(whole) => {
                apply_quality_gate(plan, &split.export, &whole.measured, whole.rows, summary)
            }
            None => Ok(()),
        })
        .inspect_err(|_| split.refuse())
}

/// Grade the `quality:` rules over `parts`, the whole delivery of a finished run.
pub(super) fn grade_delivery(
    plan: &ResolvedRunPlan,
    parts: &[crate::manifest::ManifestPart],
    summary: &mut RunSummary,
) -> Result<()> {
    let reopen = || crate::destination::create_destination(&plan.destination);
    let mut measured = crate::quality::QualityTracker::default();
    measure_parts(plan, &reopen, parts.iter(), &mut measured)?;
    let rows = parts.iter().map(|p| p.rows).sum();
    apply_quality_gate(plan, &plan.export_name, &measured, rows, summary)
}

/// Grade merged quality measurements over the `rows` of `export` against `plan.quality`.
fn apply_quality_gate(
    plan: &ResolvedRunPlan,
    export: &str,
    measured: &crate::quality::QualityTracker,
    rows: i64,
    summary: &mut RunSummary,
) -> Result<()> {
    let Some(qc) = &plan.quality else {
        return Ok(());
    };
    let issues = measured.issues_for(qc, usize::try_from(rows).unwrap_or_default());
    let mut fails = Vec::new();
    for issue in &issues {
        let level = match issue.severity {
            crate::quality::Severity::Fail => "FAIL",
            crate::quality::Severity::Warn => "WARN",
        };
        log::warn!("quality {}: {}", level, issue.message);
        summary
            .journal
            .record(crate::journal::RunEvent::QualityIssue {
                severity: level.to_string(),
                message: issue.message.clone(),
            });
        if issue.severity == crate::quality::Severity::Fail {
            fails.push(issue.message.as_str());
        }
    }
    summary.quality_passed = Some(fails.is_empty());
    if fails.is_empty() {
        return Ok(());
    }
    Err(crate::error::coded(
        crate::error::codes::RUN_QUALITY_FAILED,
        crate::quality::failure_message(export, &fails),
    ))
}

/// The parts the manifest declares: every part the run committed.
fn declared_parts(
    parts: &[crate::manifest::ManifestPart],
) -> impl Iterator<Item = &crate::manifest::ManifestPart> {
    let kept = seeded!(
        "last-part-left-out-of-the-manifest",
        parts.len().max(1) - 1,
        parts.len()
    );
    parts.iter().take(kept)
}

/// ADR-0028, the FAILURE half of the seam (bughunt 2026-08-21, MED).
pub(super) fn finalize_export_records(summary: &mut RunSummary) {
    let ledger = std::mem::take(&mut summary.ledger);
    if let Some(schema) = &ledger.observed.drift_schema {
        manifest_writer::record_run_schema_fingerprint(summary, schema);
    }
    commit::harvest_column_checksums(summary, ledger.integrity);
}

/// Write `.rivet/runs/<run_id>/{summary.md,summary.json}` and surface a stderr hint pointing at the report (plus a resume command, when applicable).
pub(super) fn finalize_run_report(config_path: &str, summary: &RunSummary, kind: &str) {
    let dir = crate::pipeline::report::report_dir(config_path, &summary.run_id);
    let written = match crate::pipeline::report::write_run_report(config_path, summary, kind) {
        Ok(_) => true,
        Err(e) => {
            log::warn!(
                "{} '{}': run report write failed (not fatal): {:#}",
                kind,
                summary.export_name,
                e
            );
            false
        }
    };

    if crate::pipeline::ipc::capturing_events() {
        return;
    }

    if written && !crate::pipeline::multi_export_mode() {
        eprintln!("report:    {}", dir.join("summary.md").display());
    }
    if let Some(cmd) = crate::pipeline::report::resume_command(summary, config_path, kind) {
        eprintln!("resume:    {cmd}");
    }
}

/// Build the cloud-output manifest from the run's accumulated parts and write it (plus `_SUCCESS` for clean runs) to the destination.
pub(super) fn run_put_nothing_at_the_destination(summary: &RunSummary, landed: u64) -> bool {
    summary.status != "success" && landed == 0
}

/// What the end of a run did to its prefix: its [`Delivery`], and whether the run wrote nothing there at all.
pub(super) struct Finalized {
    pub delivery: Delivery,
    pub left_alone: bool,
}

impl Finalized {
    /// The end of a run that wrote no manifest and left its prefix alone.
    pub(super) fn nothing_written() -> Self {
        Self {
            delivery: Delivery::nothing_owed(),
            left_alone: true,
        }
    }
}

/// Whether the prefix already holds a canonical manifest, an earlier run's record of what is there.
fn prefix_holds_a_manifest(dest: &dyn crate::destination::Destination) -> bool {
    !matches!(dest.head(crate::manifest::MANIFEST_FILENAME), Ok(None))
}

pub(super) fn finalize_manifest(
    plan: &ResolvedRunPlan,
    export_family: &str,
    state: &StateStore,
    summary: &RunSummary,
    kind: &str,
) -> Finalized {
    let mut end = Finalized {
        delivery: Delivery::nothing_owed(),
        left_alone: false,
    };
    end.delivery = write_run_manifest(plan, export_family, state, summary, kind, &mut end);
    end
}

/// Warn when the run's summary and its manifest disagree, returning the warning; a debug build fails instead.
fn check_run_integrity(plan: &ResolvedRunPlan, summary: &RunSummary, kind: &str) -> Option<String> {
    let checked = summary.check_post_run_invariants(plan.resume);
    debug_assert!(
        checked.is_ok(),
        "summary↔manifest coherence violated at finalize_manifest \
         for {} '{}': {}",
        kind,
        summary.export_name,
        checked
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_default()
    );
    let warning = checked.err().map(|e| {
        format!(
            "{} '{}': run-integrity invariant violated — {}. The run's data is \
             committed, but its integrity records are incomplete; treat this \
             run's manifest as unverified and report it.",
            kind, summary.export_name, e
        )
    });
    if let Some(w) = &warning {
        log::warn!("{w}");
    }
    warning
}

/// The per-column checksums and the cells written as NULL, as the summary holds them.
fn record_value_checks(
    builder: &mut crate::pipeline::manifest_writer::ManifestBuilder,
    summary: &RunSummary,
) {
    if !summary.column_checksums.is_empty() {
        builder.set_column_checksums(
            summary.column_checksums.clone(),
            summary.checksum_key_column.clone(),
        );
    }
    builder.set_nulled_cells(&summary.nulled_cells);
}

/// The schema and table the manifest names as the source, read from the plan's table or else from the export's name.
fn source_identity(plan: &ResolvedRunPlan, export_name: &str) -> (Option<String>, Option<String>) {
    let split = |name: &str| match name.split_once('.') {
        Some((s, t)) if !s.is_empty() && !t.is_empty() => Some((s.to_string(), t.to_string())),
        Some(_) | None => None,
    };
    match (
        table_names(plan.source.source_type),
        plan.source_table.as_deref(),
    ) {
        (TableNames::Literal, table) => (None, table.map(str::to_string)),
        (TableNames::Qualified, Some(table)) => match split(table) {
            Some((schema, name)) => (Some(schema), Some(name)),
            None => (None, Some(table.to_string())),
        },
        (TableNames::Qualified, None) => split(export_name).unzip(),
    }
}

/// What the run declares it left at its prefix.
fn run_manifest(
    plan: &ResolvedRunPlan,
    export_family: &str,
    state: &StateStore,
    summary: &RunSummary,
    snapshot: &crate::journal::PlanSnapshot,
) -> crate::manifest::RunManifest {
    use crate::manifest::ManifestStatus;
    use crate::pipeline::manifest_writer::ManifestBuilder;

    let status = match summary.status.as_str() {
        "success" => ManifestStatus::Success,
        "failed" => ManifestStatus::Failed,
        _ => ManifestStatus::Interrupted,
    };

    let schema_fingerprint = summary
        .schema_fingerprint
        .clone()
        .or_else(|| {
            summary
                .pending_baselines
                .in_force(state, &summary.export_name)
                .map(|cols| crate::state::schema_fingerprint(&cols))
        })
        .unwrap_or_else(|| crate::manifest::SCHEMA_FINGERPRINT_UNAVAILABLE.to_string());

    let source_engine = plan.source.source_type.label();

    let (source_schema, source_table) = source_identity(plan, &summary.export_name);

    let started_at = summary
        .journal
        .entries
        .first()
        .map(|e| e.recorded_at)
        .unwrap_or_else(chrono::Utc::now);

    let mut builder = ManifestBuilder::new(
        snapshot,
        export_family,
        &summary.run_id,
        started_at,
        schema_fingerprint,
        source_engine,
        source_schema,
        source_table,
        destination_uri_for_manifest(&plan.destination),
    );
    builder.set_split_window(plan.split_window.clone());
    for part in declared_parts(&summary.manifest_parts) {
        builder.record_part(
            part.part_id,
            part.path.clone(),
            part.rows,
            part.size_bytes,
            part.content_fingerprint.clone(),
            part.content_md5.clone(),
        );
    }
    record_value_checks(&mut builder, summary);
    if summary.cursor_column.is_some() || summary.cursor_high.is_some() {
        builder.set_cursor_range(
            summary.cursor_column.clone(),
            None,
            summary.cursor_low.clone(),
            summary.cursor_high.clone(),
            None,
        );
    }
    builder.set_source_row_count(summary.source_count);
    builder.set_from_first_key(summary.from_first_key);
    let earlier = &summary.earlier_rows;
    crate::manifest::RunManifest {
        filled_columns: (!earlier.filled.is_empty()).then(|| earlier.filled.clone()),
        renamed_columns: (!earlier.renamed.is_empty()).then(|| earlier.renamed.clone()),
        ..builder.finalize(status)
    }
}

/// The success manifest of `run` from what the state recorded of it, for a delivery no manifest at the prefix names.
pub(super) fn told_by_state(
    plan: &ResolvedRunPlan,
    export_family: &str,
    state: &StateStore,
    run: &crate::state::PromisedRun,
) -> crate::manifest::RunManifest {
    use crate::plan::ExtractionStrategy;
    let mut summary = crate::pipeline::job::metrics::OwedRow::none_for(plan);
    summary.run_id.clone_from(&run.run_id);
    summary.status = "success".into();
    summary.schema_fingerprint = Some(
        run.schema_fingerprint
            .clone()
            .unwrap_or_else(|| crate::manifest::SCHEMA_FINGERPRINT_UNAVAILABLE.to_string()),
    );
    summary.manifest_parts = (1u32..)
        .zip(run.files.iter().cloned())
        .map(|(part_id, file)| crate::pipeline::commit::logged_part(part_id, file))
        .collect();
    summary.cursor_low.clone_from(&run.cursor_low);
    summary.cursor_high.clone_from(&run.cursor_high);
    match &plan.strategy {
        ExtractionStrategy::Incremental(cursor) => {
            summary.cursor_column = Some(cursor.column_for_storage_extract().to_string());
        }
        ExtractionStrategy::Keyset(_) => summary.from_first_key = Some(run.cursor_low.is_none()),
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Chunked(_)
        | ExtractionStrategy::TimeWindow { .. } => {}
    }
    let mut snapshot = crate::pipeline::summary::plan_snapshot_from(plan);
    snapshot.strategy = run.strategy.clone().unwrap_or_default();
    if let Some(file) = run.files.first() {
        snapshot.format.clone_from(&file.format);
        snapshot.compression = file.compression.clone().unwrap_or_default();
    }
    let mut manifest = run_manifest(plan, export_family, state, &summary, &snapshot);
    manifest.started_at.clone_from(&run.started_at);
    manifest.finished_at.clone_from(&run.finished_at);
    manifest
}

fn write_run_manifest(
    plan: &ResolvedRunPlan,
    export_family: &str,
    state: &StateStore,
    summary: &RunSummary,
    kind: &str,
    end: &mut Finalized,
) -> Delivery {
    check_run_integrity(plan, summary, kind);

    let Some(snapshot) = summary.journal.plan_snapshot() else {
        log::debug!(
            "{} '{}': no plan snapshot, manifest skipped",
            kind,
            summary.export_name
        );
        return Delivery::nothing_owed();
    };

    let landed = plan.parts_landed.load(std::sync::atomic::Ordering::Relaxed);
    let nothing = run_put_nothing_at_the_destination(summary, landed);
    if nothing && summary.status == "skipped" {
        end.left_alone = true;
        return mark_unmarked_runs(state, plan, export_family);
    }

    let manifest = run_manifest(plan, export_family, state, summary, snapshot);

    let dest = match crate::destination::create_destination(&plan.destination) {
        Ok(d) => d,
        Err(e) => {
            let why = format!("could not create the destination for the manifest write: {e:#}");
            log::error!("{} '{}': {}", kind, summary.export_name, why);
            return Delivery::NotDelivered {
                why: Lack::by(why, &e),
            };
        }
    };

    if nothing
        && prefix_holds_a_manifest(&*dest)
        && seeded!("failed-run-remarks-the-prefix-before-a-write", false, true)
    {
        end.left_alone = true;
        log::info!(
            "{} '{}': the run ({}) put no part at the destination; the manifest and _SUCCESS an earlier run left there stay as they were",
            kind,
            summary.export_name,
            summary.status
        );
        return Delivery::nothing_owed();
    }

    match write_manifest_as_planned(plan, &*dest, &manifest) {
        Ok(delivery) => {
            match delivery.marker_missing() {
                Some(why) => log::error!("{} '{}': {}", kind, summary.export_name, why),
                None => log::info!(
                    "{}",
                    manifest_landed_line(kind, &summary.export_name, &manifest, &delivery)
                ),
            }
            delivery
        }
        Err(e) => {
            let why = format!(
                "the manifest write FAILED, so the prefix has {} durable part(s) that no manifest \
                 names — a manifest-authoritative `rivet load` will not read them: {e:#}",
                manifest.part_count
            );
            log::error!("{} '{}': {}", kind, summary.export_name, why);
            Delivery::NotDelivered {
                why: Lack::by(why, &e),
            }
        }
    }
}

/// The line saying what the manifest write left at the prefix: written (with its `_SUCCESS`) or skipped for a streaming destination.
fn manifest_landed_line(
    kind: &str,
    export_name: &str,
    manifest: &crate::manifest::RunManifest,
    delivery: &Delivery,
) -> String {
    if delivery.skipped_streaming() {
        return format!("{kind} '{export_name}': manifest skipped (streaming destination)");
    }
    format!(
        "{kind} '{export_name}': manifest.json written ({} parts, {} rows){}",
        manifest.part_count,
        manifest.row_count,
        if delivery.marker_written() {
            " + _SUCCESS"
        } else {
            ""
        },
    )
}

/// Write the run's manifest the way the plan says; a successful `--validate` run's `_SUCCESS` stays held in the delivery.
fn write_manifest_as_planned(
    plan: &ResolvedRunPlan,
    dest: &dyn crate::destination::Destination,
    manifest: &crate::manifest::RunManifest,
) -> crate::error::Result<Delivery> {
    let holds = seeded!(
        "success-marker-precedes-validate-verdict",
        false,
        plan.validate
    );
    let how = if plan.is_split_unit {
        Commit::SplitUnit
    } else if holds {
        Commit::HoldMarker
    } else {
        Commit::Plain
    };
    write_manifest_as(dest, manifest, how)
}

/// Publish the `_SUCCESS` a `--validate` run held, or withhold it on a failed verdict, and record the marker read back.
pub(super) fn release_held_marker(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    delivery: Delivery,
    pass: bool,
    kind: &str,
) -> Delivery {
    let (released, read_back) = delivery.release_marker(pass, || {
        crate::destination::create_destination(&plan.destination)
    });
    if let Some(read_back) = read_back {
        if let Some(v) = summary.manifest_verification.as_mut() {
            v.success_marker_consistent = read_back;
        }
        log::info!(
            "{kind} '{}': --validate passed, _SUCCESS written",
            summary.export_name
        );
    }
    if let Some(why) = released.marker_missing() {
        log::error!("{kind} '{}': {why}", summary.export_name);
    }
    released
}

/// Whether the manifest pass takes back a run's per-file pass: its verdict failed on a parsed manifest, or the store did not let it be reached.
pub(super) fn should_downgrade_validated(
    v: &crate::pipeline::validate_manifest::ManifestVerification,
    current: Option<bool>,
) -> bool {
    let judged = seeded!(
        "run-validate-passes-over-an-unanswering-store",
        v.manifest_found,
        v.manifest_found || v.could_not_verify()
    );
    !v.passed && judged && current == Some(true)
}

/// Run the manifest-aware `--validate` pass against the destination prefix (ADR-0012 M5/M6, ADR-0013).
pub(super) fn finalize_validate_manifest(
    warehouses: crate::load::target::Warehouses,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    kind: &str,
) {
    use crate::pipeline::validate_manifest::{
        ManifestVerification, ValidateDepth, verify_at_destination,
    };

    let read_back = crate::destination::create_destination(&plan.destination).and_then(|dest| {
        if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
            return Ok(None);
        }
        verify_at_destination(warehouses, &*dest, "", ValidateDepth::Full).map(Some)
    });
    let mut v = match read_back {
        Ok(Some(v)) => v,
        Ok(None) => {
            log::debug!(
                "{} '{}': streaming destination — skipping manifest-aware --validate",
                kind,
                summary.export_name
            );
            return;
        }
        Err(e) => ManifestVerification::unread(crate::redact::redact_error(&e)),
    };
    v.disregard_unread_run_copies();
    v.enforce_content_policy(plan.verify.requires_content());
    if summary.failed_after_delivery == Some(FailedAfterDelivery::Reconcile) {
        v.disregard_the_run_status();
    }
    if should_downgrade_validated(&v, summary.validated) {
        summary.validated = Some(false);
    }
    log::info!(
        "{} '{}': --validate manifest pass: {} parts verified, {} failed{}{}",
        kind,
        summary.export_name,
        v.parts_verified,
        v.parts_failed,
        if v.success_marker_consistent {
            " (_SUCCESS consistent)"
        } else if v.legacy_run {
            " (legacy_run: no manifest)"
        } else {
            ""
        },
        if v.has_failures() {
            format!(" — {} issue(s)", v.failures.len())
        } else {
            String::new()
        },
    );
    summary.manifest_verification = Some(v);
}

/// What an operator does about a split giant whose prefix `_SUCCESS` is missing.
pub(crate) const SPLIT_SEAL_REMEDY: &str =
    "`rivet apply --pool --split --resume` writes the marker once every unit is complete";

/// Seal the prefix at `dest_config` with the `_SUCCESS` its `manifest.json` names (ADR-0012 M8); the coded stop with `remedy` when it cannot be written.
pub(crate) fn seal_prefix_marker(
    dest_config: &crate::config::DestinationConfig,
    remedy: &str,
) -> Result<()> {
    use crate::pipeline::manifest_writer::{marker_missing_text, seal_manifest_bytes};
    let seal = || -> Result<()> {
        let dest = crate::destination::create_destination(dest_config)?;
        if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
            return Ok(());
        }
        seal_manifest_bytes(&*dest, &dest.read(crate::manifest::MANIFEST_FILENAME)?)
    };
    seal().or_else(|e| {
        let lead = "the prefix _SUCCESS could not be written";
        let missing = Marker::Missing(marker_missing_text(lead, remedy, &e));
        Delivery::Delivered { marker: missing }.stop()
    })
}

/// Record on the run whose manifest `dest` holds that `stop` left it without `_SUCCESS`, if it did, so [`mark_unmarked_runs_of`] writes it.
pub(crate) fn note_an_unmarked_prefix(
    state: &StateStore,
    dest: &crate::config::DestinationConfig,
    stop: &anyhow::Error,
) {
    use crate::pipeline::manifest_writer::{is_unmarked_stop, unmarked_record};
    if !is_unmarked_stop(stop) {
        return;
    }
    let note = unmarked_record(&format!("{stop:#}"));
    let noted = crate::destination::create_destination(dest)
        .and_then(|d| manifest_at(&*d, crate::manifest::MANIFEST_FILENAME))
        .and_then(|held| {
            held.map_or(Ok(()), |(m, _)| {
                state.metrics().set_run_error(&m.run_id, Some(&note))
            })
        });
    if let Err(e) = noted {
        log::warn!("could not record that the prefix lacks its _SUCCESS: {e:#}");
    }
}

/// The parsed manifest `name` at `dest` with its bytes; `None` when the prefix holds none.
fn manifest_at(
    dest: &dyn crate::destination::Destination,
    name: &str,
) -> Result<Option<(crate::manifest::RunManifest, Vec<u8>)>> {
    if dest.head(name)?.is_none() {
        return Ok(None);
    }
    let bytes = dest.read(name)?;
    Ok(Some((
        serde_json::from_slice(&bytes).or_code(&codes::DEST_CONTROL_ARTIFACT_INVALID)?,
        bytes,
    )))
}

/// Make the manifest `name` at `dest` hold `bytes`.
fn put_manifest(
    dest: &dyn crate::destination::Destination,
    name: &str,
    bytes: &[u8],
) -> Result<()> {
    let tmp =
        crate::destination::ScratchFile::holding(bytes).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    dest.write(tmp.path(), name)?;
    Ok(())
}

/// Write the run copy, then the `_SUCCESS`, that the run `manifest.json` names left missing at `dest`, when that is `run`.
pub(super) fn seal_an_unmarked_run(
    dest: &crate::config::DestinationConfig,
    run: &str,
) -> std::result::Result<(), Delivery> {
    use crate::pipeline::manifest_writer::{
        RERUN_REMEDY, marker_missing_text, seal_manifest_bytes,
    };
    let not_kept = |e: anyhow::Error| Delivery::NotDelivered {
        why: Lack::by(
            format!(
                "the prefix holds run {run} only in manifest.json, its own copy could not be written, and a \
                 new run would replace it; nothing was read or written: {e:#}"
            ),
            &e,
        ),
    };
    let dest = crate::destination::create_destination(dest).map_err(not_kept)?;
    let held = manifest_at(&*dest, crate::manifest::MANIFEST_FILENAME).map_err(not_kept)?;
    let Some((_, bytes)) = held.filter(|(m, _)| m.run_id == run) else {
        return Ok(());
    };
    let copy = crate::manifest::run_unique_manifest_name(run);
    let own = manifest_at(&*dest, &copy).map_err(not_kept)?;
    if own.is_none_or(|(_, own)| own != bytes) {
        put_manifest(&*dest, &copy, &bytes).map_err(not_kept)?;
    }
    seal_manifest_bytes(&*dest, &bytes).map_err(|e| {
        let lead = "the _SUCCESS an earlier run left missing could not be written";
        Delivery::Delivered {
            marker: Marker::Missing(marker_missing_text(lead, RERUN_REMEDY, &e)),
        }
    })
}

/// The prefix `run` resolved from the destination `written`: that of its start, or of the day before when midnight passed since its plan.
fn prefix_of_run(
    state: &StateStore,
    run: &str,
    written: &crate::config::DestinationConfig,
    family: &str,
) -> Result<Option<crate::config::DestinationConfig>> {
    let Some((prefix, started)) = state.runs().where_run_wrote(run)? else {
        return Ok(None);
    };
    prefix_named(&prefix, &started, written, family)
}

/// The place `prefix` of a run begun at `started`, where the destination `written` names it on that day or the day before.
fn prefix_named(
    prefix: &str,
    started: &str,
    written: &crate::config::DestinationConfig,
    family: &str,
) -> Result<Option<crate::config::DestinationConfig>> {
    use crate::destination::placeholder::{PlaceholderContext, expand_destination};
    let started = chrono::DateTime::parse_from_rfc3339(started)
        .or_code(&codes::STATE_RECORD_UNREADABLE)?
        .to_utc();
    let day = started.date_naive();
    Ok([Some(day), day.pred_opt()]
        .into_iter()
        .flatten()
        .map(|d| expand_destination(written.clone(), &PlaceholderContext::for_date(d, family)))
        .find(|dest| destination_uri_for_manifest(dest) == prefix))
}

/// Write what the runs of `export_name` recorded missing of their run copy and `_SUCCESS`, each under the prefix it resolved from `written`; the first that could not be written.
pub(crate) fn mark_unmarked_runs_of(
    state: &StateStore,
    export_name: &str,
    written: &crate::config::DestinationConfig,
    family: &str,
) -> Delivery {
    let seal = || -> Result<Delivery> {
        let lead = crate::pipeline::manifest_writer::unmarked_record("");
        for run in state.metrics().deliveries_with_error(export_name, &lead)? {
            let Some(dest) = prefix_of_run(state, &run, written, family)? else {
                continue;
            };
            if let Err(left) = seal_an_unmarked_run(&dest, &run) {
                return Ok(left);
            }
            state.metrics().set_run_error(&run, None)?;
            log::info!("run {run} left its prefix without _SUCCESS — settled it");
        }
        Ok(Delivery::nothing_owed())
    };
    seal().unwrap_or_else(|e| {
        log::warn!("could not read which runs of '{export_name}' lack _SUCCESS: {e:#}");
        Delivery::nothing_owed()
    })
}

/// Whether a new run may replace `manifest.json` after `marked`: a `_SUCCESS` still missing is a warning, a run only `manifest.json` names is the stop.
pub(crate) fn may_replace_the_manifest(export_name: &str, marked: &Delivery) -> Result<()> {
    if let Some(why) = marked.marker_missing() {
        log::warn!("export '{export_name}': {why}");
        return Ok(());
    }
    marked.stop()
}

/// [`mark_unmarked_runs_of`] the stream `export_name` into `written`, and whether its next run may start.
pub(super) fn mark_before_a_run(
    state: &StateStore,
    export_name: &str,
    written: &crate::config::DestinationConfig,
) -> Result<()> {
    let marked = mark_unmarked_runs_of(state, export_name, written, export_name);
    may_replace_the_manifest(export_name, &marked)
}

/// [`mark_unmarked_runs_of`] the export of `plan`; a split unit owes no marker of its own.
pub(crate) fn mark_unmarked_runs(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    family: &str,
) -> Delivery {
    if plan.is_split_unit {
        return Delivery::nothing_owed();
    }
    let written = plan
        .destination
        .written_as(plan.destination_written.as_deref());
    mark_unmarked_runs_of(state, &plan.export_name, &written, family)
}

/// The destination `run` of `plan` wrote to: under the prefix of its own start where that is known, else the one `plan` resolves now.
pub(super) fn destination_of_run(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    family: &str,
    run: &str,
) -> Result<crate::config::DestinationConfig> {
    let written = plan
        .destination
        .written_as(plan.destination_written.as_deref());
    let known = prefix_of_run(state, run, &written, family)?;
    Ok(known.unwrap_or_else(|| plan.destination.clone()))
}

/// The folder the recorded `run` began in, where the destination as written names it on the day the run started; `None` for a run that wrote elsewhere.
pub(super) fn folder_of_run(
    plan: &ResolvedRunPlan,
    family: &str,
    run: &crate::state::RecordedRun,
) -> Result<Option<crate::config::DestinationConfig>> {
    let written = plan
        .destination
        .written_as(plan.destination_written.as_deref());
    let Some(started) = &run.started_at else {
        return Ok(None);
    };
    prefix_named(&run.prefix, started, &written, family)
}

/// Record that the interrupted `run` goes on where `plan` writes, once its parts are found there: a `{date}` destination names another folder on a later day.
pub(super) fn record_where_it_goes_on(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    run: &str,
) -> Result<()> {
    let now = chrono::Utc::now().to_rfc3339();
    let uri = destination_uri_for_manifest(&plan.destination);
    let source = plan.source.state_key();
    let scope = crate::state::RunScope::new(&plan.export_name, &source);
    state.history(scope).goes_on_at(run, &uri, &now)
}

/// The success manifest `run` published at `written`: `manifest.json` where it names the run, else the run's own copy.
pub(super) fn published_manifest(
    written: &crate::config::DestinationConfig,
    run: &str,
) -> Result<Option<crate::manifest::RunManifest>> {
    use crate::manifest::{MANIFEST_FILENAME, ManifestStatus, run_unique_manifest_name};
    let dest = crate::destination::create_destination(written)?;
    if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
        return Ok(None);
    }
    for name in [MANIFEST_FILENAME, &run_unique_manifest_name(run)] {
        let held = manifest_at(&*dest, name)?.map(|(m, _)| m);
        if let Some(m) = held.filter(|m| m.run_id == run) {
            return Ok((m.status == ManifestStatus::Success).then_some(m));
        }
    }
    Ok(None)
}

/// Where the delivered `run` stands, by URI and by a time of that day, when it is the folder of a later day than the one it recorded; `on` names the folder of a day. A release before 0.36 finished a killed run there and kept its first folder on record. Its success manifest tells, since a cloud store keeps a `running` one where the run was killed; without one, the folder that holds the most of its parts.
pub(crate) fn stands_on_a_later_day(
    run: &crate::state::PromisedRun,
    on: impl Fn(chrono::NaiveDate) -> crate::config::DestinationConfig,
) -> Result<Option<(String, String)>> {
    let (began, ended) = (day_of(&run.started_at)?, day_of(&run.finished_at)?);
    if began >= ended {
        return Ok(None);
    }
    let days: Vec<chrono::NaiveDate> = began.pred_opt().into_iter().chain([began]).collect();
    let Some(own) = days
        .into_iter()
        .map(&on)
        .find(|dest| run.is_at(&destination_uri_for_manifest(dest)))
    else {
        return Ok(None);
    };
    let holds = |dest: &crate::config::DestinationConfig| -> Result<(bool, usize)> {
        Ok((
            published_manifest(dest, &run.run_id)?.is_some(),
            crate::pipeline::prefix_gate::recorded_files_at(dest, run)?,
        ))
    };
    let mut most = holds(&own)?;
    let mut stands = None;
    let first = run.files.iter().map(|f| f.created_at.as_str()).min();
    for later in began.iter_days().take_while(|d| *d <= ended) {
        if most.0 {
            break;
        }
        let dest = on(later);
        let held = holds(&dest)?;
        if held > most {
            let last = format!("{later}T23:59:59+00:00");
            let at = first.map_or(last.as_str(), |at| at.min(last.as_str()));
            stands = Some((destination_uri_for_manifest(&dest), at.to_string()));
            most = held;
        }
    }
    Ok(stands)
}

/// Warn of files lost from the runs of `export` whose rows nobody can tell to be elsewhere; `on` names the folder of a day.
pub(crate) fn warn_of_untold_runs(
    export: &str,
    due: &crate::state::Due,
    on: impl Fn(chrono::NaiveDate) -> crate::config::DestinationConfig,
) -> Result<()> {
    let mut held = std::collections::BTreeMap::new();
    let mut gone = std::collections::BTreeSet::new();
    for (run, _) in &due.not_told {
        let folders = folders_between(run, &on)?;
        if !folders.iter().any(|(uri, _)| run.is_at(uri)) {
            continue;
        }
        let mut left: Vec<&str> = run.files.iter().map(|f| f.file_name.as_str()).collect();
        for (uri, dest) in folders {
            if !held.contains_key(&uri) {
                held.insert(uri.clone(), crate::pipeline::prefix_gate::keys_at(&dest)?);
            }
            left.retain(|file| !held.get(&uri).is_some_and(|keys| keys.contains(*file)));
        }
        if !left.is_empty() {
            gone.insert(run.run_id.as_str());
        }
    }
    for warning in due.lost_untold(export, |run| gone.contains(run.run_id.as_str())) {
        log::warn!("{warning}");
    }
    Ok(())
}

/// The folders, by URI, `on` names for the day before `run` began to the day it ended.
fn folders_between(
    run: &crate::state::PromisedRun,
    on: impl Fn(chrono::NaiveDate) -> crate::config::DestinationConfig,
) -> Result<std::collections::BTreeMap<String, crate::config::DestinationConfig>> {
    let (began, ended) = (day_of(&run.started_at)?, day_of(&run.finished_at)?);
    let days = began.pred_opt().unwrap_or(began).iter_days();
    Ok(days
        .take_while(|day| *day <= ended)
        .map(&on)
        .map(|dest| (destination_uri_for_manifest(&dest), dest))
        .collect())
}

/// The UTC day of a time the state recorded.
fn day_of(at: &str) -> Result<chrono::NaiveDate> {
    let at = chrono::DateTime::parse_from_rfc3339(at).or_code(&codes::STATE_RECORD_UNREADABLE)?;
    Ok(at.to_utc().date_naive())
}

/// What the export promised, each due run that stands in the folder of a later day than its record says recorded where it stands.
fn promise_where_runs_stand(
    plan: &ResolvedRunPlan,
    export: &crate::config::ExportConfig,
    state: &StateStore,
) -> Result<crate::state::Promise> {
    use crate::destination::placeholder::{PlaceholderContext, expand_destination};
    let source = plan.source.state_key();
    let history = state.history(crate::state::RunScope::new(&export.name, &source));
    let promise = history.promise()?;
    let Some(as_written) = plan.destination_written.as_deref() else {
        return Ok(promise);
    };
    let (written, family) = (
        plan.destination.written_as(Some(as_written)),
        export.family(),
    );
    let on = |day| expand_destination(written.clone(), &PlaceholderContext::for_date(day, &family));
    let mut moved = false;
    for run in promise.clone().due().stands {
        if let Some((uri, at)) = stands_on_a_later_day(&run, on)? {
            log::info!(
                "export '{}': run {} stands at {uri}, where it was finished",
                export.name,
                run.run_id
            );
            history.goes_on_at(&run.run_id, &uri, &at)?;
            moved = true;
        }
    }
    match moved {
        true => history.promise(),
        false => Ok(promise),
    }
}

/// [`warn_of_untold_runs`] for the export of `plan`; a folder that cannot be read is told and stops nothing.
fn look_for_untold_runs(
    plan: &ResolvedRunPlan,
    export: &crate::config::ExportConfig,
    promise: &crate::state::Promise,
) {
    use crate::destination::placeholder::{PlaceholderContext, expand_destination};
    let as_written = plan.destination_written.as_deref();
    let written = match as_written {
        Some(_) => plan.destination.written_as(as_written),
        None => plan.destination.clone(),
    };
    let family = export.family();
    let on = |day| expand_destination(written.clone(), &PlaceholderContext::for_date(day, &family));
    crate::error::best_effort(
        "looking for lost files of runs before a break in the cursors",
        warn_of_untold_runs(&export.name, &promise.clone().due(), on),
    );
}

/// The other folders of the destination of `plan` that runs of its export have to be whole in, oldest first: those of earlier days, where the destination is written with `{date}`.
fn earlier_folders(
    plan: &ResolvedRunPlan,
    export: &crate::config::ExportConfig,
    state: &StateStore,
    promise: &crate::state::Promise,
) -> Result<Vec<crate::config::DestinationConfig>> {
    let Some(as_written) = plan.destination_written.as_deref() else {
        return Ok(Vec::new());
    };
    let written = plan.destination.written_as(Some(as_written));
    let mut seen = vec![destination_uri_for_manifest(&plan.destination)];
    let mut folders = Vec::new();
    for run in promise.clone().due().stands {
        if seen.iter().any(|uri| run.is_at(uri)) {
            continue;
        }
        if let Some(dest) = prefix_of_run(state, &run.run_id, &written, &export.family())? {
            seen.push(destination_uri_for_manifest(&dest));
            folders.push(dest);
        }
    }
    Ok(folders)
}

/// Refuse `--resume` where the verdict of a folder the export delivered to and the export's mode class say so (ADR-0041 D2), or hand back the removed parts it can read again.
pub(super) fn check_success_gate_for_resume(
    config: &crate::config::Config,
    plan: &ResolvedRunPlan,
    export: &crate::config::ExportConfig,
    state: &StateStore,
    force: bool,
) -> Result<Option<Restore>> {
    use crate::pipeline::prefix_gate::mode_class;
    use crate::pipeline::prefix_verdict::ModeClass;

    if plan.is_split_unit {
        return Ok(None);
    }
    let of_cursor = mode_class(config, export) == ModeClass::Cursor;
    let promise = of_cursor.then(|| promise_where_runs_stand(plan, export, state));
    let promise = promise.transpose().map_err(|e| state_untold(export, e))?;
    if let Some(promise) = &promise {
        look_for_untold_runs(plan, export, promise);
    }
    let here = check_folder_for_resume(config, (plan, promise.as_ref()), export, state, force)?;
    let mut restores = Vec::new();
    if let Some(promise) = &promise {
        for destination in earlier_folders(plan, export, state, promise)? {
            let own = ResolvedRunPlan {
                destination,
                ..plan.clone()
            };
            let own = (&own, Some(promise));
            restores.extend(check_folder_for_resume(config, own, export, state, force)?);
        }
    }
    restores.extend(here);
    Ok(Restore::joined(restores))
}

/// The stop of a `--resume` whose state does not answer.
fn state_untold(export: &crate::config::ExportConfig, e: anyhow::Error) -> anyhow::Error {
    e.context(format!(
        "export '{}': --resume cannot tell what the state records for this export",
        export.name
    ))
}

/// [`check_success_gate_for_resume`] over the folder `plan` resolves to, with what a cursor export promised.
fn check_folder_for_resume(
    config: &crate::config::Config,
    (plan, promise): (&ResolvedRunPlan, Option<&crate::state::Promise>),
    export: &crate::config::ExportConfig,
    state: &StateStore,
    force: bool,
) -> Result<Option<Restore>> {
    use crate::pipeline::prefix_gate::{refusal_error, resume_verdict};
    use crate::pipeline::prefix_verdict::{Refusal, ResumeAction};

    let asked = (Some(plan), promise);
    let v = resume_verdict(config, &plan.destination, export, asked, state, force);
    if let Some(e) = v.state_error {
        return Err(state_untold(export, e));
    }
    let gone = || refusal_error(export, &v.verdict, Refusal::PartsGone, None);
    match v.action {
        ResumeAction::Restore => Restore::of(config, export, plan, state, &v.verdict)?
            .map(Some)
            .ok_or_else(gone),
        ResumeAction::Refuse(why) => Err(refusal_error(export, &v.verdict, why, v.read_cause)),
        ResumeAction::Skip if !force => Err(refusal_error(
            export,
            &v.verdict,
            Refusal::AlreadyComplete,
            None,
        )),
        ResumeAction::Run
        | ResumeAction::RunWarnUntracked
        | ResumeAction::RunQuarantineUntracked
        | ResumeAction::Continue
        | ResumeAction::Delta
        | ResumeAction::Skip => Ok(None),
    }
}

/// Footgun guard for a *fresh* (non-`--resume`) run into a destination prefix that already carries a completed export.
pub(super) fn prefix_guard_applies(commit: crate::destination::WriteCommitProtocol) -> bool {
    commit.leaves_objects_at_rest()
}

pub(super) fn warn_if_prefix_has_completed_run(plan: &ResolvedRunPlan) {
    use crate::manifest::{MANIFEST_FILENAME, SUCCESS_FILENAME};

    let dest = match crate::destination::create_destination(&plan.destination) {
        Ok(d) => d,
        Err(e) => {
            log::debug!(
                "rerun-guard: could not create destination for export '{}' (skipping pre-run check): {:#}",
                plan.export_name,
                e
            );
            return;
        }
    };
    if !prefix_guard_applies(dest.capabilities().commit_protocol) {
        return;
    }

    let marker = match dest.head(SUCCESS_FILENAME) {
        Ok(Some(_)) => Some(SUCCESS_FILENAME),
        Ok(None) => match dest.head(MANIFEST_FILENAME) {
            Ok(Some(_)) => dest
                .read(MANIFEST_FILENAME)
                .map_or(true, |b| {
                    manifest_describes_completed_parts(&b)
                        && !the_run_removes_what_it_describes(plan, &b)
                })
                .then_some(MANIFEST_FILENAME),
            Ok(None) => None,
            Err(e) => {
                log::debug!(
                    "rerun-guard: stat {} failed for export '{}' (skipping pre-run check): {:#}",
                    MANIFEST_FILENAME,
                    plan.export_name,
                    e
                );
                return;
            }
        },
        Err(e) => {
            log::debug!(
                "rerun-guard: stat {} failed for export '{}' (skipping pre-run check): {:#}",
                SUCCESS_FILENAME,
                plan.export_name,
                e
            );
            return;
        }
    };

    if let Some(marker) = marker {
        log::warn!(
            "export '{}': {}",
            plan.export_name,
            rerun_warning_message(&destination_uri_for_manifest(&plan.destination), marker),
        );
    }
}

/// Repair the prefix `_SUCCESS` a `--split --resume` found MISSING with every unit already complete.
pub(crate) fn repair_missing_split_marker(
    dest_config: &crate::config::DestinationConfig,
    family: &str,
) -> Result<()> {
    let ctx = crate::destination::placeholder::PlaceholderContext::for_today(family);
    let expanded = crate::destination::placeholder::expand_destination(dest_config.clone(), &ctx);
    if destination_has_success(&expanded) {
        return Ok(());
    }
    if !crate::pipeline::split::completed_units_tile(dest_config, family) {
        log::warn!(
            "apply --pool --split: prefix _SUCCESS for '{family}' is missing, but the \
             completed unit windows do NOT tile one partition (mixed split generations, \
             or unreadable manifests) — refusing to write a completion marker over a \
             possible gap. Re-run the giant into a fresh prefix, or clear the stale \
             generation's manifests."
        );
        return Ok(());
    }
    seal_prefix_marker(&expanded, SPLIT_SEAL_REMEDY)?;
    log::info!(
        "apply --pool --split: every unit of '{family}' is complete but the prefix \
         _SUCCESS was missing (a crash between the last unit and the marker) — wrote it"
    );
    Ok(())
}

/// False when `--resume` came without `--force` and the export's prefix, expanded for today, is `Complete` for a snapshot or checkpointed export (logged as a skip by `who`).
pub(crate) fn needs_run(
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
    (resume, force): (bool, bool),
    who: &str,
    state: &StateStore,
) -> bool {
    use crate::pipeline::prefix_verdict::{ModeClass, VerdictKind};

    if !resume || (force && !seeded!("apply-force-skips-a-finished-export", true, false)) {
        return true;
    }
    let ctx = crate::destination::placeholder::PlaceholderContext::for_today(&export.name);
    let expanded =
        crate::destination::placeholder::expand_destination(export.destination.clone(), &ctx);
    let v = prefix_gate::resume_verdict(config, &expanded, export, (None, None), state, false);
    let finished = v.state_error.is_none()
        && v.verdict.kind() == VerdictKind::Complete
        && matches!(
            prefix_gate::mode_class(config, export),
            ModeClass::Snapshot | ModeClass::CheckpointedPaging
        );
    if finished {
        log::info!(
            "{who}: skipping '{}' — destination already complete (_SUCCESS, every part in place)",
            export.name
        );
    }
    !finished
}

/// Whether this destination already holds a completed export (`_SUCCESS`).
pub(crate) fn destination_has_success(dest: &crate::config::DestinationConfig) -> bool {
    use crate::manifest::SUCCESS_FILENAME;
    let Ok(d) = crate::destination::create_destination(dest) else {
        return false;
    };
    if !d.capabilities().commit_protocol.leaves_objects_at_rest() {
        return false;
    }
    matches!(d.head(SUCCESS_FILENAME), Ok(Some(_)))
}

/// The `cursor_high` of the success manifest `export` left at `dest`.
pub(super) fn last_success_cursor_high(
    dest: &crate::config::DestinationConfig,
    export: &str,
) -> Option<String> {
    use crate::manifest::{MANIFEST_FILENAME, ManifestStatus, RunManifest};
    let d = crate::destination::create_destination(dest).ok()?;
    if !d.capabilities().commit_protocol.leaves_objects_at_rest() {
        return None;
    }
    let bytes = validate_manifest::read_capped(
        &*d,
        MANIFEST_FILENAME,
        validate_manifest::MANIFEST_MAX_BYTES,
    )
    .ok()?;
    let m: RunManifest = serde_json::from_slice(&bytes).ok()?;
    (m.status == ManifestStatus::Success && m.export_name == export)
        .then_some(m.source.extraction?.cursor_high?)
}

/// Every manifest of a successful run of `export` at `dest`; none when it cannot be read or keeps no objects.
pub(super) fn success_manifests(
    dest: &crate::config::DestinationConfig,
    export: &str,
) -> Vec<crate::manifest::RunManifest> {
    use crate::manifest::{ManifestStatus, RunManifest};
    use crate::pipeline::validate_manifest::{MANIFEST_MAX_BYTES, read_capped};
    let Ok(d) = crate::destination::create_destination(dest) else {
        return Vec::new();
    };
    if !d.capabilities().commit_protocol.leaves_objects_at_rest() {
        return Vec::new();
    }
    crate::manifest::manifest_keys(&*d)
        .unwrap_or_default()
        .iter()
        .filter_map(|key| read_capped(&*d, key, MANIFEST_MAX_BYTES).ok())
        .filter_map(|bytes| serde_json::from_slice::<RunManifest>(&bytes).ok())
        .filter(|m| m.status == ManifestStatus::Success && m.export_name == export)
        .collect()
}

/// Whether a prior `manifest.json` names a completed run with parts; unparseable counts as yes.
fn manifest_describes_completed_parts(bytes: &[u8]) -> bool {
    serde_json::from_slice::<crate::manifest::RunManifest>(bytes)
        .map_or(true, |m| m.committed_part_count() > 0)
}

/// Whether `bytes` is the manifest of this export's failed run over no successful one: the run about to start removes its parts.
fn the_run_removes_what_it_describes(plan: &ResolvedRunPlan, bytes: &[u8]) -> bool {
    use crate::pipeline::dead_parts::{publishes, reads_the_rows_of};
    let Ok(m) = serde_json::from_slice::<crate::manifest::RunManifest>(bytes) else {
        return false;
    };
    let window = crate::plan::ExtractionStrategy::TIME_WINDOW_LABEL;
    let windowed = m.source.extraction.is_some_and(|e| e.strategy == window);
    m.export_name == plan.export_name
        && !publishes(m.status)
        && reads_the_rows_of(plan, &m.run_id, windowed)
        && success_manifests(&plan.destination, &plan.export_name).is_empty()
}

/// The operator-facing body of the rerun-accumulation warning.
fn rerun_warning_message(uri: &str, marker: &str) -> String {
    let way_out = if marker == crate::manifest::SUCCESS_FILENAME {
        "The prior run completed: clear the prefix (or use a new one) before re-running."
    } else {
        "Use --resume to continue the prior run, or clear the prefix first."
    };
    format!(
        "destination prefix '{uri}' already has parts from a prior run ({marker} present) — \
         re-running WITHOUT --resume appends fresh timestamp-named parts alongside the old ones \
         (nothing is overwritten) and rewrites manifest.json to describe only this run, so a glob \
         reader over the prefix will double-count / orphan the old parts. {way_out}"
    )
}

/// Delete the `running` marker written under `run_id` from a cloud prefix.
pub(super) fn retire_running_marker(plan: &ResolvedRunPlan, run_id: &str) {
    use crate::config::DestinationType;
    if matches!(
        plan.destination.destination_type,
        DestinationType::Local | DestinationType::Stdout
    ) {
        return;
    }
    let key = crate::manifest::run_unique_manifest_name(run_id);
    let removed = crate::destination::create_destination(&plan.destination)
        .and_then(|dest| dest.remove(&key));
    if let Err(e) = removed {
        log::debug!(
            "export '{}': could not retire the running marker {key} (not fatal; the ledger \
             says the run ended): {e:#}",
            plan.export_name
        );
    }
}

/// Project the `run_status` ledger's `running` row into the bucket as a schema-less MARKER manifest at run START.
pub(super) fn write_running_manifest(
    plan: &ResolvedRunPlan,
    export_family: &str,
    run_id: &str,
    started_at: &str,
) {
    use crate::config::DestinationType;
    use crate::manifest::{
        MANIFEST_VERSION, ManifestDestination, ManifestSource, ManifestStatus, RunManifest,
    };
    let kind = match plan.destination.destination_type {
        DestinationType::Gcs => "gcs",
        DestinationType::S3 => "s3",
        DestinationType::Azure => "azure",
        DestinationType::Local | DestinationType::Stdout => return,
    };
    let engine = plan.source.source_type.label();
    let manifest = RunManifest {
        row_hash: None,
        split_window: None,
        manifest_version: MANIFEST_VERSION,
        run_id: run_id.to_string(),
        export_family: export_family.to_string(),
        export_name: plan.export_name.clone(),
        mode: "batch".to_string(),
        started_at: started_at.to_string(),
        finished_at: String::new(),
        status: ManifestStatus::Running,
        source: ManifestSource {
            engine: engine.to_string(),
            schema: None,
            table: None,
            extraction: None,
        },
        destination: ManifestDestination {
            kind: kind.to_string(),
            uri: destination_uri_for_manifest(&plan.destination),
        },
        format: String::new(),
        compression: String::new(),
        schema_fingerprint: String::new(),
        row_count: 0,
        part_count: 0,
        parts: Vec::new(),
        checksum_render: None,
        column_checksums: None,
        checksum_key_column: None,
        nulled_cells: None,
        filled_columns: None,
        renamed_columns: None,
    };
    let dest = match crate::destination::create_destination(&plan.destination) {
        Ok(d) => d,
        Err(e) => {
            log::debug!(
                "export '{}': running-manifest destination unavailable (not fatal): {e:#}",
                plan.export_name
            );
            return;
        }
    };
    if let Err(e) = write_manifest_as(&*dest, &manifest, Commit::RunCopyOnly) {
        log::debug!(
            "export '{}': running-manifest write failed (not fatal; gc uses the ledger): {e:#}",
            plan.export_name
        );
    }
}

pub(crate) use crate::manifest::destination_uri_for_manifest;

#[cfg(test)]
pub(crate) mod tests {
    use crate::pipeline::finalize;
    use crate::pipeline::test_warehouse::TEST_WAREHOUSES;
    use crate::plan::test_support::test_plan;

    /// A single export names its report on stderr; one of several, and one whose report was not written, do not.
    #[test]
    fn only_a_single_export_with_a_written_report_names_it() {
        let said = crate::test_stub::stderr_of(
            "pipeline::finalize::tests::only_a_single_export_with_a_written_report_names_it",
            || {
                let dir = tempfile::tempdir().unwrap();
                std::fs::write(dir.path().join("file"), "").unwrap();
                for (multi, folder, run) in [
                    (false, ".", "single"),
                    (true, ".", "one_of_many"),
                    (false, "file", "not_written"),
                    (true, "file", "neither"),
                ] {
                    let _flags = crate::pipeline::run::RenderFlags::set(multi, None);
                    let config = dir.path().join(folder).join("rivet.yaml");
                    let summary = crate::pipeline::RunSummary::stub_for_testing(run, "orders");
                    finalize::finalize_run_report(config.to_str().unwrap(), &summary, "export");
                }
            },
        );
        let reports: Vec<_> = said.lines().filter(|l| l.contains("report:")).collect();
        assert_eq!(reports.len(), 1, "{said}");
        assert!(reports[0].ends_with("runs/single/summary.md"), "{said}");
    }

    /// A cloud run PUTs its `running` marker at start; checked against a stub S3 endpoint.
    #[test]
    fn a_cloud_run_writes_its_running_marker_to_the_prefix() {
        use std::io::{Read, Write};
        let listener = crate::test_stub::bind();
        let addr = listener.local_addr().expect("the stub's address");
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log = std::sync::Arc::clone(&seen);
        std::thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                let mut req = Vec::new();
                let mut buf = [0u8; 8192];
                let head_end = loop {
                    let Ok(n) = stream.read(&mut buf) else {
                        break None;
                    };
                    if n == 0 {
                        break None;
                    }
                    req.extend_from_slice(&buf[..n]);
                    if let Some(i) = req.windows(4).position(|w| w == b"\r\n\r\n") {
                        break Some(i + 4);
                    }
                };
                let Some(head_end) = head_end else { continue };
                let head = String::from_utf8_lossy(&req[..head_end]).to_string();
                let len: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())?
                    })
                    .unwrap_or(0);
                while req.len() < head_end + len {
                    match stream.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => req.extend_from_slice(&buf[..n]),
                    }
                }
                let line = head.lines().next().unwrap_or_default().to_string();
                let status = if line.starts_with("PUT ") {
                    "200 OK\r\nETag: \"e\""
                } else {
                    "404 Not Found"
                };
                log.lock().unwrap().push(line);
                let _ = stream.write_all(
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                );
            }
        });

        let mut plan = test_plan();
        plan.destination = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::S3,
            bucket: Some("b".into()),
            prefix: Some("p/".into()),
            region: Some("us-east-1".into()),
            endpoint: Some(format!("http://{addr}")),
            access_key_env: Some("PATH".into()),
            secret_key_env: Some("PATH".into()),
            ..Default::default()
        };
        finalize::write_running_manifest(&plan, "orders", "run_mark_1", "2026-09-29T00:00:00Z");
        let seen = seen.lock().unwrap().clone();
        assert!(
            seen.iter()
                .any(|l| l.starts_with("PUT /b/p/manifest-run_mark_1.json")),
            "no running marker was written: {seen:?}"
        );
    }

    #[test]
    fn the_run_report_lands_beside_the_config() {
        let d = tempfile::tempdir().unwrap();
        let cfg = d.path().join("rivet.yaml");
        let summary = crate::pipeline::RunSummary::stub_for_testing("run_fin_1", "orders");
        finalize::finalize_run_report(cfg.to_str().unwrap(), &summary, "export");
        let dir = d.path().join(".rivet/runs/run_fin_1");
        assert!(dir.join("summary.json").is_file());
        assert!(dir.join("summary.md").is_file());
    }

    /// The rerun guard must apply to every destination that can actually hold a previous run's parts.
    #[test]
    fn the_rerun_guard_applies_to_every_destination_that_can_hold_a_prior_run() {
        use crate::config::{DestinationConfig, DestinationType};

        let protocol_of = |t: DestinationType, path: Option<String>| {
            let cfg = DestinationConfig {
                destination_type: t,
                path,
                ..Default::default()
            };
            crate::destination::create_destination(&cfg)
                .expect("destination builds")
                .capabilities()
                .commit_protocol
        };

        let tmp = tempfile::tempdir().expect("tempdir");
        let local = protocol_of(
            DestinationType::Local,
            Some(tmp.path().to_string_lossy().into_owned()),
        );
        assert!(
            prefix_guard_applies(local),
            "a local prefix is precisely where a second export overwrites the first"
        );

        let stdout = protocol_of(DestinationType::Stdout, None);
        assert!(
            !prefix_guard_applies(stdout),
            "stdout has no prefix to collide on — probing it would stat nothing"
        );

        assert_ne!(
            local, stdout,
            "if both destinations reported one protocol the assertions above would be vacuous"
        );
    }

    /// The manifest pass overturns a per-file pass ONLY when all three conditions hold.
    #[test]
    fn the_manifest_pass_downgrades_only_a_fatal_verdict_on_a_run_that_had_passed() {
        use crate::pipeline::validate_manifest::ManifestVerification;
        let v = |passed: bool, manifest_found: bool| ManifestVerification {
            passed,
            manifest_found,
            legacy_run: !manifest_found,
            parts_verified: 0,
            parts_md5_verified: 0,
            parts_failed: 0,
            success_marker_consistent: true,
            manifest_self_consistent: true,
            failures: Vec::new(),
            depth_level: "full".into(),
        };

        assert!(
            should_downgrade_validated(&v(false, true), Some(true)),
            "a FATAL manifest verdict on a run that passed its file check is the whole point"
        );
        assert!(
            !should_downgrade_validated(&v(true, true), Some(true)),
            "a passing manifest pass must not fail a run — `delete !` makes it do exactly that"
        );
        assert!(
            !should_downgrade_validated(&v(false, false), Some(true)),
            "a LEGACY run has no manifest to be judged by and keeps the verdict it earned"
        );
        let unread = ManifestVerification::unread("the store did not answer".into());
        assert!(
            should_downgrade_validated(&unread, Some(true)),
            "a manifest the store did not return is no pass"
        );
        assert!(!should_downgrade_validated(&unread, None));
        assert!(
            !should_downgrade_validated(&v(false, true), None),
            "there is nothing to downgrade from — writing Some(false) would claim a verdict \
             the run never reached"
        );
        assert!(
            !should_downgrade_validated(&v(false, true), Some(false)),
            "already failed; the downgrade is not a second opinion"
        );
    }

    use crate::config::{DestinationConfig, DestinationType};
    use crate::manifest::destination_uri_for_manifest;
    use crate::pipeline::finalize::{
        check_run_integrity, check_success_gate_for_resume, destination_has_success,
        earlier_folders, finalize_export, finalize_export_records, finalize_manifest,
        finalize_validate_manifest, manifest_describes_completed_parts, manifest_landed_line,
        mark_before_a_run, mark_unmarked_runs_of, may_replace_the_manifest, needs_run,
        note_an_unmarked_prefix, prefix_guard_applies, release_held_marker,
        repair_missing_split_marker, rerun_warning_message, run_put_nothing_at_the_destination,
        seal_an_unmarked_run, should_downgrade_validated, stands_on_a_later_day,
        warn_if_prefix_has_completed_run,
    };
    use crate::pipeline::manifest_writer::{Delivery, Marker};
    use crate::pipeline::quality_readback::SplitQuality;
    use crate::pipeline::summary::{FailedAfterDelivery, RunSummary};
    use crate::state::StateStore;

    fn cfg_local(path: Option<&str>, prefix: Option<&str>) -> DestinationConfig {
        DestinationConfig {
            destination_type: DestinationType::Local,
            prefix: prefix.map(str::to_string),
            path: path.map(str::to_string),
            ..Default::default()
        }
    }

    /// ADR-0028: the seam applies the ledger — Form-B checksums land on the summary (keyed), and the ledger is TAKEN (emptied) so a hypothetical second application cannot double-record.
    #[test]
    fn finalize_export_records_applies_pin_and_harvest_on_the_failure_path() {
        use arrow::datatypes::{DataType, Field, Schema};
        let mut summary = crate::pipeline::summary::RunSummary::default();
        summary
            .ledger
            .observe(crate::pipeline::commit::Observations {
                drift_schema: Some(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                ..Default::default()
            });
        summary.ledger.contribute_checksums(
            crate::pipeline::commit::UnitId::Run,
            &[("id".to_string(), 5u64)].into(),
            Some("id".into()),
        );

        finalize_export_records(&mut summary);

        assert!(
            summary.schema_fingerprint.is_some(),
            "a FAILED run must record the fingerprint it OBSERVED — the Failed              manifest otherwise falls back to the stale open baseline"
        );
        assert_eq!(
            summary
                .column_checksums
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["id"],
            "a FAILED run must still harvest Form-B for its durable parts"
        );
        assert!(
            summary.ledger.integrity.column_checksums.is_empty(),
            "ledger is taken"
        );
    }

    #[test]
    fn finalize_export_harvests_the_ledger_and_takes_it() {
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let mut summary = crate::pipeline::summary::RunSummary::default();
        summary.ledger.contribute_checksums(
            crate::pipeline::commit::UnitId::Run,
            &[("v".to_string(), 9u64)].into(),
            Some("id".into()),
        );

        finalize_export(&plan, None, None, &mut summary).expect("state-free seam must succeed");

        assert_eq!(
            summary
                .column_checksums
                .iter()
                .map(|c| (c.name.as_str(), c.checksum.as_str()))
                .collect::<Vec<_>>(),
            vec![("v", "9")],
            "the seam must harvest the ledger's Form-B checksums into the summary"
        );
        assert_eq!(summary.checksum_key_column.as_deref(), Some("id"));
        assert!(
            summary.ledger.integrity.column_checksums.is_empty(),
            "the seam must TAKE the ledger — a second application must find nothing"
        );

        finalize_export(&plan, None, None, &mut summary).expect("idempotent on an empty ledger");
        assert_eq!(summary.column_checksums.len(), 1);
    }

    /// ADR-0028: the seam's shape-drift arm — the ONE guard deciding whether the advisory warn runs.
    #[test]
    fn finalize_export_shape_warn_fires_only_when_enabled_and_fed() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::StateStore::open_in_memory().unwrap();

        let shape_of = |bytes: u64| -> std::collections::BTreeMap<String, u64> {
            [("payload".to_string(), bytes)].into()
        };
        let warned = |summary: &crate::pipeline::summary::RunSummary| {
            summary.journal.warnings().iter().any(|e| {
                matches!(&e.event, crate::journal::RunEvent::Warning { context, .. }
                    if context.starts_with("shape_drift:"))
            })
        };

        state
            .schemas()
            .detect_shape_drift("public.orders", &shape_of(10), 2.0)
            .unwrap();

        let mut plan = fin_plan(dir.path());
        plan.shape_drift_warn_factor = 2.0;
        let mut summary = crate::pipeline::summary::RunSummary::default();
        summary
            .ledger
            .observe(crate::pipeline::commit::Observations {
                column_max_bytes: shape_of(100),
                ..Default::default()
            });
        finalize_export(&plan, Some(&state), None, &mut summary).unwrap();
        assert!(
            warned(&summary),
            "a 10× column growth with warn_factor 2.0 must journal a shape_drift warning"
        );

        let mut plan = fin_plan(dir.path());
        plan.shape_drift_warn_factor = 0.0;
        let mut summary = crate::pipeline::summary::RunSummary::default();
        summary
            .ledger
            .observe(crate::pipeline::commit::Observations {
                column_max_bytes: shape_of(100_000),
                ..Default::default()
            });
        finalize_export(&plan, Some(&state), None, &mut summary).unwrap();
        assert!(
            !warned(&summary),
            "shape_drift_warn_factor 0.0 means DISABLED — the seam must not warn"
        );
    }

    fn quality(
        rows: Option<usize>,
        nulls: &[(&str, f64)],
        unique: &[&str],
    ) -> crate::config::QualityConfig {
        crate::config::QualityConfig {
            row_count_min: rows,
            row_count_max: None,
            null_ratio_max: nulls.iter().map(|(c, r)| (c.to_string(), *r)).collect(),
            unique_columns: unique.iter().map(|c| c.to_string()).collect(),
            unique_max_entries: Some(10),
        }
    }

    /// One observation carrying `nulls` NULLs in `name` and `ids` hashed under `id`.
    fn measured(nulls: usize, ids: &[u64]) -> crate::pipeline::commit::Observations {
        let mut quality = crate::quality::QualityTracker::default();
        quality.null_counts.insert("name".into(), nulls);
        quality
            .unique_sets
            .insert("id".into(), ids.iter().copied().collect());
        quality
            .unique_non_null_counts
            .insert("id".into(), ids.len());
        crate::pipeline::commit::Observations {
            quality,
            ..Default::default()
        }
    }

    /// The seam is the quality gate's one home: with no rules it decides nothing, with rules it records the verdict, and a `Fail` issue is a typed exit-3 error whose text is the shared failure contract.
    #[test]
    fn finalize_export_grades_the_quality_rules_once_for_every_runner() {
        use crate::pipeline::summary::RunSummary;
        let dir = tempfile::tempdir().unwrap();

        let plan = fin_plan(dir.path());
        let mut summary = RunSummary {
            total_rows: 3,
            ..Default::default()
        };
        finalize_export(&plan, None, None, &mut summary).unwrap();
        assert_eq!(summary.quality_passed, None, "no rules, no verdict");

        let mut plan = fin_plan(dir.path());
        plan.quality = Some(quality(Some(3), &[], &[]));
        let mut summary = RunSummary {
            total_rows: 3,
            ..Default::default()
        };
        finalize_export(&plan, None, None, &mut summary).unwrap();
        assert_eq!(summary.quality_passed, Some(true));

        plan.quality = Some(quality(Some(100), &[], &[]));
        let mut summary = RunSummary::default();
        let err = finalize_export(&plan, None, None, &mut summary).expect_err("3 < 100 must fail");
        assert!(
            crate::error::code_of(&err) == Some(crate::error::codes::RUN_QUALITY_FAILED),
            "a quality failure is a typed data-integrity error"
        );
        assert_eq!(crate::error::classify_exit(&err), 3);
        let msg = err.to_string();
        assert!(
            msg.contains("export 'public.orders': 1 quality check(s) failed:\n  - row_count 0 below minimum 100"),
            "{msg}"
        );
        assert_eq!(summary.quality_passed, Some(false));
        assert!(
            summary.journal.quality_issues().iter().any(|e| matches!(
                &e.event,
                crate::journal::RunEvent::QualityIssue { severity, .. } if severity == "FAIL"
            )),
            "the failing check is journaled"
        );
    }

    /// The units of a split grade nothing themselves; the last one grades the rows of all, under the export's own name.
    #[test]
    fn finalize_export_grades_a_split_once_over_the_whole() {
        use crate::pipeline::summary::RunSummary;
        let dir = tempfile::tempdir().unwrap();
        let mut plan = fin_plan(dir.path());
        plan.is_split_unit = true;
        plan.quality = Some(quality(Some(4), &[], &["id"]));
        let units = ["orders#0", "orders#1"];
        let split = SplitQuality::new("orders".into(), units.map(String::from).into_iter(), vec![]);
        let mut finish = |unit: &str| {
            plan.export_name = unit.into();
            let mut summary = RunSummary {
                total_rows: 2,
                ..Default::default()
            };
            summary.ledger.observe(measured(0, &[7, 8]));
            let graded = finalize_export(&plan, None, Some(&split), &mut summary);
            (graded, summary.quality_passed)
        };
        let (first, verdict) = finish("orders#0");
        first.unwrap();
        assert_eq!(verdict, None, "the whole is not known yet");
        let (last, verdict) = finish("orders#1");
        assert_eq!(verdict, Some(false));
        let msg = last.unwrap_err().to_string();
        assert!(
            msg.contains("export 'orders': 1 quality check(s) failed:\n  - column 'id': 2 duplicate values out of 4 rows"),
            "{msg}"
        );
    }

    /// The gate reads the MERGED measurements: two sinks that each saw `id = 7` once are a duplicate together, and their NULL counts add into one ratio.
    #[test]
    fn finalize_export_quality_gate_merges_every_sinks_measurements() {
        use crate::pipeline::summary::RunSummary;
        let dir = tempfile::tempdir().unwrap();
        let mut plan = fin_plan(dir.path());
        plan.quality = Some(quality(None, &[("name", 0.5)], &["id"]));

        let mut summary = RunSummary {
            total_rows: 4,
            ..Default::default()
        };
        summary.ledger.observe(measured(1, &[7, 8]));
        summary.ledger.observe(measured(2, &[7, 9]));
        let err = finalize_export(&plan, None, None, &mut summary).expect_err("merged must fail");
        let msg = err.to_string();
        assert!(
            msg.contains("2 quality check(s) failed:\n  - column 'name': null ratio 0.7500 exceeds threshold 0.5000\n  - column 'id': 1 duplicate values out of 4 rows"),
            "{msg}"
        );

        let mut summary = RunSummary {
            total_rows: 4,
            ..Default::default()
        };
        let mut capped = measured(0, &[1, 2, 3, 4]);
        capped.quality.unique_capped.insert("id".into());
        summary.ledger.observe(capped);
        finalize_export(&plan, None, None, &mut summary).unwrap();
        assert_eq!(summary.quality_passed, Some(true));
        assert!(
            summary.journal.quality_issues().iter().any(|e| matches!(
                &e.event,
                crate::journal::RunEvent::QualityIssue { severity, message }
                    if severity == "WARN" && message.contains("capped at 10 entries")
            )),
            "the cap warning is journaled"
        );
    }

    fn fin_plan(dest: &std::path::Path) -> crate::plan::ResolvedRunPlan {
        crate::plan::ResolvedRunPlan {
            export_name: "public.orders".into(),
            destination: cfg_local(Some(&dest.to_string_lossy()), None),
            ..test_plan()
        }
    }

    /// Every corner of "did the run put anything at the destination".
    #[test]
    fn only_an_unsuccessful_run_with_no_part_at_the_destination_leaves_the_prefix_alone() {
        let with_part = |status: &str| {
            let mut s = RunSummary::stub_for_testing("r", String::from("e"));
            s.status = status.into();
            s.manifest_parts.push(crate::manifest::ManifestPart {
                part_id: 1,
                path: "part-000001.parquet".into(),
                rows: 5,
                size_bytes: 7,
                content_fingerprint: "xxh3:1".into(),
                content_md5: String::new(),
                status: crate::manifest::PartStatus::Committed,
            });
            s
        };
        let bare = |status: &str| {
            let mut s = RunSummary::stub_for_testing("r", String::from("e"));
            s.status = status.into();
            s
        };

        for status in ["skipped", "failed", "interrupted"] {
            assert!(
                run_put_nothing_at_the_destination(&bare(status), 0),
                "a {status} run wrote no part"
            );
            assert!(
                run_put_nothing_at_the_destination(&with_part(status), 0),
                "a {status} run that only adopted the parts of the run it resumes wrote none"
            );
            assert!(
                !run_put_nothing_at_the_destination(&bare(status), 1),
                "a {status} run whose part landed, in a manifest or not, wrote"
            );
        }
        assert!(
            !run_put_nothing_at_the_destination(&bare("success"), 0),
            "a successful run always writes its manifest, parts or not"
        );
        assert!(!run_put_nothing_at_the_destination(
            &with_part("success"),
            1
        ));
    }

    #[test]
    fn the_only_run_of_a_prefix_records_its_failure_and_a_skipped_one_records_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let bare = |status: &str| {
            let mut s = fin_summary(&plan, status);
            s.manifest_parts.clear();
            s
        };

        let skipped = finalize_manifest(&plan, "e", &state, &bare("skipped"), "export");
        assert!(skipped.left_alone && skipped.delivery.delivered());
        assert!(
            std::fs::read_dir(dir.path()).unwrap().next().is_none(),
            "a skipped run with no parts writes nothing, manifest or not"
        );

        let failed = finalize_manifest(&plan, "e", &state, &bare("failed"), "export");
        assert!(!failed.left_alone && failed.delivery.delivered());
        assert_eq!(
            read_manifest(dir.path()).status,
            crate::manifest::ManifestStatus::Failed,
            "the prefix held no manifest: the failed run's is the one record there"
        );
        assert!(!dir.path().join("_SUCCESS").exists());

        let before = std::fs::read(dir.path().join("manifest.json")).unwrap();
        let mut again = bare("failed");
        again.run_id = "finrun2".into();
        assert!(finalize_manifest(&plan, "e", &state, &again, "export").left_alone);
        assert_eq!(
            std::fs::read(dir.path().join("manifest.json")).unwrap(),
            before,
            "the next failed run leaves the earlier record as it is"
        );
    }

    /// A streaming destination skips the manifest and says so; a prefix destination writes it.
    #[test]
    fn a_streaming_destination_is_skipped_and_a_prefix_destination_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let mut plan = fin_plan(dir.path());
        let written =
            finalize_manifest(&plan, "e", &state, &fin_summary(&plan, "success"), "export");
        assert!(!written.delivery.skipped_streaming() && written.delivery.marker_written());

        plan.destination = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Stdout,
            ..Default::default()
        };
        let skipped =
            finalize_manifest(&plan, "e", &state, &fin_summary(&plan, "success"), "export");
        assert!(skipped.delivery.skipped_streaming() && skipped.delivery.delivered());
        assert_ne!(skipped.delivery, Delivery::nothing_owed());
    }

    /// The manifest log line names what the prefix holds: with its marker, without one, or nothing for a streaming destination.
    #[test]
    fn the_manifest_log_line_says_what_the_prefix_holds() {
        use crate::pipeline::manifest_writer::Marker;
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let written =
            finalize_manifest(&plan, "e", &state, &fin_summary(&plan, "success"), "export");
        let manifest = read_manifest(dir.path());
        let line =
            |delivery: &Delivery| manifest_landed_line("export", "orders", &manifest, delivery);

        assert_eq!(
            line(&written.delivery),
            "export 'orders': manifest.json written (1 parts, 5 rows) + _SUCCESS"
        );
        assert_eq!(
            line(&Delivery::Delivered {
                marker: Marker::NotOwed
            }),
            "export 'orders': manifest.json written (1 parts, 5 rows)"
        );
        assert_eq!(
            line(&Delivery::Delivered {
                marker: Marker::Streaming
            }),
            "export 'orders': manifest skipped (streaming destination)"
        );
    }

    /// What the older rows hold is in the manifest of the run that found it, and no key of it in any other.
    #[test]
    fn the_manifest_states_what_the_older_rows_hold() {
        let written = |earlier| {
            let dir = tempfile::tempdir().unwrap();
            let plan = fin_plan(dir.path());
            let state = crate::state::StateStore::open_in_memory().unwrap();
            let mut summary = fin_summary(&plan, "success");
            summary.earlier_rows = earlier;
            finalize_manifest(&plan, "e", &state, &summary, "export");
            let manifest = read_manifest(dir.path());
            (manifest.filled_columns, manifest.renamed_columns)
        };
        let filled = vec![crate::manifest::ColumnFill {
            column: "d".into(),
            value: crate::types::FillValue::Text("7".into()),
        }];
        let renamed = vec![crate::manifest::ColumnRename {
            from: "a".into(),
            to: "c".into(),
            parts_before: None,
        }];
        let mut earlier = crate::pipeline::changed_columns::EarlierRows::default();
        assert_eq!(written(earlier.clone()), (None, None));
        earlier.filled = filled.clone();
        earlier.renamed = renamed.clone();
        assert_eq!(written(earlier), (Some(filled), Some(renamed)));
    }

    /// A manifest that cannot be written reaches the stop with the text that names the parts it leaves unnamed.
    #[test]
    fn a_manifest_write_that_fails_carries_its_text_to_the_stop() {
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let summary = fin_summary(&plan, "success");
        std::fs::create_dir(dir.path().join("manifest.json")).unwrap();
        let state = crate::state::StateStore::open_in_memory().unwrap();

        let done = finalize_manifest(&plan, "e", &state, &summary, "export");

        let err = done.delivery.stop().unwrap_err();
        assert!(
            err.to_string()
                .starts_with("the manifest write FAILED, so the prefix has 1 durable part(s)"),
            "{err}"
        );
        assert_eq!(
            crate::error::error_code(&err),
            Some(crate::error::codes::DEST_MANIFEST_NOT_WRITTEN.id)
        );
    }

    #[test]
    fn a_run_that_failed_before_its_first_write_leaves_the_complete_export_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        finalize_manifest(&plan, "e", &state, &fin_summary(&plan, "success"), "export");
        let before = |name: &str| std::fs::read(dir.path().join(name)).unwrap();
        let (marker, manifest) = (before("_SUCCESS"), before("manifest.json"));

        let mut never_connected = fin_summary(&plan, "failed");
        never_connected.run_id = "finrun2".into();
        never_connected.manifest_parts.clear();
        let done = finalize_manifest(&plan, "e", &state, &never_connected, "export");

        assert_eq!(
            (done.delivery, done.left_alone),
            (Delivery::nothing_owed(), true),
            "an untouched prefix is not a manifest gap"
        );
        assert_eq!(before("_SUCCESS"), marker);
        assert_eq!(before("manifest.json"), manifest);
        let mut resumed = fin_summary(&plan, "failed");
        resumed.run_id = "finrun3".into();
        assert!(
            finalize_manifest(&plan, "e", &state, &resumed, "export").left_alone,
            "a resume that adopted parts and wrote none of its own leaves the record too"
        );
        assert_eq!(before("manifest.json"), manifest);
        assert!(
            !dir.path().join("manifest-finrun2.json").exists(),
            "the failed run leaves no per-run manifest either"
        );

        plan.parts_landed
            .store(1, std::sync::atomic::Ordering::Relaxed);
        finalize_manifest(&plan, "e", &state, &never_connected, "export");
        assert_eq!(
            read_manifest(dir.path()).status,
            crate::manifest::ManifestStatus::Failed,
            "a part landed: the prefix is no longer the export the marker described"
        );
        assert!(!dir.path().join("_SUCCESS").exists());
    }

    /// A summary that carries everything finalize_manifest is supposed to surface into the manifest.
    /// A summary that counts a committed file its manifest never recorded.
    fn incoherent_summary() -> RunSummary {
        let mut s = RunSummary::stub_for_testing("finrun", "orders");
        s.files_committed = 1;
        s
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "summary↔manifest coherence violated at finalize_manifest")]
    fn a_debug_build_stops_on_a_summary_its_manifest_contradicts() {
        check_run_integrity(&test_plan(), &incoherent_summary(), "export");
    }

    #[test]
    #[cfg(not(debug_assertions))]
    fn a_release_build_warns_on_a_summary_its_manifest_contradicts_and_goes_on() {
        let warning = check_run_integrity(&test_plan(), &incoherent_summary(), "export");
        assert!(
            warning.is_some_and(|w| w.starts_with(
                "export 'orders': run-integrity invariant violated — summary.files_committed (1)"
            )),
            "a release build must warn and go on"
        );
    }

    #[test]
    fn a_coherent_summary_passes_the_integrity_check_in_every_build() {
        let s = RunSummary::stub_for_testing("finrun", "orders");
        assert_eq!(check_run_integrity(&test_plan(), &s, "export"), None);
    }

    fn fin_summary(plan: &crate::plan::ResolvedRunPlan, status: &str) -> RunSummary {
        let mut s = RunSummary::stub_for_testing("finrun", plan.export_name.clone());
        s.status = status.into();
        s.schema_fingerprint = Some("xxh3:00000000feedface".into());
        s.manifest_parts.push(crate::manifest::ManifestPart {
            part_id: 1,
            path: "part-000001.parquet".into(),
            rows: 5,
            size_bytes: 7,
            content_fingerprint: "xxh3:1".into(),
            content_md5: String::new(),
            status: crate::manifest::PartStatus::Committed,
        });
        s.column_checksums = vec![crate::manifest::ColumnChecksum {
            name: "id".into(),
            checksum: "42".into(),
        }];
        s.checksum_key_column = Some("id".into());
        s.cursor_column = Some("updated_at".into());
        s.cursor_low = Some("2026-01-01".into());
        s.from_first_key = Some(false);
        s.cursor_high = Some("2026-02-01".into());
        s.journal
            .record(crate::journal::RunEvent::PlanResolved(Box::new(
                crate::journal::PlanSnapshot {
                    row_hash: None,
                    export_name: plan.export_name.clone(),
                    base_query: plan.base_query.to_string(),
                    strategy: "snapshot".into(),
                    format: "parquet".into(),
                    compression: "none".into(),
                    destination_type: "local".into(),
                    tuning_profile: "balanced".into(),
                    batch_size: 1000,
                    validate: false,
                    reconcile: false,
                    resume: false,
                    chunk_key: None,
                    resumable: false,
                },
            )));
        s
    }

    /// A `--validate` run removes the earlier `_SUCCESS`, holds its own, and publishes it only when asked.
    #[test]
    fn a_validate_run_holds_its_success_marker_until_published() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = fin_plan(dir.path());
        let state = StateStore::open_in_memory().unwrap();
        let marker = dir.path().join("_SUCCESS");
        finalize_manifest(&plan, "e", &state, &fin_summary(&plan, "success"), "export");
        let earlier = std::fs::read(&marker).expect("a run without --validate writes _SUCCESS");

        plan.validate = true;
        let mut next = fin_summary(&plan, "success");
        next.run_id = "next".into();
        let done = finalize_manifest(&plan, "e", &state, &next, "export");
        assert!(!marker.exists(), "no _SUCCESS before the verdict");
        assert!(dir.path().join("manifest.json").exists());
        let body = done
            .delivery
            .held_marker()
            .expect("the held marker")
            .to_owned();
        assert_ne!(body.as_bytes(), earlier.as_slice());

        assert_eq!(
            release_held_marker(&plan, &mut next, done.delivery, true, "export"),
            Delivery::Delivered {
                marker: crate::pipeline::manifest_writer::Marker::Written
            }
        );
        let manifest = std::fs::read(dir.path().join("manifest.json")).unwrap();
        assert_eq!(
            std::fs::read_to_string(&marker).unwrap(),
            crate::manifest::success_marker_body(&manifest)
        );
    }

    fn read_manifest(dir: &std::path::Path) -> crate::manifest::RunManifest {
        serde_json::from_slice(&std::fs::read(dir.join("manifest.json")).unwrap()).unwrap()
    }

    #[test]
    fn the_rerun_warning_counts_only_a_successful_manifest_with_parts_as_a_prior_run() {
        let bytes_for = |status: &str, keep_parts: bool| {
            let dir = tempfile::tempdir().unwrap();
            let plan = fin_plan(dir.path());
            let state = crate::state::StateStore::open_in_memory().unwrap();
            let mut summary = fin_summary(&plan, status);
            if !keep_parts {
                summary.manifest_parts.clear();
                summary.total_rows = 0;
            }
            finalize_manifest(&plan, "e", &state, &summary, "export");
            std::fs::read(dir.path().join("manifest.json")).unwrap()
        };
        assert!(manifest_describes_completed_parts(&bytes_for(
            "success", true
        )));
        assert!(
            !manifest_describes_completed_parts(&bytes_for("failed", false)),
            "a failed run with no parts left nothing a re-run could double-count"
        );
        assert!(
            manifest_describes_completed_parts(&bytes_for("failed", true)),
            "a failed run's durable parts double-count under a re-run too"
        );
        assert!(!manifest_describes_completed_parts(&bytes_for(
            "success", false
        )));
        assert!(manifest_describes_completed_parts(b"not json"));
    }

    #[test]
    fn finalize_manifest_success_writes_full_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let summary = fin_summary(&plan, "success");

        finalize_manifest(&plan, "e", &state, &summary, "export");

        let m = read_manifest(dir.path());
        assert_eq!(m.status, crate::manifest::ManifestStatus::Success);
        assert_eq!(m.run_id, "finrun");
        assert_eq!(m.parts.len(), 1);
        assert_eq!(m.row_count, 5);
        assert_eq!(m.schema_fingerprint, "xxh3:00000000feedface");
        assert_eq!(
            m.column_checksums.as_ref().map(|c| c.len()),
            Some(1),
            "Form B checksums must land in the manifest"
        );
        assert_eq!(m.checksum_key_column.as_deref(), Some("id"));
        let ex = m.source.extraction.as_ref().expect("extraction section");
        assert_eq!(ex.cursor_low.as_deref(), Some("2026-01-01"));
        assert_eq!(ex.from_first_key, Some(false));
        assert_eq!(ex.cursor_high.as_deref(), Some("2026-02-01"));
        assert_eq!(m.source.engine, "postgres");
        assert_eq!(m.source.schema.as_deref(), Some("public"));
        assert_eq!(m.source.table.as_deref(), Some("orders"));
        assert!(
            dir.path().join("_SUCCESS").exists(),
            "success run gets _SUCCESS"
        );
        assert!(
            dir.path().join("manifest-finrun.json").exists(),
            "run-unique manifest copy beside the canonical"
        );
    }

    #[test]
    fn finalize_manifest_failed_run_records_failed_and_no_success_marker() {
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let summary = fin_summary(&plan, "failed");

        finalize_manifest(&plan, "e", &state, &summary, "export");

        let m = read_manifest(dir.path());
        assert_eq!(m.status, crate::manifest::ManifestStatus::Failed);
        assert!(
            !dir.path().join("_SUCCESS").exists(),
            "a failed run must never leave a _SUCCESS marker"
        );
    }

    #[test]
    fn finalize_manifest_splits_schema_table_only_on_a_real_dot() {
        for name in ["orders", "public.", ".orders"] {
            let dir = tempfile::tempdir().unwrap();
            let plan = fin_plan(dir.path());
            let state = crate::state::StateStore::open_in_memory().unwrap();
            let mut summary = fin_summary(&plan, "success");
            summary.export_name = name.into();

            finalize_manifest(&plan, "e", &state, &summary, "export");

            let m = read_manifest(dir.path());
            assert_eq!(m.source.schema, None, "export_name {name:?}");
            assert_eq!(m.source.table, None, "export_name {name:?}");
        }
    }

    /// The declared table is the source's identity.
    #[test]
    fn a_declared_table_is_split_per_engine_and_a_mongo_name_is_never_split() {
        use crate::config::SourceType::{Mongo, Postgres};
        for (engine, declared, schema, table) in [
            (
                Postgres,
                Some("public.orders"),
                Some("public"),
                Some("orders"),
            ),
            (Postgres, Some("orders"), None, Some("orders")),
            (Postgres, Some(".orders"), None, Some(".orders")),
            (Postgres, Some("public."), None, Some("public.")),
            (Mongo, Some("bh4.orders"), None, Some("bh4.orders")),
            (Mongo, Some("orders"), None, Some("orders")),
            (Mongo, None, None, None),
        ] {
            let case = format!("{engine:?} table {declared:?}");
            let dir = tempfile::tempdir().unwrap();
            let mut plan = fin_plan(dir.path());
            plan.source.source_type = engine;
            plan.source_table = declared.map(str::to_string);
            let state = crate::state::StateStore::open_in_memory().unwrap();
            let summary = fin_summary(&plan, "success");
            assert_eq!(summary.export_name, "public.orders");

            finalize_manifest(&plan, "e", &state, &summary, "export");

            let m = read_manifest(dir.path());
            assert_eq!(m.source.schema.as_deref(), schema, "{case}");
            assert_eq!(m.source.table.as_deref(), table, "{case}");
        }
    }

    /// The cursor range is the run's incremental evidence.
    #[test]
    fn a_cursor_range_is_recorded_when_the_run_knows_the_column_or_the_high_bound() {
        for (column, high) in [
            (Some("updated_at"), None),
            (None, Some("2026-02-01")),
            (None, None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let plan = fin_plan(dir.path());
            let state = crate::state::StateStore::open_in_memory().unwrap();
            let mut summary = fin_summary(&plan, "success");
            summary.cursor_column = column.map(str::to_string);
            summary.cursor_high = high.map(str::to_string);

            finalize_manifest(&plan, "e", &state, &summary, "export");

            let m = read_manifest(dir.path());
            let ex = m.source.extraction.as_ref().expect("extraction section");
            let case = format!("column {column:?} high {high:?}");
            assert_eq!(ex.cursor_column.as_deref(), column, "{case}");
            assert_eq!(ex.cursor_high.as_deref(), high, "{case}");
            let low = (column.is_some() || high.is_some()).then_some("2026-01-01");
            assert_eq!(ex.cursor_low.as_deref(), low, "{case}");
        }
    }

    /// The end-of-run manifest pass reads the destination.
    #[test]
    fn the_manifest_pass_withdraws_validated_when_a_declared_part_is_not_at_the_destination() {
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let mut summary = fin_summary(&plan, "success");
        summary.validated = Some(true);

        finalize_validate_manifest(TEST_WAREHOUSES, &plan, &mut summary, "export");
        assert_eq!(
            summary.validated,
            Some(true),
            "a prefix with no manifest keeps the file-row verdict"
        );

        finalize_manifest(&plan, "e", &state, &summary, "export");
        assert!(dir.path().join("manifest.json").is_file());
        assert!(!dir.path().join("part-000001.parquet").exists());
        finalize_validate_manifest(TEST_WAREHOUSES, &plan, &mut summary, "export");
        assert_eq!(
            summary.validated,
            Some(false),
            "the manifest declares a part the destination does not hold"
        );
    }

    /// A store that cannot be opened or read back leaves a recorded could-not-verify verdict and no pass.
    #[test]
    fn the_manifest_pass_withdraws_validated_when_the_store_does_not_answer() {
        let dir = tempfile::tempdir().unwrap();
        let past_the_cap = std::fs::File::create(dir.path().join("manifest.json")).unwrap();
        past_the_cap
            .set_len(crate::manifest::MANIFEST_MAX_BYTES + 1)
            .unwrap();
        let unopenable = DestinationConfig {
            destination_type: DestinationType::Gcs,
            bucket: Some("rivet-no-such-bucket".into()),
            credentials_file: Some("/nonexistent/rivet-key.json".into()),
            ..Default::default()
        };
        let unreadable = fin_plan(dir.path()).destination;
        for (case, destination) in [("not opened", unopenable), ("not read", unreadable)] {
            let plan = crate::plan::ResolvedRunPlan {
                destination,
                ..test_plan()
            };
            let mut summary = fin_summary(&plan, "success");
            summary.validated = Some(true);

            finalize_validate_manifest(TEST_WAREHOUSES, &plan, &mut summary, "export");

            let v = summary.manifest_verification.expect("a verdict");
            assert_eq!(summary.validated, Some(false), "{case}");
            assert_eq!(v.failures.len(), 1, "{case}");
            assert_eq!(
                v.failures[0].error_code(),
                "RIVET_VERIFY_MANIFEST_READ_ERROR",
                "{case}"
            );
            assert!(!v.has_verified_wrong_failure() && !v.legacy_run, "{case}");
        }
    }

    /// An earlier run's manifest copy the store does not return is no verdict on this run: `rivet validate` reports it.
    #[test]
    fn the_manifest_pass_keeps_validated_over_an_unread_copy_of_an_earlier_run() {
        use crate::pipeline::validate_manifest::{ValidateDepth, verify_at_destination};
        let dir = tempfile::tempdir().unwrap();
        let plan = fin_plan(dir.path());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let mut summary = fin_summary(&plan, "success");
        summary.validated = Some(true);
        finalize_manifest(&plan, "e", &state, &summary, "export");
        std::fs::write(dir.path().join("part-000001.parquet"), b"PARTONE").unwrap();
        let copy = crate::manifest::run_unique_manifest_name("earlier");
        let past_the_cap = std::fs::File::create(dir.path().join(copy)).unwrap();
        past_the_cap
            .set_len(crate::manifest::MANIFEST_MAX_BYTES + 1)
            .unwrap();

        let dest = crate::destination::create_destination(&plan.destination).unwrap();
        let command =
            verify_at_destination(TEST_WAREHOUSES, &*dest, "", ValidateDepth::Full).unwrap();
        assert!(command.could_not_verify() && !command.passed, "{command:?}");

        finalize_validate_manifest(TEST_WAREHOUSES, &plan, &mut summary, "export");
        let v = summary.manifest_verification.expect("a verdict");
        assert_eq!(summary.validated, Some(true), "{v:?}");
        assert!(v.passed && !v.could_not_verify(), "{v:?}");
    }

    /// `--validate` of a run that only `--reconcile` failed grades its parts: an intact one passes, a missing one is named.
    #[test]
    fn a_failed_reconcile_neither_fails_nor_hides_the_manifest_pass() {
        let graded = |by_reconcile: bool, part: Option<&[u8]>| {
            let dir = tempfile::tempdir().unwrap();
            let plan = fin_plan(dir.path());
            let state = crate::state::StateStore::open_in_memory().unwrap();
            let mut summary = fin_summary(&plan, "failed");
            summary.failed_after_delivery = by_reconcile.then_some(FailedAfterDelivery::Reconcile);
            summary.validated = Some(true);
            if let Some(bytes) = part {
                std::fs::write(dir.path().join("part-000001.parquet"), bytes).unwrap();
            }
            finalize_manifest(&plan, "e", &state, &summary, "export");
            finalize_validate_manifest(TEST_WAREHOUSES, &plan, &mut summary, "export");
            let verdict = summary.manifest_verification.expect("a verdict");
            let fatal = verdict.failures.iter().filter(|f| f.is_fatal()).count();
            (summary.validated, fatal)
        };
        let whole: &[u8] = b"7 bytes";
        assert_eq!(graded(true, Some(whole)), (Some(true), 0));
        assert_eq!(graded(true, None), (Some(false), 1));
        assert_eq!(
            graded(false, Some(whole)),
            (Some(false), 1),
            "another failed run stays failed"
        );
    }

    /// A run into a prefix that already holds a completed run is warned before it writes; an empty prefix is silent.
    #[test]
    fn a_run_into_a_prefix_holding_a_completed_run_is_warned_and_an_empty_prefix_is_not() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let warned = |export: &str, marker: Option<&str>| {
            let dir = tempfile::tempdir().unwrap();
            if let Some(marker) = marker {
                std::fs::write(dir.path().join(marker), b"").unwrap();
            }
            let mut plan = fin_plan(dir.path());
            plan.export_name = export.into();
            warn_if_prefix_has_completed_run(&plan);
            captured_warnings_mentioning(&format!("export '{export}'"))
        };
        assert_eq!(warned("rerun_guard_empty", None), Vec::<String>::new());
        let said = warned("rerun_guard_done", Some(crate::manifest::SUCCESS_FILENAME));
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains("already has parts from a prior run (_SUCCESS present)"),
            "{said:?}"
        );
    }

    /// The double-count warning is silent over a failed run whose parts the next run removes, and stays over a successful run's.
    #[test]
    fn a_run_over_a_failed_runs_parts_is_warned_only_when_they_stay() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let warned = |export: &str, before: Option<&str>| {
            let dir = tempfile::tempdir().unwrap();
            let mut plan = fin_plan(dir.path());
            plan.export_name = export.into();
            let state = crate::state::StateStore::open_in_memory().unwrap();
            for (n, status) in before.into_iter().chain(["failed"]).enumerate() {
                let mut summary = fin_summary(&plan, status);
                summary.run_id = format!("{export}_{n}");
                finalize_manifest(&plan, export, &state, &summary, "export");
            }
            warn_if_prefix_has_completed_run(&plan);
            captured_warnings_mentioning(&format!("export '{export}'"))
                .iter()
                .filter(|w| w.contains("double-count"))
                .count()
        };
        assert_eq!(warned("rerun_guard_failed", None), 0);
        assert_eq!(warned("rerun_guard_failed_over_done", Some("success")), 1);
    }

    #[test]
    fn destination_has_success_probes_the_marker() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg_local(Some(&dir.path().to_string_lossy()), None);
        assert!(!destination_has_success(&cfg), "no marker -> false");
        std::fs::write(dir.path().join("_SUCCESS"), b"xxh3:0\n").unwrap();
        assert!(destination_has_success(&cfg), "marker present -> true");
        let bad = cfg_local(Some("/nonexistent/definitely/missing"), None);
        assert!(!destination_has_success(&bad));
    }

    /// Journal one run of `orders` with `status`.
    fn journal_a_run(state: &crate::state::StateStore, run_id: &str, status: &str) {
        let plan = fin_plan(std::path::Path::new("/unused"));
        let mut summary = RunSummary::stub_for_testing(run_id, String::from("orders"));
        summary.status = status.into();
        state
            .metrics()
            .record_metric_full(
                &crate::pipeline::job::metrics::build_metric_row(&summary, &plan).unwrap(),
            )
            .unwrap();
    }

    /// A PostgreSQL config with no exports, for the mode class.
    pub(crate) fn pg_config() -> crate::config::Config {
        serde_yaml_ng::from_str("source:\n  type: postgres\n  url: postgres://u@h/d\nexports: []\n")
            .unwrap()
    }

    /// An export `orders` writing to `dir` in `mode`, with `extra` YAML lines.
    fn orders_export(dir: &std::path::Path, extra: &str) -> crate::config::ExportConfig {
        serde_yaml_ng::from_str(&format!(
            "name: orders\nquery: \"SELECT 1\"\nformat: parquet\n{extra}destination:\n  type: local\n  path: {}\n",
            dir.display()
        ))
        .unwrap()
    }

    /// Only the days the destination's `{date}` stands for are other folders to look in, each once and oldest first.
    #[test]
    fn the_earlier_folders_are_the_days_of_the_due_runs() {
        use crate::state::{DurablePart, RunScope, StateStore};
        let root = tempfile::tempdir().unwrap();
        let at = |day: &str| format!("file://{}/{day}", root.path().display());
        let mut plan = fin_plan(&root.path().join("2026-03-09"));
        plan.export_name = "orders".into();
        let export = orders_export(root.path(), "mode: incremental\ncursor_column: id\n");
        let source = plan.source.state_key();
        let state = StateStore::open_in_memory().unwrap();
        let ran = [
            ("r1", at("2026-03-05"), "2026-03-06", None, "1"),
            ("r2", at("2026-03-07"), "2026-03-07", Some("1"), "2"),
            ("r3", at("2026-03-07"), "2026-03-07", Some("2"), "3"),
            ("r4", at("elsewhere"), "2026-03-08", Some("3"), "4"),
            ("r5", at("2026-03-09"), "2026-03-09", Some("4"), "5"),
        ];
        for (n, (run, uri, day, low, high)) in ran.iter().enumerate() {
            let start = format!("{day}T0{n}:00:00+00:00");
            state.runs().begin_run(run, "orders", uri, &start).unwrap();
            state.runs().record_run_source(run, &source).unwrap();
            let part = DurablePart {
                run_id: run,
                export_name: "orders",
                file_name: "a.parquet",
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                mode: "incremental",
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            };
            state.parts().record_durable_part(part).unwrap();
            let range = crate::state::ReadRange {
                low: *low,
                high: Some(high),
                schema_fingerprint: None,
            };
            crate::state::ContinuedRun::own(&state, run)
                .finish("success", &start, &range)
                .unwrap();
        }
        let scope = RunScope::new("orders", &source);
        assert_eq!(
            state.history(scope).promise().unwrap().due().stands.len(),
            ran.len()
        );
        let folders = |plan: &crate::plan::ResolvedRunPlan| -> Vec<String> {
            let found = earlier_folders(
                plan,
                &export,
                &state,
                &state.history(scope).promise().unwrap(),
            )
            .unwrap();
            found.iter().map(destination_uri_for_manifest).collect()
        };
        assert_eq!(
            folders(&plan),
            Vec::<String>::new(),
            "no `{{date}}` is written"
        );
        plan.destination_written = Some(at("{date}"));
        assert_eq!(folders(&plan), [at("2026-03-05"), at("2026-03-07")]);
    }

    /// A run another day finished is looked for where its manifest copy is, else where the most of its parts are; the folder it recorded wins a tie, and a run of one day or of another destination is left alone.
    #[test]
    fn a_run_stands_in_the_folder_that_holds_it() {
        use crate::state::{FileRecord, PromisedRun};
        let root = tempfile::tempdir().unwrap();
        let day = |n: u8| format!("2026-03-0{n}");
        let on = |d: chrono::NaiveDate| fin_plan(&root.path().join(d.to_string())).destination;
        let uri = |n| format!("file://{}/{}", root.path().display(), day(n));
        let ran = |from: u8, to: u8, at: u8| PromisedRun {
            export: "orders".into(),
            run_id: "r".into(),
            prefix: uri(at),
            started_at: format!("{}T23:00:00+00:00", day(from)),
            finished_at: format!("{}T01:00:00+00:00", day(to)),
            strategy: None,
            cursor_low: None,
            cursor_high: None,
            schema_fingerprint: None,
            standing: crate::state::Standing::Own,
            loaded_into: Vec::new(),
            files: ["a.parquet", "b.parquet"]
                .map(|file| FileRecord {
                    run_id: "r".into(),
                    export_name: "orders".into(),
                    file_name: file.into(),
                    row_count: 1,
                    bytes: 1,
                    format: "parquet".into(),
                    compression: None,
                    created_at: format!("{}T00:30:00+00:00", day(4)),
                    content_fingerprint: String::new(),
                    content_md5: String::new(),
                })
                .to_vec(),
        };
        let found = |run: &PromisedRun| stands_on_a_later_day(run, on).unwrap();
        let put = |n, file: &str| {
            std::fs::create_dir_all(root.path().join(day(n))).unwrap();
            std::fs::write(root.path().join(day(n)).join(file), "x").unwrap();
        };
        let run = ran(1, 4, 1);
        let moved = |n, at: &str| Some((uri(n), at.to_string()));
        assert_eq!(found(&run), None, "nothing stands anywhere");
        put(1, "a.parquet");
        put(3, "a.parquet");
        assert_eq!(found(&run), None, "a tie is the recorded folder's");
        put(3, "b.parquet");
        assert_eq!(found(&run), moved(3, "2026-03-03T23:59:59+00:00"));
        let copy = |n, status| {
            let m = crate::manifest::RunManifest {
                status,
                ..crate::manifest::RunManifest::for_test("r", &[("a.parquet", 1)])
            };
            put(n, "a.parquet");
            let name = crate::manifest::run_unique_manifest_name("r");
            let to = root.path().join(day(n)).join(name);
            std::fs::write(to, serde_json::to_vec(&m).unwrap()).unwrap();
        };
        copy(1, crate::manifest::ManifestStatus::Running);
        copy(4, crate::manifest::ManifestStatus::Success);
        assert_eq!(found(&run), moved(4, "2026-03-04T00:30:00+00:00"));
        assert_eq!(found(&ran(4, 4, 3)), None, "a run of one day");
        assert_eq!(found(&ran(1, 4, 9)), None, "another destination");
        copy(1, crate::manifest::ManifestStatus::Success);
        assert_eq!(found(&run), None, "the recorded folder holds its manifest");
    }

    /// The code `--resume` is refused with, or `None` when it goes on.
    fn gate_code(
        plan: &crate::plan::ResolvedRunPlan,
        export: &crate::config::ExportConfig,
        state: &crate::state::StateStore,
        force: bool,
    ) -> Option<&'static str> {
        check_success_gate_for_resume(&pg_config(), plan, export, state, force)
            .err()
            .map(|e| crate::error::error_code(&e).expect("a coded refusal"))
    }

    /// `needs_run` and the resume gate read one verdict, per mode class (ADR-0041 D2).
    #[test]
    fn the_resume_gate_and_needs_run_follow_the_prefix_verdict() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = fin_plan(dir.path());
        plan.export_name = "orders".into();
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let full = orders_export(dir.path(), "");
        let cursor = orders_export(dir.path(), "mode: incremental\ncursor_column: id\n");
        let paged = orders_export(
            dir.path(),
            "mode: chunked\nchunk_column: id\nchunk_checkpoint: true\n",
        );
        let unpaged = orders_export(dir.path(), "mode: chunked\nchunk_column: id\n");
        let cfg = pg_config();
        let skipped =
            |e: &crate::config::ExportConfig| !needs_run(&cfg, e, (true, false), "t", &state);

        assert!(
            !skipped(&full) && gate_code(&plan, &full, &state, false).is_none(),
            "absent"
        );
        assert_eq!(
            gate_code(&plan, &unpaged, &state, false),
            Some("RIVET_CLI_OPTION_UNSUPPORTED")
        );

        finalize_manifest(
            &plan,
            "orders",
            &state,
            &fin_summary(&plan, "success"),
            "export",
        );
        let part = dir.path().join("part-000001.parquet");
        std::fs::write(&part, vec![0u8; 7]).unwrap();
        assert!(
            skipped(&full) && skipped(&paged),
            "complete snapshot and paged exports are skipped"
        );
        assert!(
            [&full, &paged]
                .iter()
                .all(|e| needs_run(&cfg, e, (true, true), "t", &state)),
            "--force runs what --resume alone skips"
        );
        assert!(
            !skipped(&cursor),
            "a complete cursor export still has a delta"
        );
        assert_eq!(
            gate_code(&plan, &full, &state, false),
            Some("RIVET_DEST_ALREADY_COMPLETE")
        );
        assert_eq!(
            gate_code(&plan, &paged, &state, false),
            Some("RIVET_DEST_ALREADY_COMPLETE")
        );
        assert_eq!(
            gate_code(&plan, &full, &state, true),
            None,
            "--force goes on over Complete"
        );
        assert_eq!(gate_code(&plan, &cursor, &state, false), None, "Delta");

        std::fs::remove_file(&part).unwrap();
        for e in [&full, &paged, &cursor] {
            assert!(!skipped(e), "a gone part is never skipped");
            for force in [false, true] {
                assert_eq!(
                    gate_code(&plan, e, &state, force),
                    Some("RIVET_DEST_COMMITTED_PART_GONE")
                );
            }
        }
        let other = serde_yaml_ng::from_str::<crate::config::ExportConfig>(
            &format!("name: other\nquery: \"SELECT 1\"\nformat: parquet\ndestination:\n  type: local\n  path: {}\n", dir.path().display()),
        )
        .unwrap();
        assert_eq!(
            gate_code(&plan, &other, &state, false),
            Some("RIVET_DEST_PREFIX_FOREIGN_EXPORT")
        );

        std::fs::write(&part, vec![0u8; 7]).unwrap();
        journal_a_run(&state, "r2", "failed");
        assert!(!skipped(&full), "the last run failed: Partial");
        assert_eq!(
            gate_code(&plan, &paged, &state, false),
            None,
            "Partial continues"
        );
    }

    /// A bare `_SUCCESS` with no manifest is not a finished export (ADR-0041 R3).
    #[test]
    fn a_marker_alone_is_not_complete() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = fin_plan(dir.path());
        plan.export_name = "orders".into();
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let full = orders_export(dir.path(), "");
        let cfg = pg_config();
        std::fs::write(dir.path().join("_SUCCESS"), b"xxh3:0\n").unwrap();
        assert!(
            needs_run(&cfg, &full, (true, false), "t", &state),
            "untracked -> runs"
        );
        assert_eq!(gate_code(&plan, &full, &state, false), None);
        assert!(
            needs_run(&cfg, &full, (false, false), "t", &state),
            "without --resume -> runs"
        );
    }

    /// What the run `r1` recorded missing is written once, under the prefix it wrote and over its own manifest, whatever ran since; a marker nobody recorded missing (a consumer took it) is left alone.
    #[test]
    fn only_what_a_run_recorded_missing_is_written_later() {
        use crate::pipeline::manifest_writer::unmarked_record;
        const DAY: &str = "2026-03-05T09:00:00+00:00";
        const MIDNIGHT: &str = "2026-03-06T00:00:01+00:00";
        let copy = crate::manifest::run_unique_manifest_name("r1");
        let left = |recorded: Option<String>, held: &str, started: &str, blocked: &[&str]| {
            let dir = tempfile::tempdir().unwrap();
            let state = crate::state::StateStore::open_in_memory().unwrap();
            let root = dir.path().display();
            let written = cfg_local(Some(&format!("{root}/{{export}}/{{date}}")), None);
            let prefix = dir.path().join("orders/2026-03-05");
            std::fs::create_dir_all(&prefix).unwrap();
            let uri = format!("file://{}", prefix.display());
            state
                .runs()
                .begin_run("r1", "orders", &uri, started)
                .unwrap();
            for (id, status, why) in [
                ("r1", "success", recorded),
                ("r2", "failed", Some("no such table".to_string())),
                ("r3", "skipped", Some(unmarked_record("no route"))),
            ] {
                let row = crate::state::MetricRow {
                    export_name: "orders".into(),
                    run_id: id.into(),
                    status: status.into(),
                    error_message: why,
                    ..Default::default()
                };
                state.metrics().record_metric_full(&row).unwrap();
            }
            let m = split_unit_success(held, "orders");
            let bytes = serde_json::to_vec(&m).unwrap();
            std::fs::write(prefix.join("manifest.json"), bytes).unwrap();
            for name in blocked {
                std::fs::create_dir(prefix.join(name)).unwrap();
            }
            let end = mark_unmarked_runs_of(&state, "orders", &written, "orders");
            let after = state.metrics().get_metric_by_run_id("r1").unwrap().unwrap();
            (
                end.stop().err().and_then(|e| crate::error::error_code(&e)),
                [copy.as_str(), "_SUCCESS"].map(|name| prefix.join(name).is_file()),
                after.error_message.is_some(),
            )
        };
        let missing = || Some(unmarked_record("no route"));
        let settled = (None, [true, true], false);
        assert_eq!(left(missing(), "r1", DAY, &[]), settled);
        assert_eq!(left(missing(), "r1", MIDNIGHT, &[]), settled);
        let unmarked = Some("RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN");
        assert_eq!(
            left(missing(), "r1", DAY, &["_SUCCESS"]),
            (unmarked, [true, false], true)
        );
        assert_eq!(left(missing(), "r0", DAY, &[]), (None, [false; 2], false));
        assert_eq!(left(None, "r1", DAY, &[]), (None, [false; 2], false));
    }

    /// A run only `manifest.json` names stops the next run, which would replace it; a `_SUCCESS` alone does not.
    #[test]
    fn a_run_only_manifest_json_names_is_not_replaced() {
        let marker = Marker::Missing("denied".into());
        may_replace_the_manifest("orders", &Delivery::Delivered { marker }).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let m = serde_json::to_vec(&split_unit_success("r1", "orders")).unwrap();
        std::fs::write(dir.path().join("manifest.json"), m).unwrap();
        let sealed = |run_copy_denied: bool| {
            let copy = dir
                .path()
                .join(crate::manifest::run_unique_manifest_name("r1"));
            if run_copy_denied {
                std::fs::create_dir_all(copy.join("x")).unwrap();
            }
            let cfg = cfg_local(Some(&dir.path().to_string_lossy()), None);
            seal_an_unmarked_run(&cfg, "r1")
        };
        let kept = sealed(true).unwrap_err();
        let stop = may_replace_the_manifest("orders", &kept).unwrap_err();
        crate::error::assert_coded(&stop, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);
        assert!(!dir.path().join("_SUCCESS").exists());
    }

    /// A stream whose last run is named by `manifest.json` alone, with its run copy refused by the store, does not start its next run.
    #[test]
    fn a_stream_does_not_start_over_a_run_only_manifest_json_names() {
        use crate::pipeline::manifest_writer::unmarked_record;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let cfg = cfg_local(Some(&dir.path().to_string_lossy()), None);
        let uri = destination_uri_for_manifest(&cfg);
        state
            .runs()
            .begin_run("r1", "orders", &uri, "2026-03-05T09:00:00+00:00")
            .unwrap();
        let row = crate::state::MetricRow {
            export_name: "orders".into(),
            run_id: "r1".into(),
            status: "success".into(),
            ..Default::default()
        };
        state.metrics().record_metric_full(&row).unwrap();
        let bytes = serde_json::to_vec(&split_unit_success("r1", "orders")).unwrap();
        std::fs::write(dir.path().join("manifest.json"), &bytes).unwrap();

        note_an_unmarked_prefix(&state, &cfg, &test_anyhow!("another stop"));
        let recorded = || {
            state
                .metrics()
                .get_metric_by_run_id("r1")
                .unwrap()
                .unwrap()
                .error_message
        };
        assert_eq!(recorded(), None);
        let marker = Marker::Missing("denied".into());
        let stop = Delivery::Delivered { marker }.stop().unwrap_err();
        note_an_unmarked_prefix(&state, &cfg, &stop);
        assert_eq!(recorded(), Some(unmarked_record(&format!("{stop:#}"))));

        let copy = dir
            .path()
            .join(crate::manifest::run_unique_manifest_name("r1"));
        std::fs::create_dir_all(copy.join("x")).unwrap();
        let refused = mark_before_a_run(&state, "orders", &cfg).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);
        std::fs::remove_dir_all(&copy).unwrap();
        std::fs::write(
            &copy,
            serde_json::to_vec_pretty(&split_unit_success("r1", "orders")).unwrap(),
        )
        .unwrap();
        mark_before_a_run(&state, "orders", &cfg).unwrap();
        assert_eq!(std::fs::read(&copy).unwrap(), bytes);
        assert_eq!(recorded(), None);
    }

    /// A repair whose marker cannot be written stops with the coded error rather than a warning.
    #[test]
    fn a_split_marker_repair_that_cannot_write_is_the_coded_stop() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg_local(Some(&dir.path().to_string_lossy()), None);
        std::fs::write(dir.path().join("manifest.json"), b"{\"parts\":[]}").unwrap();
        for (run, name, lo, hi) in [
            ("u0", "orders#0", None, Some("m")),
            ("u1", "orders#1", Some("m"), None),
        ] {
            let mut m = split_unit_success(run, name);
            m.split_window = Some(crate::manifest::SplitWindow {
                key_column: "id".into(),
                lo: lo.map(str::to_string),
                hi: hi.map(str::to_string),
            });
            std::fs::write(
                dir.path().join(format!("manifest-{run}.json")),
                serde_json::to_vec(&m).unwrap(),
            )
            .unwrap();
        }
        std::fs::create_dir(dir.path().join("_SUCCESS")).unwrap();
        let stop = repair_missing_split_marker(&cfg, "orders").unwrap_err();
        crate::error::assert_coded(&stop, "RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN", 1);
    }

    /// The crash-in-[last unit → marker] window repair.
    #[test]
    fn repair_missing_split_marker_writes_only_when_absent() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg_local(Some(&dir.path().to_string_lossy()), None);
        std::fs::write(dir.path().join("manifest.json"), b"{\"parts\":[]}").unwrap();
        for (run, name, lo, hi) in [
            ("u0", "orders#0", None, Some("m")),
            ("u1", "orders#1", Some("m"), None),
        ] {
            let mut m = split_unit_success(run, name);
            m.split_window = Some(crate::manifest::SplitWindow {
                key_column: "id".into(),
                lo: lo.map(str::to_string),
                hi: hi.map(str::to_string),
            });
            std::fs::write(
                dir.path().join(format!("manifest-{run}.json")),
                serde_json::to_vec(&m).unwrap(),
            )
            .unwrap();
        }
        assert!(!destination_has_success(&cfg), "fixture: marker absent");
        repair_missing_split_marker(&cfg, "orders").unwrap();
        assert!(
            destination_has_success(&cfg),
            "every unit complete + no marker -> the resume path must repair it"
        );
        let body = std::fs::read_to_string(dir.path().join("_SUCCESS")).unwrap();
        std::fs::write(dir.path().join("manifest.json"), b"{\"parts\":[1]}").unwrap();
        repair_missing_split_marker(&cfg, "orders").unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("_SUCCESS")).unwrap(),
            body,
            "an existing marker is never clobbered by a later repair pass"
        );

        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg_local(Some(&dir.path().to_string_lossy()), None);
        std::fs::write(dir.path().join("manifest.json"), b"{\"parts\":[]}").unwrap();
        for (run, name, lo, hi) in [
            ("u0", "orders#0", None, Some("b1")),
            ("u1", "orders#1", Some("c1"), None),
        ] {
            let mut m = split_unit_success(run, name);
            m.split_window = Some(crate::manifest::SplitWindow {
                key_column: "id".into(),
                lo: lo.map(str::to_string),
                hi: hi.map(str::to_string),
            });
            std::fs::write(
                dir.path().join(format!("manifest-{run}.json")),
                serde_json::to_vec(&m).unwrap(),
            )
            .unwrap();
        }
        repair_missing_split_marker(&cfg, "orders").unwrap();
        assert!(
            !destination_has_success(&cfg),
            "non-tiling completed windows must never mint a _SUCCESS"
        );
    }

    /// A minimal Success split-unit manifest for the repair fixtures.
    pub(crate) fn split_unit_success(run: &str, name: &str) -> crate::manifest::RunManifest {
        use crate::manifest::*;
        RunManifest {
            manifest_version: MANIFEST_VERSION,
            run_id: run.into(),
            export_name: name.into(),
            export_family: "orders".into(),
            mode: "batch".into(),
            started_at: "2026-08-21T00:00:00Z".into(),
            finished_at: "2026-08-21T00:01:00Z".into(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: None,
                table: Some("orders".into()),
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "local".into(),
                uri: "file:///out".into(),
            },
            format: "parquet".into(),
            compression: "zstd".into(),
            schema_fingerprint: "xxh3:0123456789abcdef".into(),
            row_count: 0,
            part_count: 0,
            parts: vec![],
            column_checksums: None,
            checksum_render: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
            row_hash: None,
            split_window: None,
        }
    }

    fn cfg_s3(bucket: &str, prefix: Option<&str>) -> DestinationConfig {
        DestinationConfig {
            destination_type: DestinationType::S3,
            bucket: Some(bucket.into()),
            prefix: prefix.map(str::to_string),
            ..Default::default()
        }
    }

    fn cfg_gcs(bucket: &str, prefix: Option<&str>) -> DestinationConfig {
        let mut c = cfg_s3(bucket, prefix);
        c.destination_type = DestinationType::Gcs;
        c
    }

    fn cfg_azure(container: &str, prefix: Option<&str>) -> DestinationConfig {
        let mut c = cfg_s3(container, prefix);
        c.destination_type = DestinationType::Azure;
        c
    }

    #[test]
    fn destination_uri_local_uses_path() {
        assert_eq!(
            destination_uri_for_manifest(&cfg_local(Some("/tmp/out"), None)),
            "file:///tmp/out"
        );
    }

    #[test]
    fn destination_uri_local_falls_back_to_prefix_then_dot() {
        assert_eq!(
            destination_uri_for_manifest(&cfg_local(None, Some("/var/data"))),
            "file:///var/data"
        );
        assert_eq!(
            destination_uri_for_manifest(&cfg_local(None, None)),
            "file://."
        );
    }

    #[test]
    fn destination_uri_s3_with_and_without_prefix() {
        assert_eq!(destination_uri_for_manifest(&cfg_s3("b", None)), "s3://b/");
        assert_eq!(
            destination_uri_for_manifest(&cfg_s3("b", Some("k/"))),
            "s3://b/k/"
        );
    }

    #[test]
    fn destination_uri_gcs_with_and_without_prefix() {
        assert_eq!(destination_uri_for_manifest(&cfg_gcs("b", None)), "gs://b/");
        assert_eq!(
            destination_uri_for_manifest(&cfg_gcs("b", Some("k/"))),
            "gs://b/k/"
        );
    }

    #[test]
    fn destination_uri_azure_with_and_without_prefix() {
        assert_eq!(
            destination_uri_for_manifest(&cfg_azure("c", None)),
            "az://c/"
        );
        assert_eq!(
            destination_uri_for_manifest(&cfg_azure("c", Some("runs/2026/"))),
            "az://c/runs/2026/"
        );
    }

    #[test]
    fn destination_uri_stdout_is_stable() {
        let mut c = cfg_local(None, None);
        c.destination_type = DestinationType::Stdout;
        assert_eq!(destination_uri_for_manifest(&c), "stdout");
    }

    /// Mirrors `tests/audit_rerun.rs::warned_about_existing_prefix`.
    fn audit_matcher_accepts(s: &str) -> bool {
        let s = s.to_lowercase();
        s.contains("_success")
            || s.contains("already has")
            || s.contains("prior completed run")
            || s.contains("would overwrite")
            || s.contains("orphan")
    }

    #[test]
    fn rerun_warning_message_matches_live_audit_matcher_for_success_marker() {
        let msg = rerun_warning_message("file:///tmp/out", "_SUCCESS");
        assert!(
            audit_matcher_accepts(&msg),
            "rerun warning must trip the live audit matcher; message was: {msg}"
        );
        assert!(
            msg.contains("file:///tmp/out"),
            "must name the prefix: {msg}"
        );
        assert!(
            msg.contains("The prior run completed: clear the prefix (or use a new one)")
                && !msg.contains("Use --resume"),
            "a completed prefix points at clearing it, never at --resume (which refuses it): {msg}"
        );
    }

    #[test]
    fn rerun_warning_message_matches_live_audit_matcher_for_manifest_marker() {
        let msg = rerun_warning_message("file:///tmp/out", "manifest.json");
        assert!(
            msg.contains("Use --resume to continue the prior run"),
            "an uncompleted prior run can be resumed: {msg}"
        );
        assert!(
            audit_matcher_accepts(&msg),
            "manifest-only rerun warning must still trip the live audit matcher; message was: {msg}"
        );
    }
}

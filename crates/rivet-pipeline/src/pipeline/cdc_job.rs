//! CDC export runner — the `mode: cdc` arm of `rivet run`.

use crate::config::capability::EngineCapabilities as _;
use crate::config::quantity::DEFAULT_COUNT;
use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::pipeline::cdc;
use crate::pipeline::cdc::{CaptureMeta, CdcCapture, Hold, run_capture};
use crate::pipeline::cdc_admission;
use crate::pipeline::cdc_position;
use crate::pipeline::dead_parts;
use crate::pipeline::finalize;
use crate::pipeline::finalize::finalize_run_report;
use crate::pipeline::job::harm::{HarmBracket, run_diagnosis};
use crate::pipeline::job::ledger::ledger_begin_run;
use crate::pipeline::job::metrics::peak_rss_mb;
use crate::pipeline::job::metrics::settled_and_recorded;
use crate::pipeline::job::status::report_a_stopped_delivery_failed;
use crate::pipeline::manifest_writer;
use crate::pipeline::run;
use crate::pipeline::summary;
use crate::pipeline::summary::RunSummary;
use crate::scalar::{to_i64, to_usize};
use crate::source::cdc::{CdcConfig, CdcOpts, DrainMode};
use crate::state::{LoadLease, RunScope, StateStore};

/// The mode a change-stream run is recorded with.
pub(super) const MODE_LABEL: &str = "cdc";

/// The byte-rollover budget one export runs under.
pub fn cdc_rollover_memory_bytes(mb: Option<usize>) -> Option<usize> {
    mb.map(|mb| mb * 1024 * 1024)
        .or(Some(DEFAULT_CDC_ROLLOVER_MEMORY_BYTES))
}

/// Default memory budget for one CDC part — the byte half of `rollover`.
pub(crate) const DEFAULT_CDC_ROLLOVER_MEMORY_BYTES: usize = 256 * 1024 * 1024;

/// Run one `mode: cdc` export end to end, then record + report it like a batch export.
fn cdc_ignored_meta_warning(export: &ExportConfig) -> Option<String> {
    export.meta_columns.exported_at.then(|| {
        format!(
            "export '{}': mode: cdc ignores meta_columns.exported_at — the CDC output carries \
             its own __op/__pos/__seq columns plus the typed after-image, and a per-run export \
             stamp would differ between the snapshot leg and the drain for the same row. \
             Remove it from this export, or use a batch mode if you need it.",
            export.name
        )
    })
}

/// The run-start warning naming batch-only knobs a CDC export set: the drain ignores them.
fn cdc_ignored_knobs_warning(export: &ExportConfig) -> Option<String> {
    let set = [
        ("quality", export.quality.is_some()),
        ("parquet", export.parquet.is_some()),
        (
            "compression",
            export.compression != crate::config::CompressionType::default(),
        ),
        ("compression_level", export.compression_level.is_some()),
        ("compression_profile", export.compression_profile.is_some()),
        ("max_file_size", export.max_file_size.is_some()),
        (
            "shape_drift_warn_factor",
            export.shape_drift_warn_factor.is_some(),
        ),
        ("skip_empty", export.skip_empty),
        ("upload_parallelism", export.upload_parallelism.is_some()),
    ];
    let named: Vec<&str> = set.iter().filter(|(_, on)| *on).map(|(k, _)| *k).collect();
    (!named.is_empty()).then(|| {
        format!(
            "export '{}': mode: cdc ignores {} on the change stream — the drain writes its own \
             parts (fixed compression per format, rolled by `cdc.rollover`) and runs no quality checks. They apply only \
             to an `initial: snapshot` / `backfill:` baseline. Remove them, or use a batch mode \
             if the captured changes need them.",
            export.name,
            named.join(", ")
        )
    })
}

/// The run-start warning for `run --validate` / `--reconcile` on a CDC export.
pub(super) fn cdc_ignored_run_flags_warning(
    export: &str,
    validate: bool,
    reconcile: bool,
) -> Option<String> {
    let validated = validate.then_some(
        "--validate checks only an `initial: snapshot` / `backfill:` baseline, not the change stream; \
         run `rivet validate` over the destination to check the captured parts",
    );
    let counted = reconcile.then_some(
        "--reconcile counts nothing here: a count taken after the baseline was read also counts \
         the rows the change stream delivers",
    );
    let said: Vec<&str> = [validated, counted].into_iter().flatten().collect();
    (!said.is_empty()).then(|| format!("export '{export}': {}.", said.join(". ")))
}

/// Warn of each setting of the export a change stream does not read.
fn warn_of_ignored_settings(export: &ExportConfig) {
    let ignored = [
        cdc_ignored_meta_warning(export),
        cdc_ignored_knobs_warning(export),
    ];
    for msg in ignored.into_iter().flatten() {
        log::warn!("{msg}");
    }
}

/// The milliseconds since `started`.
fn elapsed_ms(started: std::time::Instant) -> i64 {
    to_i64(started.elapsed().as_millis())
}

/// Journal every file the manifests name.
fn journal_the_files(summary: &mut RunSummary, manifests: &[crate::manifest::RunManifest]) {
    for (i, part) in manifests.iter().flat_map(|m| &m.parts).enumerate() {
        summary
            .journal
            .record(crate::journal::RunEvent::FileWritten {
                file_name: part.path.clone(),
                rows: part.rows,
                bytes: part.size_bytes,
                part_index: i,
            });
    }
}

/// The record of a run whose ledger row could not be opened.
fn failed_to_begin(
    run_id: &str,
    export: &ExportConfig,
    started: std::time::Instant,
    e: &anyhow::Error,
) -> RunSummary {
    let mut summary = cdc_summary(
        run_id,
        export,
        "failed",
        0,
        0,
        0,
        0,
        elapsed_ms(started),
        Some(crate::redact::coded_line(e)),
    );
    summary.failure = crate::error::failure_group(e);
    summary
}

pub(super) fn run_cdc_export(
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    opts: &crate::pipeline::RunOptions<'_>,
    admitted: &cdc_admission::AdmittedStream<'_>,
    meta: Option<Box<dyn crate::source::Source>>,
    lease: Option<&LoadLease<'_>>,
) -> (Result<()>, RunSummary) {
    let strict = opts.strict;
    let config_path = admitted.stream().config_path;
    warn_of_ignored_settings(export);
    let started = std::time::Instant::now();
    let run_id = summary::fresh_run_id(&export.name);

    let expanded_export = expanded(export);
    let marked = finalize::mark_before_a_run(state, &export.name, &export.destination);
    let export = &expanded_export;

    let begun = marked.and_then(|()| {
        dead_parts::abort_dead_uploads(
            state,
            RunScope::new(&export.name, &config.source.state_key()),
            &export.destination,
        );
        ledger_begin_run(
            state,
            &export.name,
            &config.source.state_key(),
            &export.destination,
            &run_id,
        )
    });
    if let Err(e) = begun {
        if seeded!("cdc-run-without-ledger-row", false, true) {
            let summary = failed_to_begin(&run_id, export, started, &e);
            return (Err(e), summary);
        }
        log::warn!("{e:#}");
    }

    let read = StreamRead::default();
    let rss_before = crate::resource::get_rss_mb();
    let rss_sampler = crate::resource::RssPeakSampler::start(rss_before, 100);
    let mut meta = meta;
    let server_context = meta.as_mut().and_then(|s| s.server_context());
    let harm = HarmBracket::open_on(meta.as_deref_mut());
    let result = run_cdc_inner(
        opts.assembly(),
        config,
        export,
        &run_id,
        state,
        &read,
        lease,
        meta.as_deref_mut(),
        strict,
        admitted,
    );
    let duration_ms = elapsed_ms(started);
    let peak_rss_mb = peak_rss_mb(
        rss_sampler.stop(),
        crate::resource::get_rss_mb(),
        rss_before,
    );

    let (manifests, outcome) = result;
    let delivered = seeded!(
        "unmarked-stream-recorded-failed",
        outcome.is_ok(),
        manifest_writer::landed(&outcome)
    );
    let bytes_read = read.bytes.load(std::sync::atomic::Ordering::Relaxed);
    let bytes: u64 = manifests
        .iter()
        .flat_map(|m| &m.parts)
        .map(|p| p.size_bytes)
        .sum();
    let mut summary = cdc_summary(
        &run_id,
        export,
        if delivered { "success" } else { "failed" },
        manifests.iter().map(|m| m.row_count).sum(),
        manifests.iter().map(|m| to_usize(m.part_count)).sum(),
        bytes,
        bytes_read,
        duration_ms,
        outcome.as_ref().err().map(|e| match delivered {
            true => manifest_writer::unmarked_record(&format!("{e:#}")),
            false => crate::redact::coded_line(e),
        }),
    );
    summary.failure = outcome.as_ref().err().and_then(crate::error::failure_group);
    summary.peak_rss_mb = peak_rss_mb;
    summary.streamed_columns = read.columns.into_inner().unwrap_or_else(|p| p.into_inner());
    summary.server_context_json = server_context;
    let harm_deltas = harm.close_on(meta.as_deref_mut(), state, &mut summary);
    if let Some(src) = meta.filter(|_| delivered) {
        admitted.stream().kept.give(src);
    }
    if let Some(line) = run_diagnosis(&summary, &harm_deltas, run::multi_export_concurrent()) {
        log::warn!("{line}");
    }

    journal_the_files(&mut summary, &manifests);
    let outcome = publish_run(config_path, config, export, state, &mut summary, outcome);
    (outcome, summary)
}

/// Write the end of the run `summary` tells: its status, journal, metric row, report and notification; `outcome`, or why the state did not store it.
fn publish_run(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    summary: &mut RunSummary,
    outcome: Result<()>,
) -> Result<()> {
    if let Err(e) = state.runs().finish_run(
        &summary.run_id,
        &summary.status,
        &chrono::Utc::now().to_rfc3339(),
    ) {
        log::warn!("cdc: run-status finish failed for '{}': {e:#}", export.name);
    }
    summary
        .journal
        .record(crate::journal::RunEvent::RunCompleted {
            status: summary.status.clone(),
            error_message: summary.error_message.clone(),
            duration_ms: summary.duration_ms,
        });
    if let Err(e) = state.journals().store_journal(&summary.journal) {
        log::warn!(
            "cdc: journal persist failed for export '{}': {:#}",
            export.name,
            e
        );
    }

    let recorded = record_metric(state, config, export, summary);
    let outcome = settled_and_recorded(outcome, recorded, summary, "cdc");
    report_a_stopped_delivery_failed(summary, &outcome);
    finalize_run_report(config_path, summary, "cdc");
    crate::notify::maybe_send(config.notifications.as_ref(), summary);
    summary.told = true;
    outcome
}

/// The failed run of a stream refused with `stopped` before it began, recorded as any other failed run is.
pub(super) fn refused_run(
    stream: cdc_admission::Stream<'_>,
    state: &StateStore,
    stopped: &anyhow::Error,
) -> RunSummary {
    let cdc_admission::Stream {
        config,
        export,
        config_path,
        ..
    } = stream;
    let run_id = summary::fresh_run_id(&export.name);
    let export = &expanded(export);
    if let Err(e) = ledger_begin_run(
        state,
        &export.name,
        &config.source.state_key(),
        &export.destination,
        &run_id,
    ) {
        log::warn!("{e:#}");
    }
    let why = Some(crate::redact::coded_line(stopped));
    let mut summary = cdc_summary(&run_id, export, "failed", 0, 0, 0, 0, 0, why);
    summary.failure = crate::error::failure_group(stopped);
    if let Err(e) = publish_run(config_path, config, export, state, &mut summary, Ok(())) {
        log::warn!("{e:#}");
    }
    summary
}

/// `export` with the placeholders of its destination filled in for today.
fn expanded(export: &ExportConfig) -> ExportConfig {
    let ctx = crate::destination::placeholder::PlaceholderContext::for_today(&export.name);
    let mut expanded = export.clone();
    expanded.destination =
        crate::destination::placeholder::expand_destination(expanded.destination, &ctx);
    expanded
}

/// The export's `cdc.checkpoint` and the stream it belongs to under the config at `config_path`, `None` without one.
pub(super) fn checkpoint_of(
    config_path: &str,
    export: &ExportConfig,
) -> Option<(
    std::path::PathBuf,
    crate::source::cdc::checkpoint_identity::CheckpointOwner,
)> {
    let raw = export.cdc.as_ref()?.checkpoint.as_deref()?;
    let ckpt = crate::source::cdc::resolve_checkpoint(raw, dir_of(config_path));
    let config = std::path::Path::new(config_path);
    let me = crate::source::cdc::checkpoint_identity::CheckpointOwner::export(config, &export.name);
    Some((ckpt, me))
}

/// Claim the export's `cdc.checkpoint` for the config at `config_path` (none: nothing to claim).
pub(super) fn claim_checkpoint(config_path: &str, export: &ExportConfig) -> Result<()> {
    checkpoint_of(config_path, export).map_or(Ok(()), |(ckpt, me)| {
        crate::source::cdc::checkpoint_identity::claim_checkpoint(&ckpt, &me)
    })
}

/// The checkpoint path and state keys of a file-anchored stream, or `None`.
fn file_anchor_of(
    config: &Config,
    export: &ExportConfig,
    config_path: &str,
) -> Option<(std::path::PathBuf, crate::state::ProgressKey, String)> {
    if config.source.source_type.pins_log_for_reader() {
        return None;
    }
    let raw = export.cdc.as_ref()?.checkpoint.as_deref()?;
    let dir = std::path::Path::new(config_path)
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."));
    let key = crate::state::ProgressKey::cdc(
        &export.name,
        &config.source.state_key(),
        &crate::config::cdc_captured_tables(export),
    );
    Some((
        crate::source::cdc::resolve_checkpoint(raw, dir),
        key,
        export.destination.state_key(),
    ))
}

/// The key types the checkpoint of `export`, read beside `config_dir`, records for the `keyed` tables.
pub(super) fn recorded_key_types(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export: &ExportConfig,
    config_dir: &std::path::Path,
    keyed: &[String],
) -> Result<Box<dyn crate::source::engine_interface::RecordedKeyTypes>> {
    let checkpoint = (export.cdc.as_ref())
        .and_then(|c| c.checkpoint.as_deref())
        .map(|raw| crate::source::cdc::resolve_checkpoint(raw, config_dir));
    (engines.of)(config.source.source_type).recorded_cdc_key_types(checkpoint.as_deref(), keyed)
}

/// Refuse a run whose keyed tables already mix key types, before any snapshot writes; a table among the `owed` has its types recorded with its baseline instead.
pub fn refuse_mixed_id_types(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export: &ExportConfig,
    config_dir: &std::path::Path,
    owed: &[String],
) -> Result<()> {
    let mut keyed = (engines.of)(config.source.source_type).cdc_keyed_tables(config, export);
    keyed.retain(|table| !owed.contains(table));
    if keyed.is_empty() {
        return Ok(());
    }
    recorded_key_types(engines, config, export, config_dir, &keyed)?.refuse_mixed_on_source(
        config.source.resolve_url()?.expose(),
        config.source.tls.as_ref(),
    )
}

/// Whether `export` takes no baseline, so its first run anchors where its drain starts.
pub(super) fn captures_changes_only(export: &ExportConfig) -> bool {
    let cdc = export.cdc.as_ref();
    cdc.is_none_or(|cdc| cdc.captures_changes_only())
}

/// Refuse a changes-only run whose recorded checkpoint file is gone, as a stream with a baseline is judged by that baseline; writes nothing.
pub(super) fn refuse_lost_file_anchor(
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_path: &str,
) -> Result<()> {
    if !captures_changes_only(export) {
        return Ok(());
    }
    let Some((ckpt, key, dest)) = file_anchor_of(config, export, config_path) else {
        return Ok(());
    };
    match crate::source::cdc::Position::load(&ckpt) {
        Ok(None)
            if seeded!("cdc-lost-file-anchor-reanchors", false, true)
                && state.baselines().captured_tables(&key, &dest)?.is_some() =>
        {
            Err(crate::source::cdc::checkpoint_identity::lost_file_anchor(
                config.source.source_type.label(),
                &ckpt,
                config_path,
                &export.name,
            ))
        }
        _ => Ok(()),
    }
}

/// Record after a run that delivered that the stream's checkpoint file exists.
pub(super) fn record_file_anchor(
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_path: &str,
    outcome: &Result<()>,
) {
    let Some((ckpt, key, dest)) =
        file_anchor_of(config, export, config_path).filter(|_| manifest_writer::landed(outcome))
    else {
        return;
    };
    if matches!(crate::source::cdc::Position::load(&ckpt), Ok(Some(_)))
        && let Err(e) = state.baselines().record_captured_tables(&key, &dest)
    {
        log::warn!(
            "cdc: could not record the anchor of export '{}' in the state DB: {e:#}",
            export.name
        );
    }
}

/// The grants every part of a `columns_from: grants` run takes, read once before the anchor.
pub(super) type RunGrants =
    std::sync::Arc<std::collections::HashMap<String, crate::source::cdc::ReadableColumns>>;

/// Read the account's grants once for a `columns_from: grants` MySQL, PostgreSQL, SQL Server, Oracle or MongoDB CDC run.
pub fn resolve_grants(stream: cdc_admission::Stream<'_>) -> Result<Option<RunGrants>> {
    let cdc_admission::Stream {
        engines,
        config,
        export,
        ..
    } = stream;
    if !config.source.columns_from_grants() {
        return Ok(None);
    }
    let tables = match (&export.tables, &export.table) {
        (Some(ts), _) => ts.clone(),
        (None, Some(t)) => vec![t.clone()],
        (None, None) => return Ok(None),
    };
    if seeded!("column-grants-boundary-unsaid", false, true) {
        log::info!(
            "{}",
            (engines.of)(config.source.source_type).columns_from_grants_boundary()
        );
    }
    let declared = tables
        .iter()
        .filter_map(|t| {
            crate::config::load::effective_load(config, export, Some(t))
                .and_then(|l| l.pk.declared())
                .map(|k| (t.clone(), k))
        })
        .collect();
    let secret = config.source.resolve_url()?;
    let grants = (engines.of)(config.source.source_type).resolve_column_grants(
        link(stream, secret.expose()),
        &tables,
        &declared,
        export
            .cdc
            .as_ref()
            .and_then(|c| c.capture_instance.as_deref()),
    )?;
    if seeded!("column-grants-left-out-unsaid", false, true) {
        for said in tables.iter().filter_map(|t| grants.get(t)?.left_out(t)) {
            log::warn!("{said}");
        }
    }
    Ok(Some(grants))
}

/// One captured table's baseline leg before its state is read: the label, the relation its read names, its destination.
pub(super) struct SnapshotTarget {
    pub(super) label: String,
    pub(super) read: String,
    pub(super) dcfg: crate::config::DestinationConfig,
}

/// The tables a CDC export captures and whether the config names more than one.
pub(super) fn cdc_tables(export: &ExportConfig) -> Result<(Vec<String>, bool)> {
    match (&export.tables, &export.table) {
        (Some(ts), _) => Ok((ts.clone(), true)),
        (None, Some(t)) => Ok((vec![t.clone()], false)),
        (None, None) => crate::rivet_bail!(
            crate::error::codes::CONFIG_MODE_SETTING_INVALID,
            "export '{}': cdc mode requires `table:`",
            export.name
        ),
    }
}

/// Each table `export` captures with the destination its changes go to.
pub(super) fn table_destinations(
    export: &ExportConfig,
) -> Result<Vec<(String, crate::config::DestinationConfig)>> {
    let (tables, multi) = cdc_tables(export)?;
    let to = |table: String| {
        let destination = match multi {
            true => dest_for_table(&export.destination, &table),
            false => export.destination.clone(),
        };
        (table, destination)
    };
    Ok(tables.into_iter().map(to).collect())
}

/// The relation each baseline leg reads and the destination it writes, resolved from the catalog as a run resolves them.
pub(super) fn snapshot_targets(
    stream: cdc_admission::Stream<'_>,
    tables: &[String],
    multi: bool,
) -> Result<Vec<SnapshotTarget>> {
    let cdc_admission::Stream {
        engines,
        config,
        export,
        ..
    } = stream;
    let url = config.source.resolve_url()?;
    let cdc = export.cdc.clone().unwrap_or_default();
    let reads = (engines.of)(config.source.source_type).cdc_baseline_reads(
        link(stream, url.expose()),
        &export.name,
        tables,
        cdc.capture_instance.as_deref(),
    )?;
    Ok(tables
        .iter()
        .map(|t| {
            let table_dcfg = if multi {
                dest_for_table(&export.destination, t)
            } else {
                export.destination.clone()
            };
            SnapshotTarget {
                label: t.clone(),
                read: reads.get(t).cloned().unwrap_or_else(|| t.clone()),
                dcfg: dest_for_table(&table_dcfg, "snapshot"),
            }
        })
        .collect())
}

/// The `mode: full` leg one pending baseline runs as: its read, grants, backfill recipe and meta columns.
pub(super) fn snapshot_leg(
    config: &Config,
    export: &ExportConfig,
    target: &SnapshotTarget,
    recipes: &[(String, &ExportConfig)],
    grants: Option<&RunGrants>,
    key_types: &dyn crate::source::engine_interface::RecordedKeyTypes,
    anchor_pos: Option<&str>,
) -> Result<ExportConfig> {
    let label = &target.label;
    let mut synth = synth_snapshot_export(export, label, &target.read, &target.dcfg);
    let granted = grants.and_then(|g| g.get(label)).map(|r| r.select.clone());
    let whole = crate::sql::TableName::written(&target.read).select_all();
    synth.table_select = key_types
        .typed_read(label, granted.as_deref().unwrap_or(&whole))
        .or(granted);
    if let Some(recipe) = crate::config::backfill_recipe_for(recipes, label) {
        apply_backfill_recipe(&mut synth, recipe, export, label)?;
    }
    let base_layout = crate::load::plan::resolved_layout(config, export, Some(label)).compacts();
    synth.meta_columns.deleted_flag = crate::load::plan::base_carries_delete_flag(
        base_layout,
        crate::load::plan::resolved_deleted_flag(config, export, Some(label)),
    );
    synth.meta_columns.cdc_snapshot_pos = if base_layout {
        None
    } else {
        anchor_pos.map(str::to_string)
    };
    Ok(synth)
}

/// Refuse a source the capture open of `export` would refuse, asked by `run`, `check`, `plan` and `doctor` through this one function.
pub(crate) fn refuse_unmet_prerequisites(stream: cdc_admission::Stream<'_>) -> Result<()> {
    let cdc_admission::Stream {
        engines,
        config,
        export,
        ..
    } = stream;
    let cdc = export.cdc.clone().unwrap_or_default();
    let (tables, _) = cdc_tables(export)?;
    let url = config.source.resolve_url()?;
    (engines.of)(config.source.source_type).refuse_unmet_cdc_prerequisites(
        link(stream, url.expose()),
        &tables,
        seeded!(
            "bounded-standby-refused-after-the-baseline",
            DrainMode::Continuous,
            DrainMode::from_until_current(cdc.until_current)
        ),
        cdc.capture_instance.as_deref(),
        config.source.columns_from_grants(),
    )
}

/// Whether the baseline of `target` left its `_SUCCESS` marker.
pub(super) fn baseline_is_marked(target: &SnapshotTarget) -> Result<bool> {
    let dest = crate::destination::create_destination(&target.dcfg)?;
    Ok(dest.head("_SUCCESS")?.is_some())
}

/// The source of `stream` at the resolved `url`, asked over the connections the run keeps.
fn link<'a>(
    stream: cdc_admission::Stream<'a>,
    url: &'a str,
) -> crate::source::engine_interface::SourceLink<'a> {
    crate::source::engine_interface::SourceLink {
        url,
        tls: stream.config.source.tls.as_ref(),
        kept: stream.kept,
    }
}

/// Ask the engine of `stream` `what` of the anchor it reads from, with the evidence `prior` runs left.
pub(super) fn at_the_anchor<T>(
    stream: cdc_admission::Stream<'_>,
    prior: crate::source::cdc::PriorRun,
    position: Option<&dyn crate::source::engine_interface::SlotPosition>,
    what: impl FnOnce(
        &dyn crate::source::engine_interface::EngineInterface,
        &crate::source::engine_interface::CdcAnchor<'_>,
    ) -> Result<T>,
) -> Result<T> {
    let cdc_admission::Stream {
        engines,
        config,
        export,
        config_path,
        ..
    } = stream;
    let cdc = export.cdc.clone().unwrap_or_default();
    let (tables, _) = cdc_tables(export)?;
    let url = config.source.resolve_url()?;
    let checkpoint = checkpoint_of(config_path, export).map(|(ckpt, _)| ckpt);
    what(
        (engines.of)(config.source.source_type),
        &crate::source::engine_interface::CdcAnchor {
            source: link(stream, url.expose()),
            slot: crate::config::cdc_slot(export),
            publication: cdc.publication.as_deref(),
            tables: &tables,
            capture_instance: cdc.capture_instance.as_deref(),
            checkpoint: checkpoint.as_deref(),
            position,
            prior,
            keys_owed: &[],
            anew: false,
            export_args: Some(&export_args(config_path, &export.name)),
        },
    )
}

/// The directory of the config at `config_path`.
pub(super) fn dir_of(config_path: &str) -> &std::path::Path {
    std::path::Path::new(config_path)
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
}

/// The arguments that name `export` of the config at `config_path` to a printed rivet command.
fn export_args(config_path: &str, export: &str) -> String {
    use crate::pipeline::report::shell_quote;
    format!("-c {} -e {}", shell_quote(config_path), shell_quote(export))
}

/// Borrow one table's READ from the export that already describes it.
fn apply_backfill_recipe(
    leg: &mut ExportConfig,
    recipe: &ExportConfig,
    cdc_export: &ExportConfig,
    label: &str,
) -> Result<()> {
    leg.mode = recipe.mode;
    leg.chunk_column.clone_from(&recipe.chunk_column);
    leg.chunk_by_key.clone_from(&recipe.chunk_by_key);
    leg.chunk_size = recipe.chunk_size;
    leg.chunk_size_memory_mb = recipe.chunk_size_memory_mb;
    leg.chunk_count = recipe.chunk_count;
    leg.chunk_by_days = recipe.chunk_by_days;
    leg.chunk_checkpoint = recipe.chunk_checkpoint;
    leg.chunk_max_attempts = recipe.chunk_max_attempts;
    leg.parallel = recipe.parallel;
    if recipe.tuning.is_some() {
        leg.tuning.clone_from(&recipe.tuning);
    }
    let mut columns = crate::types::overrides_for_unit(&recipe.columns, Some(label));
    columns.extend(crate::types::overrides_for_unit(
        &cdc_export.columns,
        Some(label),
    ));
    leg.columns = columns;
    Ok(())
}

/// Synthesize the `mode: full` snapshot export for one CDC table.
#[cfg(test)]
/// Test door onto [`synth_snapshot_export`], taking BOTH strings.
pub(crate) fn synth_snapshot_export_for_test(
    export: &ExportConfig,
    table: &str,
    read: &str,
) -> ExportConfig {
    synth_snapshot_export(export, table, read, &export.destination)
}

fn synth_snapshot_export(
    export: &ExportConfig,
    table: &str,
    read: &str,
    snap_dcfg: &crate::config::DestinationConfig,
) -> ExportConfig {
    let mut synth = export.clone();
    synth.snapshot_parent = Some(export.name.clone());
    synth.snapshot_label = Some(table.to_string());
    synth.name = crate::manifest::snapshot_leg_name(&export.name, table);
    synth.mode = crate::config::ExportMode::Full;
    synth.table = Some(read.to_string());
    synth.tables = None;
    synth.cdc = None;
    synth.destination = snap_dcfg.clone();
    synth.skip_empty = false;
    synth.meta_columns.exported_at = false;
    debug_assert_eq!(synth.meta_columns.row_hash, export.meta_columns.row_hash);
    synth
}

/// Whether this run writes (a pending snapshot leg) before the drain opens.
pub(super) fn writes_before_the_drain<T>(pending: &[T]) -> bool {
    !pending.is_empty()
}

/// The pure `initial: snapshot` decision.
pub(super) fn snapshot_plan(
    done_flags: &[bool],
    ckpt_resume: bool,
) -> (Vec<usize>, crate::source::cdc::PriorRun) {
    let pending = done_flags
        .iter()
        .enumerate()
        .filter_map(|(i, &done)| (!done).then_some(i))
        .collect();
    let prior = crate::source::cdc::PriorRun {
        checkpoint: ckpt_resume,
        snapshot: done_flags.iter().any(|&d| d),
    };
    (pending, prior)
}

/// The first table that joins a stream whose last run did not capture it while its baseline is recorded done.
pub(super) fn rejoins_over_a_baseline(
    captured: &[String],
    tables: &[String],
    done: &[bool],
) -> Option<usize> {
    let mut baselines = tables.iter().zip(done);
    baselines.position(|(table, done)| *done && crate::state::joins_capture(captured, table))
}

pub(crate) use crate::destination::dest_for_table;

/// Store the schema baselines a clean stream noted while its tables were judged.
fn commit_noted(pending: std::sync::Mutex<crate::state::PendingBaselines>, state: &StateStore) {
    let mut noted = pending.into_inner().unwrap_or_else(|p| p.into_inner());
    noted.commit(state);
}

/// What a stream read: the source's bytes, and each table's columns as it last typed them.
#[derive(Default)]
struct StreamRead {
    bytes: std::sync::Arc<std::sync::atomic::AtomicU64>,
    columns: std::sync::Mutex<summary::StreamedColumns>,
}

impl StreamRead {
    /// Note that the changes of `table` are typed by `columns` from here on.
    fn typed_by(&self, table: &str, columns: &[crate::types::TypeMapping]) {
        let mut held = self.columns.lock().unwrap_or_else(|p| p.into_inner());
        held.insert(table.to_string(), columns.to_vec());
    }
}

/// Build the capture from the config and export; drive it through [`crate::source::cdc::run_capture`].
#[allow(clippy::too_many_arguments)]
/// The schema-baseline key of one captured table.
pub(super) fn cdc_drift_key(export: &str, table: &str, multi: bool) -> String {
    if multi {
        format!("{export}/{table}")
    } else {
        export.to_string()
    }
}

/// The options of a CDC capture, from the config and the tables it routes.
fn cdc_opts(
    engines: crate::source::engine_interface::Engines,
    config: &Config,
    export: &ExportConfig,
    cdc: &crate::config::CdcExportConfig,
    configured_tables: Vec<String>,
    resolved_grants: Option<RunGrants>,
    overrides: &crate::types::ColumnOverrides,
) -> CdcOpts {
    let engine = config.source.source_type;
    let defaults = CdcOpts::of(engine, configured_tables);
    CdcOpts {
        server_id: cdc.server_id.unwrap_or(defaults.server_id),
        slot: cdc.slot.clone().unwrap_or(defaults.slot),
        publication: cdc.publication.clone(),
        capture_instance: cdc.capture_instance.clone(),
        mongo: config.source.mongo.clone(),
        keyed_tables: (engines.of)(engine).cdc_keyed_tables(config, export),
        resolved_grants,
        declared_text: crate::source::cdc::DeclaredText::of(&defaults.configured_tables, overrides),
        engine: defaults.engine,
        configured_tables: defaults.configured_tables,
        export_args: defaults.export_args,
        position: defaults.position,
    }
}

/// One captured table, where its files go and how that place is written down.
struct WiredTable {
    table: String,
    dest: Box<dyn crate::destination::Destination>,
    uri: String,
}

/// The destination of each captured table, opened and free of another mode's manifests.
fn wired_tables(export: &ExportConfig) -> Result<Vec<WiredTable>> {
    let mut wired: Vec<WiredTable> = Vec::new();
    for (table, dcfg) in table_destinations(export)? {
        let dest = crate::destination::create_destination(&dcfg)?;
        let uri = dcfg
            .path
            .clone()
            .or_else(|| dcfg.prefix.clone())
            .unwrap_or_default();
        wired.push(WiredTable { table, dest, uri });
    }
    crate::workers::run_each(&wired, |w| {
        crate::manifest::guard_manifest_mode(w.dest.as_ref(), "cdc")
    })
    .into_iter()
    .collect::<Result<()>>()?;
    Ok(wired)
}

/// How each captured table is typed, partitioned and written.
fn capture_outputs<'w>(
    config: &Config,
    export: &ExportConfig,
    wired: &'w [WiredTable],
    all_overrides: &crate::types::ColumnOverrides,
) -> Vec<cdc::CaptureOutput<'w>> {
    wired
        .iter()
        .map(
            |WiredTable {
                 table: t,
                 dest,
                 uri,
             }| cdc::CaptureOutput {
                table: t.clone(),
                dest: dest.as_ref(),
                dest_uri: uri.clone(),
                overrides: crate::types::overrides_for_unit(all_overrides, Some(t)),
                row_hash: export.meta_columns.row_hash.clone(),
                partition: crate::plan::build::cdc_partition_rollover(config, export, t),
                partition_guard: crate::load::plan::resolved_layout(config, export, Some(t))
                    .log_is_disposable()
                    .then(|| crate::load::plan::resolved_partition(config, export, Some(t)))
                    .flatten()
                    .and_then(|s| crate::source::cdc::partition_guard::PartitionGuard::of(&s.form)),
                key: crate::config::load::effective_load(config, export, Some(t))
                    .and_then(|l| l.pk.declared()),
            },
        )
        .collect()
}

/// Say what a stream that runs until stopped means on the engine of `config`.
fn warn_of_the_continuous_model(config: &Config) {
    let shape = config.source.source_type.continuous_shape();
    log::warn!(
        concat!(
            "cdc: `until_current: false` opts into the continuous model, which on {:?} {}. ",
            "For the scheduler model, omit it or set `until_current: true` (the default) ",
            "to drain to the log end and exit.",
        ),
        config.source.source_type,
        shape
    );
}

#[allow(clippy::too_many_arguments)]
fn run_cdc_inner(
    crate::pipeline::Assembly {
        engines,
        warehouses,
    }: crate::pipeline::Assembly,
    config: &Config,
    export: &ExportConfig,
    run_id: &str,
    state: &StateStore,
    read: &StreamRead,
    lease: Option<&LoadLease<'_>>,
    meta: Option<&mut (dyn crate::source::Source + 'static)>,
    strict: bool,
    admitted: &cdc_admission::AdmittedStream<'_>,
) -> (Vec<crate::manifest::RunManifest>, Result<()>) {
    let stream = admitted.stream();
    let config_dir = dir_of(stream.config_path);
    let kept = cdc_position::kept_by_a_stream(engines, config, stream.export, state);
    let (url, position) = match config.source.resolve_url().and_then(|url| Ok((url, kept?))) {
        Ok(kept) => kept,
        Err(e) => return (Vec::new(), Err(e)),
    };
    let cdc = export.cdc.clone().unwrap_or_default();
    let wired = match wired_tables(export) {
        Ok(wired) => wired,
        Err(e) => return (Vec::new(), Err(e)),
    };
    let columns = crate::config::effective_columns(export, &config.exports);
    let all_overrides = match crate::plan::build::parse_column_overrides_pub(&columns, &export.name)
    {
        Ok(v) => v,
        Err(e) => return (Vec::new(), Err(e)),
    };
    let outputs = capture_outputs(config, export, &wired, &all_overrides);

    if cdc.runs_until_stopped() {
        warn_of_the_continuous_model(config);
    }

    let pending = std::sync::Mutex::new(crate::state::PendingBaselines::default());
    let schema_gate = |table: &str,
                       relation: &str,
                       cols: &[crate::types::TypeMapping],
                       marks: Option<Vec<crate::source::catalog::ColumnMark>>,
                       catalog: &mut dyn crate::source::catalog::Catalog| {
        let at = crate::pipeline::cdc_added::Records::of(stream.export, table);
        let mut held = pending.lock().unwrap_or_else(|p| p.into_inner());
        let asked = crate::pipeline::cdc_added::Asked {
            config,
            relation,
            overrides: &crate::types::overrides_for_unit(&all_overrides, Some(table)),
            alters: &|| crate::pipeline::cdc_added::logged_alters(stream, relation),
            types: (engines.of)(config.source.source_type).types(),
            warehouse: warehouses.of_config(config),
            marks,
        };
        read.typed_by(table, cols);
        asked
            .judge((state, &mut held), (export, table, &at), cols, catalog)
            .map_err(|later| crate::pipeline::cdc_added::removed_or(stream, later))
    };
    let captured = run_capture(
        engines,
        CdcCapture {
            export_name: export.name.clone(),
            cdc_cfg: CdcConfig {
                config_dir: config_dir.to_path_buf(),
                url,
                checkpoint: cdc
                    .checkpoint
                    .as_deref()
                    .map(|raw| crate::source::cdc::resolve_checkpoint(raw, config_dir)),
                drain: DrainMode::from_until_current(cdc.until_current),
                tls: config.source.tls.clone(),
                opts: cdc_opts(
                    engines,
                    config,
                    export,
                    &cdc,
                    wired.iter().map(|w| w.table.clone()).collect(),
                    admitted.grants(),
                    &all_overrides,
                )
                .of_export(export_args(stream.config_path, &export.name))
                .keeping(position),
            },
            outputs,
            overrides: all_overrides.clone(),
            format: export.format,
            max_events: cdc.max_events,
            rollover: cdc.rollover.unwrap_or(DEFAULT_COUNT),
            rollover_memory_bytes: cdc_rollover_memory_bytes(cdc.rollover_memory_mb),
            run_id: run_id.to_string(),
            started_at: chrono::Utc::now().to_rfc3339(),
            state: Some(state),
            kept: stream.kept,
            schema_gate: Some(&schema_gate),
            refused_open: Some(&|e| admitted.first_refusal(Some(state), e)),
            meta: meta.map_or(
                CaptureMeta::Open((engines.of)(config.source.source_type)),
                CaptureMeta::Lent,
            ),
            policy: crate::types::policy::TypePolicy::from_strict(strict),
            hold: Hold::of(lease, &export.name),
        },
        &read.bytes,
    );
    if captured.1.is_ok() {
        commit_noted(pending, state);
    }
    captured
}

/// Build the per-run summary (mirrors `synthetic_failed_summary`'s shape, for a CDC run).
#[allow(clippy::too_many_arguments)]
fn cdc_summary(
    run_id: &str,
    export: &ExportConfig,
    status: &str,
    total_rows: i64,
    files: usize,
    bytes: u64,
    bytes_read: u64,
    duration_ms: i64,
    error_message: Option<String>,
) -> RunSummary {
    RunSummary {
        cursor_column: None,
        cursor_low: None,
        cursor_high: None,
        run_id: run_id.to_string(),
        export_name: export.name.clone(),
        status: status.to_string(),
        total_rows,
        files_produced: files,
        bytes_written: bytes,
        bytes_read,
        files_committed: files,
        duration_ms,
        error_message,
        tuning_profile: "cdc".into(),
        format: export.format.label().to_string(),
        mode: MODE_LABEL.into(),
        destination_uri: export.destination.path.clone(),
        journal: crate::journal::RunJournal::new(run_id, &export.name),
        ..Default::default()
    }
}

/// The `export_metrics` row of a CDC run.
fn cdc_metric_row(
    summary: &RunSummary,
    source_type: Option<String>,
    destination_type: Option<String>,
) -> crate::state::MetricRow {
    crate::state::MetricRow {
        export_name: summary.export_name.clone(),
        run_id: summary.run_id.clone(),
        duration_ms: summary.duration_ms,
        total_rows: summary.total_rows,
        peak_rss_mb: Some(summary.peak_rss_mb),
        status: summary.status.clone(),
        error_message: summary.error_message.clone(),
        tuning_profile: Some("cdc".to_string()),
        format: Some(summary.format.clone()),
        mode: Some(MODE_LABEL.to_string()),
        files_produced: to_i64(summary.files_produced),
        bytes_written: to_i64(summary.bytes_written),
        bytes_read: to_i64(summary.bytes_read),
        files_committed: to_i64(summary.files_committed),
        source_type,
        destination_type,
        rivet_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        longest_chunk_ms: summary.journal.longest_chunk_ms(),
        error_class: summary.error_class().map(str::to_string),
        server_context_json: summary.server_context_json.clone(),
        ..Default::default()
    }
}

/// Store the `export_metrics` row of the run.
fn record_metric(
    state: &StateStore,
    config: &Config,
    export: &ExportConfig,
    summary: &RunSummary,
) -> Result<()> {
    let source_type = Some(config.source.source_type.ledger_label());
    let dest_type = Some(export.destination.destination_type.label().to_string());
    let row = cdc_metric_row(summary, source_type, dest_type);
    state.metrics().record_metric_full(&row)
}

#[cfg(test)]
mod tests {

    /// Whether the baseline of `orders` landing at `dcfg` is taken, its missing marker written first as a run writes it.
    fn taken(
        state: &crate::state::StateStore,
        export: &ExportConfig,
        dcfg: &crate::config::DestinationConfig,
    ) -> bool {
        let target = cdc_job::SnapshotTarget {
            label: "orders".into(),
            read: "orders".into(),
            dcfg: dcfg.clone(),
        };
        crate::pipeline::cdc_admission::taken(target, export, state).unwrap()
    }

    /// A baseline's missing `_SUCCESS` is written under the prefix its own run resolved, days later and across midnight too.
    #[test]
    fn an_unmarked_baseline_is_marked_under_the_prefix_of_its_run() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().display();
        let (_, _, mut export) = anchored(dir.path(), "mysql", "./out");
        export.destination.path = Some(format!("{root}/{{table}}/{{export}}/{{date}}"));
        let key = export.destination.state_key();
        for started in ["2026-03-05T09:00:00+00:00", "2026-03-06T00:00:01+00:00"] {
            let state = crate::state::StateStore::open_in_memory().unwrap();
            let prefix = dir.path().join(&export.name).join(&export.name);
            let prefix = prefix.join("2026-03-05");
            let mut resolved = export.destination.clone();
            resolved.path = Some(prefix.display().to_string());
            let uri = crate::pipeline::finalize::destination_uri_for_manifest(&resolved);
            state.runs().begin_run("r1", "leg", &uri, started).unwrap();
            let row = crate::state::MetricRow {
                export_name: "leg".into(),
                run_id: "r1".into(),
                status: "success".into(),
                error_message: Some(crate::pipeline::manifest_writer::unmarked_record("denied")),
                ..Default::default()
            };
            state.metrics().record_metric_full(&row).unwrap();
            state
                .baselines()
                .mark_snapshot_done(&export.name, "orders", &key, "r1")
                .unwrap();
            std::fs::create_dir_all(&prefix).unwrap();
            let m = crate::pipeline::finalize::tests::split_unit_success("r1", "leg");
            let bytes = serde_json::to_vec(&m).unwrap();
            std::fs::write(prefix.join("manifest.json"), bytes).unwrap();
            assert!(taken(&state, &export, &export.destination));
            std::fs::remove_file(prefix.join("_SUCCESS")).expect(started);
            assert_eq!(
                state
                    .metrics()
                    .get_metric_by_run_id("r1")
                    .unwrap()
                    .unwrap()
                    .error_message,
                None
            );
        }
    }

    /// A baseline whose `_SUCCESS` stands is taken as it is, whatever its run recorded; one neither recorded nor marked is not taken.
    #[test]
    fn a_marked_baseline_keeps_its_marker() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, export) = anchored(dir.path(), "mysql", "./out");
        let mut dcfg = export.destination.clone();
        dcfg.path = Some(dir.path().join("snap").display().to_string());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        assert!(!taken(&state, &export, &dcfg));
        let uri = crate::pipeline::finalize::destination_uri_for_manifest(&dcfg);
        state
            .runs()
            .begin_run("r1", "leg", &uri, "2026-03-05T09:00:00+00:00")
            .unwrap();
        let row = crate::state::MetricRow {
            export_name: "leg".into(),
            run_id: "r1".into(),
            status: "success".into(),
            error_message: Some(crate::pipeline::manifest_writer::unmarked_record("denied")),
            ..Default::default()
        };
        state.metrics().record_metric_full(&row).unwrap();
        state
            .baselines()
            .mark_snapshot_done(&export.name, "orders", &dcfg.state_key(), "r1")
            .unwrap();
        let snap = dir.path().join("snap");
        std::fs::create_dir_all(&snap).unwrap();
        let m = crate::pipeline::finalize::tests::split_unit_success("r1", "leg");
        std::fs::write(snap.join("manifest.json"), serde_json::to_vec(&m).unwrap()).unwrap();
        std::fs::write(snap.join("_SUCCESS"), "held").unwrap();
        assert!(taken(&state, &export, &dcfg));
        assert_eq!(std::fs::read(snap.join("_SUCCESS")).unwrap(), b"held");
    }

    /// A baseline recorded before destinations were is the one of the folder the stream writes to next, and of no other folder after that.
    #[test]
    fn a_baseline_of_no_folder_is_taken_by_the_first_folder_only() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, export) = anchored(dir.path(), "mysql", "./out");
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let folder = |name: &str| {
            let mut dcfg = export.destination.clone();
            dcfg.path = Some(dir.path().join(name).display().to_string());
            dcfg
        };
        let baselines = state.baselines();
        baselines
            .mark_snapshot_done(&export.name, "orders", "", "r1")
            .unwrap();
        let (one, two) = (folder("one"), folder("two"));
        assert!(taken(&state, &export, &one));
        assert!(taken(&state, &export, &one));
        assert!(!taken(&state, &export, &two));
    }

    /// A `mode: cdc` config in `dir` with checkpoint `./cdc/o.ckpt`; its path, config and export.
    fn anchored(
        dir: &std::path::Path,
        source_type: &str,
        out: &str,
    ) -> (String, crate::config::Config, crate::config::ExportConfig) {
        let yaml = format!(
            "source:\n  type: {source_type}\n  url: \"{source_type}://u:p@localhost/app\"\nexports:\n  - name: o\n    \
             table: orders\n    mode: cdc\n    format: parquet\n    cdc:\n      checkpoint: ./cdc/o.ckpt\n    \
             destination: {{ type: local, path: {out} }}\n"
        );
        let path = dir.join("rivet.yaml");
        std::fs::write(&path, yaml).unwrap();
        let path = path.display().to_string();
        let mut config = crate::config::Config::load(&path).unwrap();
        let export = config.exports.remove(0);
        (path, config, export)
    }

    /// Write a checkpoint at `cdc/o.ckpt`.
    fn write_checkpoint(dir: &std::path::Path) {
        crate::source::cdc::Position::new(serde_json::json!({"file": "bin.000001", "pos": 4}))
            .save(&dir.join("cdc/o.ckpt"))
            .unwrap();
    }

    /// A stream of one `table:` writes to the destination as written; each of `tables:` writes to a directory of its own.
    #[test]
    fn each_table_of_a_stream_goes_to_its_own_destination() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, mut export) = anchored(dir.path(), "mysql", "./out");
        let paths = |export: &crate::config::ExportConfig| -> Vec<(String, String)> {
            let all = crate::pipeline::cdc_job::table_destinations(export).unwrap();
            let path = |(t, d): (String, crate::config::DestinationConfig)| (t, d.path.unwrap());
            all.into_iter().map(path).collect()
        };
        let written = export.destination.path.clone().unwrap();
        assert_eq!(paths(&export), [("orders".to_string(), written.clone())]);
        export.table = None;
        export.tables = Some(vec!["orders".into(), "items".into()]);
        let split = paths(&export);
        let tables: Vec<&str> = split.iter().map(|(t, _)| t.as_str()).collect();
        assert_eq!(tables, ["orders", "items"]);
        for (table, path) in &split {
            assert!(path.starts_with(&written) && path.contains(table), "{path}");
        }
    }

    /// A first run anchors; the loss of a recorded checkpoint is refused on every later run.
    #[test]
    fn a_recorded_file_anchor_that_is_gone_is_refused_and_a_first_run_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = anchored(dir.path(), "mysql", "./out");
        let state = StateStore::open_in_memory().unwrap();
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Ok(()));
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
        write_checkpoint(dir.path());
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Ok(()));
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
        std::fs::remove_file(dir.path().join("cdc/o.ckpt")).unwrap();
        for _ in 0..2 {
            let err =
                cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_CHECKPOINT_INVALID", 5);
            let text = format!("{err:#}");
            assert!(
                text.contains("is missing, but the state DB records that export 'o'")
                    && text.contains(&format!("`rivet state reset -c {path} -e o`"))
                    && text.contains(crate::source::cdc::checkpoint_identity::RECOVER),
                "{text}"
            );
        }
        state
            .cursors()
            .reset("o", &config.source.state_key())
            .unwrap();
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
    }

    /// A stream made to take its baseline again anchors anew: its lost file is not refused.
    #[test]
    fn a_stream_with_a_baseline_is_not_held_to_its_lost_file() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, mut export) = anchored(dir.path(), "mysql", "./out");
        let state = StateStore::open_in_memory().unwrap();
        write_checkpoint(dir.path());
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Ok(()));
        std::fs::remove_file(dir.path().join("cdc/o.ckpt")).unwrap();
        assert!(cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).is_err());
        export.cdc.as_mut().unwrap().initial = Some(crate::config::CdcInitialMode::Snapshot);
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
    }

    /// A run of a stream with no baseline to take leaves the server's questions to the open; a rehearsal asks them, and a later refusal of the run gives way to theirs.
    #[test]
    fn a_run_that_opens_at_once_asks_the_server_only_when_it_is_refused() {
        use crate::pipeline::cdc_admission::{AdmittedStream, Asker};
        let dir = tempfile::tempdir().unwrap();
        let (path, config, mut export) = anchored(dir.path(), "mysql", "./out");
        let state = StateStore::open_in_memory().unwrap();
        let run = Asker::Run { validated: false };
        let asked = |export: &crate::config::ExportConfig, asker| {
            let stream = crate::pipeline::cdc_admission::Stream::alone(
                crate::pipeline::TEST_ASSEMBLY,
                &config,
                export,
                &path,
            );
            let admitted = AdmittedStream::of(stream, Some(&state), None, asker);
            admitted.map(|a| format!("{:#}", a.first_refusal(None, test_anyhow!("later"))))
        };
        let of_the_server = "the test engine reads nothing";
        write_checkpoint(dir.path());
        assert!(asked(&export, run).unwrap().contains(of_the_server));
        let refused = |export: &crate::config::ExportConfig, asker| {
            format!("{:#}", asked(export, asker).unwrap_err())
        };
        assert!(refused(&export, Asker::Rehearsal).contains(of_the_server));
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Ok(()));
        std::fs::remove_file(dir.path().join("cdc/o.ckpt")).unwrap();
        assert!(refused(&export, run).contains(of_the_server));
        export.cdc.as_mut().unwrap().initial = Some(crate::config::CdcInitialMode::Snapshot);
        assert!(refused(&export, run).contains(of_the_server));
    }

    /// A stream whose source does not open returns the error beside a failed summary that names it.
    #[test]
    fn a_stream_that_does_not_open_returns_its_error_and_a_failed_summary() {
        use crate::pipeline::cdc_admission::{AdmittedStream, Asker};
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = anchored(dir.path(), "mysql", "./out");
        let state = StateStore::open_in_memory().unwrap();
        write_checkpoint(dir.path());
        let opts = crate::pipeline::RunOptions {
            validate: false,
            reconcile: false,
            resume: false,
            force: false,
            params: None,
            parallel_snapshots: false,
            strict: false,
            engines: crate::pipeline::TEST_ENGINES,
            warehouses: crate::pipeline::TEST_ASSEMBLY.warehouses,
            split_quality: None,
            sessions: None,
        };
        let stream = crate::pipeline::cdc_admission::Stream::alone(
            crate::pipeline::TEST_ASSEMBLY,
            &config,
            &export,
            &path,
        );
        let run = Asker::Run { validated: false };
        let admitted = AdmittedStream::of(stream, Some(&state), None, run).unwrap();
        let (outcome, summary) =
            cdc_job::run_cdc_export(&config, &export, &state, &opts, &admitted, None, None);
        let reason = format!("{:#}", outcome.unwrap_err());
        assert!(reason.contains("the test engine reads nothing"), "{reason}");
        assert_eq!((summary.status.as_str(), summary.total_rows), ("failed", 0));
        assert!(summary.error_message.unwrap().contains(&reason));
    }

    /// A stream refused before it began leaves one failed run with its reason and no row.
    #[test]
    fn a_refused_stream_is_recorded_as_a_failed_run() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = anchored(dir.path(), "mysql", "\"./out/{date}\"");
        let state = StateStore::open_in_memory().unwrap();
        let stopped = crate::error::coded(crate::error::codes::SOURCE_CDC_LOG_GAP, "gone");
        let stream =
            cdc_admission::Stream::alone(crate::pipeline::TEST_ASSEMBLY, &config, &export, &path);
        let summary = cdc_job::refused_run(stream, &state, &stopped);
        assert_eq!((summary.status.as_str(), summary.total_rows), ("failed", 0));
        let recorded = state
            .metrics()
            .get_metric_by_run_id(&summary.run_id)
            .unwrap();
        let recorded = recorded.expect("the run has its metric row");
        assert_eq!(
            (recorded.status.as_str(), recorded.total_rows),
            ("failed", 0)
        );
        assert!(
            recorded
                .error_message
                .is_some_and(|why| why.contains("gone"))
        );
    }

    /// A run records its checkpoint only when the file exists.
    #[test]
    fn a_run_records_its_anchor_only_when_the_checkpoint_exists() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = anchored(dir.path(), "mongo", "./out");
        let state = StateStore::open_in_memory().unwrap();
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Ok(()));
        std::fs::create_dir_all(dir.path().join("cdc")).unwrap();
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
        write_checkpoint(dir.path());
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Ok(()));
        std::fs::remove_file(dir.path().join("cdc/o.ckpt")).unwrap();
        let err = cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap_err();
        assert!(
            format!("{err:#}").starts_with("mongo cdc: checkpoint"),
            "{err:#}"
        );
    }

    /// The record is keyed per destination; an unparsable checkpoint is left to the run.
    #[test]
    fn the_record_binds_to_the_destination_and_leaves_a_corrupt_file_to_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = anchored(dir.path(), "mysql", "./out");
        let state = StateStore::open_in_memory().unwrap();
        write_checkpoint(dir.path());
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Ok(()));
        let mut moved = export.clone();
        moved.destination = anchored(dir.path(), "mysql", "./elsewhere").2.destination;
        std::fs::write(dir.path().join("cdc/o.ckpt"), "{not json").unwrap();
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
        std::fs::remove_file(dir.path().join("cdc/o.ckpt")).unwrap();
        cdc_job::refuse_lost_file_anchor(&config, &moved, &state, &path).unwrap();
        assert!(cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).is_err());
    }

    /// Postgres records nothing: its anchor is the slot.
    #[test]
    fn postgres_has_no_file_anchor_to_lose() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = anchored(dir.path(), "postgres", "./out");
        let state = StateStore::open_in_memory().unwrap();
        write_checkpoint(dir.path());
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Ok(()));
        std::fs::remove_file(dir.path().join("cdc/o.ckpt")).unwrap();
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
    }

    /// Only a successful run, and never the check itself, records the anchor.
    #[test]
    fn a_failed_run_and_the_check_record_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (path, config, export) = anchored(dir.path(), "mysql", "./out");
        let state = StateStore::open_in_memory().unwrap();
        write_checkpoint(dir.path());
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
        cdc_job::record_file_anchor(&config, &export, &state, &path, &Err(test_anyhow!("x")));
        std::fs::remove_file(dir.path().join("cdc/o.ckpt")).unwrap();
        cdc_job::refuse_lost_file_anchor(&config, &export, &state, &path).unwrap();
    }

    /// A second config naming the same checkpoint file is refused by code.
    #[test]
    fn a_run_claims_the_checkpoint_its_export_names() {
        let dir = tempfile::tempdir().unwrap();
        let yaml = |out: &str| {
            format!(
                "source:\n  type: mysql\n  url: \"mysql://u:p@localhost/app\"\nexports:\n  - name: o\n    \
                 table: orders\n    mode: cdc\n    format: parquet\n    cdc:\n      checkpoint: ./cdc/o.ckpt\n    \
                 destination: {{ type: local, path: {out} }}\n"
            )
        };
        for (file, out) in [("a.yaml", "./a"), ("b.yaml", "./b")] {
            std::fs::write(dir.path().join(file), yaml(out)).unwrap();
        }
        let at = |f: &str| dir.path().join(f).display().to_string();
        let export = |f: &str| {
            crate::config::Config::load(&at(f))
                .unwrap()
                .exports
                .remove(0)
        };
        cdc_job::claim_checkpoint(&at("a.yaml"), &export("a.yaml")).unwrap();
        assert!(dir.path().join("cdc/o.ckpt.owner").exists());
        let err = cdc_job::claim_checkpoint(&at("b.yaml"), &export("b.yaml")).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_CHECKPOINT_SHARED", 5);
    }

    /// The arguments printed with a rivet command survive a shell: a path or a name with a space stays one argument.
    #[test]
    fn the_printed_arguments_name_the_export_to_a_shell() {
        assert_eq!(
            cdc_job::export_args("conf/r.yaml", "orders"),
            "-c conf/r.yaml -e orders"
        );
        assert_eq!(
            cdc_job::export_args("my r.yaml", "all orders"),
            "-c 'my r.yaml' -e 'all orders'"
        );
    }

    /// `resolve_checkpoint` prefers the config dir and keeps an existing cwd file.
    #[test]
    fn resolve_checkpoint_prefers_the_config_dir_and_keeps_an_existing_cwd_file() {
        let cfg_dir = tempfile::tempdir().expect("config dir");
        let cwd_dir = tempfile::tempdir().expect("cwd");
        struct CwdGuard(std::path::PathBuf);
        impl Drop for CwdGuard {
            fn drop(&mut self) {
                let _ = std::env::set_current_dir(&self.0);
            }
        }
        let _guard = CwdGuard(std::env::current_dir().expect("cwd"));
        std::env::set_current_dir(cwd_dir.path()).expect("enter the temp cwd");

        let abs = cfg_dir.path().join("abs.ckpt");
        assert_eq!(
            crate::source::cdc::resolve_checkpoint(abs.to_str().unwrap(), cfg_dir.path()),
            abs
        );

        assert_eq!(
            crate::source::cdc::resolve_checkpoint("./cdc/t.ckpt", cfg_dir.path()),
            cfg_dir.path().join("cdc").join("t.ckpt"),
            "a `.` component must not survive into the path rivet reports"
        );

        assert_eq!(
            crate::source::cdc::resolve_checkpoint("rel.ckpt", cfg_dir.path()),
            cfg_dir.path().join("rel.ckpt"),
            "a relative path follows the config — resolving it against the process \
             working directory is what made one config look in two places"
        );

        std::fs::write(cwd_dir.path().join("legacy.ckpt"), b"{}").expect("seed legacy");
        assert_eq!(
            crate::source::cdc::resolve_checkpoint("legacy.ckpt", cfg_dir.path()),
            std::path::Path::new("legacy.ckpt"),
            "an existing CWD-relative checkpoint is kept — `&&` becoming `||`, or the \
             `!` disappearing, both break this compatibility arm"
        );

        std::fs::write(cfg_dir.path().join("legacy.ckpt"), b"{}").expect("seed config-side");
        assert_eq!(
            crate::source::cdc::resolve_checkpoint("legacy.ckpt", cfg_dir.path()),
            cfg_dir.path().join("legacy.ckpt")
        );
    }

    use crate::config::capability::EngineCapabilities as _;
    use crate::config::{DestinationConfig, DestinationType, ExportConfig};
    use crate::pipeline::cdc_job::{
        DEFAULT_CDC_ROLLOVER_MEMORY_BYTES, apply_backfill_recipe, cdc_drift_key,
        cdc_ignored_knobs_warning, cdc_ignored_meta_warning, cdc_ignored_run_flags_warning,
        cdc_rollover_memory_bytes, rejoins_over_a_baseline, snapshot_plan, synth_snapshot_export,
        synth_snapshot_export_for_test, writes_before_the_drain,
    };
    use crate::pipeline::{cdc_admission, cdc_job};
    use crate::state::StateStore;

    /// #196: cdc_summary must carry bytes_read into the RunSummary (the CDC read leg).
    #[test]
    fn a_cdc_run_is_recorded_in_the_metrics_ledger() {
        let d = tempfile::tempdir().unwrap();
        let cfg_path = d.path().join("rivet.yaml");
        let store = crate::state::StateStore::open(cfg_path.to_str().unwrap()).unwrap();
        let config = crate::config::Config::from_yaml(
            "source:\n  type: postgres\n  url: \"postgresql://localhost/t\"\n\
             exports:\n  - name: a\n    table: t\n    format: parquet\n\
             \x20   destination:\n      type: local\n      path: ./out\n",
        )
        .unwrap();
        let export = crate::config::sample_export("cdc_t");
        let summary = cdc_job::cdc_summary("r_m1", &export, "success", 7, 1, 100, 10, 50, None);
        cdc_job::record_metric(&store, &config, &export, &summary).unwrap();
        let got = store
            .metrics()
            .get_metrics(Some(crate::state::RunScope::new("cdc_t", "pg://a/db")), 10)
            .unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].run_id.as_deref(), Some("r_m1"));
        assert_eq!(got[0].total_rows, 7);
    }

    /// A change stream whose end the state refuses is told failed after its delivery, and its own failure is never replaced.
    #[test]
    fn a_cdc_run_whose_end_is_not_stored_fails() {
        let d = tempfile::tempdir().unwrap();
        let cfg_path = d.path().join("rivet.yaml");
        let cfg = cfg_path.to_str().unwrap();
        let store = crate::state::StateStore::open(cfg).unwrap();
        let yaml = "source: {type: postgres, url: \"postgresql://localhost/t\"}\nexports:\n  \
                    - {name: a, table: t, format: parquet, destination: {type: local, path: ./out}}\n";
        let config = crate::config::Config::from_yaml(yaml).unwrap();
        let export = crate::config::sample_export("cdc_t");
        let end = |outcome| {
            let mut summary = cdc_job::cdc_summary("r", &export, "success", 7, 1, 9, 9, 5, None);
            let told = cdc_job::publish_run(cfg, &config, &export, &store, &mut summary, outcome);
            (told, summary.status)
        };
        let (told, status) = end(Ok(()));
        assert!(told.is_ok() && status == "success");
        rusqlite::Connection::open(d.path().join(".rivet_state.db"))
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER no_end BEFORE INSERT ON export_metrics \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END",
            )
            .unwrap();
        let (told, status) = end(Ok(()));
        let e = told.unwrap_err();
        crate::error::assert_coded(&e, "RIVET_STATE_BACKEND_FAILED", 1);
        assert!(format!("{e:#}").contains("delivered its rows (7)"), "{e:#}");
        assert_eq!(status, "failed");
        let (told, _) = end(Err(test_anyhow!("its own failure")));
        assert_eq!(told.unwrap_err().to_string(), "its own failure");
    }

    #[test]
    fn cdc_summary_carries_bytes_read() {
        let export = crate::config::sample_export("t");
        let s = cdc_job::cdc_summary("r1", &export, "success", 100, 2, 5_000, 12_345, 50, None);
        assert_eq!(s.bytes_read, 12_345, "read leg must reach the summary");
        assert_eq!(s.bytes_written, 5_000);
    }

    /// A CDC failure must GROUP like a batch one.
    #[test]
    fn cdc_metric_row_classifies_a_failure_the_way_the_batch_path_does() {
        let export = crate::config::sample_export("t");
        let mut failed = cdc_job::cdc_summary(
            "r1",
            &export,
            "failed",
            0,
            0,
            0,
            0,
            50,
            Some("Deadlock found when trying to get lock".to_string()),
        );
        failed.failure = Some(crate::error::FailureGroup::Deadlock);
        let row = cdc_job::cdc_metric_row(&failed, Some("mysql".into()), Some("local".into()));
        assert_eq!(
            row.error_class.as_deref(),
            Some("deadlock"),
            "a CDC failure must carry the same error_class a batch failure would"
        );

        let ok = cdc_job::cdc_summary("r2", &export, "success", 100, 2, 5_000, 12_345, 50, None);
        let ok_row = cdc_job::cdc_metric_row(&ok, Some("mysql".into()), Some("local".into()));
        assert_eq!(
            ok_row.error_class, None,
            "a run with no error message must not invent a class"
        );
    }

    /// The next batch run keeps or removes a dead run's parts by the mode a stream is recorded with.
    #[test]
    fn a_stream_is_recorded_with_its_mode_and_format() {
        let export = crate::config::sample_export("orders");
        let summary =
            crate::pipeline::cdc_job::cdc_summary("r1", &export, "success", 1, 1, 1, 1, 1, None);
        let row = crate::pipeline::cdc_job::cdc_metric_row(&summary, None, None);
        assert_eq!(
            [summary.mode.as_str(), summary.format.as_str()],
            ["cdc", "parquet"]
        );
        assert_eq!(
            [row.mode.as_deref(), row.format.as_deref()],
            [Some("cdc"), Some("parquet")]
        );
    }

    /// #196: the CDC metrics row must carry bytes_read from the summary.
    #[test]
    fn cdc_metric_row_carries_bytes_read() {
        let export = crate::config::sample_export("t");
        let summary =
            cdc_job::cdc_summary("r1", &export, "success", 100, 2, 5_000, 98_765, 50, None);
        let row = cdc_job::cdc_metric_row(&summary, Some("mysql".into()), Some("local".into()));
        assert_eq!(
            row.bytes_read, 98_765,
            "read leg must reach the export_metrics row"
        );
        assert_eq!(row.bytes_written, 5_000);
        assert_eq!((row.files_produced, row.files_committed), (2, 2));
        assert_eq!(
            row.source_type.as_deref(),
            Some("mysql"),
            "source engine must reach the export_metrics row"
        );
        assert_eq!(
            row.destination_type.as_deref(),
            Some("local"),
            "destination engine must reach the export_metrics row"
        );
    }

    #[test]
    fn cdc_metric_row_carries_the_server_context() {
        let export = crate::config::sample_export("t");
        let mut summary =
            cdc_job::cdc_summary("r1", &export, "failed", 0, 0, 0, 0, 50, Some("boom".into()));
        summary.server_context_json = Some(r#"{"version":"8.0"}"#.into());
        let row = cdc_job::cdc_metric_row(&summary, None, None);
        assert_eq!(
            row.server_context_json.as_deref(),
            Some(r#"{"version":"8.0"}"#)
        );
    }

    /// The documented default: a CDC part rolls at 256 MiB of buffered changes.
    #[test]
    fn the_default_rollover_budget_is_256_mib() {
        assert_eq!(cdc_job::cdc_rollover_memory_bytes(None), Some(268_435_456));
        assert_eq!(
            cdc_job::cdc_rollover_memory_bytes(Some(256)),
            Some(268_435_456)
        );
    }

    /// The metrics row carries the longest chunk the run journaled.
    #[test]
    fn cdc_metric_row_carries_the_longest_chunk() {
        use crate::journal::RunEvent;
        let export = crate::config::sample_export("t");
        let mut summary =
            cdc_job::cdc_summary("r1", &export, "success", 100, 2, 5_000, 12_345, 50, None);
        summary.journal.record(RunEvent::ChunkStarted {
            chunk_index: 0,
            start_key: String::new(),
            end_key: String::new(),
        });
        summary.journal.record(RunEvent::ChunkCompleted {
            chunk_index: 0,
            rows: 1,
            file_name: None,
        });
        let expected = summary.journal.longest_chunk_ms();
        assert!(expected.is_some(), "a paired start and completion is timed");
        let row = cdc_job::cdc_metric_row(&summary, None, None);
        assert_eq!(row.longest_chunk_ms, expected);
    }

    #[test]
    fn cdc_warns_when_meta_columns_are_requested_on_a_cdc_export() {
        let mut e = crate::config::sample_export("orders");
        e.meta_columns = Default::default();
        assert!(
            cdc_ignored_meta_warning(&e).is_none(),
            "no warning without meta_columns"
        );
        e.meta_columns.exported_at = true;
        let msg = cdc_ignored_meta_warning(&e).expect("must warn on exported_at");
        assert!(msg.contains("orders"), "names the export: {msg}");
        assert!(
            msg.contains("meta_columns"),
            "names the ignored knob: {msg}"
        );
        assert!(
            msg.contains("__op"),
            "points at the CDC-native columns: {msg}"
        );
        e.meta_columns.exported_at = false;
        e.meta_columns.row_hash = crate::config::RowHash::All(true);
        assert!(
            cdc_ignored_meta_warning(&e).is_none(),
            "row_hash is emitted on the CDC leg now, so claiming it is ignored would be a lie"
        );
    }

    #[test]
    fn cdc_names_every_batch_only_knob_it_ignores_and_only_those() {
        let mut e = crate::config::sample_export("orders");
        e.compression = crate::config::CompressionType::default();
        assert!(
            cdc_ignored_knobs_warning(&e).is_none(),
            "defaults must not warn"
        );
        e.quality = serde_yaml_ng::from_str("row_count_min: 1").ok();
        e.compression = crate::config::CompressionType::Gzip;
        e.max_file_size = Some("256MB".into());
        let msg = cdc_ignored_knobs_warning(&e).expect("set knobs must warn");
        assert!(
            msg.contains("ignores quality, compression, max_file_size on the change stream"),
            "names exactly the set knobs, in order: {msg}"
        );
        assert!(msg.contains("'orders'"), "names the export: {msg}");
        e.skip_empty = true;
        let msg = cdc_ignored_knobs_warning(&e).expect("set knobs must warn");
        assert!(
            msg.contains("max_file_size, skip_empty on the change stream"),
            "{msg}"
        );
    }

    #[test]
    fn cdc_warns_that_run_validate_and_reconcile_skip_the_change_stream() {
        assert!(cdc_ignored_run_flags_warning("orders", false, false).is_none());
        let both = cdc_ignored_run_flags_warning("orders", true, true).expect("must warn");
        assert!(
            both.starts_with("export 'orders': --validate checks only")
                && both.contains("captured parts. --reconcile counts nothing here"),
            "names both flags: {both}"
        );
        let msg = cdc_ignored_run_flags_warning("orders", false, true).expect("must warn");
        assert!(
            msg.starts_with("export 'orders': --reconcile counts") && !msg.contains("--validate"),
            "{msg}"
        );
        let msg = cdc_ignored_run_flags_warning("orders", true, false).expect("must warn");
        assert!(!msg.contains("--reconcile"), "{msg}");
    }

    /// The split `cdc.backfill` rests on.
    #[test]
    fn backfill_leg_borrows_the_recipe_read_and_keeps_its_own_identity() {
        let dcfg = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some("/tmp/cdc/orders/snapshot".into()),
            ..Default::default()
        };
        let mut stream = crate::config::sample_export("stand_cdc");
        stream.mode = crate::config::ExportMode::Cdc;
        stream.table = None;
        stream.tables = Some(vec!["orders".into()]);
        stream.columns = std::collections::BTreeMap::new();

        let mut recipe = crate::config::sample_export("orders");
        recipe.mode = crate::config::ExportMode::Chunked;
        recipe.table = Some("orders".into());
        recipe.tables = None;
        recipe.cdc = None;
        recipe.chunk_by_key = Some("id".into());
        recipe.chunk_column = None;
        recipe.chunk_size = 250_000;
        recipe.parallel = 4;
        recipe.chunk_checkpoint = true;
        recipe.columns =
            std::collections::BTreeMap::from([("price".into(), "decimal(10,2)".into())]);
        stream.tuning = Some(crate::tuning::TuningConfig::default());
        recipe.tuning = None;

        let mut leg = synth_snapshot_export(&stream, "orders", "orders", &dcfg);
        apply_backfill_recipe(&mut leg, &recipe, &stream, "orders").expect("no type conflict");

        assert_eq!(leg.mode, crate::config::ExportMode::Chunked);
        assert!(
            leg.tuning.is_some(),
            "a recipe without `tuning:` must not erase the CDC export's budget"
        );
        assert_eq!(leg.chunk_key_lead(), Some("id"));
        assert_eq!(leg.chunk_size, 250_000);
        assert_eq!(leg.parallel, 4);
        assert!(leg.chunk_checkpoint, "the baseline must be resumable");
        assert_eq!(
            leg.columns.get("price").map(String::as_str),
            Some("decimal(10,2)")
        );

        let mut range = recipe.clone();
        range.chunk_by_key = None;
        range.chunk_column = Some("ref_id".into());
        range.chunk_count = Some(7);
        range.chunk_by_days = Some(3);
        range.chunk_size_memory_mb = Some(64);
        range.chunk_max_attempts = Some(9);
        let mut range_leg = synth_snapshot_export(&stream, "orders", "orders", &dcfg);
        apply_backfill_recipe(&mut range_leg, &range, &stream, "orders").expect("no conflict");
        assert_eq!(range_leg.chunk_by_key, None);
        assert_eq!(range_leg.chunk_column.as_deref(), Some("ref_id"));
        assert_eq!(range_leg.chunk_count, Some(7));
        assert_eq!(range_leg.chunk_by_days, Some(3));
        assert_eq!(range_leg.chunk_size_memory_mb, Some(64));
        assert_eq!(range_leg.chunk_max_attempts, Some(9));

        assert_eq!(leg.snapshot_parent.as_deref(), Some("stand_cdc"));
        assert_eq!(leg.snapshot_label.as_deref(), Some("orders"));
        assert!(
            leg.name.contains(crate::manifest::SNAPSHOT_LEG_INFIX),
            "{}",
            leg.name
        );
        assert_eq!(
            leg.destination.path.as_deref(),
            Some("/tmp/cdc/orders/snapshot")
        );
        assert!(leg.cdc.is_none(), "the leg is a batch export, not a stream");
        assert!(
            !leg.skip_empty,
            "an empty table must still publish its marker"
        );

        let mut conflicting = stream.clone();
        conflicting.columns =
            std::collections::BTreeMap::from([("orders.price".into(), "decimal(12,4)".into())]);
        let err = format!(
            "{:#}",
            crate::config::refuse_backfill_type_conflict(&conflicting, "orders", &recipe)
                .expect_err("the baseline and the stream disagree about `price`")
        );
        assert!(err.contains("price") && err.contains("two types"), "{err}");

        let mut agreeing = stream.clone();
        agreeing.columns =
            std::collections::BTreeMap::from([("orders.price".into(), "decimal(10,2)".into())]);
        crate::config::refuse_backfill_type_conflict(&agreeing, "orders", &recipe)
            .expect("agreement is not a conflict");
    }

    /// SQL Server: the stream narrows `columns:` by the configured LABEL.
    #[test]
    fn backfill_leg_keeps_a_label_cased_column_type_when_the_catalog_read_differs() {
        let dcfg = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some("/tmp/cdc/Orders/snapshot".into()),
            ..Default::default()
        };
        let mut stream = crate::config::sample_export("stand_cdc");
        stream.mode = crate::config::ExportMode::Cdc;
        stream.table = None;
        stream.tables = Some(vec!["Orders".into()]);
        stream.columns =
            std::collections::BTreeMap::from([("Orders.price".into(), "decimal(10,2)".into())]);
        let mut recipe = crate::config::sample_export("Orders");
        recipe.table = Some("Orders".into());
        recipe.tables = None;
        recipe.cdc = None;
        recipe.columns = std::collections::BTreeMap::from([("Orders.qty".into(), "int32".into())]);

        let mut leg = synth_snapshot_export(&stream, "Orders", "dbo.orders", &dcfg);
        apply_backfill_recipe(&mut leg, &recipe, &stream, "Orders").expect("no type conflict");

        let parsed = crate::plan::build::parse_column_overrides_pub(&leg.columns, &leg.name)
            .expect("valid types");
        let kept = crate::types::overrides_for_unit(&parsed, leg.table.as_deref());
        assert_eq!(
            kept.get("price"),
            Some(&crate::types::RivetType::Decimal {
                precision: 10,
                scale: 2
            })
        );
        assert_eq!(kept.get("qty"), Some(&crate::types::RivetType::Int32));
    }

    /// A qualified recipe key and a bare CDC key name ONE column.
    #[test]
    fn backfill_type_conflict_is_refused_when_the_recipe_key_is_qualified_and_the_cdc_key_bare() {
        let mut stream = crate::config::sample_export("stand_cdc");
        stream.mode = crate::config::ExportMode::Cdc;
        stream.table = None;
        stream.tables = Some(vec!["orders".into()]);
        stream.columns =
            std::collections::BTreeMap::from([("price".into(), "decimal(14,6)".into())]);
        let mut recipe = crate::config::sample_export("orders");
        recipe.table = Some("orders".into());
        recipe.tables = None;
        recipe.cdc = None;
        recipe.columns =
            std::collections::BTreeMap::from([("orders.price".into(), "decimal(12,4)".into())]);
        let err = format!(
            "{:#}",
            crate::config::refuse_backfill_type_conflict(&stream, "orders", &recipe)
                .expect_err("one column, two types")
        );
        assert!(err.contains("price") && err.contains("two types"), "{err}");
        recipe.columns =
            std::collections::BTreeMap::from([("orders.price".into(), "decimal(14,6)".into())]);
        crate::config::refuse_backfill_type_conflict(&stream, "orders", &recipe)
            .expect("agreement");
    }

    #[test]
    fn snapshot_leg_clears_exported_at_but_keeps_the_row_hash() {
        let mut e = crate::config::sample_export("orders");
        e.meta_columns.exported_at = true;
        e.meta_columns.row_hash =
            crate::config::RowHash::Columns(vec!["id".into(), "status".into()]);
        let dcfg = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some("/tmp/snap".into()),
            ..Default::default()
        };
        let synth = synth_snapshot_export(&e, "orders", "orders", &dcfg);
        assert!(
            !synth.meta_columns.exported_at,
            "a per-run stamp must not ride along onto the snapshot leg"
        );
        assert_eq!(
            synth.meta_columns.row_hash, e.meta_columns.row_hash,
            "both legs write one __changes log, so both must hash the same columns"
        );
        assert_eq!(synth.mode, crate::config::ExportMode::Full);
        assert!(
            synth.cdc.is_none(),
            "snapshot leg is a plain batch, not CDC"
        );
        assert!(!synth.skip_empty, "snapshot must complete even when empty");
        assert_eq!(synth.table.as_deref(), Some("orders"));
    }

    /// `adopt` is a paid-tier mode that the OSS config must refuse.
    #[test]
    fn oss_rejects_the_pro_only_initial_adopt() {
        let parse = |line: &str| {
            crate::config::Config::from_yaml(&format!(
                "source:\n  type: postgres\n  url: \"postgresql://localhost/t\"\n\
                 exports:\n  - name: a\n    table: t\n    mode: cdc\n    format: parquet\n\
                 \x20   destination:\n      type: gcs\n      bucket: b\n      prefix: p/\n\
                 \x20   cdc:\n      checkpoint: /tmp/ck\n{line}"
            ))
        };
        let err = format!(
            "{:#}",
            parse("      initial: adopt\n").expect_err("`adopt` is not an OSS mode")
        );
        assert!(
            err.contains("adopt") || err.contains("initial"),
            "the refusal must point at the offending value; got: {err}"
        );
        assert_eq!(
            parse("      initial: snapshot\n").unwrap().exports[0]
                .cdc
                .clone()
                .unwrap()
                .initial,
            Some(crate::config::CdcInitialMode::Snapshot)
        );
        assert_eq!(
            parse("").unwrap().exports[0].cdc.clone().unwrap().initial,
            None,
            "omitted is its own third state — capture changes only, no anchor step"
        );
    }

    /// The synthesized leg is the ONE case where the infix name does mean a family.
    #[test]
    fn the_synthesized_snapshot_leg_takes_its_parents_family() {
        let export = crate::config::sample_export("orders_cdc");
        let leg = synth_snapshot_export_for_test(&export, "orders", "orders");
        assert_eq!(
            leg.snapshot_parent.as_deref(),
            Some("orders_cdc"),
            "the leg must RECORD its parent, not leave it to be re-derived"
        );
        assert!(
            leg.name.contains(crate::manifest::SNAPSHOT_LEG_INFIX),
            "sanity: the leg is the infix-named export"
        );
    }

    /// LABEL and READ are different strings, and each consumer must get the right one.
    #[test]
    fn the_snapshot_leg_carries_the_label_and_reads_the_catalog_relation() {
        let e = crate::config::sample_export("orders");
        let synth = synth_snapshot_export_for_test(&e, "orders", "sales.orders");
        assert_eq!(
            synth.table.as_deref(),
            Some("sales.orders"),
            "the relation READ follows the catalog — that is the whole point of the \
             resolution"
        );
        assert_eq!(
            synth.snapshot_label.as_deref(),
            Some("orders"),
            "and the LABEL travels with the leg, because everything a later run keys \
             on — the snapshot-done row above all — asks with the configured string"
        );
        assert!(
            synth.name.contains("orders") && !synth.name.contains("sales.orders"),
            "the leg's NAME is built from the label too, so the destination \
             sub-prefix and the manifest identity do not move when a catalog \
             resolution changes: {}",
            synth.name
        );
    }

    #[test]
    fn snapshot_leg_inherits_the_row_hash() {
        let mut e = crate::config::sample_export("orders");
        e.meta_columns.row_hash =
            crate::config::RowHash::Columns(vec!["id".into(), "status".into()]);
        e.meta_columns.exported_at = true;
        let dcfg = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some("/tmp/snap".into()),
            ..Default::default()
        };
        let synth = synth_snapshot_export(&e, "orders", "orders", &dcfg);
        assert_eq!(
            synth.meta_columns.row_hash, e.meta_columns.row_hash,
            "the snapshot leg must emit the SAME hash column the drain does"
        );
        assert!(
            !synth.meta_columns.exported_at,
            "clearing the per-run stamp must not take the row hash with it"
        );
    }

    #[test]
    fn only_a_pending_snapshot_leg_writes_before_the_drain() {
        assert!(!writes_before_the_drain::<usize>(&[]));
        assert!(writes_before_the_drain(&[0]));
        assert!(writes_before_the_drain(&[1, 2]));
    }

    use crate::source::cdc::PriorRun;

    const SNAPSHOT_ONLY: PriorRun = PriorRun {
        checkpoint: false,
        snapshot: true,
    };

    /// Refused: a table the last run did not capture whose baseline is done.
    #[test]
    fn only_a_table_outside_the_last_capture_with_a_done_baseline_rejoins() {
        let t = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let (a, ab) = (t(&["a"]), t(&["a", "b"]));
        assert_eq!(rejoins_over_a_baseline(&a, &ab, &[true, true]), Some(1));
        assert_eq!(rejoins_over_a_baseline(&a, &ab, &[true, false]), None);
        assert_eq!(rejoins_over_a_baseline(&ab, &ab, &[true, true]), None);
        assert_eq!(rejoins_over_a_baseline(&ab, &a, &[true]), None);
        assert_eq!(
            rejoins_over_a_baseline(&t(&["b"]), &ab, &[true, true]),
            Some(0)
        );
    }

    #[test]
    fn snapshot_plan_first_run_snapshots_all_with_no_resume_evidence() {
        assert_eq!(
            snapshot_plan(&[false, false], false),
            (vec![0, 1], PriorRun::default())
        );
    }

    #[test]
    fn snapshot_plan_all_done_snapshots_nothing_but_keeps_resume_evidence() {
        assert_eq!(
            snapshot_plan(&[true, true], false),
            (Vec::<usize>::new(), SNAPSHOT_ONLY)
        );
    }

    #[test]
    fn snapshot_plan_partial_snapshots_only_the_undone() {
        assert_eq!(
            snapshot_plan(&[true, false], false),
            (vec![1], SNAPSHOT_ONLY)
        );
    }

    #[test]
    fn snapshot_plan_checkpoint_alone_is_resume_evidence() {
        assert_eq!(
            snapshot_plan(&[false], true),
            (
                vec![0],
                PriorRun {
                    checkpoint: true,
                    snapshot: false
                }
            )
        );
    }

    #[test]
    fn snapshot_plan_no_evidence_is_a_legitimate_first_anchor() {
        assert_eq!(
            snapshot_plan(&[false], false),
            (vec![0], PriorRun::default())
        );
    }

    /// Both arms of the byte-budget supplier.
    #[test]
    fn the_byte_budget_defaults_on_absence_and_converts_on_presence() {
        assert_eq!(
            cdc_rollover_memory_bytes(None),
            Some(DEFAULT_CDC_ROLLOVER_MEMORY_BYTES),
            "absence must get the PROTECTIVE default, never read as 'no budget' \
             — losing this arm silently removes the wide-row memory ceiling"
        );
        assert_eq!(
            cdc_rollover_memory_bytes(Some(32)),
            Some(32 * 1024 * 1024),
            "a configured value is megabytes, converted — not passed through raw"
        );
    }

    #[test]
    fn one_captured_table_keeps_the_export_key_several_get_their_own() {
        assert_eq!(cdc_drift_key("orders", "orders", false), "orders");
        assert_eq!(
            cdc_drift_key("shop", "public.orders", true),
            "shop/public.orders"
        );
        assert_ne!(
            cdc_drift_key("shop", "a", true),
            cdc_drift_key("shop", "b", true),
            "two tables of one stream must not share a baseline"
        );
    }

    /// A `mode: cdc` config of `source_type` at an unreachable `url`, with or without `columns_from: grants`.
    fn grants_config(
        source_type: &str,
        grants: bool,
    ) -> (crate::config::Config, crate::config::ExportConfig) {
        let policy = if grants {
            "  columns_from: grants\n"
        } else {
            ""
        };
        let yaml = format!(
            "source:\n  type: {source_type}\n  url: \"{source_type}://u:p@127.0.0.1:1/app\"\n{policy}exports:\n  - name: o\n    \
             table: orders\n    mode: cdc\n    format: parquet\n    cdc: {{ slot: s1, server_id: 5000, checkpoint: /tmp/o.ckpt }}\n    \
             destination: {{ type: local, path: ./out }}\n"
        );
        let mut config = crate::config::Config::from_yaml(&yaml).unwrap();
        let export = config.exports.remove(0);
        (config, export)
    }

    /// The continuous-model warning says what each engine does: MySQL and MongoDB wait for changes, every other engine exits on catch-up.
    #[test]
    fn the_continuous_model_is_described_by_the_engine_that_runs_it() {
        use crate::config::SourceType as S;
        for engine in [S::Mysql, S::Mongo] {
            assert!(
                engine
                    .continuous_shape()
                    .starts_with("waits for changes and ends after 60 seconds without a change"),
                "{engine:?}"
            );
        }
        for engine in [S::Postgres, S::Mssql, S::Oracle] {
            assert!(
                engine
                    .continuous_shape()
                    .starts_with("removes the open-time ceiling but STILL EXITS ON CATCH-UP"),
                "{engine:?}"
            );
        }
    }

    /// Without `columns_from: grants` no grants are read and none are returned.
    #[test]
    fn no_grants_are_resolved_unless_the_source_asks_for_them() {
        for engine in ["mysql", "oracle"] {
            let (config, export) = grants_config(engine, false);
            let stream = crate::pipeline::cdc_admission::Stream::alone(
                crate::pipeline::TEST_ASSEMBLY,
                &config,
                &export,
                "r.yaml",
            );
            let grants = cdc_job::resolve_grants(stream).unwrap();
            assert!(grants.is_none(), "{engine}");
        }
    }

    /// Under `columns_from: grants` the run reads the account's grants from the source and a source it cannot reach stops the run.
    #[test]
    fn grants_are_read_from_the_source_and_an_unreachable_one_stops_the_run() {
        for engine in ["mysql", "oracle"] {
            let (config, export) = grants_config(engine, true);
            let stream = crate::pipeline::cdc_admission::Stream::alone(
                crate::pipeline::TEST_ASSEMBLY,
                &config,
                &export,
                "r.yaml",
            );
            let err = cdc_job::resolve_grants(stream)
                .err()
                .unwrap_or_else(|| panic!("{engine}: grants resolved without a source"));
            assert!(!format!("{err:#}").is_empty(), "{engine}");
        }
    }
}

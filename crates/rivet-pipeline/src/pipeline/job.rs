use crate::scalar::to_i64;
use std::path::Path;

use crate::config::{Config, ExportConfig, SourceType};
use crate::error::Result;
use crate::pipeline::aggregate;
use crate::pipeline::cdc_admission::{AdmittedStream, Asker, Stream};
use crate::pipeline::cdc_job;
use crate::pipeline::cdc_release;
use crate::pipeline::dead_parts;
use crate::pipeline::finalize;
use crate::pipeline::frame;
use crate::pipeline::incarnation;
use crate::pipeline::load_spec;
use crate::pipeline::manifest_writer;
use crate::pipeline::nulled_dates::zero_date_warning;
use crate::pipeline::open_columns::{TypesFrom, judge_open_columns, opened_with, read_tells_types};
use crate::pipeline::planning;
use crate::pipeline::refilled;
use crate::pipeline::run;
use crate::pipeline::schema_drift;
use crate::pipeline::sessions::RunSessions;
use crate::pipeline::stored_progress::AdmittedProgress;
use crate::pipeline::summary;
use crate::plan::{DiagnosticLevel, ExtractionStrategy, ResolvedRunPlan, validate_plan};
use crate::state::{ProgressClaim, StateStore};

use crate::journal::RunEvent;
use crate::pipeline::BatchRunner;
use crate::pipeline::RunOptions;
use crate::pipeline::chunked::{self, run_chunked_parallel_checkpoint};
use crate::pipeline::dead_parts::{publish_under_lease, settle_run_lease};
use crate::pipeline::manifest_writer::Delivery;
use crate::pipeline::single::{
    commit_incremental_cursor, refuse_a_cursor_past_the_manifest, run_with_reconnect,
};
use crate::pipeline::summary::{FailedAfterDelivery, RunSummary};
use crate::pipeline::unit_driver::runner_of;

/// Classify a raw error message into a stable `error_class` for failure grouping.
pub(crate) fn classify_error_message(msg: &str) -> Option<&'static str> {
    let m = msg.to_ascii_lowercase();
    if m.contains("keyset could not read") || m.contains("could not read the key value") {
        Some("keyset_unreadable_key")
    } else if m.contains("parallel checkpoint worker") {
        Some("parallel_checkpoint")
    } else if m.contains("deadlock") {
        Some("deadlock")
    } else if m.contains("lock wait timeout") || m.contains("could not obtain lock") {
        Some("lock_timeout")
    } else if crate::error::states_code(&m, "3024")
        || m.contains("maximum statement execution time")
        || m.contains("statement timeout")
    {
        Some("statement_timeout")
    } else if m.contains("schema drift")
        || m.contains("schema changed")
        || m.contains("on_schema_drift")
    {
        Some("schema_drift")
    } else if m.contains("doesn't exist")
        || m.contains("does not exist")
        || m.contains("no such table")
        || m.contains("invalid object name")
        || m.contains("unknown table")
    {
        Some("relation_not_found")
    } else if m.contains("permission denied")
        || m.contains("command denied")
        || m.contains("privilege")
        || m.contains("view server state")
    {
        Some("privilege")
    } else if m.contains("access denied")
        || m.contains("authentication failed")
        || m.contains("password authentication")
    {
        Some("source_auth")
    } else if m.contains("connection reset")
        || m.contains("connection refused")
        || m.contains("connection closed")
        || m.contains("broken pipe")
        || m.contains("server has gone away")
        || m.contains("connection timed out")
    {
        Some("connection")
    } else if m.contains("certificate") || m.contains("tls handshake") || m.contains("ssl error") {
        Some("tls")
    } else if m.contains("no space left") || m.contains("disk full") || m.contains("quota exceeded")
    {
        Some("disk_full")
    } else if m.contains("out of memory") || m.contains("cannot allocate memory") {
        Some("out_of_memory")
    } else {
        None
    }
}

/// The resolved strategy's `(label, key column)` — the column the run pages by.
pub(super) fn strategy_key_column(plan: &ResolvedRunPlan) -> Option<(&'static str, &str)> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match &plan.strategy {
        ExtractionStrategy::Keyset(k) => Some(("keyset", &k.key_column)),
        ExtractionStrategy::Chunked(c) => Some(("chunked", &c.column)),
        ExtractionStrategy::Incremental(i) => Some(("incremental", &i.primary_column)),
        _ => None,
    }
}

/// A compact JSON descriptor of the resolved strategy's KEY.
fn key_descriptor_json(plan: &ResolvedRunPlan, key_native_type: Option<&str>) -> Option<String> {
    let (strategy, key) = strategy_key_column(plan)?;
    let mut obj = serde_json::Map::new();
    obj.insert("strategy".to_string(), serde_json::json!(strategy));
    obj.insert("key".to_string(), serde_json::json!(key));
    if let Some(t) = key_native_type {
        obj.insert("db_type".to_string(), serde_json::json!(t));
        if t.to_ascii_lowercase().contains("unsigned") {
            obj.insert("unsigned".to_string(), serde_json::json!(true));
        }
    }
    Some(serde_json::Value::Object(obj).to_string())
}

/// Capture failure-forensics context at run OPEN, best-effort; a failed column probe is returned coded as `rivet check` codes it.
fn capture_open_forensics(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
    want_key: bool,
    meta: &mut MetaConn<'_>,
) -> Option<anyhow::Error> {
    let sessions = meta.sessions;
    let Some(src) = meta.get() else {
        log::debug!(
            "open-forensics: no source connection for '{}'",
            plan.export_name
        );
        return meta.open_failure();
    };
    summary.server_context_json = sessions.server_context(src);
    if want_key && let Some(relation) = plan.source_table.as_deref() {
        summary.open_primary_key = crate::source::catalog::primary_key_of(
            src.catalog(),
            &plan.export_name,
            crate::sql::TableName::written(relation),
        );
    }
    if read_tells_types(plan) {
        return None;
    }
    match crate::plan::type_probe::probe_mappings(
        src,
        crate::plan::type_probe::ReadAs::by(plan),
        plan.typed_query(),
        &plan.column_overrides,
    ) {
        Ok(mut mappings) => {
            schema_drift::recall_windowed_probe(src, state, plan, &mut mappings);
            if want_key {
                summary.open_finer_than_microsecond =
                    crate::plan::type_probe::finer_than_microsecond_of(
                        src,
                        plan.source_table.as_deref(),
                        plan.typed_query(),
                        &plan.export_name,
                    );
            }
            opened_with(plan, state, summary, mappings);
            None
        }
        Err(e) => Some(open_probe_failure(plan, e)),
    }
}

/// A failed open column probe, logged and coded as `rivet check` codes its cause.
pub(super) fn open_probe_failure(plan: &ResolvedRunPlan, e: anyhow::Error) -> anyhow::Error {
    log::debug!(
        "open-forensics: type_mappings failed for '{}': {e}",
        plan.export_name
    );
    crate::source::code_read_failure(crate::source::code_a_missing_relation(
        e,
        &plan.export_name,
        plan.source_table.as_deref(),
        Some(&plan.base_query),
    ))
}

/// The run's column plan.
pub(super) fn plan_open_columns(
    plan: &ResolvedRunPlan,
    open: &mut Option<Vec<crate::types::TypeMapping>>,
    strict: bool,
    unresolved: Option<anyhow::Error>,
) -> Result<()> {
    let subject = format!("export '{}'", plan.export_name);
    match open.as_ref() {
        Some(m) => {
            if seeded!("override-case-miss-passes-the-open", false, true) {
                let keys: Vec<String> = plan.column_overrides.keys().cloned().collect();
                let names: Vec<&str> = m.iter().map(|m| m.column_name.as_str()).collect();
                crate::types::refuse_override_case_miss(&keys, &names)?;
            }
            let planned = crate::types::plan_columns(
                m.clone(),
                &crate::types::policy::TypePolicy::from_strict(strict),
                &subject,
            )?;
            if seeded!("check-run-refusal-split", false, true) {
                crate::format::refuse_unwritable_columns(
                    plan.format,
                    planned
                        .iter()
                        .filter_map(|m| Some((m.column_name.as_str(), m.arrow_type.as_ref()?))),
                )?;
            }
            if !seeded!("check-skips-declared-columns", true, false) {
                refuse_absent_declared_columns(plan, &planned)?;
            }
            *open = Some(planned);
        }
        None if strict => {
            if let Some(cause) = seeded!("strict-hides-why-types-are-unread", None, unresolved) {
                return Err(cause);
            }
            crate::rivet_bail!(
                crate::error::codes::TYPE_UNSAFE_MAPPING,
                "{subject}: strict mode: the column types could not be resolved at run start, so \
                 the type policy cannot be checked (run `rivet check --type-report` to see why)"
            )
        }
        None => {}
    }
    Ok(())
}

/// The refusal the sink gives over the export's columns: a `row_hash` or `quality` rule on a column it does not deliver, or a source column named like one rivet adds.
fn refuse_absent_declared_columns(
    plan: &ResolvedRunPlan,
    planned: &[crate::types::TypeMapping],
) -> Result<()> {
    use arrow::datatypes::{DataType, Field, Schema};
    let fields: Vec<Field> = planned
        .iter()
        .map(|m| {
            let t = m.arrow_type.clone().unwrap_or(DataType::Null);
            Field::new(&m.column_name, t, true)
        })
        .collect();
    let schema = std::sync::Arc::new(Schema::new(fields));
    crate::enrich::enrich_schema(&schema, &plan.meta_columns)?;
    crate::quality::QualityTracker::new(plan.quality.clone()).resolve_columns(&schema)
}

/// A settle column must be a date/timestamp: the window compares it with the source clock.
pub(super) fn settle_columns_are_temporal(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Result<()> {
    let (Some(inc), Some(mappings)) = (plan.strategy.incremental_plan(), mappings) else {
        return Ok(());
    };
    for name in inc.settle_columns() {
        let Some(m) = mappings.iter().find(|m| m.column_name == name) else {
            continue;
        };
        if !matches!(
            m.rivet_type,
            crate::types::RivetType::Date | crate::types::RivetType::Timestamp { .. }
        ) {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_SETTLE_COLUMN_NOT_TEMPORAL,
                "export '{}': settle column `{name}` is {}, not a date/timestamp — the settle \
                 window compares it against the source clock. Point `settle.column` at the \
                 row's insert/update time (the cursor is used when `settle.column` is omitted).",
                plan.export_name,
                m.source_native_type
            );
        }
    }
    Ok(())
}

/// Print the unsettled-cursor warning once, then apply the settle-column gate.
pub(super) fn warn_then_check_settle(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Result<()> {
    if let Some(w) = unsettled_cursor_warning(plan, mappings) {
        log::warn!("{w}");
    }
    settle_columns_are_temporal(plan, mappings)
}

/// The warning for a run that continues past a stored value and can so pass a row that appears late, or None.
pub(super) fn unsettled_cursor_warning(
    plan: &ResolvedRunPlan,
    mappings: Option<&[crate::types::TypeMapping]>,
) -> Option<String> {
    match plan.strategy.incremental_plan() {
        Some(inc) if inc.settle.is_some() => None,
        Some(inc) => unsettled_timestamp_warning(plan, inc, mappings?)
            .or_else(|| late_row_warning(plan, inc.cursor_identity())),
        None if plan.strategy.continues_stored_cursor() => {
            late_row_warning(plan, plan.strategy.cursor_identity()?)
        }
        None => None,
    }
}

/// The warning for a read that continues past the last `key` of the run before.
fn late_row_warning(plan: &ResolvedRunPlan, key: String) -> Option<String> {
    use crate::config::capability::EngineCapabilities as _;
    let warns = seeded!("continued-key-read-says-nothing-of-late-rows", false, true);
    warns.then(|| {
        format!(
            "export '{}': each run reads only `{key}` above the last one read before — a row that \
             appears after a run with a lower `{key}` is never exported, and the run still exits 0 \
             (a transaction that commits late, ids made out of order). {}",
            plan.export_name,
            plan.source.source_type.keyset_rules().late_key_remedy,
        )
    })
}

/// The warning for an unsettled incremental cursor whose every column is date/time, or None.
fn unsettled_timestamp_warning(
    plan: &ResolvedRunPlan,
    inc: &crate::plan::IncrementalCursorPlan,
    mappings: &[crate::types::TypeMapping],
) -> Option<String> {
    let coalesced = inc.mode == crate::config::IncrementalCursorMode::Coalesce;
    let fallback = inc.fallback_column.as_deref().filter(|_| coalesced);
    let natives = std::iter::once(inc.primary_column.as_str())
        .chain(fallback)
        .map(|c| {
            mappings
                .iter()
                .find(|m| m.column_name.eq_ignore_ascii_case(c))
                .filter(|m| {
                    matches!(
                        m.rivet_type,
                        crate::types::RivetType::Date | crate::types::RivetType::Timestamp { .. }
                    )
                })
                .map(|m| m.source_native_type.as_str())
        })
        .collect::<Option<Vec<_>>>()?;
    let native = natives.first()?;
    Some(format!(
        "export '{}': incremental cursor `{}` is a {native} column and `settle` is not set — a \
         row committed late, or re-stamped with a value equal to or older than the stored cursor, \
         is never exported (the filter is `cursor > last`). Add `settle: {{ after: <longer than \
         your longest write transaction> }}` to this export to hold rows back until they are \
         older than that by the source clock",
        plan.export_name,
        inc.cursor_identity(),
    ))
}

/// Store the `export_metrics` row of the finished run.
fn record_metrics(state: &StateStore, summary: &RunSummary, plan: &ResolvedRunPlan) -> Result<()> {
    state
        .metrics()
        .record_metric_full(&build_metric_row(summary, plan)?)
}

/// Assemble the full `export_metrics` row (v9) from the finished run summary + plan.
pub(super) fn build_metric_row(
    summary: &RunSummary,
    plan: &ResolvedRunPlan,
) -> Result<crate::state::MetricRow> {
    let rows = |chunk_size: usize| {
        i64::try_from(chunk_size).map_err(|_too_big| {
            crate::error::coded(
                crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
                format!("chunk_size {chunk_size} is past the largest count a run record holds"),
            )
        })
    };
    #[expect(clippy::wildcard_enum_match_arm)]
    let (chunk_size, parallel) = match &plan.strategy {
        crate::plan::ExtractionStrategy::Chunked(cp) => {
            (Some(rows(cp.chunk_size)?), Some(to_i64(cp.parallel)))
        }
        crate::plan::ExtractionStrategy::Keyset(kp) => {
            (Some(rows(kp.chunk_size)?), Some(to_i64(kp.parallel.max(1))))
        }
        _ => (None, None),
    };
    Ok(crate::state::MetricRow {
        export_name: summary.export_name.clone(),
        run_id: summary.run_id.clone(),
        duration_ms: summary.duration_ms,
        total_rows: summary.total_rows,
        peak_rss_mb: Some(summary.peak_rss_mb),
        status: summary.status.clone(),
        error_message: summary.error_message.clone(),
        tuning_profile: None,
        format: Some(summary.format.clone()),
        mode: Some(summary.mode.clone()),
        files_produced: to_i64(summary.files_produced),
        bytes_written: to_i64(summary.bytes_written),
        bytes_read: to_i64(summary.bytes_read),
        retries: i64::from(summary.retries),
        validated: summary.validated,
        schema_changed: summary.schema_changed,
        files_committed: to_i64(summary.files_committed),
        reconciled: summary.reconciled,
        source_count: summary.source_count,
        quality_passed: summary.quality_passed,
        pg_temp_bytes_delta: summary.pg_temp_bytes_delta,
        batch_size: to_i64(summary.batch_size),
        batch_size_memory_mb: summary.batch_size_memory_mb.map(to_i64),
        skip_reason: summary.skip_reason.clone(),
        schema_fingerprint: summary.schema_fingerprint.clone(),
        chunk_size,
        parallel,
        source_type: Some(plan.source.source_type.ledger_label()),
        destination_type: Some(plan.destination.destination_type.label().to_string()),
        rivet_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        longest_chunk_ms: summary.journal.longest_chunk_ms(),
        chunk_key: plan.strategy.chunk_key().map(str::to_string),
        error_class: summary.error_class().map(str::to_string),
        cursor_min: summary.cursor_low.clone(),
        cursor_max: summary.cursor_high.clone(),
        key_descriptor_json: key_descriptor_json(plan, summary.key_native_type.as_deref()),
        offending_value: summary.offending_value.clone(),
        server_context_json: summary.server_context_json.clone(),
    })
}

/// The PostgreSQL temp-spill counter carried in a harm snapshot; `None` for other engines.
fn temp_bytes_of(harm: Option<&[(String, i64)]>) -> Option<i64> {
    harm?
        .iter()
        .find(|(k, _)| k == crate::source::PG_TEMP_BYTES_KEY)
        .map(|(_, v)| *v)
}

/// The harm deltas worth recording: all but the temp-spill, which has its own summary field.
fn recorded_harm(deltas: Vec<(String, i64)>) -> Vec<(String, i64)> {
    deltas
        .into_iter()
        .filter(|(k, _)| k != crate::source::PG_TEMP_BYTES_KEY)
        .collect()
}

/// A batch run's one metadata connection: opened at the start, reopened once if it died idle.
pub(super) struct MetaConn<'a> {
    sessions: &'a RunSessions,
    cfg: &'a crate::config::SourceConfig,
    src: Option<Box<dyn crate::source::Source>>,
    failed: Option<anyhow::Error>,
}

impl<'a> MetaConn<'a> {
    /// Connect once for the run; a failed connect leaves it empty rather than failing the run.
    pub(super) fn open(sessions: &'a RunSessions, cfg: &'a crate::config::SourceConfig) -> Self {
        let (src, failed) = match sessions.open(cfg) {
            Ok(src) => (Some(src), None),
            Err(e) => (None, Some(e)),
        };
        Self {
            sessions,
            cfg,
            src,
            failed,
        }
    }

    /// Why the run's open could not connect, once.
    pub(super) fn open_failure(&mut self) -> Option<anyhow::Error> {
        self.failed.take()
    }

    /// No connection yet; the first `require` opens one.
    #[cfg(test)]
    pub(super) fn empty(cfg: &'a crate::config::SourceConfig) -> Self {
        Self {
            sessions: test_sessions(),
            cfg,
            src: None,
            failed: None,
        }
    }

    /// A connection already opened as `src`.
    #[cfg(test)]
    pub(super) fn holding(
        cfg: &'a crate::config::SourceConfig,
        src: crate::source::catalog::scripted::ScriptedSource,
    ) -> Self {
        Self {
            src: Some(Box::new(src)),
            ..Self::empty(cfg)
        }
    }

    /// The held connection, or a fresh one when the run's open failed.
    pub(super) fn require(
        &mut self,
    ) -> crate::error::Result<&mut (dyn crate::source::Source + 'static)> {
        let src = match self.src.take() {
            Some(src) => src,
            None => self.sessions.open(self.cfg)?,
        };
        Ok(self.src.insert(src).as_mut())
    }

    /// The engine assembly this connection reopens through.
    pub(super) fn engines(&self) -> crate::source::engine_interface::Engines {
        self.sessions.engines()
    }

    /// The `result` of an export; one that delivered leaves the connection to the next export of the run.
    fn handed_back(self, result: Result<()>) -> Result<()> {
        if let (Ok(()), Some(src)) = (&result, self.src) {
            self.sessions.keep(src);
        }
        result
    }

    /// The connection the rows are read over, the last one the export opens: the held one, or one of the run's.
    pub(super) fn lend_to_read(&mut self) -> Result<Box<dyn crate::source::Source>> {
        let held = self.src.take();
        let (lent, kept) = seeded!(
            "a-second-connection-for-the-rows",
            (None, held),
            (held, None)
        );
        self.src = kept;
        match lent {
            Some(src) => {
                self.sessions.close_unwanted();
                Ok(src)
            }
            None => self.sessions.open_to_read(self.cfg),
        }
    }

    /// Take back the connection a read has delivered over, unless it cannot be used again.
    pub(super) fn take_back(&mut self, mut src: Box<dyn crate::source::Source>) {
        if self.src.is_none() && src.renew(false) {
            self.src = Some(src);
        }
    }

    /// The held connection, if the run has one.
    pub(super) fn get(&mut self) -> Option<&mut (dyn crate::source::Source + 'static)> {
        self.src.as_deref_mut()
    }

    /// Replace the connection with a fresh one (a server or a network may drop an idle one).
    pub(super) fn reopen(
        &mut self,
    ) -> crate::error::Result<&mut (dyn crate::source::Source + 'static)> {
        self.src = None;
        let fresh = self.engines().create_source(self.cfg)?;
        Ok(self.src.insert(fresh).as_mut())
    }
}

/// The sessions of a test that shares none with another.
#[cfg(test)]
fn test_sessions() -> &'static RunSessions {
    Box::leak(Box::new(RunSessions::of_run(
        crate::pipeline::TEST_ENGINES,
        2,
    )))
}

/// Whether to reopen the run's connection to close the harm bracket.
fn reopen_to_close_the_bracket(opened: bool, answered: bool) -> bool {
    opened && !answered
}

/// Source-harm counters taken before a run window; `close` turns them into the run's deltas.
pub(super) struct HarmBracket {
    harm: Option<Vec<(String, i64)>>,
}

impl HarmBracket {
    /// Snapshot on a connection the caller already holds, so the bracket opens none.
    pub(super) fn open_on(src: Option<&mut (dyn crate::source::Source + '_)>) -> Self {
        Self {
            harm: src.and_then(|s| s.harm_counters()),
        }
    }

    /// Close on the run's metadata connection.
    pub(super) fn close_on_meta(
        self,
        meta: &mut MetaConn<'_>,
        state: &StateStore,
        summary: &mut RunSummary,
    ) -> Vec<(String, i64)> {
        let mut after = meta.get().and_then(|s| s.harm_counters());
        if reopen_to_close_the_bracket(self.harm.is_some(), after.is_some()) {
            after = meta.reopen().ok().and_then(|s| s.harm_counters());
        }
        self.close_with(after, state, summary)
    }

    /// Close on the same window.
    pub(super) fn close_on(
        self,
        src: Option<&mut (dyn crate::source::Source + '_)>,
        state: &StateStore,
        summary: &mut RunSummary,
    ) -> Vec<(String, i64)> {
        let after = src.and_then(|s| s.harm_counters());
        self.close_with(after, state, summary)
    }

    /// The close itself, given the counters read at the end of the window.
    fn close_with(
        self,
        after: Option<Vec<(String, i64)>>,
        state: &StateStore,
        summary: &mut RunSummary,
    ) -> Vec<(String, i64)> {
        if let (Some(before), Some(now)) = (
            temp_bytes_of(self.harm.as_deref()),
            temp_bytes_of(after.as_deref()),
        ) {
            let delta = pg_temp_bytes_delta(before, now);
            summary.pg_temp_bytes_delta = Some(delta);
            if let Some(line) =
                pg_temp_bytes_warning(&summary.export_name, delta, run::multi_export_concurrent())
            {
                log::warn!("{line}");
            }
        }
        let (Some(before), Some(after)) = (self.harm, after) else {
            return Vec::new();
        };
        let deltas = recorded_harm(harm_deltas(&before, &after));
        if let Err(e) = state
            .metrics()
            .record_harm(&summary.run_id, &summary.export_name, &deltas)
        {
            log::debug!(
                "'{}': harm metrics write failed (informational): {:#}",
                summary.export_name,
                e
            );
        }
        deltas
    }
}

/// The temp-spill the run gets CREDITED with, from the two snapshots bracketing its window.
fn pg_temp_bytes_delta(before: i64, after: i64) -> i64 {
    (after - before).max(0)
}

/// Volume above which a `temp_bytes` delta is worth a WARN (100 MB).
const PG_TEMP_BYTES_WARN_MIN: i64 = 100 * 1024 * 1024;

/// The per-export PG temp-spill warning, pure so its wording is unit-tested.
fn pg_temp_bytes_warning(
    export_name: &str,
    delta: i64,
    concurrent_siblings: bool,
) -> Option<String> {
    if delta <= PG_TEMP_BYTES_WARN_MIN {
        return None;
    }
    #[expect(clippy::as_conversions)]
    let mb = delta as f64 / (1024.0 * 1024.0);
    let remedy = "The read itself writes none, so look for a sort, a hash or a join of the \
                  export's query that outgrows PG's `work_mem`: index the column it orders \
                  by, or raise `work_mem` for the export's role.";
    Some(if concurrent_siblings {
        format!(
            "export '{export_name}': PG temp_bytes spill +{mb:.1} MB during this export's \
             window — real source pressure, but `pg_stat_database.temp_bytes` is \
             database-wide and concurrent sibling exports share the window, so per-export \
             attribution is unknown. If it tracks this export: {remedy}"
        )
    } else {
        format!(
            "export '{export_name}': PG temp_bytes spill +{mb:.1} MB during run — \
             cursor / sort overflow. {remedy}"
        )
    })
}

/// Snapshot the broader source-harm counters for the run's source engine.
pub fn harm_snapshot(
    engines: crate::source::engine_interface::Engines,
    source: &crate::config::SourceConfig,
) -> Option<Vec<(String, i64)>> {
    engines.create_source(source).ok()?.harm_counters()
}

/// Per-metric delta (`after - before`, floored at 0) for counters present in both snapshots.
pub(super) fn harm_deltas(before: &[(String, i64)], after: &[(String, i64)]) -> Vec<(String, i64)> {
    let bmap: std::collections::HashMap<&str, i64> =
        before.iter().map(|(k, v)| (k.as_str(), *v)).collect();
    after
        .iter()
        .filter_map(|(k, after_v)| {
            bmap.get(k.as_str())
                .map(|b| (k.clone(), (after_v - b).max(0)))
        })
        .collect()
}

/// A one-line run-health DIAGNOSIS for the operator's log.
pub(super) const SPILL_FLAG_MIN: i64 = 100;

/// What a [`spill_total`] fold counted, so the message can name it truthfully.
pub(super) struct Spill {
    /// Summed delta across every spill counter the engine reported.
    pub total: i64,
    /// The NOUN for what `total` counts.
    pub unit: &'static str,
}

/// Sum the source-harm deltas that mean "the source had to spill to disk".
pub(super) fn spill_total(deltas: &[(String, i64)]) -> Spill {
    let sum = |needle: &str| -> i64 {
        deltas
            .iter()
            .filter(|(k, _)| k.contains(needle))
            .map(|(_, v)| *v)
            .sum()
    };
    let tmp_disk = sum("tmp_disk");
    let temp_files = sum("temp_files");
    let unit = match (tmp_disk > 0, temp_files > 0) {
        (true, true) => "disk spills (tmp-disk tables + temp files)",
        (false, true) => "temp-file spills",
        _ => "tmp-disk spills",
    };
    Spill {
        total: tmp_disk + temp_files,
        unit,
    }
}

pub(super) fn run_diagnosis(
    summary: &RunSummary,
    harm_deltas: &[(String, i64)],
    concurrent_siblings: bool,
) -> Option<String> {
    let mut flags: Vec<String> = Vec::new();
    if summary.reconnects > 0 {
        flags.push(format!(
            "{} reconnect(s) survived (flaky link)",
            summary.reconnects
        ));
    }
    if summary.resumed {
        flags.push("resumed a prior CRASHED run".to_string());
    }
    let Spill {
        total: spills,
        unit: spill_unit,
    } = spill_total(harm_deltas);
    if spills >= SPILL_FLAG_MIN {
        let remedy = match summary.mode.as_str() {
            "chunked" | "keyset" => "lower `chunk_size` (smaller pages) or `tuning.batch_size`",
            _ => "try `mode: chunked`/`chunk_by_key` or a smaller `tuning.batch_size`",
        };
        if concurrent_siblings {
            flags.push(format!(
                "{spills} {spill_unit} server-wide during this export's window — real \
                 source pressure, but the counter is server-global and concurrent \
                 sibling exports share the window, so per-export attribution is \
                 unknown (the run-level harm line carries the whole-window total); \
                 if it tracks this export, {remedy}"
            ));
        } else {
            flags.push(format!(
                "{spills} {spill_unit} server-wide during this export's window — the counter \
                 is server-global, so other sessions' work counts too; if the source is \
                 otherwise quiet this export spilled it: {remedy}"
            ));
        }
    }
    if flags.is_empty() {
        return None;
    }
    Some(format!(
        "export '{}': DIAGNOSIS — {} rows · peak RSS {} MB · {} ms [{}] · retries={} · {}",
        summary.export_name,
        summary.total_rows,
        summary.peak_rss_mb,
        summary.duration_ms,
        summary.status,
        summary.retries,
        flags.join("; "),
    ))
}

/// Count the export query's rows on the source and compare with exported rows.
fn resolve_final_result<const N: usize>(
    failed: bool,
    run_result: crate::error::Result<()>,
    delivery: &Delivery,
    gates: [crate::error::Result<()>; N],
) -> crate::error::Result<()> {
    if failed {
        return run_result;
    }
    if delivery.not_delivered().is_some() {
        return delivery.stop();
    }
    gates.into_iter().collect::<crate::error::Result<()>>()?;
    delivery.stop()
}

/// Run `--validate`, then release the held `_SUCCESS` when its verdict passed; the delivery as it then stands.
fn validate_then_publish_marker(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    delivery: Delivery,
    kind: &str,
) -> Delivery {
    if !plan.validate {
        return delivery;
    }
    finalize_validate_manifest(plan, summary, kind);
    let pass = validate_run_gate(summary).is_ok();
    finalize::release_held_marker(plan, summary, delivery, pass, kind)
}

/// Exit gate for `run --validate`.
fn validate_run_gate(summary: &RunSummary) -> crate::error::Result<()> {
    use crate::error::codes::{VALIDATE_FAILED, VALIDATE_UNVERIFIED};
    if summary.validated != Some(false) {
        return Ok(());
    }
    let verdict = summary.manifest_verification.as_ref();
    let why = verdict.map_or_else(
        || "no verdict was recorded".to_string(),
        |v| {
            let fatal = v.failures.iter().filter(|f| f.is_fatal());
            fatal
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        },
    );
    let code = if verdict.is_none_or(|v| v.has_verified_wrong_failure()) {
        VALIDATE_FAILED
    } else {
        VALIDATE_UNVERIFIED
    };
    crate::rivet_bail!(
        code,
        "`--validate` did not pass for '{}': {why}. The export completed and its manifest is \
         written; `rivet validate` re-checks the prefix part by part.",
        summary.export_name
    )
}

/// The failure of a run whose rows and manifest are durable and whose incremental cursor was not stored.
fn cursor_not_stored(kind: &str, export_name: &str, cause: &anyhow::Error) -> anyhow::Error {
    crate::error::coded_over(
        crate::error::codes::STATE_CURSOR_NOT_STORED,
        format!(
            "{kind} '{export_name}': the rows are delivered and the manifest is written, but \
             the incremental cursor could not be stored ({cause:#}), so the next run delivers \
             the same rows again. Repair the state database before the next run."
        ),
        cause,
    )
}

fn reconcile_run_gate(
    summary: &RunSummary,
    could_not_verify: Option<&str>,
) -> crate::error::Result<()> {
    if summary.reconciled == Some(false) {
        return Err(crate::error::coded(
            crate::error::codes::RUN_RECONCILE_MISMATCH,
            format!(
                "reconcile MISMATCH for '{}': the exported dataset disagrees with the source \
             count {} — see the reconcile log above",
                summary.export_name,
                summary.source_count.unwrap_or(-1),
            ),
        ));
    }
    if let Some(reason) = could_not_verify {
        crate::rivet_bail!(
            crate::error::codes::RUN_RECONCILE_UNVERIFIED,
            "reconcile could not be verified for '{}': {reason}. The parts are at the destination, \
             but the run is recorded failed, so `rivet load` does not read them; run the export \
             again, or drop `--reconcile`.",
            summary.export_name
        );
    }
    Ok(())
}

/// Whether `--reconcile` counts the source of this run: not for a stream's snapshot leg, whose table is written while it is read.
fn reconcile_counts(export: &ExportConfig) -> bool {
    seeded!(
        "cdc-baseline-graded-by-a-later-count",
        true,
        export.snapshot_parent.is_none()
    )
}

/// Count the source for `--reconcile`, journal the verdict and record a run that did not pass it as failed.
fn judge_reconcile(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    meta: &mut MetaConn<'_>,
    kind: &str,
) -> crate::error::Result<()> {
    let could_not_verify = reconcile_source_count(plan, summary, meta);
    if let (Some(source_count), Some(matched)) = (summary.source_count, summary.reconciled) {
        summary.journal.record(RunEvent::ReconciliationResult {
            source_count,
            exported_rows: summary.total_rows,
            matched,
        });
    }
    let gate = reconcile_run_gate(summary, could_not_verify.as_deref());
    if let Err(e) = &gate
        && seeded!("failed-reconcile-recorded-as-success", false, true)
    {
        mark_failed(summary, kind, e);
        summary.failed_after_delivery = Some(FailedAfterDelivery::Reconcile);
    }
    gate
}

/// Run the reconcile COUNT(*) and record `source_count` / `reconciled` on the summary; a source with no SQL dialect is counted in the Postgres spelling its `query_scalar` reads.
fn reconcile_source_count(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    meta: &mut MetaConn<'_>,
) -> Option<String> {
    if let Some(reason) = plan.strategy.reconcile_subset_skip() {
        log::info!(
            "reconcile: skipping full-count for '{}' ({reason})",
            plan.export_name
        );
        return None;
    }

    let engine = crate::sql::dialect::spelled_dialect(plan.source.source_type);
    let count_sql = crate::sql::select_over(
        engine,
        &crate::sql::count_expr(engine, None),
        &plan.base_query,
        "_rivet_reconcile",
    );
    log::info!(
        "reconcile: running source count query for '{}'",
        plan.export_name
    );

    let counted = match meta.get().map(|s| s.query_scalar(&count_sql)) {
        Some(Ok(v)) => Ok(v),
        _ => match meta.reopen() {
            Ok(s) => s.query_scalar(&count_sql),
            Err(e) => {
                log::warn!("reconcile: could not connect to source: {e:#}");
                return Some(format!(
                    "could not connect to the source to reconcile: {e:#}"
                ));
            }
        },
    };

    match counted {
        Ok(Some(val)) => {
            let Ok(count) = val.parse::<i64>() else {
                log::warn!("reconcile: could not parse count result '{val}' as integer");
                return Some(format!("source reconcile count '{val}' is not an integer"));
            };
            summary.source_count = Some(count);
            let committed_rows: i64 = summary.manifest_parts.iter().map(|p| p.rows).sum();
            let exported_total = if committed_rows > 0 {
                committed_rows
            } else {
                summary.total_rows
            };
            summary.reconciled = Some(exported_total == count);
            if exported_total != count {
                log::warn!(
                    "reconcile MISMATCH for '{}': committed {} rows, source has {}",
                    plan.export_name,
                    exported_total,
                    count
                );
            } else {
                log::info!(
                    "reconcile MATCH for '{}': {}/{}",
                    plan.export_name,
                    exported_total,
                    count
                );
            }
            None
        }
        Ok(None) => {
            log::warn!(
                "reconcile: COUNT(*) returned NULL for '{}'",
                plan.export_name
            );
            Some("source reconcile COUNT(*) returned NULL".to_string())
        }
        Err(e) => {
            log::warn!(
                "reconcile: count query failed for '{}': {:#}",
                plan.export_name,
                e
            );
            Some(format!("source reconcile count query failed: {e:#}"))
        }
    }
}

/// Synthesize a stand-in `RunSummary` for failures that occur **before** a real summary can be created (plan-build errors, plan-validation rejection).
pub(crate) fn synthetic_failed_summary(export_name: &str, err: &anyhow::Error) -> RunSummary {
    let run_id = summary::fresh_run_id(export_name);
    let journal = crate::journal::RunJournal::new(&run_id, export_name);
    RunSummary {
        bytes_read: 0,
        nulled_cells: Vec::new(),
        ledger: Default::default(),
        cursor_column: None,
        cursor_low: None,
        cursor_high: None,
        from_first_key: None,
        open_mappings: None,
        pending_baselines: Default::default(),
        open_primary_key: None,
        open_finer_than_microsecond: Vec::new(),
        offending_value: None,
        server_context_json: None,
        key_native_type: None,
        state_backed: false,
        content_unmeetable: false,
        run_id,
        export_name: export_name.to_string(),
        status: "failed".into(),
        total_rows: 0,
        files_produced: 0,
        bytes_written: 0,
        files_committed: 0,
        adopted: Default::default(),
        duration_ms: 0,
        peak_rss_mb: 0,
        retries: 0,
        reconnects: 0,
        resumed: false,
        chunks_precomputed: false,
        validated: None,
        schema_changed: None,
        quality_passed: None,
        error_message: Some(crate::redact::coded_line(err)),
        connect_class: connect_class(err),
        tuning_profile: "balanced (default)".into(),
        batch_size: 0,
        batch_size_memory_mb: None,
        format: String::new(),
        mode: String::new(),
        compression: String::new(),
        destination_uri: None,
        source_count: None,
        pg_temp_bytes_delta: None,
        skip_reason: None,
        reconciled: None,
        failed_after_delivery: None,
        manifest_parts: Vec::new(),
        schema_fingerprint: None,
        manifest_verification: None,
        apply_context: None,
        snapshot_legs: Vec::new(),
        column_checksums: Vec::new(),
        column_checksums_incomplete: false,
        column_checksums_short_cover: false,
        checksum_key_column: None,
        journal,
    }
}

/// Clear the keyset in-progress resume anchor after a SUCCESSFUL finalize.
pub(super) struct RunOutcome<'a> {
    /// `result.is_err()` — the export/quality verdict, computed BEFORE the manifest is written.
    pub failed: bool,
    /// The runner returned `Ok`: every row was read before any post-data gate ran.
    pub data_complete: bool,
    /// What the manifest write left at the prefix.
    pub delivery: &'a Delivery,
}

/// Did a post-data gate (schema drift, quality) refuse a run whose runner had read every row?
fn refused_by_a_gate(o: &RunOutcome<'_>) -> bool {
    o.data_complete && o.failed
}

/// Whether the keyset resume anchor outlives the run.
pub(super) fn keyset_anchor_survives(o: &RunOutcome<'_>, cursor_ran_ahead: bool) -> bool {
    if refused_by_a_gate(o) {
        return seeded!(
            "refused-run-adopted",
            cursor_ran_ahead || o.failed,
            cursor_ran_ahead
        );
    }
    o.failed || !o.delivery.delivered()
}

/// Whether the stored cursor sits on one of `run_id`'s own pages.
fn cursor_ran_ahead(progress: &ProgressClaim<'_>, plan: &ResolvedRunPlan, run_id: &str) -> bool {
    let ExtractionStrategy::Keyset(kp) = &plan.strategy else {
        return false;
    };
    if !kp.incremental {
        return false;
    }
    progress.cursor_is_a_page_of(run_id).unwrap_or(true)
}

/// What a refused run says when its anchor is kept because the stored cursor already moved.
fn ran_ahead_warning(export_name: &str, run_id: &str) -> String {
    format!(
        "export '{export_name}': refused run {run_id} cannot be read again — the stored cursor \
         already sits past pages it committed (a run interrupted under rivet 0.31 or earlier, or \
         one stopped right after its cursor moved), so the next run adopts those pages without \
         grading them. To have every row read and graded again, run `rivet state reset -c \
         <config> --export {export_name}` before the next run"
    )
}

/// Whether the incremental cursor may advance: only a successful run whose manifest landed (its `_SUCCESS` may be missing) and whose `--validate` did not fail.
fn cursor_may_advance(summary: &RunSummary, delivery: &Delivery) -> bool {
    let validated = seeded!(
        "failed-validation-advances-cursor",
        true,
        validate_run_gate(summary).is_ok()
    );
    let delivered = seeded!(
        "unmarked-delivery-holds-cursor",
        delivery.delivered() && delivery.marker_missing().is_none(),
        delivery.delivered()
    );
    summary.status == "success" && delivered && validated
}

/// Advance the incremental cursor of a run [`cursor_may_advance`] admits; the stop a failed store raises, else Ok.
fn settle_incremental_cursor(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &RunSummary,
    delivery: &Delivery,
    kind: &str,
) -> crate::error::Result<()> {
    if !cursor_may_advance(summary, delivery) {
        if summary.cursor_high.is_some() {
            log::error!(
                "{kind} '{}': incremental cursor NOT advanced — the run failed, has no manifest or \
                 did not pass `--validate`, so the next run re-exports this window rather than skip \
                 past it",
                summary.export_name,
            );
        }
        return Ok(());
    }
    let Err(e) = commit_incremental_cursor(state, plan, summary) else {
        return Ok(());
    };
    let stop = cursor_not_stored(kind, &summary.export_name, &e);
    if seeded!("unstored-cursor-exits-zero", false, true) {
        return Err(stop);
    }
    log::error!("{stop:#}");
    Ok(())
}

/// Store the schema baselines a run held, only when it ended Ok as a success or a skip, or delivered with its `_SUCCESS` missing.
fn commit_baselines_of_a_clean_run(
    state: &StateStore,
    summary: &mut RunSummary,
    result: &crate::error::Result<()>,
) {
    let clean = result.is_ok() && matches!(summary.status.as_str(), "success" | "skipped");
    if clean
        || result
            .as_ref()
            .is_err_and(manifest_writer::is_unmarked_stop)
    {
        summary.pending_baselines.commit(state);
    }
}

/// Release or keep the keyset resume anchor of the run that just ended; returns the warning to log, refused when the anchor to release stays.
fn finalize_keyset_anchor(
    state: &StateStore,
    progress: &ProgressClaim<'_>,
    plan: &ResolvedRunPlan,
    run_id: &str,
    o: &RunOutcome<'_>,
) -> crate::error::Result<Option<String>> {
    if !matches!(plan.strategy, ExtractionStrategy::Keyset(_)) {
        return Ok(None);
    }
    let ran_ahead = refused_by_a_gate(o) && cursor_ran_ahead(progress, plan, run_id);
    if !keyset_anchor_survives(o, ran_ahead) || !anchor_holds_a_part(state, progress) {
        let (export, source) = (&plan.export_name, plan.source.state_key());
        state
            .cursors()
            .clear_resume_run_id(export, &source)
            .and_then(|()| state.keyset_ranges().clear_keyset_ranges(export, &source))
            .map_err(|e| e.context(anchor_left_behind(export, run_id)))
            .or_else(|e| seeded!("unreleased-anchor-goes-unsaid", Ok(()), Err(e)))?;
    }
    Ok(ran_ahead.then(|| ran_ahead_warning(&plan.export_name, run_id)))
}

/// Run [`finalize_keyset_anchor`] and log its answer; a refusal goes on as a gate of the run.
fn settle_anchor(
    state: &StateStore,
    progress: &ProgressClaim<'_>,
    plan: &ResolvedRunPlan,
    run_id: &str,
    o: &RunOutcome<'_>,
) -> crate::error::Result<()> {
    match finalize_keyset_anchor(state, progress, plan, run_id, o) {
        Ok(warning) => {
            warning.iter().for_each(|w| log::warn!("{w}"));
            Ok(())
        }
        Err(e) => {
            log::error!("{e:#}");
            Err(e)
        }
    }
}

/// What a run says when the state did not let it clear its resume anchor.
fn anchor_left_behind(export_name: &str, run_id: &str) -> String {
    format!(
        "export '{export_name}': run {run_id} ended, but the state database did not let rivet \
         clear its resume point; repair the state database and run again"
    )
}

/// Whether the stored keyset anchor names a run that recorded a part.
fn anchor_holds_a_part(state: &StateStore, progress: &ProgressClaim<'_>) -> bool {
    match progress.resume_run_id() {
        Ok(Some(anchor)) => seeded!(
            "keyset-anchor-kept-without-a-part",
            state.parts().list_files_for_run(&anchor).is_ok(),
            !state
                .parts()
                .list_files_for_run(&anchor)
                .is_ok_and(|parts| parts.is_empty())
        ),
        Ok(None) => false,
        Err(_) => true,
    }
}

/// Open the run-status row of a run at its START, refused by code when the state does not take it.
pub(super) fn ledger_begin_run(
    state: &StateStore,
    export_name: &str,
    source_key: &str,
    destination: &crate::config::DestinationConfig,
    run_id: &str,
) -> Result<String> {
    let prefix = finalize::destination_uri_for_manifest(destination);
    let started_at = chrono::Utc::now().to_rfc3339();
    if let Err(e) =
        state
            .runs()
            .begin_run_under_lease(run_id, export_name, source_key, &prefix, &started_at)
    {
        let stop = state_not_writable(export_name, &e);
        if seeded!("unwritable-state-run-exports", false, true) {
            return Err(stop);
        }
        log::warn!("{stop:#}");
    }
    Ok(started_at)
}

/// The interrupted run whose parts this run adopts instead of reading their rows again.
fn continued_run(plan: &ResolvedRunPlan, progress: &ProgressClaim<'_>) -> Result<Option<String>> {
    match &plan.strategy {
        ExtractionStrategy::Chunked(cp) if cp.checkpoint => {
            Ok(progress.chunk_run()?.map(|(run_id, _)| run_id))
        }
        ExtractionStrategy::Keyset(_) => progress.resume_run_id(),
        ExtractionStrategy::Chunked(_)
        | ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::TimeWindow { .. } => Ok(None),
    }
}

/// [`begin_batch_run`] for a run that holds `progress`, keeping the parts of the run it continues.
fn begin_claimed_run(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    export_family: &str,
    run_id: &str,
    progress: &ProgressClaim<'_>,
) -> Result<()> {
    let continued = continued_run(plan, progress)?;
    begin_batch_run(state, plan, export_family, run_id, continued.as_deref())
}

/// Mark a batch run `running` at its START: the parts of the runs it closes are removed, then its ledger row, then its running marker.
pub(super) fn begin_batch_run(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    export_family: &str,
    run_id: &str,
    continued: Option<&str>,
) -> Result<()> {
    seeded!(
        "dead-parts-read-after-their-row-closes",
        (),
        dead_parts::remove_dead_parts(state, plan, continued)?
    );
    let started_at = ledger_begin_run(
        state,
        &plan.export_name,
        &plan.source.state_key(),
        &plan.destination,
        run_id,
    )?;
    seeded!(
        "dead-parts-read-after-their-row-closes",
        dead_parts::remove_dead_parts(state, plan, continued)?,
        ()
    );
    finalize::write_running_manifest(plan, export_family, run_id, &started_at);
    Ok(())
}

/// The run lease of a `mode: cdc` export, refused by code while a live process holds it.
fn cdc_run_lease<'s>(
    state: &'s StateStore,
    export: &str,
    source: &str,
) -> Result<crate::state::LoadLease<'s>> {
    match chunked::try_run_lease(state, export, source) {
        Ok(Some(lease)) => Ok(lease),
        Ok(None) => crate::rivet_bail!(
            crate::error::codes::STATE_RUN_IN_PROGRESS,
            "{}",
            chunked::live_run_refusal(
                export,
                state.runs().newest_running_run(export, source)?.as_deref(),
                false
            )
        ),
        Err(e) => Err(state_not_writable(export, &e)),
    }
}

/// The refusal of a run whose state store does not take a write, asked of `state` with nothing kept.
pub(super) fn refuse_an_unwritable_state(state: &StateStore, export_name: &str) -> Result<()> {
    state
        .progress()
        .refuses_a_write()
        .map_err(|e| match crate::error::named_code(&e) {
            Some(_) => e,
            None => state_not_writable(export_name, &e),
        })
}

/// The refusal of a run whose state store did not take its first write.
fn state_not_writable(export_name: &str, cause: &anyhow::Error) -> anyhow::Error {
    crate::error::coded_over(
        crate::error::codes::STATE_NOT_WRITABLE,
        format!(
            "export '{export_name}': the state database did not take this run's first write \
             ({cause:#}). A run that cannot store its progress delivers the same rows again on \
             the next run, so the export did not start and nothing was written to the \
             destination. Make the state database writable and run again."
        ),
        cause,
    )
}

/// Transition a run to its terminal status in the run-status ledger at finalize.
fn ledger_finish_owned_runs(
    state: &StateStore,
    export_name: &str,
    opened_as: &str,
    summary: &RunSummary,
) {
    ledger_finish_run(state, export_name, &summary.run_id, &summary.status);
    if opened_as != summary.run_id {
        ledger_finish_run(state, export_name, opened_as, &summary.status);
    }
}

fn ledger_finish_run(state: &StateStore, export_name: &str, run_id: &str, status: &str) {
    let finished_at = chrono::Utc::now().to_rfc3339();
    if let Err(e) = state.runs().finish_run(run_id, status, &finished_at) {
        log::warn!("export '{export_name}': run-status finish failed: {e:#}");
    }
}

/// What a caller of [`execute_resolved_plan`] decides about the run around the read (ADR-0028).
struct TailPolicy<'a> {
    /// "export" | "apply" — log prefixes, manifest kind, report kind.
    kind: &'static str,
    /// Ledger/manifest family.
    family: &'a str,
    /// Where the run report lands.
    config_path: &'a str,
    /// The config the export is declared in; an apply that cannot read it has none.
    config: Option<&'a Config>,
    /// What the runners receive as their config-path argument.
    runner_config_path: &'a str,
    chunk_source: chunked::ChunkSource,
    /// Apply-only provenance recorded on the summary.
    apply_context: Option<crate::pipeline::summary::ApplyContext>,
    /// Whether the config has a `load:` block.
    record_load_spec: bool,
    /// What `rivet run` adds; an apply runs with none of it.
    run: RunTail<'a>,
}

/// What only `rivet run` does around the read.
#[derive(Default)]
struct RunTail<'a> {
    /// Whether `--reconcile` counts the source ([`reconcile_counts`]).
    allow_reconcile: bool,
    notifications: Option<&'a crate::config::NotificationsConfig>,
    /// Plan (rule, message) warnings journaled as `PlanWarning` events.
    plan_warnings: Vec<(String, String)>,
    /// `--strict`: a lossy or unsupported column refuses the run; apply warns.
    strict: bool,
    /// `--force`: a `--resume` with no chunk run to continue runs as a plain run.
    force: bool,
    /// The snapshot leg of a change-stream export.
    cdc_leg: bool,
    /// The quality measurements the units of a split export share.
    split_quality: Option<&'a crate::pipeline::quality_readback::SplitQuality>,
}

/// Does this run's reconcile leg run?
fn should_reconcile(allow_reconcile: bool, plan_reconcile: bool, failed: bool) -> bool {
    allow_reconcile && plan_reconcile && !failed
}

impl<'a> RunTail<'a> {
    /// What `opts` and the config of `export` ask of the run, with the warnings of its plan.
    fn of(
        export: &ExportConfig,
        config: &'a Config,
        diags: &[crate::plan::validate::Diagnostic],
        opts: &RunOptions<'a>,
    ) -> Self {
        Self {
            allow_reconcile: reconcile_counts(export),
            notifications: config.notifications.as_ref(),
            plan_warnings: plan_warnings(diags),
            strict: opts.strict,
            force: opts.force,
            cdc_leg: seeded!(
                "column-grants-snapshot-leg-denial-read-as-a-stale-plan",
                false,
                export.snapshot_parent.is_some()
            ),
            split_quality: opts.split_quality,
        }
    }
}

/// Journal each plan warning of the run.
fn journal_plan_warnings(summary: &mut RunSummary, warnings: &[(String, String)]) {
    for (rule, message) in warnings {
        summary.journal.record(RunEvent::PlanWarning {
            rule: rule.clone(),
            message: message.clone(),
        });
    }
}

/// The (rule, message) of every diagnostic the run journals as a plan warning.
fn plan_warnings(diags: &[crate::plan::validate::Diagnostic]) -> Vec<(String, String)> {
    use DiagnosticLevel::{Degraded, Warning};
    diags
        .iter()
        .filter(|d| matches!(d.level, Warning | Degraded))
        .map(|d| (d.rule.to_string(), d.message.clone()))
        .collect()
}

/// The plan-validation verdict, pure.
pub(super) fn log_plan_diagnostics(
    export_name: &str,
    diags: &[crate::plan::validate::Diagnostic],
) -> Option<anyhow::Error> {
    let mut rejected: Vec<String> = Vec::new();
    for d in diags {
        match d.level {
            DiagnosticLevel::Rejected => {
                log::error!("[{}] plan validation rejected: {}", d.rule, d.message);
                rejected.push(d.message.clone());
            }
            DiagnosticLevel::Warning => {
                log::warn!("[{}] plan validation warning: {}", d.rule, d.message);
            }
            DiagnosticLevel::Degraded => {
                log::info!("[{}] plan validation degraded: {}", d.rule, d.message);
            }
        }
    }
    plan_rejection_error(export_name, &rejected)
}

fn plan_rejection_error(export_name: &str, rejected: &[String]) -> Option<anyhow::Error> {
    if rejected.is_empty() {
        return None;
    }
    Some(crate::error::coded(
        crate::error::codes::PLAN_REJECTED,
        format!(
            "export '{}': plan validation failed:\n  {}",
            export_name,
            rejected.join("\n  ")
        ),
    ))
}

/// Whether a fresh run warns about a used prefix: never under `--resume` or `--force`, nor when it reads only what lies past its stored cursor.
fn rerun_warning_applies(resume: bool, force: bool, reads_past_a_cursor: bool) -> bool {
    !resume
        && !force
        && !seeded!(
            "a-cursor-run-is-told-to-clear-its-prefix",
            false,
            reads_past_a_cursor
        )
}

/// Whether this run of `plan` continues from a cursor `state` holds; false where the state cannot be read.
fn reads_past_a_cursor(state: &StateStore, plan: &ResolvedRunPlan) -> bool {
    plan.strategy.continues_stored_cursor()
        && state
            .cursors()
            .get(&plan.export_name, &plan.source.state_key())
            .is_ok_and(|stored| stored.last_cursor_value.is_some())
}

/// May a successful run promote its status to `success`?
fn promotes_to_success(current_status: &str) -> bool {
    current_status == "running"
}

/// Fail `summary` for the manifest gap `why`.
fn fail_for_manifest_gap(summary: &mut RunSummary, why: &str) {
    summary.status = "failed".into();
    let code = crate::error::codes::DEST_MANIFEST_NOT_WRITTEN.id;
    summary.error_message = Some(format!("[{code}] {}", crate::redact::redact_secrets(why)));
}

/// Record on the run why its prefix lacks a manifest (`gap`, a failed run) or only its marker (a delivery that keeps the reason).
fn record_what_the_prefix_lacks(summary: &mut RunSummary, gap: Option<&str>, delivery: &Delivery) {
    if let Some(why) = gap {
        fail_for_manifest_gap(summary, why);
    }
    if let Some(why) = delivery.marker_missing() {
        summary.error_message = Some(manifest_writer::unmarked_record(why));
    }
}

/// Report the run failed to whoever watches its exit, once its state rows say it delivered and only `_SUCCESS` is missing.
pub(super) fn report_an_unmarked_delivery_failed(summary: &mut RunSummary, unmarked: bool) {
    if seeded!("unmarked-delivery-reported-as-success", false, unmarked) {
        summary.status = "failed".into();
        summary.failed_after_delivery = Some(FailedAfterDelivery::Marker);
    }
}

/// The `error_class` of a failed connect under `e`, by its cause.
pub(super) fn connect_class(e: &anyhow::Error) -> Option<&'static str> {
    crate::error::connect_failure(e)?.history_class()
}

/// Mark the run failed by `e`, logging the error with its credentials masked.
fn mark_failed(summary: &mut RunSummary, kind: &str, e: &anyhow::Error) {
    summary.status = "failed".into();
    let redacted = crate::redact::coded_line(e);
    summary.error_message = Some(redacted.clone());
    summary.connect_class = connect_class(e);
    log::error!("{kind} '{}' failed: {redacted}", summary.export_name);
}

/// Does the `running` marker written under `opened` survive this run with nothing replacing it?
fn marker_outlived_its_run(prefix_left_alone: bool, opened: &str, finished: &str) -> bool {
    prefix_left_alone || opened != finished
}

/// Terminal status of a run whose runner returned Ok.
fn ok_status(skip_empty: bool, total_rows: i64, parts: usize) -> &'static str {
    if skip_empty && total_rows == 0 && parts == 0 {
        "skipped"
    } else {
        "success"
    }
}

/// Terminal status of an Ok run plus, when it was skipped, why.
fn ok_outcome(
    skip_empty: bool,
    total_rows: i64,
    parts: usize,
    strategy: &ExtractionStrategy,
) -> (&'static str, Option<String>) {
    let status = ok_status(skip_empty, total_rows, parts);
    let reason = (status == "skipped").then(|| skip_reason(awaited_column(strategy)));
    (status, reason)
}

/// The largest of the sampled, final and starting resident sizes, as the `i64` a run summary keeps.
pub(super) fn peak_rss_mb(sampled: usize, after: usize, before: usize) -> i64 {
    i64::try_from(sampled.max(after).max(before)).unwrap_or(i64::MAX)
}

/// The column a run with nothing new was waiting on.
fn awaited_column(strategy: &ExtractionStrategy) -> Option<&str> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match strategy {
        ExtractionStrategy::Keyset(k) if k.incremental => Some(k.key_column.as_str()),
        other => other.cursor_column(),
    }
}

/// Why a `skip_empty` run wrote nothing, for the summary card and metrics.
fn skip_reason(cursor_column: Option<&str>) -> String {
    match cursor_column {
        Some(col) => format!("no new rows since cursor '{col}'"),
        None => "source returned 0 rows".into(),
    }
}

/// Does this export bypass the batch plan/strategy machinery for the dedicated CDC runner?
fn dispatches_to_cdc_runner(mode: crate::config::ExportMode) -> bool {
    mode == crate::config::ExportMode::Cdc
}

/// One counted WARN per column whose zero or partial dates were written as NULL.
fn warn_nulled_cells(engine: SourceType, cells: &[(String, u64)]) {
    for (column, n) in cells {
        if seeded!("mysql-zero-date-null-without-warn", false, true) {
            log::warn!("{}", zero_date_warning(engine, column, *n));
        }
    }
}

/// The export's run lease and progress claim, with the plan of a checkpoint run recovered from a dead one; the run copy and `_SUCCESS` earlier runs left missing are written first, because this run replaces the `manifest.json` that names them.
fn claim_export_run<'s>(
    state: &'s StateStore,
    plan: &ResolvedRunPlan,
    tail: &TailPolicy<'_>,
) -> Result<(
    AdmittedProgress<'s>,
    crate::state::LoadLease<'s>,
    Option<ResolvedRunPlan>,
)> {
    let lease =
        chunked::claim_run(state, plan).map_err(|e| match crate::error::named_code(&e) {
            Some(_) => e,
            None => state_not_writable(&plan.export_name, &e),
        })?;
    let claim = state.progress().claim(plan.progress_key())?;
    let progress = AdmittedProgress::of(state, tail.config, plan, claim)?;
    let recovered = chunked::recover_checkpoint_run(plan, &progress, tail.run.force)?;
    let marked = finalize::mark_unmarked_runs(state, plan, tail.family);
    finalize::may_replace_the_manifest(&plan.export_name, &marked)?;
    seeded!(
        "cursor-past-manifest-continued",
        (),
        refuse_a_cursor_past_the_manifest(recovered.as_ref().unwrap_or(plan), &progress)?
    );
    Ok((progress, lease, recovered))
}

/// Promote an Ok run's status to its success outcome, or mark the summary failed.
fn settle_summary_status(
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    kind: &str,
    result: &Result<()>,
) {
    match result {
        Ok(()) => {
            if promotes_to_success(&summary.status) {
                let (status, reason) = ok_outcome(
                    plan.skip_empty,
                    summary.total_rows,
                    summary.manifest_parts.len(),
                    &plan.strategy,
                );
                summary.status = status.into();
                if reason.is_some() {
                    summary.skip_reason = reason;
                    log::info!(
                        "export '{}': skipped (0 rows, skip_empty=true)",
                        plan.export_name
                    );
                }
            }
        }
        Err(e) => mark_failed(summary, kind, e),
    }
}

/// Run `plan` on the batch runner its strategy dispatches to.
fn run_batch_runner(
    (state, types): (&StateStore, TypesFrom<'_>),
    progress: &AdmittedProgress<'_>,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    (config_path, chunk_source): (&str, chunked::ChunkSource),
    meta: &mut MetaConn<'_>,
) -> Result<()> {
    let sessions = meta.sessions;
    match runner_of(plan) {
        BatchRunner::ChunkedParallelCheckpoint => {
            sessions.close_unwanted();
            run_chunked_parallel_checkpoint(
                config_path,
                state,
                plan,
                summary,
                chunk_source,
                meta,
                progress,
            )
        }
        BatchRunner::ChunkedParallel => {
            sessions.close_unwanted();
            chunked::run_chunked_parallel(
                sessions.engines(),
                state,
                plan,
                summary,
                chunk_source,
                meta,
            )
        }
        BatchRunner::Single
        | BatchRunner::ChunkedSequential
        | BatchRunner::ChunkedSequentialCheckpoint
        | BatchRunner::KeysetSequential
        | BatchRunner::KeysetParallel
        | BatchRunner::MongoParallel => run_with_reconnect(
            meta,
            (state, types),
            progress,
            plan,
            summary,
            config_path,
            chunk_source,
        ),
    }
}

/// `e` with the code of a revoked column or a missing relation where the read failed for one.
fn coded_read_failure(
    e: anyhow::Error,
    plan: &ResolvedRunPlan,
    cdc_leg: bool,
    meta: &MetaConn<'_>,
) -> anyhow::Error {
    let e = crate::source::column_grants::code_a_revoked_column(
        e,
        &plan.export_name,
        meta.engines().grants_of(&plan.source),
        cdc_leg,
    );
    crate::source::code_a_missing_relation(
        e,
        &plan.export_name,
        plan.source_table.as_deref(),
        Some(&plan.base_query),
    )
}

/// Refuse a run that read no row because its source holds none at or past the stored cursor; the run leaves nothing to resume.
fn refuse_an_empty_read_of_a_refilled_source(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    progress: &ProgressClaim<'_>,
    summary: &mut RunSummary,
    meta: &mut MetaConn<'_>,
) -> Result<()> {
    let read_nothing = summary.total_rows == 0 && summary.manifest_parts.is_empty();
    if !read_nothing || !plan.strategy.continues_stored_cursor() {
        return Ok(());
    }
    let stored = progress.cursor()?;
    if stored.last_cursor_value.is_none() {
        return Ok(());
    }
    let held = meta.get().map(|src| refilled::behind(src, plan, &stored));
    let behind = match held {
        Some(Ok(answer)) => answer,
        _ => refilled::behind(meta.reopen()?, plan, &stored)?,
    };
    let refused = refilled::refuse_when_behind(plan, behind);
    if refused.is_err() {
        summary.cursor_high = None;
        state.progress().forget_run_shape(&summary.run_id)?;
    }
    refused
}

/// The refusals a run meets after its record is opened and before it reads, a binding question its source did not answer among them; else where its types come from.
fn refused_before_reading<'a>(
    plan: &ResolvedRunPlan,
    state: &'a StateStore,
    summary: &mut RunSummary,
    strict: bool,
    unresolved: Option<anyhow::Error>,
    asked: incarnation::Asked,
) -> Result<TypesFrom<'a>> {
    let answered = asked.told_to(summary);
    let types = if read_tells_types(plan) {
        TypesFrom::the_read(state, strict)
    } else {
        judge_open_columns(plan, state, summary, strict, unresolved)?;
        TypesFrom::Question
    };
    frame::RunnerFrame::refuse_cross_shape_prefix(plan)?;
    answered.map(|()| types)
}

/// The outcome of a run refused before it began.
fn refused_to_start(plan: &ResolvedRunPlan, e: anyhow::Error) -> (Result<()>, RunSummary) {
    let summary = synthetic_failed_summary(&plan.export_name, &e);
    (Err(e), summary)
}

/// The clock and the memory sampler around one run.
struct RunMeter {
    start: std::time::Instant,
    rss_before: usize,
    sampler: crate::resource::RssPeakSampler,
}

impl RunMeter {
    /// Start measuring.
    fn running() -> Self {
        let start = std::time::Instant::now();
        let rss_before = crate::resource::get_rss_mb();
        Self {
            start,
            rss_before,
            sampler: crate::resource::RssPeakSampler::start(rss_before, 100),
        }
    }

    /// Write what the run read, how long it took and its peak memory onto `summary`.
    fn record_on(self, plan: &ResolvedRunPlan, summary: &mut RunSummary) {
        let rss_peak = self.sampler.stop();
        let rss_after = crate::resource::get_rss_mb();
        summary.bytes_read = plan.bytes_read.load(std::sync::atomic::Ordering::Relaxed);
        summary.nulled_cells = plan.nulled_cells.snapshot();
        warn_nulled_cells(plan.source.source_type, &summary.nulled_cells);
        summary.duration_ms = i64::try_from(self.start.elapsed().as_millis()).unwrap_or(i64::MAX);
        summary.peak_rss_mb = peak_rss_mb(rss_peak, rss_after, self.rss_before);
    }
}

/// What the manifest write left behind, and the run's result after it.
struct Published {
    finalized: finalize::Finalized,
    result: Result<()>,
    data_complete: bool,
}

impl Published {
    /// A run that wrote no manifest.
    fn nothing(result: Result<()>, data_complete: bool) -> Self {
        Self {
            finalized: finalize::Finalized::nothing_written(),
            result,
            data_complete,
        }
    }
}

/// Write the run's manifest while it still holds its lease; without one nothing is written, and a lease lost here fails the run.
fn publish_manifest(
    lease: Option<&crate::state::LoadLease<'_>>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
    (family, kind): (&str, &str),
    (result, data_complete): (Result<()>, bool),
) -> Published {
    let Some(lease) = lease else {
        return Published::nothing(result, data_complete);
    };
    match publish_under_lease(lease, state, plan, &summary.run_id, || {
        finalize_manifest(plan, family, state, summary, kind)
    }) {
        Ok(finalized) => Published {
            finalized,
            result,
            data_complete,
        },
        Err(lost) => {
            if result.is_ok() {
                mark_failed(summary, kind, &lost);
            }
            Published::nothing(result.and(Err(lost)), false)
        }
    }
}

/// Warn that the run's metrics row was not stored.
fn warn_unrecorded_metrics(recorded: Result<()>, summary: &RunSummary, kind: &str) {
    if let Err(e) = recorded {
        log::warn!(
            "{} '{}': metrics write failed (run outcome not stored): {:#}",
            kind,
            summary.export_name,
            e
        );
    }
}

/// [`validate_run_gate`] as the run's exit reads it.
fn validation_gate(summary: &RunSummary) -> Result<()> {
    seeded!(
        "failed-validation-exits-zero",
        {
            crate::error::best_effort("the seeded validation", validate_run_gate(summary));
            Ok(())
        },
        validate_run_gate(summary)
    )
}

/// `plan` bound to what its source finds now; the error is a plan that still names a partition token, or a listing that failed.
fn admitted_and_bound(
    plan: &ResolvedRunPlan,
    meta: &mut MetaConn<'_>,
    config_path: &str,
) -> Result<incarnation::Bound> {
    match unexpanded_partition_error(plan)
        .filter(|_| seeded!("apply-skips-partition-expansion", false, true))
    {
        Some(e) => Err(e),
        None => incarnation::bound_for_the_run(plan, meta, config_path),
    }
}

/// Warn that the run's event journal was not stored.
fn warn_unstored_journal(stored: Result<()>, summary: &RunSummary, kind: &str) {
    if let Err(e) = stored {
        log::warn!(
            "{} '{}': journal persist failed (run history not stored): {:#}",
            kind,
            summary.export_name,
            e
        );
    }
}

/// A run whose manifest is written and whose journal is closed.
struct EndedRun<'r> {
    state: &'r StateStore,
    plan: &'r ResolvedRunPlan,
    progress: &'r ProgressClaim<'r>,
    config_path: &'r str,
    kind: &'static str,
    notifications: Option<&'r crate::config::NotificationsConfig>,
}

impl EndedRun<'_> {
    /// Record what the run left and grade it: the run's own error first, then the gates.
    fn settle(
        &self,
        summary: &mut RunSummary,
        outcome: &RunOutcome<'_>,
        (reconcile_gate, result): (Result<()>, Result<()>),
    ) -> Result<()> {
        let (cursor_gate, anchor_gate) = self.record_outcome(summary, outcome);
        let gates = [
            validation_gate(summary),
            reconcile_gate,
            cursor_gate,
            anchor_gate,
        ];
        let settled = resolve_final_result(outcome.failed, result, outcome.delivery, gates);
        commit_baselines_of_a_clean_run(self.state, summary, &settled);
        settled
    }

    /// Advance the stored progress, store the metrics, write the report and notify; the errors are a cursor that could not be stored and a resume point that could not be cleared.
    fn record_outcome(
        &self,
        summary: &mut RunSummary,
        outcome: &RunOutcome<'_>,
    ) -> (Result<()>, Result<()>) {
        let (delivery, kind) = (outcome.delivery, self.kind);
        let late_gap: Option<&str> =
            seeded!("journal-manifest-gap", delivery.not_delivered(), None);
        if let Some(why) = late_gap {
            fail_for_manifest_gap(summary, why);
        }
        let cursor_gate = settle_incremental_cursor(self.state, self.plan, summary, delivery, kind);
        let anchor_gate = settle_anchor(
            self.state,
            self.progress,
            self.plan,
            &summary.run_id,
            outcome,
        );
        warn_unrecorded_metrics(
            record_metrics(self.state, summary, self.plan),
            summary,
            kind,
        );
        report_an_unmarked_delivery_failed(summary, delivery.marker_missing().is_some());
        finalize_run_report(self.config_path, summary, kind);
        crate::notify::maybe_send(self.notifications, summary);
        (cursor_gate, anchor_gate)
    }
}

/// Run the plan's runner once `gate` lets it, under the run's lease; the result, and whether the lease was lost.
fn read_the_source(
    gate: Result<TypesFrom<'_>>,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    (progress, lease): (&AdmittedProgress<'_>, &crate::state::LoadLease<'_>),
    summary: &mut RunSummary,
    source: (&str, chunked::ChunkSource),
    meta: &mut MetaConn<'_>,
) -> (Result<()>, bool) {
    let result = gate
        .and_then(|types| run_batch_runner((state, types), progress, plan, summary, source, meta));
    let settled = settle_run_lease(result, lease, state, plan, &summary.run_id);
    let lease_lost = settled.lost();
    let result = settled.into_result().and_then(|()| {
        refuse_an_empty_read_of_a_refilled_source(state, plan, progress, summary, meta)
    });
    (result, lease_lost)
}

/// THE post-plan execution script, written once.
fn execute_resolved_plan(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    tail: TailPolicy<'_>,
    mut meta: MetaConn<'_>,
) -> (Result<()>, RunSummary) {
    let bound = match admitted_and_bound(plan, &mut meta, tail.config_path) {
        Ok(bound) => bound,
        Err(e) => return refused_to_start(plan, e),
    };
    let plan = bound.plan.as_ref().unwrap_or(plan);
    let (progress, run_lease, recovered) = match claim_export_run(state, plan, &tail) {
        Ok(claim) => claim,
        Err(e) => return refused_to_start(plan, e),
    };
    let plan = recovered.as_ref().unwrap_or(plan);
    let meter = RunMeter::running();
    let mut summary = RunSummary::new(plan);
    summary.apply_context = tail.apply_context;
    if let Err(e) = begin_claimed_run(state, plan, tail.family, &summary.run_id, &progress) {
        meter.sampler.stop();
        return refused_to_start(plan, e);
    }
    let ledger_run_id = summary.run_id.clone();
    let cause = capture_open_forensics(plan, state, &mut summary, tail.record_load_spec, &mut meta);

    let harm = HarmBracket::open_on(meta.get());

    let run = &tail.run;
    journal_plan_warnings(&mut summary, &run.plan_warnings);

    let gate = refused_before_reading(plan, state, &mut summary, run.strict, cause, bound.asked);
    let source = (tail.runner_config_path, tail.chunk_source);
    let claimed = (&progress, &run_lease);
    let (result, lease_lost) =
        read_the_source(gate, state, plan, claimed, &mut summary, source, &mut meta);
    let data_complete = result.is_ok();
    let result = match result {
        Ok(()) => finalize::finalize_export(plan, Some(state), run.split_quality, &mut summary),
        Err(e) => {
            finalize::finalize_export_records(&mut summary);
            Err(coded_read_failure(e, plan, run.cdc_leg, &meta))
        }
    };

    meter.record_on(plan, &mut summary);

    let harm_delta_vec = harm.close_on_meta(&mut meta, state, &mut summary);
    let failed = result.is_err();
    settle_summary_status(plan, &mut summary, tail.kind, &result);

    if let Some(line) = run_diagnosis(&summary, &harm_delta_vec, run::multi_export_concurrent()) {
        log::warn!("{line}");
    }

    let reconcile_gate = match should_reconcile(run.allow_reconcile, plan.reconcile, failed) {
        true => judge_reconcile(plan, &mut summary, &mut meta, tail.kind),
        false => Ok(()),
    };

    let published = publish_manifest(
        (!lease_lost).then_some(&run_lease),
        state,
        plan,
        &mut summary,
        (tail.family, tail.kind),
        (result, data_complete),
    );
    let finalized = published.finalized;
    if marker_outlived_its_run(finalized.left_alone, &ledger_run_id, &summary.run_id) {
        finalize::retire_running_marker(plan, &ledger_run_id);
    }
    let delivery = validate_then_publish_marker(plan, &mut summary, finalized.delivery, tail.kind);
    let early_gap: Option<&str> = seeded!("journal-manifest-gap", None, delivery.not_delivered());
    record_what_the_prefix_lacks(&mut summary, early_gap, &delivery);

    summary.journal.record(RunEvent::RunCompleted {
        status: summary.status.clone(),
        error_message: summary.error_message.clone(),
        duration_ms: summary.duration_ms,
    });

    let journaled = state.journals().store_journal(&summary.journal);
    warn_unstored_journal(journaled, &summary, tail.kind);

    summary.print();
    ledger_finish_owned_runs(state, &plan.export_name, &ledger_run_id, &summary);
    let outcome = RunOutcome {
        failed: published.result.is_err(),
        data_complete: published.data_complete,
        delivery: &delivery,
    };
    let ended = EndedRun {
        state,
        plan,
        progress: &progress,
        config_path: tail.config_path,
        kind: tail.kind,
        notifications: run.notifications,
    };
    let gates = (reconcile_gate, published.result);
    let final_result = ended.settle(&mut summary, &outcome, gates);
    (meta.handed_back(final_result), summary)
}

/// Run one export and, when it delivers, record the load spec `rivet load` plans from.
pub(super) fn run_export_job(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    opts: &RunOptions<'_>,
) -> (Result<()>, RunSummary) {
    if let Some(sessions) = opts.sessions {
        sessions.wait_no_more(1);
    }
    if let Err(e) = load_spec::declared_overrides(config, export).and_then(|overrides| {
        load_spec::refuse_recorded_microseconds(
            opts.engines,
            config,
            export,
            state,
            config_dir,
            opts.params,
            &overrides,
        )
    }) {
        let summary = synthetic_failed_summary(&export.name, &e);
        crate::notify::maybe_send(config.notifications.as_ref(), &summary);
        return (Err(e), summary);
    }
    let (result, summary) =
        run_export_job_inner(config_path, config, export, state, config_dir, opts);
    let delivered = seeded!(
        "unmarked-delivery-keeps-the-old-load-spec",
        result.is_ok(),
        manifest_writer::landed(&result)
    );
    if delivered {
        load_spec::record_after_run(
            opts.engines,
            config,
            export,
            state,
            config_dir,
            opts.params,
            &summary,
        );
    }
    (result, summary)
}

/// Whether a CDC export's pending snapshot legs run on the pool.
fn snapshot_legs_fan_out(allowed: bool, legs: usize) -> bool {
    allowed && legs > 1
}

/// A CDC export's outcome under its own name: a failed leg stops it (one that did not deliver before one that only lacks `_SUCCESS`), else the stream runs.
fn cdc_outcome_with_legs(
    export_name: &str,
    legs: Vec<(Result<()>, RunSummary)>,
    stream: impl FnOnce() -> (Result<()>, RunSummary),
) -> (Result<()>, RunSummary) {
    let entries = legs
        .iter()
        .map(|(_, leg)| aggregate::entry_from_summary(leg))
        .collect();
    let failed_leg = legs
        .into_iter()
        .filter_map(|(res, leg)| res.err().map(|e| (e, leg.run_id)))
        .min_by_key(|(e, _)| manifest_writer::is_unmarked_stop(e));
    let (result, mut summary) = match failed_leg {
        Some((e, run_id)) => {
            if seeded!("failed-baseline-stream-runs-anyway", true, false) {
                crate::error::best_effort("the seeded stream", stream().0);
            }
            let mut failed = synthetic_failed_summary(export_name, &e);
            failed.mode = crate::pipeline::cdc_job::MODE_LABEL.into();
            failed.run_id = run_id;
            failed.failed_after_delivery =
                manifest_writer::is_unmarked_stop(&e).then_some(FailedAfterDelivery::Marker);
            (Err(e), failed)
        }
        None => stream(),
    };
    summary.snapshot_legs = entries;
    (result, summary)
}

/// Record one finished baseline snapshot in the state DB, right after it lands, in place of the columns the stream last read; best-effort.
fn record_snapshot_done(
    state: &StateStore,
    export: &ExportConfig,
    synth: &ExportConfig,
    summary: &RunSummary,
) {
    summary.pending_baselines.clone().commit(state);
    if let Some(table) = synth.snapshot_label.as_deref().or(synth.table.as_deref())
        && let Err(e) = crate::pipeline::cdc_added::forget_streamed_columns(
            state,
            &crate::pipeline::cdc_added::Records::of(export, table),
        )
        .and_then(|()| {
            state.baselines().mark_snapshot_done(
                &export.name,
                table,
                &synth.destination.state_key(),
                &summary.journal.run_id,
            )
        })
    {
        log::warn!(
            "cdc: snapshot-completion persist failed for '{}' table '{}': {:#}",
            export.name,
            table,
            e
        );
    }
}

/// Whether a baseline leg's outcome leaves its table's snapshot done: it succeeded, or it delivered and failed only at its `_SUCCESS`.
fn baseline_landed(result: &Result<()>) -> bool {
    seeded!(
        "unmarked-baseline-is-retaken",
        result.is_ok(),
        manifest_writer::landed(result)
    )
}

/// Run a CDC export's pending snapshot legs, recording each that landed; a serial run stops at the first failure.
fn run_snapshot_legs(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    pending: &[ExportConfig],
    state: &StateStore,
    config_dir: &Path,
    opts: &RunOptions<'_>,
) -> Vec<(Result<()>, RunSummary)> {
    let engines = opts.engines;
    if snapshot_legs_fan_out(opts.parallel_snapshots, pending.len()) {
        let _flags = run::RenderFlags::set(run::multi_export_mode(), Some(true));
        let (harm, _) = run::RunHarmBracket::open(engines, &config.source);
        let legs: Vec<&ExportConfig> = pending.iter().collect();
        let (outcomes, workers) = run::run_export_pool(config_path, &legs, |synth, own| {
            let outcome = run_export_job(config_path, config, synth, own, config_dir, opts);
            if baseline_landed(&outcome.0) {
                record_snapshot_done(own, export, synth, &outcome.1);
            }
            outcome
        });
        harm.close_and_warn(run::HarmWindow::Parallel { exports: workers });
        outcomes
    } else {
        let mut done = Vec::with_capacity(pending.len());
        for synth in pending {
            let outcome = run_export_job(config_path, config, synth, state, config_dir, opts);
            if baseline_landed(&outcome.0) {
                record_snapshot_done(state, export, synth, &outcome.1);
            }
            let stop = outcome.0.is_err();
            done.push(outcome);
            if stop {
                break;
            }
        }
        done
    }
}

/// A stop before the baseline legs: releases a first run's anchor and records the failed run.
fn stop_around_baseline(
    stream: Stream<'_>,
    state: &StateStore,
    first_run: Option<cdc_release::FirstRun>,
    e: anyhow::Error,
) -> (Result<()>, RunSummary) {
    let summary = cdc_job::refused_run(stream, state, &e);
    let stopped = Err(e);
    if let Some(first) = first_run {
        first.release_after(stream.config, state, &stopped);
    }
    summary.emit_finished();
    (stopped, summary)
}

/// Read a change stream: its lease, its baseline legs, then the stream itself.
fn run_cdc_job(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    opts: &RunOptions<'_>,
    sessions: &RunSessions,
) -> (Result<()>, RunSummary) {
    if let Some(msg) =
        cdc_job::cdc_ignored_run_flags_warning(&export.name, opts.validate, opts.reconcile)
    {
        log::warn!("{msg}");
    }
    let _run_lease = if seeded!("cdc-run-without-lease", true, false) {
        None
    } else {
        Some(
            match cdc_run_lease(state, &export.name, &config.source.state_key()) {
                Ok(lease) => lease,
                Err(e) => {
                    let summary = synthetic_failed_summary(&export.name, &e);
                    return (Err(e), summary);
                }
            },
        )
    };
    if let Err(e) = cdc_job::claim_checkpoint(config_path, export) {
        let summary = synthetic_failed_summary(&export.name, &e);
        return (Err(e), summary);
    }
    let mut meta = opts.engines.create_source(&config.source).ok();
    let first_run = cdc_release::FirstRun::of(
        opts.engines,
        config,
        export,
        state,
        config_path,
        meta.as_deref_mut(),
    );
    let stream = Stream {
        engines: opts.engines,
        config,
        export,
        config_path,
    };
    let asker = Asker::of_run(opts);
    let admitted = AdmittedStream::of(stream, Some(state), meta.as_deref_mut(), asker)
        .and_then(|admitted| admitted.begin(state).map(|pending| (admitted, pending)));
    let (admitted, pending) = match admitted {
        Ok(admitted) => admitted,
        Err(e) => return stop_around_baseline(stream, state, first_run, e),
    };
    let meta = if pending.is_empty() { meta } else { None };
    sessions.expect(pending.len());
    let outcomes = run_snapshot_legs(
        config_path,
        config,
        export,
        &pending,
        state,
        config_dir,
        opts,
    );
    sessions.wait_no_more(pending.len().abs_diff(outcomes.len()));
    sessions.close_kept();
    let first_run = first_run.and_then(|first| first.unless_a_leg_wrote_parts(&outcomes));
    let outcome = cdc_outcome_with_legs(&export.name, outcomes, || {
        let outcome =
            cdc_job::run_cdc_export(config_path, config, export, state, opts, &admitted, meta);
        cdc_job::record_file_anchor(config, export, state, config_path, &outcome.0);
        admitted.keep(state, &outcome.0);
        outcome
    });
    if let Some(first) = first_run {
        first.release_after(config, state, &outcome.0);
    }
    outcome.1.emit_finished();
    outcome
}

pub fn run_export_job_inner(
    config_path: &str,
    config: &Config,
    export: &ExportConfig,
    state: &StateStore,
    config_dir: &Path,
    opts: &RunOptions<'_>,
) -> (Result<()>, RunSummary) {
    let own = RunSessions::of_run(opts.engines, 0);
    let sessions = opts.sessions.unwrap_or(&own);
    if dispatches_to_cdc_runner(export.mode) {
        return run_cdc_job(
            config_path,
            config,
            export,
            state,
            config_dir,
            opts,
            sessions,
        );
    }
    let owned_export;
    let export = if crate::load::plan::resolved_layout(config, export, None).log_is_disposable()
        && crate::load::plan::resolved_deleted_flag(config, export, None)
    {
        let mut e = export.clone();
        e.meta_columns.deleted_flag = true;
        owned_export = e;
        &owned_export
    } else {
        export
    };
    let mut meta = MetaConn::open(sessions, &config.source);
    let probe = if config.source.columns_from_grants() {
        match meta.require() {
            Ok(src) => Some(src),
            Err(e) => {
                let summary = synthetic_failed_summary(&export.name, &e);
                return (Err(e), summary);
            }
        }
    } else {
        meta.get()
    };
    #[expect(clippy::as_conversions)]
    let planned = match planning::plan_batch_export(
        opts.engines,
        probe.map(|s| s as &mut dyn crate::source::Source),
        config,
        export,
        config_dir,
        planning::PlanFlags::of_run(opts),
        opts.params,
    ) {
        Ok(p) => p,
        Err(e) => {
            let summary = synthetic_failed_summary(&export.name, &e);
            return (Err(e), summary);
        }
    };
    let (plan, diags) = (planned.plan, planned.diags);

    if opts.resume
        && let Err(e) = check_success_gate_for_resume(config, &plan, export, state, opts.force)
    {
        let summary = synthetic_failed_summary(&export.name, &e);
        return (Err(e), summary);
    }

    if rerun_warning_applies(opts.resume, opts.force, reads_past_a_cursor(state, &plan)) {
        warn_if_prefix_has_completed_run(&plan);
    }

    log::info!(
        "starting export '{}' (effective tuning: {})",
        plan.export_name,
        plan.tuning
    );

    execute_resolved_plan(
        &plan,
        state,
        TailPolicy {
            kind: "export",
            family: &export.family(),
            config_path,
            config: Some(config),
            runner_config_path: config_path,
            chunk_source: chunked::ChunkSource::Detect,
            apply_context: None,
            record_load_spec: true,
            run: RunTail::of(export, config, &diags, opts),
        },
        meta,
    )
}

use crate::pipeline::finalize::{
    check_success_gate_for_resume, finalize_manifest, finalize_run_report,
    finalize_validate_manifest, warn_if_prefix_has_completed_run,
};

/// Execute a pre-resolved plan with a caller-supplied `ChunkSource`.
pub(crate) fn run_export_job_with_chunk_source(
    engines: crate::source::engine_interface::Engines,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    chunk_source: chunked::ChunkSource,
    config_path: &str,
    config: Option<&Config>,
    apply_context: Option<crate::pipeline::summary::ApplyContext>,
) -> (Result<()>, RunSummary) {
    if let Some(err) = log_plan_diagnostics(&plan.export_name, &validate_plan(plan)) {
        let summary = synthetic_failed_summary(&plan.export_name, &err);
        return (Err(err), summary);
    }

    log::info!(
        "apply: starting export '{}' (tuning: {})",
        plan.export_name,
        plan.tuning
    );

    execute_resolved_plan(
        plan,
        state,
        TailPolicy {
            kind: "apply",
            family: &plan.export_name,
            config_path,
            config,
            runner_config_path: "",
            chunk_source,
            apply_context,
            record_load_spec: config.is_some_and(|c| c.load.is_some()),
            run: RunTail::default(),
        },
        MetaConn::open(&RunSessions::of_run(engines, 0), &plan.source),
    )
}

/// Why `plan` cannot be executed when its destination still holds the `{partition}` token.
pub(super) fn unexpanded_partition_error(plan: &ResolvedRunPlan) -> Option<anyhow::Error> {
    let dest = &plan.destination;
    [dest.path.as_deref(), dest.prefix.as_deref()]
        .into_iter()
        .flatten()
        .any(|s| s.contains("{partition}"))
        .then(|| {
            crate::error::coded(
                crate::error::codes::PLAN_PARTITION_TOKEN_UNEXPANDED,
                format!(
                    "export '{}': the destination still holds the `{{partition}}` token: a \
                 `partition_by` export is expanded into one export per partition when the config \
                 runs, and this plan was built without that expansion — a sealed `rivet plan` \
                 artifact cannot carry it, and a destination that names `{{partition}}` without \
                 `partition_by:` has nothing to expand. Run the config instead: `rivet apply \
                 <config.yaml>` or `rivet run --config <config.yaml>`; without `partition_by:`, \
                 remove the token.",
                    plan.export_name
                ),
            )
        })
}

#[cfg(test)]
mod snapshot_leg_tests {
    use crate::pipeline::aggregate;
    use crate::pipeline::incarnation;

    use super::*;

    /// A plan with the `{partition}` token left in its path or prefix is refused before any state is written.
    #[test]
    fn a_plan_with_an_unexpanded_partition_token_is_refused_before_any_write() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let config = dir.path().join("rivet.yaml").to_string_lossy().into_owned();
        let expanded = crate::plan::test_support::test_plan();
        assert!(unexpanded_partition_error(&expanded).is_none());
        let mut unexpanded = expanded.clone();
        unexpanded.destination.prefix = Some("x/{partition}".into());
        let err = unexpanded_partition_error(&unexpanded).unwrap();
        crate::error::assert_coded(&err, "RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED", 1);
        for in_prefix in [false, true] {
            let mut plan = expanded.clone();
            let template = format!("{}/{{partition}}", dir.path().display());
            if in_prefix {
                plan.destination.prefix = Some(template);
            } else {
                plan.destination.path = Some(template);
            }
            let (result, summary) = execute_resolved_plan(
                &plan,
                &state,
                TailPolicy {
                    kind: "apply",
                    family: "orders",
                    config_path: &config,
                    config: None,
                    runner_config_path: "",
                    chunk_source: chunked::ChunkSource::Detect,
                    apply_context: None,
                    record_load_spec: false,
                    run: RunTail::default(),
                },
                MetaConn::open(test_sessions(), &plan.source),
            );
            assert_eq!(
                result.unwrap_err().to_string(),
                "export 'orders': the destination still holds the `{partition}` token: a \
                 `partition_by` export is expanded into one export per partition when the config \
                 runs, and this plan was built without that expansion — a sealed `rivet plan` \
                 artifact cannot carry it, and a destination that names `{partition}` without \
                 `partition_by:` has nothing to expand. Run the config instead: `rivet apply \
                 <config.yaml>` or `rivet run --config <config.yaml>`; without `partition_by:`, \
                 remove the token."
            );
            assert_eq!(summary.status, "failed");
            assert!(
                !dir.path().join("{partition}").exists(),
                "a refused plan creates nothing at the destination"
            );
        }
    }

    /// A run whose source cannot be reached ends FAILED.
    #[test]
    fn an_unreachable_source_fails_the_run_and_its_summary() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = crate::plan::test_support::test_plan();
        plan.destination.path = Some(dir.path().to_string_lossy().into_owned());
        let state = StateStore::open_in_memory().unwrap();
        let config = dir.path().join("rivet.yaml").to_string_lossy().into_owned();
        let (result, summary) = execute_resolved_plan(
            &plan,
            &state,
            TailPolicy {
                kind: "export",
                family: "orders",
                config_path: &config,
                config: None,
                runner_config_path: &config,
                chunk_source: chunked::ChunkSource::Detect,
                apply_context: None,
                record_load_spec: false,
                run: RunTail::default(),
            },
            MetaConn::open(test_sessions(), &plan.source),
        );
        assert!(result.is_err(), "nothing listens on 127.0.0.1:9999");
        assert_eq!(summary.status, "failed");
        assert_eq!(summary.export_name, "orders");
    }

    /// A run reads over the connection it asks its questions on and leaves it to the next export; one that fails leaves none.
    #[test]
    fn only_a_run_that_delivers_leaves_its_connection_to_the_next() {
        use crate::source::catalog::scripted::ScriptedSource;
        for (delivers, left) in [(true, 1), (false, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let mut plan = crate::plan::test_support::test_plan();
            plan.destination.path = Some(dir.path().to_string_lossy().into_owned());
            plan.tuning.max_retries = 0;
            plan.export_name = format!("leaves_{left}");
            let state = StateStore::open_in_memory().unwrap();
            let config = dir.path().join("rivet.yaml").to_string_lossy().into_owned();
            let sessions = RunSessions::of_run(crate::pipeline::TEST_ENGINES, 2);
            let src = ScriptedSource::default();
            sessions.keep(Box::new(match delivers {
                true => src.export_with(|_, _| Ok(())),
                false => src,
            }));
            let (result, _) = execute_resolved_plan(
                &plan,
                &state,
                TailPolicy {
                    kind: "export",
                    family: "orders",
                    config_path: &config,
                    config: None,
                    runner_config_path: &config,
                    chunk_source: chunked::ChunkSource::Detect,
                    apply_context: None,
                    record_load_spec: false,
                    run: RunTail::default(),
                },
                MetaConn::open(&sessions, &plan.source),
            );
            assert_eq!(result.is_ok(), delivers, "{result:?}");
            let reopened = (0..3).filter(|_| sessions.open(&plan.source).is_ok());
            assert_eq!(reopened.count(), left);
        }
    }

    /// A source that did not say which tables it reads refuses the run before a row is read.
    #[test]
    fn a_run_whose_tables_are_not_known_reads_nothing() {
        let mut plan = crate::plan::test_support::test_plan();
        let state = StateStore::open_in_memory().unwrap();
        let refused = |plan: &ResolvedRunPlan, asked| {
            refused_before_reading(plan, &state, &mut RunSummary::new(plan), false, None, asked)
        };
        assert!(refused(&plan, Default::default()).is_ok());
        plan.source.source_type = crate::config::SourceType::Postgres;
        plan.base_query = "SELECT * FROM orders".into();
        plan.source.url = Some("postgresql://nobody@127.0.0.1:1/x".into());
        plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "id".into(),
            chunk_size: 10,
            checkpoint: true,
            incremental: false,
            parallel: 0,
            key_rest: Vec::new(),
        });
        let mut meta = MetaConn::empty(&plan.source);
        let bound = incarnation::bound_for_the_run(&plan, &mut meta, "c.yaml");
        assert!(refused(&plan, bound.unwrap().asked).is_err());
    }

    fn cdc_export() -> crate::config::ExportConfig {
        let cfg = crate::config::Config::from_yaml(
            "source:\n  type: mysql\n  url: \"mysql://localhost/test\"\n\
             exports:\n  - name: cdc\n    mode: cdc\n    tables: [orders, items]\n\
             \x20   format: parquet\n    cdc:\n      checkpoint: /tmp/ck\n\
             \x20   destination:\n      type: local\n      path: ./out\n",
        )
        .expect("a two-table CDC config loads");
        cfg.exports[0].clone()
    }

    /// Snapshot legs go to the pool only when this run allows it AND there is more than one.
    #[test]
    fn snapshot_legs_fan_out_needs_permission_and_more_than_one_leg() {
        assert!(snapshot_legs_fan_out(true, 2));
        assert!(
            !snapshot_legs_fan_out(true, 1),
            "one leg gains nothing from a pool"
        );
        assert!(
            !snapshot_legs_fan_out(false, 5),
            "not allowed, never pooled"
        );
    }

    /// One finished run of `name` that wrote `rows` rows in `files` parts.
    fn wrote(name: &str, status: &str, rows: i64, files: usize) -> (Result<()>, RunSummary) {
        let summary = RunSummary {
            run_id: format!("{name}_run"),
            export_name: name.into(),
            status: status.into(),
            total_rows: rows,
            files_produced: files,
            bytes_written: u64::try_from(rows).unwrap() * 10,
            bytes_read: u64::try_from(rows).unwrap() * 20,
            mode: "cdc".into(),
            ..Default::default()
        };
        let result = if status == "failed" {
            Err(test_anyhow!("{name} broke"))
        } else {
            Ok(())
        };
        (result, summary)
    }

    /// The CDC export's entry counts its legs and its stream.
    #[test]
    fn a_cdc_entry_counts_its_snapshot_legs_and_its_stream() {
        let legs = vec![
            wrote("pg_cdc__snapshot_a", "success", 1000, 1),
            wrote("pg_cdc__snapshot_b", "success", 5000, 1),
        ];
        let (result, summary) =
            cdc_outcome_with_legs("pg_cdc", legs, || wrote("pg_cdc", "success", 3, 1));
        assert!(result.is_ok());
        assert_eq!((summary.total_rows, summary.files_produced), (3, 1));
        let e = aggregate::entry_from_summary(&summary);
        assert_eq!(
            (
                e.export_name.as_str(),
                e.status.as_str(),
                e.rows,
                e.files,
                e.bytes,
                e.bytes_read
            ),
            ("pg_cdc", "success", 6003, 3, 60_030, 120_060)
        );
    }

    /// A failed leg fails the CDC export under its own name, with every leg's rows.
    #[test]
    fn a_failed_snapshot_leg_fails_the_cdc_entry_under_its_own_name() {
        let legs = vec![
            wrote("pg_cdc__snapshot_a", "success", 1000, 1),
            wrote("pg_cdc__snapshot_b", "failed", 40, 1),
        ];
        let (result, summary) = cdc_outcome_with_legs("pg_cdc", legs, || {
            panic!("the stream must not run after a failed leg")
        });
        assert_eq!(
            format!("{:#}", result.expect_err("the export fails")),
            "pg_cdc__snapshot_b broke"
        );
        let e = aggregate::entry_from_summary(&summary);
        assert_eq!(
            (
                e.export_name.as_str(),
                e.status.as_str(),
                e.mode.as_str(),
                e.rows,
                e.files
            ),
            ("pg_cdc", "failed", "cdc", 1040, 2)
        );
        assert_eq!(e.error_message.as_deref(), Some("pg_cdc__snapshot_b broke"));
        assert_eq!(
            e.run_id, "pg_cdc__snapshot_b_run",
            "the run id names the failed leg's own metric row"
        );
    }

    /// A leg that did not deliver names the export's stop before a leg that only lacks its `_SUCCESS`.
    #[test]
    fn an_undelivered_leg_outranks_an_unmarked_one() {
        let unmarked = Delivery::Delivered {
            marker: crate::pipeline::manifest_writer::Marker::Missing("no `_SUCCESS`".into()),
        };
        let first = (unmarked.stop(), wrote("a", "failed", 10, 1).1);
        let legs = vec![first, wrote("b", "failed", 0, 0)];
        let (result, summary) =
            cdc_outcome_with_legs("pg_cdc", legs, || panic!("the stream must not run"));
        assert_eq!(result.unwrap_err().to_string(), "b broke");
        assert_eq!(summary.failed_after_delivery, None);
    }

    /// Without legs the stream's outcome is the export's, unchanged.
    #[test]
    fn a_cdc_run_without_legs_is_its_stream() {
        let (result, summary) =
            cdc_outcome_with_legs("pg_cdc", Vec::new(), || wrote("pg_cdc", "success", 7, 2));
        assert!(result.is_ok());
        let e = aggregate::entry_from_summary(&summary);
        assert_eq!((e.rows, e.files, e.bytes, e.bytes_read), (7, 2, 70, 140));
    }

    /// A finished leg is recorded under the key the next run's snapshot plan asks for.
    #[test]
    fn a_finished_snapshot_leg_is_recorded_under_the_key_the_plan_reads() {
        let export = cdc_export();
        let leg =
            crate::pipeline::cdc_job::synth_snapshot_export_for_test(&export, "orders", "orders");
        let state = StateStore::open_in_memory().unwrap();
        let key = leg.destination.state_key();
        assert!(
            !state
                .baselines()
                .snapshot_done("cdc", "orders", &key)
                .unwrap(),
            "fixture starts undone"
        );
        let mut summary = RunSummary::default();
        summary.journal.run_id = "leg-run".into();
        record_snapshot_done(&state, &export, &leg, &summary);
        assert!(
            state
                .baselines()
                .snapshot_done("cdc", "orders", &key)
                .unwrap(),
            "the leg must be marked done where snapshot_plan looks"
        );
        assert!(
            !state
                .baselines()
                .snapshot_done("cdc", "items", &key)
                .unwrap(),
            "only the leg that finished"
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job;
    use crate::plan::test_support::test_plan;

    /// The summary keeps the largest of the three sizes, and a size past `i64::MAX` saturates instead of wrapping negative.
    #[test]
    fn peak_rss_is_the_largest_size_and_saturates() {
        assert_eq!(job::peak_rss_mb(10, 20, 5), 20);
        assert_eq!(job::peak_rss_mb(30, 20, 5), 30);
        assert_eq!(job::peak_rss_mb(10, 20, 50), 50);
        assert_eq!(job::peak_rss_mb(0, 0, 0), 0);
        assert_eq!(job::peak_rss_mb(usize::MAX, 1, 1), i64::MAX);
    }

    /// A failed connect gives the history its cause's class; another failure gives none.
    #[test]
    fn only_a_failed_connect_gives_the_history_a_connect_class() {
        let url = "postgresql://u@127.0.0.1:1/db";
        let refused = rivet_core::facade::unreachable::dial_failed(
            url,
            std::io::ErrorKind::ConnectionRefused,
        );
        assert_eq!(job::connect_class(&refused), Some("connection"));
        assert_eq!(job::connect_class(&rivet_core::test_anyhow!("plain")), None);
    }

    /// A passing `--validate` publishes the held `_SUCCESS`, reports no gap and records the marker consistent.
    #[test]
    fn a_passing_validate_publishes_the_held_success_marker() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = test_plan();
        plan.validate = true;
        plan.destination.path = Some(dir.path().display().to_string());
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let mut summary = job::RunSummary::new(&plan);
        summary.status = "success".into();
        let done =
            crate::pipeline::finalize::finalize_manifest(&plan, "e", &state, &summary, "export");
        let marker = dir.path().join("_SUCCESS");
        assert!(!marker.exists(), "no _SUCCESS before the verdict");
        let after = job::validate_then_publish_marker(&plan, &mut summary, done.delivery, "export");
        assert_eq!(
            after,
            Delivery::Delivered {
                marker: crate::pipeline::manifest_writer::Marker::Written
            }
        );
        assert!(marker.exists(), "the passing verdict publishes _SUCCESS");
        assert!(
            summary
                .manifest_verification
                .expect("the manifest pass left its verdict")
                .success_marker_consistent
        );
    }

    /// The recorded-unit guard fails the run before it opens a ledger or a metrics row.
    #[test]
    fn a_recorded_unit_stops_the_run_before_anything_is_recorded() {
        let (_, config, state) = crate::pipeline::load_spec::tests::kept_microseconds();
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("a.yaml").display().to_string();
        let opts = RunOptions {
            validate: false,
            reconcile: false,
            resume: false,
            force: false,
            params: None,
            parallel_snapshots: false,
            strict: false,
            engines: crate::pipeline::TEST_ENGINES,
            split_quality: None,
            sessions: None,
        };
        let export = &config.exports[0];
        let (result, summary) =
            run_export_job(&config_path, &config, export, &state, dir.path(), &opts);
        result.expect_err("the source is read and the run stops");
        assert_eq!(
            (summary.export_name.as_str(), summary.status.as_str()),
            ("orders", "failed")
        );
        assert!(
            state
                .metrics()
                .get_metrics(Some(crate::state::RunScope::new("orders", "pg://a/db")), 1)
                .unwrap()
                .is_empty()
        );
    }

    /// A stream whose source cannot be opened fails its run under its own name.
    #[test]
    fn a_stream_with_no_source_is_a_failed_run_of_that_stream() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("a.yaml").display().to_string();
        let config = Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
             exports:\n  - name: c\n    mode: cdc\n    tables: [orders]\n    format: parquet\n\
             \x20   cdc: { slot: s1 }\n    destination: { type: local, path: ./out }\n",
        )
        .unwrap();
        let state = StateStore::open_in_memory().unwrap();
        let opts = RunOptions {
            validate: false,
            reconcile: false,
            resume: false,
            force: false,
            params: None,
            parallel_snapshots: false,
            strict: false,
            engines: crate::pipeline::TEST_ENGINES,
            split_quality: None,
            sessions: None,
        };
        let export = &config.exports[0];
        let (result, summary) =
            run_export_job_inner(&config_path, &config, export, &state, dir.path(), &opts);
        assert!(result.is_err(), "the test engines open no source");
        assert_eq!(
            (summary.export_name.as_str(), summary.status.as_str()),
            ("c", "failed")
        );
    }

    /// A resume that ADOPTS a prior run's id must still close the row the ledger was opened under.
    #[test]
    fn an_adopted_run_id_does_not_strand_the_row_the_ledger_opened() {
        let state = crate::state::StateStore::open_in_memory().expect("in-memory state");
        let export = "orders";
        let opened_as = "run_new";
        let adopted = "run_crashed";

        let prefix = "file:///out";
        for rid in [adopted, opened_as] {
            state
                .runs()
                .begin_run(rid, export, prefix, "2026-01-01T00:00:00Z")
                .expect("open a run-status row");
        }
        assert_eq!(
            state.runs().active_run_ids_on_prefix(prefix).unwrap().len(),
            2,
            "fixture is inert — two open rows are the whole point"
        );

        let summary = crate::pipeline::summary::RunSummary {
            run_id: adopted.into(),
            export_name: export.into(),
            status: "success".into(),
            ..Default::default()
        };
        ledger_finish_owned_runs(&state, export, opened_as, &summary);

        let still_active = state.runs().active_run_ids_on_prefix(prefix).unwrap();
        assert!(
            still_active.is_empty(),
            "these run(s) are still marked active after the run ended: {still_active:?} — a \
             permanently running row makes gc_orphans defer this prefix forever, with no later \
             run to supersede it"
        );
    }

    /// The keyset resume anchor must outlive a run that did not finish.
    #[test]
    fn a_failed_run_holds_the_incremental_cursor_even_when_its_manifest_landed() {
        let gap = not_delivered();
        let landed = Delivery::nothing_owed();
        let run = |status: &str, validated: Option<bool>| {
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            summary.status = status.into();
            summary.validated = validated;
            summary
        };
        assert!(cursor_may_advance(&run("success", None), &landed));
        assert!(cursor_may_advance(&run("success", Some(true)), &landed));
        assert!(
            !cursor_may_advance(&run("success", Some(false)), &landed),
            "a run that failed `--validate` exits non-zero: the next run must read its rows again"
        );
        assert!(!cursor_may_advance(&run("failed", None), &landed));
        assert!(!cursor_may_advance(&run("success", None), &gap));
        assert!(!cursor_may_advance(&run("failed", None), &gap));
    }

    /// A manifest write that did not land.
    fn not_delivered() -> Delivery {
        Delivery::NotDelivered {
            why: "the manifest write FAILED".into(),
        }
    }

    /// A delivery whose only missing piece is `_SUCCESS`.
    fn marker_missing() -> Delivery {
        Delivery::Delivered {
            marker: crate::pipeline::manifest_writer::Marker::Missing("no `_SUCCESS`".into()),
        }
    }

    /// A run whose only missing piece is `_SUCCESS` delivered: the cursor moves, the baseline is done and the run stops by the marker's code, after every gate.
    #[test]
    fn a_delivered_run_with_a_missing_marker_moves_on_and_exits_by_code() {
        let mut summary = RunSummary::stub_for_testing("r", "orders");
        summary.status = "success".into();
        assert!(cursor_may_advance(&summary, &marker_missing()));
        assert!(!keyset_anchor_survives(
            &outcome(false, &marker_missing()),
            false
        ));
        report_an_unmarked_delivery_failed(&mut summary, false);
        assert_eq!(summary.status, "success");
        report_an_unmarked_delivery_failed(&mut summary, true);
        assert_eq!(
            (summary.status.as_str(), summary.failed_after_delivery),
            ("failed", Some(FailedAfterDelivery::Marker))
        );
        let pass = || [Ok(()), Ok(()), Ok(())];
        let unmarked = resolve_final_result(false, Ok(()), &marker_missing(), pass());
        assert!(baseline_landed(&unmarked) && baseline_landed(&Ok(())));
        crate::error::assert_coded(
            &unmarked.unwrap_err(),
            "RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN",
            1,
        );
        let gates = [Ok(()), Err(test_anyhow!("a gate")), Ok(())];
        let gated = resolve_final_result(false, Ok(()), &marker_missing(), gates);
        assert_eq!(gated.as_ref().unwrap_err().to_string(), "a gate");
        let unwritten = resolve_final_result(false, Ok(()), &not_delivered(), pass());
        assert!(!baseline_landed(&gated) && !baseline_landed(&unwritten));
    }

    /// A run that broke off mid-data.
    fn outcome(failed: bool, delivery: &Delivery) -> RunOutcome<'_> {
        RunOutcome {
            failed,
            data_complete: !failed,
            delivery,
        }
    }

    #[test]
    fn a_run_whose_manifest_did_not_land_keeps_its_keyset_resume_anchor() {
        let gap = not_delivered();
        let landed = Delivery::nothing_owed();

        assert!(
            keyset_anchor_survives(&outcome(false, &gap), false),
            "parts are durable and nothing names them — the anchor is the only way back to them"
        );
        assert!(
            keyset_anchor_survives(&outcome(true, &landed), false),
            "an export failure keeps its anchor, as it always did"
        );
        assert!(
            keyset_anchor_survives(&outcome(true, &gap), false),
            "both at once is still a run that did not finish"
        );
        assert!(
            !keyset_anchor_survives(&outcome(false, &landed), false),
            "a genuinely complete run MUST clear it, or the next run is misread as a resume of \
             this finished one and reuses its frozen run_id"
        );
        assert!(
            !keyset_anchor_survives(&outcome(false, &landed), true),
            "a finished run's cursor sits on its own last page: that is not a refusal"
        );
    }

    /// The runner read every row and a gate then refused the result.
    fn refused(delivery: &Delivery) -> RunOutcome<'_> {
        RunOutcome {
            failed: true,
            data_complete: true,
            delivery,
        }
    }

    /// A refusal must not become the evidence that lifts it.
    #[test]
    fn a_refused_run_releases_its_keyset_anchor_so_the_next_run_is_graded_again() {
        let gap = not_delivered();
        for delivery in [&Delivery::nothing_owed(), &gap] {
            assert!(
                !keyset_anchor_survives(&refused(delivery), false),
                "a refused run's pages are never adopted, with or without its Failed manifest"
            );
            assert!(
                keyset_anchor_survives(&refused(delivery), true),
                "a cursor that ran ahead would skip the refused pages on a re-read"
            );
        }
        assert!(refused_by_a_gate(&refused(&Delivery::nothing_owed())));
        assert!(
            !refused_by_a_gate(&outcome(true, &Delivery::nothing_owed())),
            "a run that broke off mid-data is resumed, not re-read"
        );
        assert!(
            !refused_by_a_gate(&outcome(false, &Delivery::nothing_owed())),
            "a run that passed its gates was not refused"
        );
    }

    fn keyset_plan(incremental: bool) -> ResolvedRunPlan {
        let mut plan = chunked_plan_with_quality(None);
        plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "id".into(),
            chunk_size: 3,
            checkpoint: true,
            incremental,
            parallel: 1,
            key_rest: Vec::new(),
        });
        plan
    }

    /// A state store holding run `r1`'s anchor, one range and one committed page ending at key 3.
    fn anchored_state(plan: &ResolvedRunPlan) -> StateStore {
        anchor_in(StateStore::open_in_memory().unwrap(), plan)
    }

    /// `st` holding the anchor, the ranges and one part of run `r1`.
    fn anchor_in(st: StateStore, plan: &ResolvedRunPlan) -> StateStore {
        let key = plan.progress_key();
        st.cursors().set_resume_run_id(&key, "r1").unwrap();
        st.keyset_ranges()
            .persist_keyset_ranges("orders", &key.source, "r1", "id", &[(None, None)])
            .unwrap();
        st.parts()
            .record_file(crate::state::FilePart {
                run_id: "r1",
                export_name: "orders",
                file_name: "p0",
                rows: 3,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: Some("3"),
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        st
    }

    /// The claim a run of `plan` holds on `st`.
    fn claimed<'s>(st: &'s StateStore, plan: &ResolvedRunPlan) -> ProgressClaim<'s> {
        st.progress().claim(plan.progress_key()).unwrap()
    }

    #[test]
    fn a_run_goes_on_with_the_run_its_own_strategy_resumes() {
        let keyset = keyset_plan(false);
        let st = anchored_state(&keyset);
        let on = continued_run(&keyset, &claimed(&st, &keyset)).unwrap();
        assert_eq!(on.as_deref(), Some("r1"), "a keyset run");

        let plain = chunked_plan_with_quality(None);
        let mut kept = plain.clone();
        if let ExtractionStrategy::Chunked(cp) = &mut kept.strategy {
            cp.checkpoint = true;
        }
        let st = StateStore::open_in_memory().unwrap();
        st.chunk_runs()
            .create_chunk_run("c1", "orders", "h", 3)
            .unwrap();
        let progress = claimed(&st, &kept);
        let on = continued_run(&kept, &progress).unwrap();
        assert_eq!(on.as_deref(), Some("c1"), "a checkpointed chunk run");
        let on = continued_run(&plain, &progress).unwrap();
        assert_eq!(on, None, "a chunk run without its checkpoint");
    }

    #[test]
    fn a_claimed_run_is_recorded_running_at_its_start() {
        let dir = tempfile::tempdir().unwrap();
        let mut plan = keyset_plan(false);
        plan.destination.path = Some(dir.path().to_string_lossy().into_owned());
        let st = anchored_state(&plan);
        begin_claimed_run(&st, &plan, "orders", "r2", &claimed(&st, &plan)).unwrap();
        let running: Vec<String> = st
            .runs()
            .dead_runs(&plan.export_name, &plan.source.state_key())
            .unwrap()
            .into_iter()
            .map(|run| run.run_id)
            .collect();
        assert_eq!(running, ["r2"]);
    }

    #[test]
    fn a_plan_without_its_checkpoint_is_refused_beside_the_run_its_checkpointed_twin_left() {
        let checkpointed = keyset_plan(false);
        let mut plain = keyset_plan(false);
        if let ExtractionStrategy::Keyset(k) = &mut plain.strategy {
            k.checkpoint = false;
        }
        let st = anchored_state(&checkpointed);
        let refused = st
            .progress()
            .claim(plain.progress_key())
            .err()
            .expect("refused");
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH"),
            "{refused:#}"
        );
        assert!(st.progress().claim(checkpointed.progress_key()).is_ok());
    }

    /// [`finalize_keyset_anchor`] over a state that takes every write.
    fn settled_anchor(
        state: &StateStore,
        progress: &ProgressClaim<'_>,
        plan: &ResolvedRunPlan,
        run_id: &str,
        o: &RunOutcome<'_>,
    ) -> Option<String> {
        finalize_keyset_anchor(state, progress, plan, run_id, o).unwrap()
    }

    #[test]
    fn a_run_whose_anchor_the_state_does_not_release_is_refused_with_the_remedy() {
        let plan = keyset_plan(true);
        for (table, event) in [("export_state", "UPDATE"), ("keyset_range", "DELETE")] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("state.db");
            let st = anchor_in(StateStore::open_at_path(&db).unwrap(), &plan);
            rusqlite::Connection::open(&db)
                .unwrap()
                .execute_batch(&format!(
                    "CREATE TRIGGER kept BEFORE {event} ON {table} \
                     BEGIN SELECT RAISE(ABORT, 'injected on {table}'); END;"
                ))
                .unwrap();
            for ended in [
                refused(&Delivery::nothing_owed()),
                outcome(false, &Delivery::nothing_owed()),
            ] {
                let progress = claimed(&st, &plan);
                let said = settle_anchor(&st, &progress, &plan, "r1", &ended)
                    .expect_err("the anchor is still there");
                let said = format!("{said:#}");
                assert!(said.contains(&format!("injected on {table}")), "{said}");
                assert!(
                    said.contains("repair the state database and run again"),
                    "{said}"
                );
            }
        }
    }

    /// `(anchor, has ranges)` left for `orders`.
    fn anchor_left(st: &StateStore, plan: &ResolvedRunPlan) -> (Option<String>, bool) {
        (
            st.cursors()
                .get_resume_run_id("orders", &plan.source.state_key())
                .unwrap(),
            st.keyset_ranges()
                .has_keyset_ranges("orders", "r1", None)
                .unwrap(),
        )
    }

    #[test]
    fn a_refused_or_finished_run_releases_anchor_and_ranges_and_a_broken_off_one_keeps_both() {
        let plan = keyset_plan(true);
        let kept = (Some("r1".to_string()), true);

        let st = anchored_state(&plan);
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(anchor_left(&st, &plan), kept, "broke off: resumed next run");

        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &refused(&Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(anchor_left(&st, &plan), (None, false), "refused: released");

        let st = anchored_state(&plan);
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(false, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(anchor_left(&st, &plan), (None, false), "finished: released");

        let st = anchored_state(&plan);
        let chunked = chunked_plan_with_quality(None);
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &chunked,
                "r1",
                &refused(&Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(
            anchor_left(&st, &plan),
            kept,
            "not a keyset export: not its anchor"
        );
    }

    #[test]
    fn a_run_that_broke_off_before_its_first_part_releases_its_anchor() {
        let plan = keyset_plan(true);
        let st = StateStore::open_in_memory().unwrap();
        let key = plan.progress_key();
        st.cursors().set_resume_run_id(&key, "r1").unwrap();
        st.keyset_ranges()
            .persist_keyset_ranges("orders", &key.source, "r1", "id", &[(None, None)])
            .unwrap();
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(
            anchor_left(&st, &plan),
            (None, false),
            "no part: nothing to resume"
        );

        st.cursors().set_resume_run_id(&key, "r1").unwrap();
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r2",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(
            anchor_left(&st, &plan),
            (None, false),
            "stopped before adopting an anchor with no part: nothing to resume"
        );
    }

    #[test]
    fn a_run_stopped_before_adopting_an_anchor_with_parts_keeps_it() {
        let plan = keyset_plan(true);
        let st = anchored_state(&plan);
        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r2",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None
        );
        assert_eq!(
            anchor_left(&st, &plan),
            (Some("r1".to_string()), true),
            "r1's committed parts are still to be resumed"
        );
    }

    #[test]
    fn a_refused_run_whose_cursor_ran_ahead_keeps_its_anchor_and_says_so() {
        let plan = keyset_plan(true);
        let kept = (Some("r1".to_string()), true);
        let st = anchored_state(&plan);
        st.cursors()
            .update_with_column(&plan.progress_key(), "3")
            .unwrap();

        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &refused(&Delivery::nothing_owed())
            )
            .as_deref(),
            Some(
                "export 'orders': refused run r1 cannot be read again — the stored cursor already \
                 sits past pages it committed (a run interrupted under rivet 0.31 or earlier, or \
                 one stopped right after its cursor moved), so the next run adopts those pages \
                 without grading them. To have every row read and graded again, run `rivet state \
                 reset -c <config> --export orders` before the next run"
            )
        );
        assert_eq!(anchor_left(&st, &plan), kept);

        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(true, &Delivery::nothing_owed())
            ),
            None,
            "a run that broke off is resumed whatever its cursor: nothing to warn about"
        );
        assert_eq!(anchor_left(&st, &plan), kept);

        assert_eq!(
            settled_anchor(
                &st,
                &claimed(&st, &plan),
                &plan,
                "r1",
                &outcome(false, &Delivery::nothing_owed())
            ),
            None,
            "a finished run's cursor is on its own last page by design"
        );
        assert_eq!(anchor_left(&st, &plan), (None, false));
    }

    #[test]
    fn only_an_incremental_cursor_on_the_runs_own_page_ran_ahead() {
        let (inc, full) = (keyset_plan(true), keyset_plan(false));
        let st = anchored_state(&inc);
        let key = inc.progress_key();
        let claim = st.progress().claim(key.clone()).unwrap();
        assert!(
            !cursor_ran_ahead(&claim, &inc, "r1"),
            "no cursor stored yet"
        );

        st.cursors().update_with_column(&key, "3").unwrap();
        assert!(
            cursor_ran_ahead(&claim, &inc, "r1"),
            "the cursor is r1's page"
        );
        assert!(
            !cursor_ran_ahead(&claim, &inc, "r2"),
            "another run's page: this run began there"
        );
        assert!(
            !cursor_ran_ahead(&claim, &full, "r1"),
            "a full pass releases its anchor itself and re-reads from the start"
        );
        assert!(
            !cursor_ran_ahead(&claim, &chunked_plan_with_quality(None), "r1"),
            "not a keyset export"
        );

        st.cursors().update_with_column(&key, "0").unwrap();
        assert!(
            !cursor_ran_ahead(&claim, &inc, "r1"),
            "the cursor is still where r1 began"
        );
    }

    use super::*;

    #[test]
    fn run_reconcile_gate_fails_on_mismatch_matches_subcommand() {
        let mut s = RunSummary {
            export_name: "orders".into(),
            source_count: Some(1033),
            reconciled: Some(false),
            ..Default::default()
        };
        let err = reconcile_run_gate(&s, None).unwrap_err();
        assert!(
            crate::error::code_of(&err) == Some(crate::error::codes::RUN_RECONCILE_MISMATCH),
            "a reconcile mismatch must carry the data-integrity marker"
        );
        assert_eq!(
            crate::error::classify_exit(&err),
            3,
            "a reconcile mismatch must classify as exit 3"
        );

        s.reconciled = Some(true);
        assert!(reconcile_run_gate(&s, None).is_ok());
        s.reconciled = None;
        assert!(reconcile_run_gate(&s, None).is_ok());

        let err = reconcile_run_gate(&s, Some("could not connect to the source"))
            .expect_err("a could-not-verify reconcile must gate non-zero");
        assert!(
            crate::error::code_of(&err) != Some(crate::error::codes::RUN_RECONCILE_MISMATCH),
            "could-not-verify must NOT be data-integrity (exit 3)"
        );
        assert_eq!(
            crate::error::classify_exit(&err),
            1,
            "a could-not-verify reconcile must classify as operational exit 1"
        );
        s.reconciled = Some(false);
        let err = reconcile_run_gate(&s, Some("noise")).unwrap_err();
        assert_eq!(crate::error::classify_exit(&err), 3);
    }

    /// The reconcile gate's full truth table.
    #[test]
    fn plan_rejection_error_refuses_only_a_rejected_plan_and_names_every_reason() {
        use crate::pipeline::job::plan_rejection_error;
        assert!(
            plan_rejection_error("orders", &[]).is_none(),
            "a plan with no REJECTED diagnostics must run"
        );
        let err = plan_rejection_error(
            "orders",
            &[
                "chunk key is nullable".to_string(),
                "no primary key".to_string(),
            ],
        )
        .expect("a rejected plan must not run");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("export 'orders'"),
            "names the export; got {msg}"
        );
        assert!(
            msg.contains("chunk key is nullable") && msg.contains("no primary key"),
            "every rejection reason must reach the operator; got {msg}"
        );
    }

    #[test]
    fn log_plan_diagnostics_refuses_on_every_rejection_and_passes_warnings() {
        use crate::pipeline::job::log_plan_diagnostics;
        use crate::plan::DiagnosticLevel;
        use crate::plan::validate::Diagnostic;
        let d = |level, message: &str| Diagnostic {
            level,
            rule: "r",
            message: message.into(),
        };
        let warn_only = [
            d(DiagnosticLevel::Warning, "w"),
            d(DiagnosticLevel::Degraded, "g"),
        ];
        assert!(log_plan_diagnostics("orders", &warn_only).is_none());
        let rejected = [
            d(DiagnosticLevel::Rejected, "first"),
            d(DiagnosticLevel::Warning, "w"),
            d(DiagnosticLevel::Rejected, "second"),
        ];
        let msg = format!("{:#}", log_plan_diagnostics("orders", &rejected).unwrap());
        assert!(msg.contains("first") && msg.contains("second") && !msg.contains("w\n"));
    }

    /// A successful run promotes ONLY the transient status it was built with.
    #[test]
    fn only_a_still_running_status_is_promoted_to_success() {
        use crate::pipeline::job::promotes_to_success;
        assert!(
            promotes_to_success("running"),
            "the transient status promotes"
        );
        for terminal in ["skipped", "failed", "success", "interrupted", ""] {
            assert!(
                !promotes_to_success(terminal),
                "`{terminal}` is a decided status and must not be overwritten"
            );
        }
    }

    /// The schema baseline a run held reaches the state only when the run ended Ok as a success or a skip.
    #[test]
    fn a_held_baseline_is_stored_only_by_a_run_that_ended_clean() {
        use crate::pipeline::job::commit_baselines_of_a_clean_run;
        let held = vec![crate::state::SchemaColumn {
            name: "id".into(),
            data_type: "Int64".into(),
            fill: None,
            mark: None,
        }];
        let outcome = |status: &str, ok: bool| {
            let st = crate::state::StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            summary.status = status.into();
            summary.pending_baselines.set("orders", held.clone());
            let result: crate::error::Result<()> = if ok {
                Ok(())
            } else {
                Err(test_anyhow!("refused"))
            };
            commit_baselines_of_a_clean_run(&st, &mut summary, &result);
            st.schemas().get_stored_schema("orders").unwrap()
        };
        assert_eq!(outcome("success", true), Some(held.clone()));
        assert_eq!(outcome("skipped", true), Some(held.clone()));
        assert_eq!(outcome("success", false), None, "a refused final result");
        assert_eq!(outcome("failed", true), None, "a failed status");
        assert_eq!(outcome("interrupted", true), None);
    }

    /// An incremental plan on `updated_at` over the shape the job tests share.
    fn cursor_plan() -> ResolvedRunPlan {
        use crate::plan::{ExtractionStrategy, IncrementalCursorPlan};
        let mut plan = chunked_plan_with_quality(None);
        plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        plan
    }

    /// A run reads past a cursor only when its mode continues one and the state holds it.
    #[test]
    fn a_run_reads_past_a_cursor_only_when_the_state_holds_one_for_its_mode() {
        let st = StateStore::open_in_memory().unwrap();
        let plan = cursor_plan();
        assert!(!job::reads_past_a_cursor(&st, &plan), "the first run");
        st.cursors()
            .update_with_column(&plan.progress_key(), "2026-05-30T12:00:00Z")
            .unwrap();
        assert!(job::reads_past_a_cursor(&st, &plan));
        let mut full = plan;
        full.strategy = crate::plan::ExtractionStrategy::Snapshot;
        assert!(
            !job::reads_past_a_cursor(&st, &full),
            "a full run reads all"
        );
    }

    /// The incremental cursor moves only for a successful run whose manifest landed, and a failed store stops the run.
    #[test]
    fn settle_incremental_cursor_advances_only_a_run_that_succeeded_with_its_manifest() {
        use crate::pipeline::job::settle_incremental_cursor;
        let stored = |status: &str, gap: Option<&str>| {
            let st = crate::state::StateStore::open_in_memory().unwrap();
            let plan = cursor_plan();
            let mut summary = RunSummary::stub_for_testing("run-1", "orders");
            summary.status = status.into();
            summary.cursor_high = Some("2026-05-30T12:00:00Z".into());
            let delivery = match gap {
                Some(why) => Delivery::NotDelivered { why: why.into() },
                None => Delivery::nothing_owed(),
            };
            settle_incremental_cursor(&st, &plan, &summary, &delivery, "export").unwrap();
            st.cursors()
                .get("orders", &plan.source.state_key())
                .unwrap()
                .last_cursor_value
        };
        assert_eq!(
            stored("success", None).as_deref(),
            Some("2026-05-30T12:00:00Z")
        );
        assert_eq!(stored("failed", None), None, "a failed status");
        assert_eq!(stored("success", Some("gap")), None, "a manifest gap");
    }

    #[test]
    fn settle_incremental_cursor_raises_the_stop_of_a_cursor_that_could_not_be_stored() {
        use crate::pipeline::job::settle_incremental_cursor;
        let st = crate::state::StateStore::open_in_memory().unwrap();
        let plan = chunked_plan_with_quality(None);
        let mut summary = RunSummary::stub_for_testing("run-1", "orders");
        summary.status = "success".into();
        summary.cursor_high = Some("7".into());
        let stop =
            settle_incremental_cursor(&st, &plan, &summary, &Delivery::nothing_owed(), "export")
                .expect_err("a cursor without an identity cannot be stored");
        assert_eq!(
            crate::error::error_code(&stop),
            Some("RIVET_STATE_CURSOR_NOT_STORED"),
            "{stop:#}"
        );
    }

    #[test]
    fn skip_empty_skips_only_a_run_that_delivered_nothing() {
        use crate::pipeline::job::ok_status;
        assert_eq!(ok_status(true, 0, 0), "skipped");
        assert_eq!(
            ok_status(false, 0, 0),
            "success",
            "skip_empty off never skips"
        );
        assert_eq!(ok_status(true, 5, 1), "success", "rows were delivered");
        assert_eq!(
            ok_status(true, 0, 2),
            "success",
            "a resume re-adopted parts"
        );
        assert_eq!(
            ok_status(true, 3, 0),
            "success",
            "rows counted, no parts yet"
        );
    }

    #[test]
    fn only_a_skipped_run_carries_a_skip_reason() {
        use crate::pipeline::job::ok_outcome;
        let full = ExtractionStrategy::Snapshot;
        assert_eq!(
            ok_outcome(true, 0, 0, &full),
            ("skipped", Some("source returned 0 rows".to_string()))
        );
        assert_eq!(ok_outcome(true, 5, 1, &full), ("success", None));
        assert_eq!(ok_outcome(false, 0, 0, &full), ("success", None));
    }

    #[test]
    fn skip_reason_names_the_cursor_when_there_is_one() {
        use crate::pipeline::job::skip_reason;
        assert_eq!(
            skip_reason(Some("updated_at")),
            "no new rows since cursor 'updated_at'"
        );
        assert_eq!(skip_reason(None), "source returned 0 rows");
    }

    #[test]
    fn a_marker_outlives_a_run_that_left_the_prefix_alone_or_a_resume_under_another_id() {
        use crate::pipeline::job::marker_outlived_its_run;
        assert!(
            marker_outlived_its_run(true, "r2", "r2"),
            "no terminal manifest"
        );
        assert!(
            marker_outlived_its_run(false, "r2", "r1"),
            "resume wrote under r1"
        );
        assert!(
            !marker_outlived_its_run(false, "r2", "r2"),
            "terminal replaced it"
        );
    }

    #[test]
    fn a_keyset_incremental_run_waits_on_its_key_a_full_keyset_on_nothing() {
        use crate::config::IncrementalCursorMode;
        use crate::pipeline::job::awaited_column;
        use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, KeysetPlan};
        let keyset = |incremental| {
            ExtractionStrategy::Keyset(KeysetPlan {
                key_column: "id".into(),
                chunk_size: 10,
                checkpoint: true,
                incremental,
                parallel: 1,
                key_rest: Vec::new(),
            })
        };
        let incremental = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        assert_eq!(
            awaited_column(&incremental),
            Some("updated_at"),
            "the cursor it waited on"
        );
        assert_eq!(awaited_column(&keyset(true)), Some("id"));
        assert_eq!(
            awaited_column(&keyset(false)),
            None,
            "a full keyset pass awaits nothing"
        );
        assert_eq!(awaited_column(&ExtractionStrategy::Snapshot), None);
    }

    /// The rerun warning applies only to a plain run.
    #[test]
    fn rerun_warning_applies_only_without_resume_force_and_a_stored_cursor() {
        use crate::pipeline::job::rerun_warning_applies;
        assert!(rerun_warning_applies(false, false, false));
        assert!(!rerun_warning_applies(true, false, false));
        assert!(!rerun_warning_applies(false, true, false));
        assert!(!rerun_warning_applies(true, true, false));
        assert!(!rerun_warning_applies(false, false, true));
    }

    /// The CDC dispatch fork.
    #[test]
    fn only_cdc_mode_dispatches_to_the_cdc_runner() {
        use crate::config::ExportMode;
        use crate::pipeline::job::dispatches_to_cdc_runner;
        assert!(dispatches_to_cdc_runner(ExportMode::Cdc));
        for m in [ExportMode::Full, ExportMode::Incremental] {
            assert!(
                !dispatches_to_cdc_runner(m),
                "{m:?} is a BATCH mode and must not reach the CDC runner"
            );
        }
    }

    #[test]
    fn should_reconcile_requires_permission_request_and_success() {
        use crate::pipeline::job::should_reconcile;
        assert!(should_reconcile(true, true, false));

        assert!(
            !should_reconcile(false, true, false),
            "apply does not allow a reconcile leg — a sealed artifact has no flag"
        );
        assert!(
            !should_reconcile(true, false, false),
            "the plan did not ask for one"
        );
        assert!(
            !should_reconcile(true, true, true),
            "a FAILED export must not reconcile: comparing a partial write against \
             the source reports a mismatch that is not one"
        );

        for (a, r, f) in [
            (false, false, false),
            (false, false, true),
            (false, true, true),
            (true, false, true),
        ] {
            assert!(
                !should_reconcile(a, r, f),
                "({a},{r},{f}) must not reconcile"
            );
        }
    }

    /// Three green gates.
    fn green() -> [crate::error::Result<()>; 4] {
        [Ok(()), Ok(()), Ok(()), Ok(())]
    }

    #[test]
    fn resolve_final_result_surfaces_reconcile_mismatch_when_export_succeeded() {
        use crate::error::{coded, codes};
        let gate: crate::error::Result<()> = Err(coded(codes::RUN_RECONCILE_MISMATCH, "mismatch"));
        let out = resolve_final_result(
            false,
            Ok(()),
            &Delivery::nothing_owed(),
            [Ok(()), gate, Ok(()), Ok(())],
        );
        assert!(
            out.is_err(),
            "a reconcile mismatch on a successful export must surface as the run result"
        );
        assert_eq!(crate::error::classify_exit(&out.unwrap_err()), 3);

        let qfail: crate::error::Result<()> = Err(coded(codes::RUN_QUALITY_FAILED, "quality"));
        let gate: crate::error::Result<()> = Err(test_anyhow!("a gate"));
        let out = resolve_final_result(
            true,
            qfail,
            &Delivery::nothing_owed(),
            [gate, Ok(()), Ok(()), Ok(())],
        )
        .unwrap_err();
        assert_eq!(out.to_string(), "quality");

        assert!(resolve_final_result(false, Ok(()), &Delivery::nothing_owed(), green()).is_ok());
        let gap = resolve_final_result(false, Ok(()), &not_delivered(), green());
        assert!(
            gap.is_err(),
            "an unwritten manifest must fail the run — reporting success there is a claim the \
             artifacts do not support"
        );
    }

    #[test]
    fn every_gate_fails_the_run_and_the_first_one_names_it() {
        let gate = |n: usize| -> [crate::error::Result<()>; 4] {
            let mut gates = green();
            gates[n] = Err(test_anyhow!("gate {n}"));
            gates
        };
        for n in 0..4 {
            let err = resolve_final_result(false, Ok(()), &Delivery::nothing_owed(), gate(n))
                .unwrap_err();
            assert_eq!(err.to_string(), format!("gate {n}"));
        }
        let all = [
            Err(test_anyhow!("validate")),
            Err(test_anyhow!("reconcile")),
            Err(test_anyhow!("cursor")),
        ];
        let err = resolve_final_result(false, Ok(()), &Delivery::nothing_owed(), all).unwrap_err();
        assert_eq!(err.to_string(), "validate");
        let gap = resolve_final_result(false, Ok(()), &not_delivered(), gate(0));
        assert_eq!(gap.unwrap_err().to_string(), "the manifest write FAILED");
    }

    /// A verdict holding `failures`, as the manifest pass leaves it on the summary.
    fn verdict(
        failures: Vec<crate::pipeline::validate_manifest::Failure>,
    ) -> crate::pipeline::validate_manifest::ManifestVerification {
        crate::pipeline::validate_manifest::ManifestVerification {
            passed: false,
            manifest_found: true,
            legacy_run: false,
            parts_verified: 1,
            parts_md5_verified: 0,
            parts_failed: 0,
            success_marker_consistent: true,
            manifest_self_consistent: true,
            failures,
            depth_level: "full".into(),
        }
    }

    #[test]
    fn run_validate_gate_gives_the_exit_rivet_validate_gives() {
        use crate::pipeline::validate_manifest::Failure;
        let mut s = RunSummary {
            export_name: "orders".into(),
            ..Default::default()
        };
        assert!(validate_run_gate(&s).is_ok(), "no `--validate`, no gate");
        s.validated = Some(true);
        assert!(validate_run_gate(&s).is_ok(), "a pass is not a failure");

        s.validated = Some(false);
        s.manifest_verification = Some(verdict(vec![
            Failure::UntrackedObject {
                key: "stray.parquet".into(),
                size_bytes: 1,
            },
            Failure::ContentVerificationUnmet {
                size_only: 1,
                total: 1,
            },
        ]));
        let err = validate_run_gate(&s).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_VALIDATE_FAILED")
        );
        assert_eq!(crate::error::classify_exit(&err), 3);
        assert_eq!(
            err.to_string(),
            "`--validate` did not pass for 'orders': verify: content not met — 1 of 1 part(s) only \
             size-verified (no store checksum). GCS and Azure list an MD5 only for a part uploaded \
             in one request: raise `destination.oneshot_budget_mb` (default 64) above the size of \
             the parts uploading at once, or lower `max_file_size`, and run the export again; or \
             set `verify: size`. The export completed and its manifest is written; `rivet validate` \
             re-checks the prefix part by part."
        );

        s.manifest_verification = Some(verdict(vec![Failure::ManifestReadError {
            detail: "permission denied".into(),
        }]));
        let err = validate_run_gate(&s).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_VALIDATE_UNVERIFIED")
        );
        assert_eq!(crate::error::classify_exit(&err), 1);

        s.manifest_verification = None;
        let err = validate_run_gate(&s).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_VALIDATE_FAILED")
        );
        assert!(
            err.to_string()
                .contains("'orders': no verdict was recorded. "),
            "{err}"
        );
    }

    #[test]
    fn a_cursor_that_was_not_stored_is_a_coded_failure_naming_its_cause() {
        let cause = test_anyhow!("attempt to write a readonly database");
        let err = cursor_not_stored("export", "orders", &cause);
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_CURSOR_NOT_STORED")
        );
        assert_eq!(crate::error::classify_exit(&err), 1);
        assert_eq!(
            err.to_string(),
            "export 'orders': the rows are delivered and the manifest is written, but the \
             incremental cursor could not be stored (attempt to write a readonly database), so \
             the next run delivers the same rows again. Repair the state database before the \
             next run."
        );
    }

    #[test]
    fn a_run_that_begins_closes_the_running_rows_of_the_runs_that_died_before_it() {
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let out = tempfile::tempdir().unwrap();
        let mut plan = chunked_plan_with_quality(None);
        plan.destination.path = Some(out.path().to_string_lossy().into_owned());
        begin_batch_run(&state, &plan, "orders", "run_dead", None).expect("a writable state");
        begin_batch_run(&state, &plan, "orders", "run_next", None).expect("a writable state");
        let rows = state.runs().recent_run_status(10, false).unwrap();
        let mut seen: Vec<(String, String)> =
            rows.into_iter().map(|r| (r.run_id, r.status)).collect();
        seen.sort();
        assert_eq!(
            seen,
            [
                ("run_dead".to_string(), "interrupted".to_string()),
                ("run_next".to_string(), "running".to_string())
            ]
        );
    }

    /// The rehearsal of a run's first write refuses a state that takes none, by code, and passes a writable one.
    #[test]
    fn a_state_that_takes_no_write_is_refused_before_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("s.db");
        let state = crate::state::StateStore::open_at_path(&db).expect("a state DB");
        refuse_an_unwritable_state(&state, "orders").expect("a writable state");
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch("ALTER TABLE run_status RENAME TO gone")
            .unwrap();
        let err = refuse_an_unwritable_state(&state, "orders").unwrap_err();
        crate::error::assert_coded(&err, "RIVET_STATE_NOT_WRITABLE", 1);
    }

    #[test]
    fn a_state_that_refuses_the_first_write_refuses_the_run_before_the_ledger_row() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("s.db");
        let state = crate::state::StateStore::open_at_path(&db).expect("a state DB");
        let mut plan = chunked_plan_with_quality(None);
        plan.destination.path = Some(dir.path().join("out").display().to_string());
        let prefix = crate::pipeline::finalize::destination_uri_for_manifest(&plan.destination);
        begin_batch_run(&state, &plan, "orders", "run_ok", None).expect("a writable state");
        let open_runs = || {
            let mut ids: Vec<String> = state
                .runs()
                .active_run_ids_on_prefix(&prefix)
                .unwrap()
                .into_iter()
                .collect();
            ids.sort();
            ids
        };
        assert_eq!(
            open_runs(),
            ["run_ok"],
            "fixture: the first write is the run-status row"
        );

        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER no_runs BEFORE INSERT ON run_status \
                 BEGIN SELECT RAISE(ABORT, 'the state is not writable'); END;",
            )
            .unwrap();
        let err = begin_batch_run(&state, &plan, "orders", "run_refused", None).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_NOT_WRITABLE")
        );
        assert_eq!(crate::error::classify_exit(&err), 1);
        let said = err.to_string();
        assert!(
            said.starts_with(
                "export 'orders': the state database did not take this run's first write (the \
                 state is not writable"
            ),
            "{said}"
        );
        assert!(
            said.ends_with(
                "so the export did not start and nothing was written to the destination. Make \
                 the state database writable and run again."
            ),
            "{said}"
        );
        assert_eq!(open_runs(), ["run_ok"]);
    }

    #[test]
    fn run_diagnosis_flags_flaky_link_and_spill_signals_only() {
        let base = || RunSummary {
            export_name: "orders".into(),
            total_rows: 1000,
            peak_rss_mb: 50,
            duration_ms: 2000,
            status: "success".into(),
            ..Default::default()
        };
        assert!(run_diagnosis(&base(), &[], false).is_none());
        let mut s = base();
        s.reconnects = 2;
        s.retries = 3;
        let line = run_diagnosis(&s, &[], false).expect("reconnects must diagnose");
        assert!(line.contains("2 reconnect"), "got: {line}");
        assert!(line.contains("retries=3"), "got: {line}");
        assert!(
            line.contains("[success]"),
            "status must be the resolved one: {line}"
        );
        let mut s = base();
        s.resumed = true;
        assert!(
            run_diagnosis(&s, &[], false)
                .unwrap()
                .contains("resumed a prior CRASHED")
        );
        let line = run_diagnosis(&base(), &[("Created_tmp_disk_tables".into(), 2782)], false)
            .expect("spills must diagnose");
        assert!(line.contains("2782 tmp-disk spills"), "got: {line}");
        assert!(run_diagnosis(&base(), &[("Created_tmp_disk_tables".into(), 5)], false).is_none());
    }

    #[test]
    fn run_diagnosis_spill_remedy_never_suggests_the_strategy_already_running() {
        let with_mode = |mode: &str| RunSummary {
            export_name: "items".into(),
            total_rows: 1000,
            peak_rss_mb: 50,
            duration_ms: 2000,
            status: "success".into(),
            mode: mode.into(),
            ..Default::default()
        };
        let spills = [("Created_tmp_disk_tables".to_string(), 240_i64)];
        for paged in ["keyset", "chunked"] {
            let line =
                run_diagnosis(&with_mode(paged), &spills, false).expect("spills must diagnose");
            assert!(
                !line.contains("mode: chunked") && !line.contains("chunk_by_key"),
                "{paged} export must not be told to switch to a paging it already runs: {line}"
            );
            assert!(
                line.contains("chunk_size") && line.contains("batch_size"),
                "{paged} remedy must name the page/batch levers: {line}"
            );
        }
        for unpaged in ["full", "incremental", "timewindow"] {
            let line =
                run_diagnosis(&with_mode(unpaged), &spills, false).expect("spills must diagnose");
            assert!(
                line.contains("chunk_by_key"),
                "{unpaged} remedy should offer the paging escape: {line}"
            );
        }
    }

    /// Field find (2026-08-13, --pool 5): the spill counter is `SHOW GLOBAL STATUS`.
    #[test]
    fn run_diagnosis_spill_attribution_hedges_under_concurrent_siblings() {
        let s = || RunSummary {
            export_name: "items".into(),
            total_rows: 1000,
            duration_ms: 2000,
            status: "success".into(),
            mode: "keyset".into(),
            ..Default::default()
        };
        let spills = [("Created_tmp_disk_tables".to_string(), 240_i64)];
        let solo = run_diagnosis(&s(), &spills, false).expect("spills must diagnose");
        assert!(
            solo.contains("server-global")
                && solo.contains("otherwise quiet")
                && solo.contains("lower `chunk_size`"),
            "solo attribution names the counter scope and keeps the lever: {solo}"
        );
        let pooled = run_diagnosis(&s(), &spills, true).expect("spills must diagnose");
        assert!(
            pooled.contains("server-global") && pooled.contains("run-level harm"),
            "concurrent attribution must name the counter scope and point at the \
             run-level total: {pooled}"
        );
        assert!(
            !pooled.contains("— the source spilled to disk;"),
            "concurrent line must not carry the solo blame phrasing: {pooled}"
        );
    }

    /// The spill fold must cover EVERY engine that has a spill counter, and name what it counted.
    #[test]
    fn spill_total_counts_every_engines_spill_counter_and_names_the_unit() {
        let mysql = [
            ("Created_tmp_disk_tables".to_string(), 40_i64),
            ("mysql_created_tmp_disk_tables".to_string(), 60_i64),
        ];
        let s = spill_total(&mysql);
        assert_eq!(s.total, 100, "both tmp-disk keys must fold in");
        assert_eq!(s.unit, "tmp-disk spills");

        let pg = [
            ("pg_blks_read".to_string(), 900_000_i64),
            ("pg_blks_hit".to_string(), 5_000_000_i64),
            ("pg_tup_returned".to_string(), 9_000_000_i64),
            ("pg_tup_fetched".to_string(), 800_000_i64),
            ("pg_temp_files".to_string(), 137_i64),
            ("pg_deadlocks".to_string(), 3_i64),
        ];
        let s = spill_total(&pg);
        assert_eq!(s.total, 137, "PG's temp_files IS the spill counter");
        assert_eq!(
            s.unit, "temp-file spills",
            "PG counts FILES — printing MySQL's tmp-disk-table noun for it would \
             misdescribe what was measured"
        );

        let mssql = [
            ("mssql_lock_waits".to_string(), 4_000_i64),
            ("mssql_lock_wait_ms".to_string(), 900_000_i64),
        ];
        assert_eq!(spill_total(&mssql).total, 0);
        let mongo = [
            ("mongo_docs_scanned".to_string(), 10_000_000_i64),
            ("mongo_wt_cache_bytes_read".to_string(), 1_048_576_i64),
        ];
        assert_eq!(spill_total(&mongo).total, 0);
    }

    /// The per-export DIAGNOSIS is the first surface that must see the PG spill.
    #[test]
    fn run_diagnosis_flags_a_postgres_temp_file_spill_in_its_own_words() {
        let s = RunSummary {
            export_name: "events".into(),
            total_rows: 1000,
            duration_ms: 2000,
            status: "success".into(),
            mode: "chunked".into(),
            ..Default::default()
        };
        let pg = [
            ("pg_temp_files".to_string(), 150_i64),
            ("pg_tup_returned".to_string(), 9_000_000_i64),
        ];
        let line = run_diagnosis(&s, &pg, false).expect("a PG temp-file spill must diagnose");
        assert!(
            line.contains("150 temp-file spills"),
            "PG spill must be counted and named as temp FILES: {line}"
        );
        assert!(
            !line.contains("tmp-disk"),
            "must not print MySQL's unit for a PG temp_files count: {line}"
        );
        let quiet = [("pg_temp_files".to_string(), 99_i64)];
        assert!(run_diagnosis(&s, &quiet, false).is_none());
    }

    /// `pg_stat_database.temp_bytes` is DATABASE-wide.
    #[test]
    fn pg_temp_bytes_warning_hedges_attribution_under_concurrent_siblings() {
        let big = 250 * 1024 * 1024;
        let solo = pg_temp_bytes_warning("orders", big, false).expect("250 MB must warn");
        assert!(
            solo.contains("during run") && solo.contains("+250.0 MB"),
            "solo wording keeps the direct attribution: {solo}"
        );
        let concurrent = pg_temp_bytes_warning("orders", big, true).expect("250 MB must warn");
        assert!(
            concurrent.contains("+250.0 MB"),
            "the hedge must stay LOUD about the volume: {concurrent}"
        );
        assert!(
            concurrent.contains("database-wide") && concurrent.contains("attribution is unknown"),
            "concurrent wording must name the counter scope and refuse to blame one \
             export: {concurrent}"
        );
        assert!(
            !concurrent.contains("during run —"),
            "concurrent line must not carry the solo phrasing: {concurrent}"
        );
        assert!(pg_temp_bytes_warning("orders", 100 * 1024 * 1024, false).is_none());
        assert!(pg_temp_bytes_warning("orders", 100 * 1024 * 1024, true).is_none());
    }

    /// The bracket arithmetic itself — what the run is CREDITED with spilling.
    #[test]
    fn the_bracket_reopens_only_when_it_opened_and_the_held_connection_went_quiet() {
        assert!(
            reopen_to_close_the_bracket(true, false),
            "opened, then the connection died"
        );
        assert!(
            !reopen_to_close_the_bracket(true, true),
            "the held connection still answers"
        );
        assert!(
            !reopen_to_close_the_bracket(false, false),
            "nothing to close: never opened"
        );
        assert!(!reopen_to_close_the_bracket(false, true));
    }

    #[test]
    fn the_temp_spill_rides_the_harm_snapshot_and_is_not_recorded_twice() {
        let key = crate::source::PG_TEMP_BYTES_KEY;
        let snap = vec![("pg_temp_files".to_string(), 3), (key.to_string(), 7)];
        assert_eq!(job::temp_bytes_of(Some(&snap)), Some(7));
        assert_eq!(job::temp_bytes_of(Some(&snap[..1])), None, "another engine");
        assert_eq!(job::temp_bytes_of(None), None);
        assert_eq!(
            job::recorded_harm(snap),
            vec![("pg_temp_files".to_string(), 3)],
            "the spill already has its own summary field"
        );
    }

    #[test]
    fn pg_temp_bytes_delta_is_the_windows_growth_and_never_a_counter_reset() {
        const MB: i64 = 1024 * 1024;
        assert_eq!(
            pg_temp_bytes_delta(3 * MB, 7 * MB),
            4 * MB,
            "the credited spill is what the window ADDED, not the counter's absolute value"
        );
        assert!(
            pg_temp_bytes_warning("orders", pg_temp_bytes_delta(120 * MB, 150 * MB), false)
                .is_none(),
            "a 30 MB window must stay below the warn floor"
        );
        assert!(
            pg_temp_bytes_warning("orders", pg_temp_bytes_delta(0, 150 * MB), false).is_some(),
            "activation guard: the same 150 MB counter DOES warn when the window really \
             produced it — otherwise the assertion above passes on an inert threshold"
        );
        assert_eq!(
            pg_temp_bytes_delta(9 * MB, MB),
            0,
            "a counter reset mid-run must credit nothing, not a negative spill"
        );
    }

    #[test]
    fn synthetic_failed_summary_fields() {
        let err = test_anyhow!("connection refused");
        let summary = synthetic_failed_summary("my_export", &err);
        assert_eq!(summary.export_name, "my_export");
        assert_eq!(summary.status, "failed");
        assert_eq!(summary.total_rows, 0);
        assert_eq!(summary.files_produced, 0);
        assert_eq!(summary.bytes_written, 0);
        assert!(
            summary
                .error_message
                .as_ref()
                .unwrap()
                .contains("connection refused")
        );
    }

    #[test]
    fn synthetic_failed_summary_run_id_contains_export_name() {
        let err = test_anyhow!("boom");
        let summary = synthetic_failed_summary("orders", &err);
        assert!(
            summary.run_id.starts_with("orders_"),
            "run_id was: {}",
            summary.run_id
        );
    }

    #[test]
    fn synthetic_failed_summary_journal_is_empty() {
        let err = test_anyhow!("boom");
        let summary = synthetic_failed_summary("orders", &err);
        assert!(summary.journal.entries.is_empty());
    }

    #[test]
    fn synthetic_failed_summary_no_quality_or_reconcile_state() {
        let err = test_anyhow!("boom");
        let summary = synthetic_failed_summary("orders", &err);
        assert!(summary.quality_passed.is_none());
        assert!(summary.reconciled.is_none());
        assert!(summary.validated.is_none());
    }

    use crate::config::QualityConfig;
    use crate::config::SourceConfig;
    use crate::plan::{ChunkedPlan, ExtractionStrategy, ResolvedRunPlan};

    /// The no-settle warning names a date/time cursor in its pinned text, another cursor in the text of a late row, and stays silent under a set `settle`.
    #[test]
    fn a_date_time_cursor_without_settle_warns_in_pinned_text() {
        use crate::config::IncrementalCursorMode::{Coalesce, SingleColumn};
        use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, SettlePlan};
        use crate::types::{RivetType, SourceColumn, TimeUnit, TypeMapping};
        let col = |name: &str, native: &str, t: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, native, true), t)
        };
        let ts = RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let mappings = [
            col("id", "bigint", RivetType::Int64),
            col("updated_at", "timestamp without time zone", ts.clone()),
            col("created_at", "date", RivetType::Date),
        ];
        let with = |primary: &str, fallback: Option<&str>, mode, settle| {
            let mut plan = chunked_plan_with_quality(None);
            plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
                primary_column: primary.into(),
                fallback_column: fallback.map(Into::into),
                mode,
                settle,
            });
            unsettled_cursor_warning(&plan, Some(&mappings))
        };
        let expected = "export 'orders': incremental cursor `updated_at` is a timestamp without time zone column and `settle` is not set — a row committed late, or re-stamped with a value equal to or older than the stored cursor, is never exported (the filter is `cursor > last`). Add `settle: { after: <longer than your longest write transaction> }` to this export to hold rows back until they are older than that by the source clock";
        assert_eq!(
            with("updated_at", None, SingleColumn, None).as_deref(),
            Some(expected)
        );
        let id = "export 'orders': each run reads only `id` above the last one read before — a row that appears after a run with a lower `id` is never exported, and the run still exits 0 (a transaction that commits late, ids made out of order). Use `mode: cdc` when no row may be missed, or `mode: incremental` with `settle: { column: <the row's insert time>, after: <longer than your longest write transaction> }`";
        assert_eq!(with("id", None, SingleColumn, None).as_deref(), Some(id));
        let settle = Some(SettlePlan {
            column: None,
            after_secs: 2,
        });
        assert!(with("updated_at", None, SingleColumn, settle.clone()).is_none());
        assert!(with("id", None, SingleColumn, settle).is_none());
        let coalesce = with("updated_at", Some("created_at"), Coalesce, None).unwrap();
        assert!(coalesce.contains("cursor `coalesce(updated_at,created_at)` is a timestamp"));
        let late =
            |w: Option<String>| w.is_some_and(|w| w.contains("above the last one read before"));
        assert!(late(with("id", Some("created_at"), Coalesce, None)));
        assert!(late(with("updated_at", Some("id"), Coalesce, None)));
        assert!(late(with("id", Some("created_at"), SingleColumn, None)));
        assert!(unsettled_cursor_warning(&chunked_plan_with_quality(None), None).is_none());
    }

    /// A keyset read continued past the last key warns with the remedy of its engine; a whole re-read does not.
    #[test]
    fn a_continued_key_warns_of_late_rows() {
        use crate::config::SourceType;
        use crate::plan::KeysetPlan;
        let warned = |engine, incremental| {
            let mut plan = chunked_plan_with_quality(None);
            plan.source.source_type = engine;
            plan.strategy = ExtractionStrategy::Keyset(KeysetPlan {
                key_column: "_id".into(),
                chunk_size: 10,
                checkpoint: true,
                incremental,
                parallel: 1,
                key_rest: Vec::new(),
            });
            unsettled_cursor_warning(&plan, None)
        };
        let expected = "export 'orders': each run reads only `_id` above the last one read before — a row that appears after a run with a lower `_id` is never exported, and the run still exits 0 (a transaction that commits late, ids made out of order). Use `mode: cdc` (it needs a replica set) when no document may be missed, or remove `resume` to read the whole collection every run";
        assert_eq!(warned(SourceType::Mongo, true).as_deref(), Some(expected));
        assert!(warned(SourceType::Mongo, false).is_none());
        for engine in SourceType::ALL
            .into_iter()
            .filter(|e| *e != SourceType::Mongo)
        {
            let said = warned(engine, true).unwrap();
            assert!(said.contains("`mode: incremental` with `settle:"), "{said}");
            assert!(warned(engine, false).is_none());
        }
    }

    #[test]
    fn a_settle_column_that_is_not_temporal_fails_before_the_query_runs() {
        use crate::plan::{ExtractionStrategy, IncrementalCursorPlan, SettlePlan};
        use crate::types::{RivetType, TypeFidelity, TypeMapping};
        let mapping = |name: &str, native: &str, rivet_type: RivetType| TypeMapping {
            column_name: name.into(),
            source_native_type: native.into(),
            arrow_type: crate::types::rivet_type_to_arrow(&rivet_type),
            rivet_type,
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: Vec::new(),
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
        };
        let mappings = [
            mapping("id", "bigint", RivetType::Int64),
            mapping(
                "ts",
                "timestamptz",
                RivetType::Timestamp {
                    unit: crate::types::TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                },
            ),
            mapping("d", "date", RivetType::Date),
            mapping("v", "text", RivetType::String),
        ];
        let mut plan = chunked_plan_with_quality(None);
        let settled = |column: Option<&str>| {
            ExtractionStrategy::Incremental(IncrementalCursorPlan {
                primary_column: "id".into(),
                fallback_column: None,
                mode: crate::config::IncrementalCursorMode::SingleColumn,
                settle: Some(SettlePlan {
                    column: column.map(String::from),
                    after_secs: 60,
                }),
            })
        };
        plan.strategy = settled(Some("ts"));
        assert!(settle_columns_are_temporal(&plan, Some(&mappings)).is_ok());
        plan.strategy = settled(Some("d"));
        assert!(settle_columns_are_temporal(&plan, Some(&mappings)).is_ok());
        plan.strategy = settled(Some("v"));
        let err = settle_columns_are_temporal(&plan, Some(&mappings))
            .unwrap_err()
            .to_string();
        assert!(err.contains("settle column `v` is text"), "{err}");
        plan.strategy = settled(None);
        let err = settle_columns_are_temporal(&plan, Some(&mappings))
            .unwrap_err()
            .to_string();
        assert!(err.contains("settle column `id` is bigint"), "{err}");
        assert!(
            settle_columns_are_temporal(&plan, None).is_ok(),
            "no probe: the sink's own check is the backstop"
        );
        plan.strategy = settled(Some("absent"));
        assert!(settle_columns_are_temporal(&plan, Some(&mappings)).is_ok());

        plan.strategy = settled(Some("ts"));
        assert!(warn_then_check_settle(&plan, Some(&mappings)).is_ok());
        plan.strategy = settled(Some("v"));
        let err = warn_then_check_settle(&plan, Some(&mappings)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CONFIG_SETTLE_COLUMN_NOT_TEMPORAL", 1);
        assert!(
            err.to_string().contains("settle column `v` is text"),
            "{err}"
        );
    }

    fn chunked_plan_with_quality(quality: Option<QualityConfig>) -> ResolvedRunPlan {
        ResolvedRunPlan {
            base_query: "SELECT id FROM orders".into(),
            strategy: ExtractionStrategy::Chunked(ChunkedPlan {
                column: "id".into(),
                chunk_size: 100,
                chunk_count: None,
                parallel: 1,
                by_days: None,
                checkpoint: false,
                max_attempts: 3,
            }),
            quality,
            source: SourceConfig {
                url: Some("postgresql://nobody@127.0.0.1:9999/x".into()),
                ..test_plan().source
            },
            ..test_plan()
        }
    }

    #[test]
    fn a_finished_keyset_run_releases_its_anchor_and_the_ranges_of_its_own_source_only() {
        use crate::plan::{ExtractionStrategy, KeysetPlan};
        let chunked = chunked_plan_with_quality(None);
        let mut plan = chunked.clone();
        plan.strategy = ExtractionStrategy::Keyset(KeysetPlan {
            key_column: "id".into(),
            chunk_size: 10,
            checkpoint: true,
            incremental: false,
            parallel: 2,
            key_rest: Vec::new(),
        });
        let state = crate::state::StateStore::open_in_memory().unwrap();
        let (key, name) = (plan.progress_key(), plan.export_name.as_str());
        let one = [(None, None)];
        state.cursors().set_resume_run_id(&key, "run_1").unwrap();
        state
            .keyset_ranges()
            .persist_keyset_ranges(name, &key.source, "run_1", "id", &one)
            .unwrap();
        state
            .keyset_ranges()
            .persist_keyset_ranges(name, "another/source", "run_2", "id", &one)
            .unwrap();
        state
            .parts()
            .record_file(crate::state::FilePart {
                run_id: "run_1",
                export_name: name,
                file_name: "p0",
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: Some("1"),
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        let anchored = || {
            state
                .cursors()
                .get_resume_run_id(name, &key.source)
                .unwrap()
        };

        let claim = state.progress().claim(key.clone()).unwrap();
        let landed = Delivery::nothing_owed();
        let ended = |failed| job::RunOutcome {
            failed,
            data_complete: !failed,
            delivery: &landed,
        };

        job::finalize_keyset_anchor(&state, &claim, &plan, "run_1", &ended(true)).unwrap();
        assert_eq!(
            anchored().as_deref(),
            Some("run_1"),
            "a run that broke off keeps it"
        );
        job::finalize_keyset_anchor(&state, &claim, &chunked, "run_1", &ended(false)).unwrap();
        assert_eq!(anchored().as_deref(), Some("run_1"), "not a keyset finish");
        job::finalize_keyset_anchor(&state, &claim, &plan, "run_1", &ended(false)).unwrap();
        assert_eq!(anchored(), None);
        assert!(
            !state
                .keyset_ranges()
                .has_keyset_ranges(name, "run_1", None)
                .unwrap()
        );
        assert!(
            state
                .keyset_ranges()
                .has_keyset_ranges(name, "run_2", None)
                .unwrap(),
            "another source keeps its ranges"
        );
    }

    #[test]
    fn a_finished_run_is_stored_in_the_metrics() {
        let state = StateStore::open_in_memory().unwrap();
        let summary = RunSummary::stub_for_testing("run-rm", "orders");
        record_metrics(&state, &summary, &chunked_plan_with_quality(None)).unwrap();
        let stored = state.metrics().get_metrics(None, 10).unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].export_name, "orders");
    }

    #[test]
    fn build_metric_row_maps_every_summary_and_plan_field() {
        let mut summary = RunSummary::stub_for_testing("run-bmr", "orders");
        summary.duration_ms = 1234;
        summary.total_rows = 50_000;
        summary.peak_rss_mb = 142;
        summary.status = "success".into();
        summary.error_message = Some("export 'x': keyset could not read the 'id' value".into());
        summary.cursor_low = Some("1".into());
        summary.cursor_high = Some("18446744073709551615".into());
        summary.offending_value = Some("9223372036854775800".into());
        summary.server_context_json =
            Some(r#"{"engine":"mysql","max_execution_time_ms":"30000"}"#.into());
        summary.key_native_type = Some("bigint unsigned".into());
        summary.format = "parquet".into();
        summary.mode = "chunked".into();
        summary.files_produced = 7;
        summary.bytes_written = 4096;
        summary.bytes_read = 65536;
        summary.retries = 2;
        summary.validated = Some(true);
        summary.schema_changed = Some(false);
        summary.files_committed = 6;
        summary.reconciled = Some(true);
        summary.source_count = Some(49_999);
        summary.quality_passed = Some(true);
        summary.pg_temp_bytes_delta = Some(1_048_576);
        summary.batch_size = 32_000;
        summary.batch_size_memory_mb = Some(256);
        summary.skip_reason = Some("manual".into());
        summary.schema_fingerprint = Some("fp-abc".into());

        summary.journal.push_test_chunk_span(0, 640);

        let mut plan = chunked_plan_with_quality(None);
        plan.strategy = ExtractionStrategy::Chunked(ChunkedPlan {
            column: "id".into(),
            chunk_size: 100_000,
            chunk_count: None,
            parallel: 4,
            by_days: None,
            checkpoint: false,
            max_attempts: 3,
        });

        let crate::state::MetricRow {
            export_name,
            run_id,
            duration_ms,
            total_rows,
            peak_rss_mb,
            status,
            error_message,
            tuning_profile,
            format,
            mode,
            files_produced,
            bytes_written,
            bytes_read,
            retries,
            validated,
            schema_changed,
            files_committed,
            reconciled,
            source_count,
            quality_passed,
            pg_temp_bytes_delta,
            batch_size,
            batch_size_memory_mb,
            skip_reason,
            schema_fingerprint,
            chunk_size,
            parallel,
            source_type,
            destination_type,
            rivet_version,
            longest_chunk_ms,
            chunk_key,
            error_class,
            cursor_min,
            cursor_max,
            key_descriptor_json,
            offending_value,
            server_context_json,
        } = build_metric_row(&summary, &plan).unwrap();

        assert_eq!(export_name, "orders");
        assert_eq!(run_id, "run-bmr");
        assert_eq!(duration_ms, 1234);
        assert_eq!(total_rows, 50_000);
        assert_eq!(peak_rss_mb, Some(142));
        assert_eq!(status, "success");
        assert_eq!(
            error_message.as_deref(),
            Some("export 'x': keyset could not read the 'id' value")
        );
        assert_eq!(tuning_profile, None);
        assert_eq!(format.as_deref(), Some("parquet"));
        assert_eq!(mode.as_deref(), Some("chunked"));
        assert_eq!(files_produced, 7);
        assert_eq!(bytes_written, 4096);
        assert_eq!(bytes_read, 65536);
        assert_eq!(retries, 2);
        assert_eq!(validated, Some(true));
        assert_eq!(schema_changed, Some(false));
        assert_eq!(files_committed, 6);
        assert_eq!(reconciled, Some(true));
        assert_eq!(source_count, Some(49_999));
        assert_eq!(quality_passed, Some(true));
        assert_eq!(pg_temp_bytes_delta, Some(1_048_576));
        assert_eq!(batch_size, 32_000);
        assert_eq!(batch_size_memory_mb, Some(256));
        assert_eq!(skip_reason.as_deref(), Some("manual"));
        assert_eq!(schema_fingerprint.as_deref(), Some("fp-abc"));
        assert_eq!(chunk_size, Some(100_000));
        assert_eq!(parallel, Some(4));
        assert_eq!(source_type.as_deref(), Some("postgres"));
        assert_eq!(destination_type.as_deref(), Some("local"));
        assert_eq!(rivet_version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
        assert_eq!(longest_chunk_ms, Some(640));
        assert_eq!(longest_chunk_ms, summary.journal.longest_chunk_ms());
        assert_eq!(chunk_key.as_deref(), Some("id"));
        assert_eq!(
            error_class.as_deref(),
            Some("keyset_unreadable_key"),
            "error_class is DERIVED from error_message, not hardcoded"
        );
        assert_eq!(cursor_min.as_deref(), Some("1"));
        assert_eq!(cursor_max.as_deref(), Some("18446744073709551615"));
        let kd = key_descriptor_json.expect("chunked strategy carries a key descriptor");
        assert!(kd.contains("\"strategy\":\"chunked\""), "{kd}");
        assert!(kd.contains("\"key\":\"id\""), "{kd}");
        assert!(kd.contains("\"db_type\":\"bigint unsigned\""), "{kd}");
        assert!(kd.contains("\"unsigned\":true"), "{kd}");
        assert_eq!(offending_value.as_deref(), Some("9223372036854775800"));
        assert!(
            server_context_json
                .as_deref()
                .is_some_and(|s| s.contains("max_execution_time_ms")),
            "server_context flows from the summary: {server_context_json:?}"
        );
    }

    #[test]
    fn build_metric_row_non_chunked_has_no_chunk_dims() {
        let mut plan = chunked_plan_with_quality(None);
        plan.strategy = ExtractionStrategy::Snapshot;
        let summary = RunSummary::stub_for_testing("run-snap", "orders");

        let row = build_metric_row(&summary, &plan).unwrap();

        assert!(row.chunk_size.is_none(), "snapshot has no chunk_size");
        assert!(row.parallel.is_none(), "snapshot has no parallel");
        assert_eq!(row.source_type.as_deref(), Some("postgres"));
        assert_eq!(row.destination_type.as_deref(), Some("local"));
    }

    #[test]
    fn classify_error_message_maps_the_field_run_failure_classes() {
        assert_eq!(
            classify_error_message(
                "export 'aa_import_advcake': keyset could not read the 'id' value from the last row of page 0"
            ),
            Some("keyset_unreadable_key")
        );
        assert_eq!(
            classify_error_message(
                "MySqlError { ERROR 3024 (HY000): maximum statement execution time exceeded }"
            ),
            Some("statement_timeout")
        );
        assert_eq!(
            classify_error_message(
                "export 'aa_payouts_version': parallel checkpoint worker errors:\nchunk 3: MySqlError { ERROR 3024 (HY000): maximum statement execution time exceeded }"
            ),
            Some("parallel_checkpoint"),
            "the 3024-embedding wrapper must not be mis-bucketed as a bare statement_timeout"
        );
        assert_eq!(
            classify_error_message(
                "MySqlError { ERROR 1146 (42S02): Table 'rivet.ext_x' doesn't exist }"
            ),
            Some("relation_not_found")
        );
        assert_eq!(
            classify_error_message("Lock wait timeout exceeded; try restarting transaction"),
            Some("lock_timeout"),
            "a lock-wait embeds 'timeout' — must not fall through to statement_timeout"
        );
        assert_eq!(
            classify_error_message("Deadlock found when trying to get lock"),
            Some("deadlock")
        );
        assert_eq!(
            classify_error_message("Connection reset by peer"),
            Some("connection")
        );
        assert_eq!(
            classify_error_message("SELECT command denied to user 'rivet'@'%' for table 't'"),
            Some("privilege")
        );
        assert_eq!(
            classify_error_message("No space left on device"),
            Some("disk_full")
        );
        assert_eq!(
            classify_error_message("ERROR 3024 (HY000): Query execution was interrupted"),
            Some("statement_timeout")
        );
        assert_eq!(
            classify_error_message("Table 'rivet.orders_3024' doesn't exist"),
            Some("relation_not_found"),
            "a table named after a code is not that code"
        );
        assert_eq!(
            classify_error_message("some entirely novel failure with no known signature"),
            None
        );
    }

    #[test]
    fn harm_deltas_subtracts_matched_counters() {
        let before = vec![
            ("pg_tup_returned".to_string(), 100),
            ("pg_blks_read".to_string(), 5),
        ];
        let after = vec![
            ("pg_tup_returned".to_string(), 150),
            ("pg_blks_read".to_string(), 9),
        ];
        let mut got = harm_deltas(&before, &after);
        got.sort();
        assert_eq!(
            got,
            vec![
                ("pg_blks_read".to_string(), 4),
                ("pg_tup_returned".to_string(), 50)
            ]
        );
    }

    #[test]
    fn harm_deltas_floors_counter_reset_at_zero() {
        let before = vec![("pg_tup_returned".to_string(), 1_000)];
        let after = vec![("pg_tup_returned".to_string(), 40)];
        assert_eq!(
            harm_deltas(&before, &after),
            vec![("pg_tup_returned".to_string(), 0)]
        );
    }

    #[test]
    fn harm_deltas_intersects_counter_names() {
        let before = vec![("shared".to_string(), 10), ("only_before".to_string(), 1)];
        let after = vec![("shared".to_string(), 25), ("only_after".to_string(), 7)];
        assert_eq!(
            harm_deltas(&before, &after),
            vec![("shared".to_string(), 15)]
        );
    }

    /// The run's plan refuses a Lossy column only under --strict.
    #[test]
    fn plan_open_columns_refuses_only_under_strict() {
        use crate::plan::test_support::test_plan;
        use crate::types::{RivetType, SourceColumn, TypeFidelity, TypeMapping};
        let lossy = || {
            let mut m = TypeMapping::from_source(
                &SourceColumn::simple("ts", "timestamp(9)", true),
                RivetType::String,
            );
            m.fidelity = TypeFidelity::Lossy;
            Some(vec![m])
        };
        let plan = test_plan();
        let mut open = lossy();
        assert!(plan_open_columns(&plan, &mut open, false, None).is_ok());
        assert_eq!(open.as_ref().map(Vec::len), Some(1), "warn keeps the plan");
        let err = plan_open_columns(&plan, &mut lossy(), true, None).unwrap_err();
        assert!(format!("{err:#}").contains("ts"), "{err:#}");
        assert!(plan_open_columns(&plan, &mut None, false, None).is_ok());
        let err = plan_open_columns(&plan, &mut None, true, None).unwrap_err();
        assert!(
            format!("{err:#}").contains("could not be resolved"),
            "{err:#}"
        );
    }

    /// A run whose open could not connect hands the cause on once.
    #[test]
    fn an_open_that_could_not_connect_says_why_once() {
        let source = crate::plan::test_support::test_plan().source;
        let mut meta = MetaConn::open(test_sessions(), &source);
        let said = [meta.open_failure(), meta.open_failure()].map(|cause| cause.is_some());
        assert_eq!(said, [true, false], "the test engine opens no connection");
    }

    /// The open probe of a run that could not connect returns the cause of it.
    #[test]
    fn the_open_probe_without_a_connection_returns_the_cause() {
        let plan = crate::plan::test_support::test_plan();
        let state = StateStore::open_in_memory().unwrap();
        let mut summary = RunSummary::stub_for_testing("run-open", "orders");
        let mut meta = MetaConn::open(test_sessions(), &plan.source);
        let refused = test_sessions().open(&plan.source).map(drop).unwrap_err();
        let cause = capture_open_forensics(&plan, &state, &mut summary, false, &mut meta);
        assert_eq!(
            cause.map(|e| format!("{e:#}")),
            Some(format!("{refused:#}"))
        );
    }

    /// Strict with no resolved column types stops with the cause the probe met, not a type verdict.
    #[test]
    fn strict_with_unresolved_types_stops_with_the_cause_the_probe_met() {
        let plan = crate::plan::test_support::test_plan();
        let cause = crate::error::coded(
            crate::error::codes::SOURCE_QUERY_FAILED,
            "password rejected",
        );
        let err = plan_open_columns(&plan, &mut None, true, Some(cause)).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
        let cause = crate::error::coded(crate::error::codes::SOURCE_QUERY_FAILED, "unused");
        assert!(plan_open_columns(&plan, &mut None, false, Some(cause)).is_ok());
    }

    /// An override key that differs from its column in case alone stops the plan before any read; the exact key and a key of no column pass.
    #[test]
    fn plan_open_columns_refuses_an_override_key_in_another_case() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let open = |key: &str| {
            let mut plan = crate::plan::test_support::test_plan();
            plan.column_overrides = [(key.to_string(), RivetType::Int64)].into_iter().collect();
            let column = SourceColumn::simple("amount", "bigint", true);
            let mut columns = Some(vec![TypeMapping::from_source(&column, RivetType::Int64)]);
            plan_open_columns(&plan, &mut columns, false, None)
        };
        let err = open("Amount").unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CONFIG_COLUMN_OVERRIDE_CASE")
        );
        for passes in ["amount", "nope"] {
            assert!(open(passes).is_ok(), "{passes}");
        }
    }

    /// A column the export's format cannot write stops the plan before any read, under warn and strict alike.
    #[test]
    fn plan_open_columns_refuses_a_column_the_format_cannot_write() {
        use crate::config::FormatType;
        use crate::plan::test_support::test_plan;
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let wide = || {
            Some(vec![TypeMapping::from_source(
                &SourceColumn::simple("n", "text[][]", true),
                RivetType::List {
                    inner: Box::new(RivetType::List {
                        inner: Box::new(RivetType::String),
                    }),
                },
            )])
        };
        let mut csv = test_plan();
        csv.format = FormatType::Csv;
        let parquet = test_plan();
        for strict in [false, true] {
            let err = plan_open_columns(&csv, &mut wide(), strict, None).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED")
            );
            assert!(plan_open_columns(&parquet, &mut wide(), strict, None).is_ok());
        }
    }

    /// A source that answers the run's metadata probes from a script.
    fn scripted(
        count: std::result::Result<Option<String>, String>,
        mappings: Vec<crate::types::TypeMapping>,
    ) -> crate::source::catalog::scripted::ScriptedSource {
        use crate::source::catalog::scripted::*;
        ScriptedSource::over(
            ScriptedCatalog::default()
                .mapping(mappings)
                .key_with(|table| Ok(Some(vec![format!("pk_of_{table}")]))),
        )
        .exports_nothing()
        .scalar_with(move |_| count.clone().map_err(|e| test_anyhow!("{e}")))
        .context(r#"{"engine":"scripted"}"#)
    }

    /// A source config whose port refuses every connection.
    fn unreachable_source() -> SourceConfig {
        let mut source = chunked_plan_with_quality(None).source;
        source.url = Some("postgresql://nobody@127.0.0.1:1/x".into());
        source
    }

    /// The run's metadata connection, already holding `src`.
    fn meta_holding(
        cfg: &SourceConfig,
        src: crate::source::catalog::scripted::ScriptedSource,
    ) -> MetaConn<'_> {
        MetaConn {
            sessions: test_sessions(),
            cfg,
            src: Some(Box::new(src)),
            failed: None,
        }
    }

    /// The rows are read over the held connection, which comes back unless it cannot be used again.
    #[test]
    fn the_rows_are_read_over_the_held_connection() {
        let cfg = unreachable_source();
        for renews in [true, false] {
            let mut src = crate::source::catalog::scripted::ScriptedSource::default();
            src.renew = Box::new(move |_| renews);
            let mut meta = meta_holding(&cfg, src);
            let reader = meta.lend_to_read().unwrap();
            assert!(meta.get().is_none(), "one connection, lent");
            assert!(meta.lend_to_read().is_err(), "nothing listens for another");
            meta.take_back(reader);
            assert_eq!(meta.get().is_some(), renews);
        }
    }

    /// A connection opened while the rows were read is kept over the one that comes back.
    #[test]
    fn a_connection_opened_meanwhile_is_kept() {
        let cfg = unreachable_source();
        let named =
            |n: &str| crate::source::catalog::scripted::ScriptedSource::default().context(n);
        let mut meta = meta_holding(&cfg, named("opened"));
        meta.take_back(Box::new(named("lent")));
        let context = meta.get().and_then(|s| s.server_context());
        assert_eq!(context.as_deref(), Some("opened"));
    }

    /// Every signature phrase names its class on its own, in any letter case.
    #[test]
    fn each_error_signature_alone_names_its_class() {
        for (phrase, class) in [
            ("keyset could not read", "keyset_unreadable_key"),
            ("could not read the key value", "keyset_unreadable_key"),
            ("parallel checkpoint worker", "parallel_checkpoint"),
            ("deadlock", "deadlock"),
            ("lock wait timeout", "lock_timeout"),
            ("could not obtain lock", "lock_timeout"),
            ("maximum statement execution time", "statement_timeout"),
            ("statement timeout", "statement_timeout"),
            ("schema drift", "schema_drift"),
            ("schema changed", "schema_drift"),
            ("on_schema_drift", "schema_drift"),
            ("doesn't exist", "relation_not_found"),
            ("does not exist", "relation_not_found"),
            ("no such table", "relation_not_found"),
            ("invalid object name", "relation_not_found"),
            ("unknown table", "relation_not_found"),
            ("permission denied", "privilege"),
            ("command denied", "privilege"),
            ("privilege", "privilege"),
            ("view server state", "privilege"),
            ("access denied", "source_auth"),
            ("authentication failed", "source_auth"),
            ("password authentication", "source_auth"),
            ("connection reset", "connection"),
            ("connection refused", "connection"),
            ("connection closed", "connection"),
            ("broken pipe", "connection"),
            ("server has gone away", "connection"),
            ("connection timed out", "connection"),
            ("certificate", "tls"),
            ("tls handshake", "tls"),
            ("ssl error", "tls"),
            ("no space left", "disk_full"),
            ("disk full", "disk_full"),
            ("quota exceeded", "disk_full"),
            ("out of memory", "out_of_memory"),
            ("cannot allocate memory", "out_of_memory"),
        ] {
            let message = format!("export 'e': {} (page 7)", phrase.to_uppercase());
            assert_eq!(classify_error_message(&message), Some(class), "{phrase}");
        }
    }

    /// Each keyed strategy is named with the column it pages by.
    #[test]
    fn the_key_descriptor_names_the_column_each_strategy_pages_by() {
        use crate::config::IncrementalCursorMode;
        use crate::plan::IncrementalCursorPlan;
        let mut plan = chunked_plan_with_quality(None);
        assert_eq!(strategy_key_column(&plan), Some(("chunked", "id")));
        plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "order_no".into(),
            chunk_size: 10,
            checkpoint: false,
            incremental: false,
            parallel: 1,
            key_rest: Vec::new(),
        });
        assert_eq!(strategy_key_column(&plan), Some(("keyset", "order_no")));
        plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        assert_eq!(
            strategy_key_column(&plan),
            Some(("incremental", "updated_at"))
        );
        let described: serde_json::Value =
            serde_json::from_str(&key_descriptor_json(&plan, None).unwrap()).unwrap();
        assert_eq!(
            described,
            serde_json::json!({ "strategy": "incremental", "key": "updated_at" })
        );
        plan.strategy = ExtractionStrategy::Snapshot;
        assert_eq!(strategy_key_column(&plan), None);
        assert_eq!(key_descriptor_json(&plan, Some("bigint")), None);
    }

    /// A keyset run's metric row carries its page size and its fan-out.
    #[test]
    fn a_keyset_runs_metric_row_carries_its_page_size_and_its_fan_out() {
        let keyset = |parallel| {
            let mut plan = chunked_plan_with_quality(None);
            plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
                key_column: "order_no".into(),
                chunk_size: 250,
                checkpoint: false,
                incremental: false,
                parallel,
                key_rest: Vec::new(),
            });
            build_metric_row(&RunSummary::stub_for_testing("run-keyset", "orders"), &plan).unwrap()
        };
        let row = keyset(4);
        assert_eq!((row.chunk_size, row.parallel), (Some(250), Some(4)));
        assert_eq!(row.chunk_key.as_deref(), Some("order_no"));
        assert_eq!(keyset(0).parallel, Some(1), "one reader is one worker");
    }

    /// Deltas that carry both engines' spill counters are summed and named for both.
    #[test]
    fn a_mixed_spill_is_summed_and_named_for_both_counters() {
        let both = [
            ("mysql_created_tmp_disk_tables".to_string(), 40_i64),
            ("pg_temp_files".to_string(), 2_i64),
        ];
        let spill = spill_total(&both);
        assert_eq!(spill.total, 42);
        assert_eq!(spill.unit, "disk spills (tmp-disk tables + temp files)");
    }

    /// Closing the bracket credits the temp spill to the summary and records every other counter's growth.
    #[test]
    fn closing_the_harm_bracket_records_the_windows_growth_and_credits_the_temp_spill() {
        let snapshot = |files: i64, returned: i64, temp_bytes: i64| {
            vec![
                ("pg_temp_files".to_string(), files),
                ("pg_tup_returned".to_string(), returned),
                (crate::source::PG_TEMP_BYTES_KEY.to_string(), temp_bytes),
            ]
        };
        let state = StateStore::open_in_memory().unwrap();
        let mut summary = RunSummary::stub_for_testing("run-harm", "orders");
        let bracket = HarmBracket {
            harm: Some(snapshot(3, 100, 1000)),
        };
        let deltas = bracket.close_with(Some(snapshot(5, 150, 4000)), &state, &mut summary);
        let grew = vec![
            ("pg_temp_files".to_string(), 2),
            ("pg_tup_returned".to_string(), 50),
        ];
        assert_eq!(deltas, grew);
        assert_eq!(summary.pg_temp_bytes_delta, Some(3000));
        assert_eq!(state.metrics().harm_rows_for_test("run-harm"), grew);

        for (before, after) in [
            (None, Some(snapshot(5, 150, 4000))),
            (Some(snapshot(3, 100, 1000)), None),
        ] {
            let mut summary = RunSummary::stub_for_testing("run-half", "orders");
            let deltas = HarmBracket { harm: before }.close_with(after, &state, &mut summary);
            assert_eq!(deltas, Vec::new());
            assert_eq!(summary.pg_temp_bytes_delta, None);
            assert_eq!(state.metrics().harm_rows_for_test("run-half"), Vec::new());
        }
    }

    /// The bracket closes on the counters its own connection answers, and on none when the window has no connection.
    #[test]
    fn a_harm_bracket_closes_on_the_connection_it_is_given() {
        let state = StateStore::open_in_memory().unwrap();
        let counted = |n: i64| vec![("pg_tup_returned".to_string(), n)];
        let opened = || HarmBracket {
            harm: Some(counted(100)),
        };
        let source = || scripted(Ok(None), vec![]).harm_with(move || Some(counted(150)));
        let mut summary = RunSummary::stub_for_testing("run-close", "orders");

        let mut src = source();
        let deltas = opened().close_on(Some(&mut src), &state, &mut summary);
        assert_eq!(deltas, counted(50));
        assert_eq!(opened().close_on(None, &state, &mut summary), Vec::new());

        let cfg = unreachable_source();
        let mut meta = meta_holding(&cfg, source());
        let deltas = opened().close_on_meta(&mut meta, &state, &mut summary);
        assert_eq!(deltas, counted(50));
    }

    /// The open probe records the key column's own native type, the server context, the mappings.
    #[test]
    fn the_open_probe_records_the_key_columns_own_native_type() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let mapping = |name: &str, native: &str, rivet_type: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, native, false), rivet_type)
        };
        let probed = |want_key: bool| {
            let mut plan = chunked_plan_with_quality(None);
            plan.source = unreachable_source();
            plan.source_table = Some("public.orders".into());
            let scripted = scripted(
                Ok(None),
                vec![
                    mapping("payload", "text", RivetType::String),
                    mapping("id", "bigint unsigned", RivetType::Int64),
                ],
            );
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::stub_for_testing("run-open", "orders");
            let mut meta = meta_holding(&plan.source, scripted);
            capture_open_forensics(&plan, &state, &mut summary, want_key, &mut meta);
            let stored: Vec<String> = state
                .schemas()
                .get_stored_schema("orders")
                .unwrap()
                .unwrap_or_default()
                .into_iter()
                .map(|c| c.name)
                .collect();
            (summary, stored)
        };
        let (summary, stored) = probed(true);
        assert_eq!(summary.key_native_type.as_deref(), Some("bigint unsigned"));
        assert_eq!(
            summary.server_context_json.as_deref(),
            Some(r#"{"engine":"scripted"}"#)
        );
        assert_eq!(summary.open_mappings.as_ref().map(Vec::len), Some(2));
        assert_eq!(
            summary.open_primary_key,
            Some(vec!["pk_of_public.orders".to_string()])
        );
        assert_eq!(stored, ["payload", "id"]);
        assert_eq!(probed(false).0.open_primary_key, None);
    }

    fn finer_source() -> crate::source::catalog::scripted::ScriptedSource {
        use crate::source::catalog::scripted::*;
        ScriptedSource::over(
            ScriptedCatalog::default()
                .finer_columns(&["BY_CATALOG"])
                .finer_in_query(&["BY_QUERY"]),
        )
        .exports_nothing()
    }

    /// The open probe reads the sub-microsecond columns from the catalog for a table export and from the query's description for a query export, only when the load wants the key.
    #[test]
    fn the_open_probe_reads_the_finer_columns_of_a_table_and_of_a_query() {
        let finer = |source_table: Option<&str>, want_key: bool| {
            let mut plan = chunked_plan_with_quality(None);
            plan.source = unreachable_source();
            plan.source_table = source_table.map(str::to_string);
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::stub_for_testing("run-open", "orders");
            let mut meta = MetaConn {
                sessions: test_sessions(),
                cfg: &plan.source,
                src: Some(Box::new(finer_source())),
                failed: None,
            };
            capture_open_forensics(&plan, &state, &mut summary, want_key, &mut meta);
            summary.open_finer_than_microsecond
        };
        assert_eq!(finer(Some("public.orders"), true), ["BY_CATALOG"]);
        assert_eq!(finer(None, true), ["BY_QUERY"]);
        assert_eq!(finer(None, false), Vec::<String>::new());
        assert_eq!(finer(Some("public.orders"), false), Vec::<String>::new());
    }

    /// The count is read on the held connection and compared with the committed parts' rows.
    #[test]
    fn the_reconcile_count_is_read_on_the_held_connection_and_compared_with_what_was_committed() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let source = unreachable_source();
        let reconciled = |export: &str,
                          count: std::result::Result<Option<&str>, &str>,
                          part_rows: &[i64],
                          total_rows: i64| {
            let mut plan = chunked_plan_with_quality(None);
            plan.export_name = export.into();
            let mut summary = RunSummary::stub_for_testing("run-reconcile", export);
            summary.total_rows = total_rows;
            for (i, rows) in part_rows.iter().enumerate() {
                summary.manifest_parts.push(crate::manifest::ManifestPart {
                    part_id: u32::try_from(i).unwrap(),
                    path: format!("part-{i}.parquet"),
                    rows: *rows,
                    size_bytes: 1,
                    content_fingerprint: String::new(),
                    content_md5: String::new(),
                    status: crate::manifest::PartStatus::Committed,
                });
            }
            let scripted = scripted(
                count.map(|v| v.map(str::to_string)).map_err(str::to_string),
                Vec::new(),
            );
            let mut meta = meta_holding(&source, scripted);
            let why = reconcile_source_count(&plan, &mut summary, &mut meta);
            (why, summary.source_count, summary.reconciled)
        };
        let mismatch_warnings = |export: &str| {
            captured_warnings_mentioning(&format!("reconcile MISMATCH for '{export}'"))
        };

        assert_eq!(
            reconciled("rec_resumed", Ok(Some("2500")), &[2000, 500], 500),
            (None, Some(2500), Some(true)),
            "a resumed run is compared by every committed part, not by the rows it re-ran"
        );
        assert_eq!(mismatch_warnings("rec_resumed"), Vec::<String>::new());
        assert_eq!(
            reconciled("rec_no_parts", Ok(Some("7")), &[], 7),
            (None, Some(7), Some(true)),
            "with no part recorded the run's own row count is what is compared"
        );
        assert_eq!(
            reconciled("rec_short", Ok(Some("2499")), &[2000, 500], 500),
            (None, Some(2499), Some(false))
        );
        let said = mismatch_warnings("rec_short");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].ends_with("committed 2500 rows, source has 2499"),
            "{said:?}"
        );

        assert_eq!(
            reconciled("rec_null", Ok(None), &[5], 5),
            (
                Some("source reconcile COUNT(*) returned NULL".to_string()),
                None,
                None
            )
        );
        assert_eq!(
            reconciled("rec_text", Ok(Some("n/a")), &[5], 5),
            (
                Some("source reconcile count 'n/a' is not an integer".to_string()),
                None,
                None
            )
        );
        let (why, counted, verdict) = reconciled("rec_dropped", Err("connection reset"), &[5], 5);
        assert!(
            why.as_deref()
                .is_some_and(|w| w.starts_with("could not connect to the source to reconcile: ")),
            "a count that failed on the held connection is asked again on a fresh one: {why:?}"
        );
        assert_eq!((counted, verdict), (None, None));
    }

    /// A count that differs, or could not be taken, records the run failed and writes no `_SUCCESS`; a matching one leaves it a success.
    #[test]
    fn a_run_that_does_not_pass_reconcile_is_recorded_failed() {
        let judged = |count: std::result::Result<Option<&str>, &str>| {
            let dir = tempfile::tempdir().unwrap();
            let mut plan = chunked_plan_with_quality(None);
            plan.destination.path = Some(dir.path().display().to_string());
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::new(&plan);
            summary.status = "success".into();
            summary.total_rows = 5;
            let source = unreachable_source();
            let held = scripted(
                count.map(|v| v.map(str::to_string)).map_err(str::to_string),
                Vec::new(),
            );
            let mut meta = meta_holding(&source, held);
            let gate = judge_reconcile(&plan, &mut summary, &mut meta, "export");
            summary.total_rows = 0;
            finalize_manifest(&plan, "e", &state, &summary, "export");
            (
                gate.is_ok(),
                summary.status,
                summary.error_message.is_some(),
                dir.path().join("_SUCCESS").exists(),
            )
        };
        let failed = (false, "failed".to_string(), true, false);
        assert_eq!(judged(Ok(Some("5"))), (true, "success".into(), false, true));
        assert_eq!(judged(Ok(Some("4"))), failed);
        assert_eq!(judged(Ok(None)), failed);
        assert_eq!(judged(Err("connection reset")), failed);
    }

    #[test]
    fn a_rejected_plan_a_manifest_gap_and_an_unverified_reconcile_carry_their_codes() {
        let err = plan_rejection_error("orders", &["[rule] bad".to_string()]).unwrap();
        crate::error::assert_coded(&err, "RIVET_PLAN_REJECTED", 1);
        assert!(plan_rejection_error("orders", &[]).is_none());

        let gap = Delivery::NotDelivered {
            why: "the manifest write FAILED, so the prefix has 2 durable part(s)".into(),
        };
        let err = resolve_final_result(false, Ok(()), &gap, [Ok(()), Ok(()), Ok(())]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);

        let summary = RunSummary {
            export_name: "orders".into(),
            ..Default::default()
        };
        let err = reconcile_run_gate(&summary, Some("source count query failed")).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_RUN_RECONCILE_UNVERIFIED", 1);
    }

    /// A delivery that only lacks its marker keeps the reason and its status; a manifest gap fails the run.
    #[test]
    fn a_missing_marker_is_recorded_without_failing_the_delivery() {
        use crate::pipeline::manifest_writer::{Delivery, Marker, unmarked_record};
        let recorded = |gap: Option<&str>, marker: Marker| {
            let mut summary = job::RunSummary::stub_for_testing("r1", "orders");
            summary.status = "success".into();
            job::record_what_the_prefix_lacks(&mut summary, gap, &Delivery::Delivered { marker });
            (summary.status, summary.error_message)
        };
        let missing = || Marker::Missing("denied".into());
        let note = Some(unmarked_record("denied"));
        assert_eq!(recorded(None, missing()), ("success".into(), note));
        assert_eq!(recorded(None, Marker::Written), ("success".into(), None));
        assert_eq!(
            recorded(Some("no manifest"), Marker::Written),
            (
                "failed".into(),
                Some("[RIVET_DEST_MANIFEST_NOT_WRITTEN] no manifest".into())
            )
        );
    }

    /// A manifest gap fails the run and carries its reason.
    #[test]
    fn a_manifest_gap_fails_the_run_with_its_reason() {
        let mut summary = RunSummary::default();
        fail_for_manifest_gap(&mut summary, "manifest gap: part 3 missing");
        assert_eq!(summary.status, "failed");
        assert_eq!(
            summary.error_message.as_deref(),
            Some("[RIVET_DEST_MANIFEST_NOT_WRITTEN] manifest gap: part 3 missing")
        );
    }

    /// One WARN per nulled column, each naming the column and its count.
    #[test]
    fn a_run_that_nulled_cells_warns_once_per_column_with_its_count() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        warn_nulled_cells(
            SourceType::Mysql,
            &[("nulled_cells_a".into(), 3), ("nulled_cells_b".into(), 1)],
        );
        assert_eq!(
            captured_warnings_mentioning("nulled_cells_a"),
            ["column `nulled_cells_a`: 3 MySQL zero or partial date value(s) written as NULL"]
        );
        assert_eq!(
            captured_warnings_mentioning("nulled_cells_b"),
            ["column `nulled_cells_b`: 1 MySQL zero or partial date value(s) written as NULL"]
        );
    }
}

#[cfg(test)]
mod harm_bracket_tests {
    use crate::config::{MongoConfig, SourceType, TlsConfig};
    use crate::pipeline::run::{HarmWindow, RunHarmBracket};
    use crate::source::cdc::ReadableColumns;
    use crate::source::cdc::{CdcConfig, ChangeStream, DrainMode, PeekBound};
    use crate::source::engine_interface::{
        CdcAnchor, ColumnGrants, EngineInterface, Engines, ReadsNothing, UnresolvedCapture,
    };
    use crate::source::preflight::{ExportProbe, ProbedSource};
    use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::atomic::{AtomicI64, Ordering};

    static TEMP_FILES: AtomicI64 = AtomicI64::new(0);
    const NOTHING: ReadsNothing = ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres));

    /// A PostgreSQL engine whose every connect reports 500 more temp files than the one before.
    struct Spilling;

    impl EngineInterface for Spilling {
        fn source_type(&self) -> SourceType {
            SourceType::Postgres
        }

        fn types(&self) -> &dyn crate::types::EngineTypes {
            &crate::types::UnreadTypes(SourceType::Postgres)
        }

        fn init(&self) -> crate::source::init::InitEngine {
            NOTHING.init()
        }

        fn connect(
            &self,
            _url: &str,
            _tls: Option<&TlsConfig>,
            _mongo: Option<&MongoConfig>,
        ) -> crate::error::Result<Box<dyn crate::source::Source>> {
            let files = TEMP_FILES.fetch_add(500, Ordering::SeqCst);
            Ok(Box::new(
                crate::source::catalog::scripted::ScriptedSource::default()
                    .harm_with(move || Some(vec![("pg_temp_files".to_string(), files)])),
            ))
        }

        fn columns_from_grants_boundary(&self) -> &'static str {
            NOTHING.columns_from_grants_boundary()
        }

        fn resolve_column_grants(
            &self,
            url: &str,
            tls: Option<&TlsConfig>,
            tables: &[String],
            declared: &HashMap<String, Vec<String>>,
            capture_instance: Option<&str>,
        ) -> crate::error::Result<ColumnGrants> {
            NOTHING.resolve_column_grants(url, tls, tables, declared, capture_instance)
        }

        fn column_denied_by_server(&self, err: &anyhow::Error) -> Option<String> {
            NOTHING.column_denied_by_server(err)
        }

        fn refuse_unmet_cdc_prerequisites(
            &self,
            url: &str,
            tls: Option<&TlsConfig>,
            tables: &[String],
            drain: DrainMode,
            capture_instance: Option<&str>,
            columns_from_grants: bool,
        ) -> crate::error::Result<()> {
            NOTHING.refuse_unmet_cdc_prerequisites(
                url,
                tls,
                tables,
                drain,
                capture_instance,
                columns_from_grants,
            )
        }

        fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> crate::error::Result<()> {
            NOTHING.ensure_cdc_anchor(anchor)
        }

        fn refuse_a_lost_cdc_position(&self, at: &CdcAnchor<'_>) -> crate::error::Result<()> {
            NOTHING.refuse_a_lost_cdc_position(at)
        }

        fn logged_alters(
            &self,
            at: &CdcAnchor<'_>,
            table: crate::sql::TableName<'_>,
        ) -> crate::error::Result<Vec<crate::source::catalog::ColumnAlter>> {
            NOTHING.logged_alters(at, table)
        }

        fn refuse_a_removed_cdc_table(&self, at: &CdcAnchor<'_>) -> crate::error::Result<()> {
            NOTHING.refuse_a_removed_cdc_table(at)
        }

        fn cdc_cell_rules(&self) -> &'static crate::source::cdc::value::CellRules {
            NOTHING.cdc_cell_rules()
        }

        fn open_change_stream(
            &self,
            url: &str,
            cfg: &CdcConfig,
            peek: PeekBound,
        ) -> crate::error::Result<Box<dyn ChangeStream>> {
            NOTHING.open_change_stream(url, cfg, peek)
        }

        fn refuse_unloadable_checkpoint_keys(
            &self,
            checkpoint: Option<&str>,
            config_dir: &Path,
            collection: &str,
        ) -> crate::error::Result<()> {
            NOTHING.refuse_unloadable_checkpoint_keys(checkpoint, config_dir, collection)
        }

        fn cdc_baseline_reads(
            &self,
            url: &str,
            tls: Option<&TlsConfig>,
            export: &str,
            tables: &[String],
            capture_instance: Option<&str>,
        ) -> crate::error::Result<HashMap<String, String>> {
            NOTHING.cdc_baseline_reads(url, tls, export, tables, capture_instance)
        }

        fn cdc_slots(&self) -> Option<&'static dyn crate::source::engine_interface::CdcSlots> {
            NOTHING.cdc_slots()
        }

        fn cdc_keyed_tables(
            &self,
            config: &crate::config::Config,
            export: &crate::config::ExportConfig,
        ) -> Vec<String> {
            NOTHING.cdc_keyed_tables(config, export)
        }

        fn recorded_cdc_key_types(
            &self,
            checkpoint: Option<&Path>,
            keyed: &[String],
        ) -> crate::error::Result<Box<dyn crate::source::engine_interface::RecordedKeyTypes>>
        {
            NOTHING.recorded_cdc_key_types(checkpoint, keyed)
        }

        fn collection_incarnation(
            &self,
            url: &str,
            tls: Option<&TlsConfig>,
            collection: &str,
        ) -> crate::error::Result<Option<String>> {
            NOTHING.collection_incarnation(url, tls, collection)
        }

        fn split_key_ranges(
            &self,
            url: &str,
            source: &crate::config::SourceConfig,
            collection: &str,
            incarnation: Option<&str>,
            parallel: usize,
        ) -> crate::error::Result<Vec<Box<dyn crate::source::engine_interface::KeyRange>>> {
            NOTHING.split_key_ranges(url, source, collection, incarnation, parallel)
        }

        fn open_export_probe<'a>(
            &self,
            source: ProbedSource<'a>,
        ) -> crate::error::Result<Box<dyn ExportProbe + 'a>> {
            NOTHING.open_export_probe(source)
        }

        fn refuse_uncapturable_cdc_tables(
            &self,
            url: &str,
            tls: Option<&TlsConfig>,
            tables: &[String],
        ) -> crate::error::Result<()> {
            NOTHING.refuse_uncapturable_cdc_tables(url, tls, tables)
        }

        fn readable_columns(
            &self,
            url: &str,
            tls: Option<&TlsConfig>,
            tables: &[String],
        ) -> crate::error::Result<HashMap<String, ReadableColumns>> {
            NOTHING.readable_columns(url, tls, tables)
        }

        fn capture_instance_relation(
            &self,
            url: &str,
            tls: Option<&TlsConfig>,
            capture_instance: &str,
        ) -> Option<std::result::Result<String, UnresolvedCapture>> {
            NOTHING.capture_instance_relation(url, tls, capture_instance)
        }
    }

    /// The bracket reads the source before and after the window and WARNs the spills between them.
    #[test]
    fn closing_the_bracket_warns_the_spills_of_its_window() {
        install_warn_capture();
        let engines = Engines {
            of: |_| &Spilling,
            all: || &[&Spilling],
        };
        let config = crate::config::Config::from_yaml(
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
             exports:\n\
             \x20 - name: e\n    table: t\n    mode: full\n    format: parquet\n\
             \x20   destination: { type: local, path: ./out }\n",
        )
        .expect("the fixture config loads");
        let (bracket, _) = RunHarmBracket::open(engines, &config.source);
        bracket.close_and_warn(HarmWindow::Pool {
            exports: 4242,
            slots: 7,
        });
        let said = captured_warnings_mentioning("4242 exports");
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("500 temp-file spills"), "{said:?}");
    }
}

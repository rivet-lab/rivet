use crate::error::Result;

#[cfg(any(test, feature = "testkit"))]
use crate::state::StateConn;
use crate::state::StateStore;
use crate::state::run_status_store::{RunScope, RunTable, own_runs, scoped_metrics};

/// What a run read: the key it started after, its last key and the shape of its rows.
#[derive(Debug, Default)]
pub struct ReadRange<'a> {
    pub low: Option<&'a str>,
    pub high: Option<&'a str>,
    pub schema_fingerprint: Option<&'a str>,
}

/// One row from `export_metrics`.
#[derive(Debug)]
pub struct ExportMetric {
    pub export_name: String,
    pub run_id: Option<String>,
    pub run_at: String,
    pub duration_ms: i64,
    pub total_rows: i64,
    pub peak_rss_mb: Option<i64>,
    pub status: String,
    pub error_message: Option<String>,
    pub tuning_profile: Option<String>,
    pub format: Option<String>,
    pub mode: Option<String>,
    pub files_produced: i64,
    pub bytes_written: i64,
    pub retries: i64,
    pub validated: Option<bool>,
    pub schema_changed: Option<bool>,
    /// v23 — decoded bytes READ from the source (0 for pre-v23 rows).
    pub bytes_read: i64,
    /// The engine the run read (`SourceType::ledger_label`); `None` on rows older than the column.
    pub source_type: Option<String>,
    /// Why a `skipped` run wrote nothing; `None` for every other status.
    pub skip_reason: Option<String>,
}

/// Every column written to one `export_metrics` row.
#[derive(Debug, Default, Clone)]
pub struct MetricRow {
    pub export_name: String,
    pub run_id: String,
    pub duration_ms: i64,
    pub total_rows: i64,
    pub peak_rss_mb: Option<i64>,
    pub status: String,
    pub error_message: Option<String>,
    pub tuning_profile: Option<String>,
    pub format: Option<String>,
    pub mode: Option<String>,
    pub files_produced: i64,
    pub bytes_written: i64,
    /// Decoded bytes READ from the source (plan-shared counter; v23).
    pub bytes_read: i64,
    pub retries: i64,
    pub validated: Option<bool>,
    pub schema_changed: Option<bool>,
    pub files_committed: i64,
    pub reconciled: Option<bool>,
    pub source_count: Option<i64>,
    pub quality_passed: Option<bool>,
    pub pg_temp_bytes_delta: Option<i64>,
    pub batch_size: i64,
    pub batch_size_memory_mb: Option<i64>,
    pub skip_reason: Option<String>,
    pub schema_fingerprint: Option<String>,
    pub chunk_size: Option<i64>,
    pub parallel: Option<i64>,
    pub source_type: Option<String>,
    pub destination_type: Option<String>,
    pub rivet_version: Option<String>,
    pub longest_chunk_ms: Option<i64>,
    pub chunk_key: Option<String>,
    /// Stable error CLASS (`keyset_unreadable_key` | `statement_timeout` | `parallel_checkpoint` | `schema_drift` | …) classified from `error_message`, so failures group/trend without `LIKE '%…%'`.
    pub error_class: Option<String>,
    /// The key RANGE the run covered/died in (from the summary cursor bounds).
    pub cursor_min: Option<String>,
    pub cursor_max: Option<String>,
    /// The keyset/chunk key's SHAPE as JSON (`{key, db_type, signed, is_primary_key, …}`).
    pub key_descriptor_json: Option<String>,
    /// The raw value that could not be read/advanced, such as a u64 past i64::MAX.
    pub offending_value: Option<String>,
    /// Source SERVER context as JSON (`{version, max_execution_time, sql_mode, time_zone, …}`).
    pub server_context_json: Option<String>,
}

/// The `mode` of the row of a `rivet repair --execute`, which reads only the chunks that differ.
pub const REPAIR_MODE: &str = "repair";

/// The rows of whole runs: a repair says nothing of how long an export takes, how many rows it holds or whether it last failed.
pub(super) fn whole_runs() -> &'static str {
    seeded!(
        "repair-counted-as-a-whole-run",
        "(mode IS NULL OR mode IS NOT NULL)",
        "(mode IS NULL OR mode <> 'repair')"
    )
}

/// What the runs measured, in `export_metrics`.
pub struct Metrics<'a> {
    pub(super) store: &'a StateStore,
}

impl Metrics<'_> {
    /// Drop a run's in-flight `running` aggregate.
    fn clear_running_metric(&self, run_id: &str) -> Result<()> {
        self.store.db.execute(
            "DELETE FROM export_metrics WHERE run_id = ?1 AND status = 'running'",
            &[run_id.into()],
        )?;
        Ok(())
    }

    /// Stamp `interrupted` on every `running` row of `export_name` reading `source`, of a run the ledger does not know included.
    pub fn interrupt_open_rows(&self, export_name: &str, source: &str) -> Result<usize> {
        self.store.db.execute(
            &format!(
                "UPDATE export_metrics SET status = 'interrupted' \
                 WHERE status = 'running' AND {}",
                scoped_metrics(own_runs())
            ),
            &[export_name.into(), source.into()],
        )
    }

    /// Refresh the run's in-flight aggregate FROM `file_log`.
    pub fn project_running_aggregate(
        &self,
        run_id: &str,
        export_name: &str,
        mode: &str,
        format: &str,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let upd = "UPDATE export_metrics SET \
                   total_rows = (SELECT coalesce(sum(row_count),0) FROM file_log WHERE run_id = ?1), \
                   files_produced = (SELECT count(*) FROM file_log WHERE run_id = ?1), \
                   files_committed = (SELECT count(*) FROM file_log WHERE run_id = ?1), \
                   bytes_written = (SELECT coalesce(sum(bytes),0) FROM file_log WHERE run_id = ?1), \
                   run_at = ?2 \
                   WHERE run_id = ?1 AND status = 'running'";
        let ins = "INSERT INTO export_metrics (export_name, run_id, run_at, duration_ms, \
                   total_rows, status, mode, format, files_produced, files_committed, \
                   bytes_written, retries) \
                   SELECT ?1, ?2, ?3, 0, coalesce(sum(row_count),0), 'running', ?4, ?5, \
                          count(*), count(*), coalesce(sum(bytes),0), 0 \
                   FROM file_log WHERE run_id = ?2 \
                   ON CONFLICT DO NOTHING";
        self.store.db.execute(
            ins,
            &[
                export_name.into(),
                run_id.into(),
                now.as_str().into(),
                mode.into(),
                format.into(),
            ],
        )?;
        self.store.db.execute(upd, &[run_id.into(), now.into()])?;
        Ok(())
    }

    /// Keep the range run `run_id` read on its row, before the run is closed: a process that dies ahead of its final metrics leaves no other record of it. A range stored already stays.
    pub fn keep_range(&self, run_id: &str, range: &ReadRange<'_>) -> Result<()> {
        self.store.db.execute(
            "UPDATE export_metrics SET cursor_min = ?2, cursor_max = ?3, \
             schema_fingerprint = COALESCE(?4, schema_fingerprint) \
             WHERE status <> 'success' AND cursor_max IS NULL \
             AND id = (SELECT MAX(id) FROM export_metrics WHERE run_id = ?1)",
            &[
                run_id.into(),
                range.low.into(),
                range.high.into(),
                range.schema_fingerprint.into(),
            ],
        )?;
        Ok(())
    }

    /// Insert one fully-populated `export_metrics` row (all v1 + v9 columns).
    pub fn record_metric_full(&self, m: &MetricRow) -> Result<()> {
        self.clear_running_metric(&m.run_id)?;
        let now = chrono::Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_metrics (
             export_name, run_id, run_at, duration_ms, total_rows, peak_rss_mb,
             status, error_message, tuning_profile, format, mode,
             files_produced, bytes_written, retries, validated, schema_changed,
             files_committed, reconciled, source_count, quality_passed, pg_temp_bytes_delta,
             batch_size, batch_size_memory_mb, skip_reason, schema_fingerprint,
             chunk_size, parallel, source_type, destination_type, rivet_version,
             longest_chunk_ms, chunk_key,
             error_class, cursor_min, cursor_max, key_descriptor_json, offending_value,
             server_context_json, bytes_read)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16,
             ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31,
             ?32, ?33, ?34, ?35, ?36, ?37, ?38, ?39)";
        self.store.db.execute(
            sql,
            &[
                m.export_name.as_str().into(),
                m.run_id.as_str().into(),
                now.into(),
                m.duration_ms.into(),
                m.total_rows.into(),
                m.peak_rss_mb.into(),
                m.status.as_str().into(),
                m.error_message.as_deref().into(),
                m.tuning_profile.as_deref().into(),
                m.format.as_deref().into(),
                m.mode.as_deref().into(),
                m.files_produced.into(),
                m.bytes_written.into(),
                m.retries.into(),
                m.validated.into(),
                m.schema_changed.into(),
                m.files_committed.into(),
                m.reconciled.into(),
                m.source_count.into(),
                m.quality_passed.into(),
                m.pg_temp_bytes_delta.into(),
                m.batch_size.into(),
                m.batch_size_memory_mb.into(),
                m.skip_reason.as_deref().into(),
                m.schema_fingerprint.as_deref().into(),
                m.chunk_size.into(),
                m.parallel.into(),
                m.source_type.as_deref().into(),
                m.destination_type.as_deref().into(),
                m.rivet_version.as_deref().into(),
                m.longest_chunk_ms.into(),
                m.chunk_key.as_deref().into(),
                m.error_class.as_deref().into(),
                m.cursor_min.as_deref().into(),
                m.cursor_max.as_deref().into(),
                m.key_descriptor_json.as_deref().into(),
                m.offending_value.as_deref().into(),
                m.server_context_json.as_deref().into(),
                m.bytes_read.into(),
            ],
        )?;
        Ok(())
    }

    /// Record per-run source-harm deltas (Tier 2): one row per counter into `export_harm`, keyed on `run_id`.
    pub fn record_harm(
        &self,
        run_id: &str,
        export_name: &str,
        deltas: &[(String, i64)],
    ) -> Result<()> {
        if deltas.is_empty() {
            return Ok(());
        }
        let now = chrono::Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_harm (run_id, export_name, metric, delta, recorded_at) \
                   VALUES (?1, ?2, ?3, ?4, ?5)";
        for (metric, delta) in deltas {
            self.store.db.execute(
                sql,
                &[
                    run_id.into(),
                    export_name.into(),
                    metric.as_str().into(),
                    (*delta).into(),
                    now.as_str().into(),
                ],
            )?;
        }
        Ok(())
    }

    /// Test-only read of the `export_harm` rows for a run, `(metric, delta)` sorted by metric.
    #[cfg(any(test, feature = "testkit"))]
    pub fn harm_rows_for_test(&self, run_id: &str) -> Vec<(String, i64)> {
        match &self.store.db.conn {
            StateConn::Sqlite(c) => {
                let mut stmt = c
                    .prepare(
                        "SELECT metric, delta FROM export_harm WHERE run_id = ?1 ORDER BY metric",
                    )
                    .unwrap_or_else(|e| test_panic!("prepare export_harm read: {e:?}"));
                let rows = stmt
                    .query_map([run_id], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                    })
                    .unwrap_or_else(|e| test_panic!("query export_harm: {e:?}"));
                rows.filter_map(|r| r.ok()).collect()
            }
            StateConn::Postgres(_) => Vec::new(),
        }
    }

    /// Test-only raw scalar read of a v9 metric column the typed `get_metrics` path intentionally doesn't surface.
    #[cfg(test)]
    pub(crate) fn metric_scalar_i64(&self, run_id: &str, column: &str) -> Option<i64> {
        match &self.store.db.conn {
            StateConn::Sqlite(c) => c
                .query_row(
                    &format!("SELECT {column} FROM export_metrics WHERE run_id = ?1"),
                    [run_id],
                    |r| r.get::<_, Option<i64>>(0),
                )
                .ok()
                .flatten(),
            StateConn::Postgres(_) => None,
        }
    }

    /// The newest SUCCESS row of `export_name` other than `run_id`'s, among the runs of the source `run_id` read.
    pub fn last_success_beside(
        &self,
        export_name: &str,
        run_id: &str,
    ) -> Result<Option<ExportMetric>> {
        let (own, others) = match self
            .store
            .runs()
            .scope_of_run(run_id)?
            .map(|(_, source)| source)
        {
            Some(source) => self.store.runs().drop_other_sources(
                RunTable::Metrics,
                RunScope::new(export_name, &source),
                3,
            )?,
            None => (String::new(), Vec::new()),
        };
        let mut params = vec![export_name.into(), run_id.into()];
        params.extend(others);
        let (cols, whole) = (METRIC_COLUMNS, whole_runs());
        Ok(self
            .store
            .db
            .query(
                &format!(
                    "SELECT {cols} FROM export_metrics \
                     WHERE export_name = ?1 AND status = 'success' AND {whole} \
                       AND (run_id IS NULL OR run_id != ?2){own} \
                     ORDER BY id DESC LIMIT 1"
                ),
                &params,
                metric_from_row,
            )?
            .into_iter()
            .next())
    }

    /// Whether a run of `export_name` recorded before `run_id` ended at the key `high`.
    pub fn earlier_run_ended_at(
        &self,
        export_name: &str,
        run_id: &str,
        high: &str,
    ) -> Result<bool> {
        let rows = self.store.db.query(
            "SELECT 1 FROM export_metrics \
             WHERE export_name = ?1 AND cursor_max = ?3 AND run_id <> ?2 \
               AND NOT EXISTS (SELECT 1 FROM export_metrics own \
                               WHERE own.run_id = ?2 AND own.id < export_metrics.id) LIMIT 1",
            &[export_name.into(), run_id.into(), high.into()],
            |r| r.i64(0),
        )?;
        Ok(!rows.is_empty())
    }

    /// The most recent SUCCESS row of `scope`, regardless of how many failed/interrupted attempts sit between it and now.
    pub fn get_last_success_metric(&self, scope: RunScope<'_>) -> Result<Option<ExportMetric>> {
        let (own, others) = self
            .store
            .runs()
            .drop_other_sources(RunTable::Metrics, scope, 2)?;
        let mut params = vec![scope.export.into()];
        params.extend(others);
        let (cols, whole) = (METRIC_COLUMNS, whole_runs());
        Ok(self
            .store
            .db
            .query(
                &format!(
                    "SELECT {cols} FROM export_metrics \
                     WHERE export_name = ?1 AND status = 'success' AND {whole}{own} \
                     ORDER BY id DESC LIMIT 1"
                ),
                &params,
                metric_from_row,
            )?
            .into_iter()
            .next())
    }

    /// The fingerprint of the columns the newest successful run of `scope` delivered, past the runs that delivered no row.
    pub fn last_delivered_schema(&self, scope: RunScope<'_>) -> Result<Option<String>> {
        let (own, others) = self
            .store
            .runs()
            .drop_other_sources(RunTable::Metrics, scope, 2)?;
        let mut params = vec![scope.export.into()];
        params.extend(others);
        self.store.db.query_opt(
            &format!(
                "SELECT schema_fingerprint FROM export_metrics \
                 WHERE export_name = ?1 AND status = 'success' \
                   AND total_rows > 0 AND schema_fingerprint IS NOT NULL{own} \
                 ORDER BY id DESC LIMIT 1"
            ),
            &params,
            |r| r.text(0),
        )
    }

    /// The newest `limit` metric rows of the whole runs of `scope`, from which the next run is predicted.
    pub fn whole_run_history(
        &self,
        scope: RunScope<'_>,
        limit: usize,
    ) -> Result<Vec<ExportMetric>> {
        self.rows_of(Some(scope), limit, whole_runs())
    }

    /// The newest `limit` metric rows of the runs and repairs of `scope`, or of every export.
    pub fn get_metrics(
        &self,
        scope: Option<RunScope<'_>>,
        limit: usize,
    ) -> Result<Vec<ExportMetric>> {
        self.rows_of(scope, limit, "1 = 1")
    }

    /// The newest `limit` metric rows of `scope` that meet `which`.
    fn rows_of(
        &self,
        scope: Option<RunScope<'_>>,
        limit: usize,
        which: &str,
    ) -> Result<Vec<ExportMetric>> {
        let extract = metric_from_row;
        let cols = METRIC_COLUMNS;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        match scope {
            Some(scope) => {
                let (own, others) =
                    self.store
                        .runs()
                        .drop_other_sources(RunTable::Metrics, scope, 3)?;
                let mut params = vec![scope.export.into(), limit.into()];
                params.extend(others);
                self.store.db.query(
                    &format!(
                        "SELECT {cols} FROM export_metrics WHERE export_name = ?1 AND {which}{own} ORDER BY id DESC LIMIT ?2"
                    ),
                    &params,
                    extract,
                )
            }
            None => self.store.db.query(
                &format!(
                    "SELECT {cols} FROM export_metrics WHERE {which} ORDER BY id DESC LIMIT ?1"
                ),
                &[limit.into()],
                extract,
            ),
        }
    }

    /// The runs of `export_name` that wrote something and whose recorded error starts with `lead`, newest first.
    pub fn deliveries_with_error(&self, export_name: &str, lead: &str) -> Result<Vec<String>> {
        self.store.db.query(
            "SELECT run_id FROM export_metrics WHERE export_name = ?1 AND run_id IS NOT NULL \
             AND status <> 'skipped' AND substr(error_message, 1, length(?2)) = ?2 ORDER BY id DESC",
            &[export_name.into(), lead.into()],
            |r| r.text(0),
        )
    }

    /// Replace what the row of `run_id` says went wrong.
    pub fn set_run_error(&self, run_id: &str, error: Option<&str>) -> Result<()> {
        self.store.db.execute(
            "UPDATE export_metrics SET error_message = ?2 WHERE run_id = ?1",
            &[run_id.into(), error.into()],
        )?;
        Ok(())
    }

    /// The newest `export_metrics` row of one run, by its run id.
    pub fn get_metric_by_run_id(&self, run_id: &str) -> Result<Option<ExportMetric>> {
        Ok(self
            .store.db.query(
                &format!(
                    "SELECT {METRIC_COLUMNS} FROM export_metrics WHERE run_id = ?1 ORDER BY id DESC LIMIT 1"
                ),
                &[run_id.into()],
                metric_from_row,
            )?
            .into_iter()
            .next())
    }
}

/// Shared row→struct projection for every `export_metrics` query, written once for both state backends.
const METRIC_COLUMNS: &str = "export_name, run_id, run_at, duration_ms, total_rows, peak_rss_mb, \
    status, error_message, tuning_profile, format, mode, files_produced, bytes_written, retries, \
    validated, schema_changed, bytes_read, source_type, skip_reason";

fn metric_from_row(r: &crate::state::row::StateRow<'_>) -> ExportMetric {
    ExportMetric {
        export_name: r.text(0),
        run_id: r.opt_text(1),
        run_at: r.text(2),
        duration_ms: r.i64(3),
        total_rows: r.i64(4),
        peak_rss_mb: r.opt_i64(5),
        status: r.text(6),
        error_message: r.opt_text(7),
        tuning_profile: r.opt_text(8),
        format: r.opt_text(9),
        mode: r.opt_text(10),
        files_produced: r.opt_i64(11).unwrap_or(0),
        bytes_written: r.opt_i64(12).unwrap_or(0),
        retries: r.opt_i64(13).unwrap_or(0),
        validated: r.opt_bool(14),
        schema_changed: r.opt_bool(15),
        bytes_read: r.opt_i64(16).unwrap_or(0),
        source_type: r.opt_text(17),
        skip_reason: r.opt_text(18),
    }
}

#[cfg(test)]
mod tests {

    /// The DATABASE must refuse a second in-flight aggregate for one run.
    #[test]
    fn the_database_refuses_a_second_running_aggregate_for_one_run() {
        let dir = tempfile::tempdir().unwrap();
        let st = StateStore::open_at_path(&dir.path().join("state.db")).expect("open");
        st.parts()
            .record_file(crate::state::FilePart {
                run_id: "r1",
                export_name: "orders",
                file_name: "part0.parquet",
                rows: 10,
                bytes: 100,
                format: "parquet",
                compression: None,
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .expect("seed a durable part");

        st.metrics()
            .project_running_aggregate("r1", "orders", "chunked", "parquet")
            .expect("first projection");

        let second = st.db.execute(
            "INSERT INTO export_metrics (export_name, run_id, run_at, duration_ms, total_rows, \
             status, mode, format, files_produced, files_committed, bytes_written, retries) \
             VALUES ('orders', 'r1', '2026-01-01T00:00:00Z', 0, 10, 'running', 'chunked', \
             'parquet', 1, 1, 100, 0)",
            &[],
        );
        let n: i64 = st
            .db
            .query(
                "SELECT count(*) FROM export_metrics WHERE run_id = ?1 AND status = 'running'",
                &["r1".into()],
                |r| r.i64(0),
            )
            .expect("count running rows")
            .into_iter()
            .next()
            .unwrap_or(0);
        assert_eq!(
            n, 1,
            "a second in-flight aggregate landed for one run (insert returned {second:?}); \
             every read of export_metrics then counts this run more than once, which is exactly \
             what projecting instead of appending was supposed to prevent"
        );

        st.db
            .execute(
                "INSERT INTO export_metrics (export_name, run_id, run_at, duration_ms, total_rows, \
             status, mode, format, files_produced, files_committed, bytes_written, retries) \
             VALUES ('orders', 'r1', '2026-01-01T00:00:01Z', 5, 10, 'success', 'chunked', \
             'parquet', 1, 1, 100, 0)",
                &[],
            )
            .expect("a terminal row must not be blocked by the running-row index");
    }

    use crate::state::StateStore;
    use crate::state::metrics::MetricRow;
    use crate::state::run_status_store::RunScope;

    fn store() -> StateStore {
        StateStore::open_in_memory().expect("in-memory store")
    }

    /// Only a run of the same export recorded before the asked one counts as the run that ended there; a run the state does not know comes after all it does.
    #[test]
    fn only_an_earlier_run_of_the_export_ended_where_the_next_began() {
        let s = store();
        for (export, run, high) in [
            ("orders", "r1", Some("10")),
            ("other", "r2", Some("20")),
            ("orders", "r3", None),
            ("orders", "r4", Some("30")),
        ] {
            let row = MetricRow {
                export_name: export.into(),
                run_id: run.into(),
                status: "success".into(),
                cursor_max: high.map(String::from),
                ..Default::default()
            };
            s.metrics().record_metric_full(&row).unwrap();
        }
        let ended = |run: &str, high: &str| {
            let m = s.metrics();
            m.earlier_run_ended_at("orders", run, high).unwrap()
        };
        assert!(ended("r3", "10") && ended("r4", "10") && ended("unknown", "30"));
        assert!(!ended("r1", "10"), "its own end");
        assert!(!ended("r3", "30"), "a later run");
        assert!(!ended("r4", "20"), "another export");
        assert!(!ended("r4", "11"), "no run ended there");
    }

    #[test]
    fn record_and_query_metrics() {
        let s = store();
        s.metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "orders".to_string(),
                run_id: "run_001".to_string(),
                duration_ms: 1200,
                total_rows: 50000,
                peak_rss_mb: Some(142),
                status: "success".to_string(),
                error_message: None,
                tuning_profile: Some("safe".to_string()),
                format: Some("parquet".to_string()),
                mode: Some("full".to_string()),
                files_produced: 1,
                bytes_written: 4096,
                retries: 0,
                validated: Some(true),
                schema_changed: Some(false),
                ..Default::default()
            })
            .unwrap();
        s.metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "orders".to_string(),
                run_id: "run_002".to_string(),
                duration_ms: 300,
                total_rows: 0,
                peak_rss_mb: Some(30),
                status: "failed".to_string(),
                error_message: Some("timeout".to_string()),
                tuning_profile: Some("safe".to_string()),
                format: Some("parquet".to_string()),
                mode: Some("full".to_string()),
                files_produced: 0,
                bytes_written: 0,
                retries: 2,
                validated: None,
                schema_changed: None,
                ..Default::default()
            })
            .unwrap();

        let metrics = s
            .metrics()
            .get_metrics(Some(RunScope::new("orders", "pg://a/db")), 10)
            .unwrap();
        assert_eq!(metrics.len(), 2);
        assert_eq!(metrics[0].status, "failed");
        assert_eq!(metrics[0].run_id.as_deref(), Some("run_002"));
        assert_eq!(metrics[0].retries, 2);
        assert_eq!(metrics[1].total_rows, 50000);
        assert_eq!(metrics[1].run_id.as_deref(), Some("run_001"));
        assert_eq!(metrics[1].files_produced, 1);
        assert_eq!(metrics[1].bytes_written, 4096);
        assert_eq!(metrics[1].validated, Some(true));
        assert_eq!(metrics[1].schema_changed, Some(false));
    }

    /// The delivered columns are those of the newest success that wrote a row, of this source alone.
    #[test]
    fn the_last_delivered_schema_passes_over_failed_and_empty_runs() {
        let s = store();
        let scope = RunScope::new("orders", "pg://a/db");
        assert_eq!(s.metrics().last_delivered_schema(scope).unwrap(), None);
        let runs = [
            ("success", 5, Some("xxh3:1")),
            ("success", 5, Some("xxh3:2")),
            ("success", 5, None),
            ("success", 0, Some("xxh3:of-no-columns")),
            ("failed", 5, Some("xxh3:3")),
        ];
        for (i, (status, total_rows, fingerprint)) in runs.into_iter().enumerate() {
            s.metrics()
                .record_metric_full(&MetricRow {
                    export_name: "orders".into(),
                    run_id: format!("r{i}"),
                    status: status.into(),
                    total_rows,
                    schema_fingerprint: fingerprint.map(str::to_string),
                    ..Default::default()
                })
                .unwrap();
        }
        let last = s.metrics().last_delivered_schema(scope).unwrap();
        assert_eq!(last.as_deref(), Some("xxh3:2"));
    }

    #[test]
    fn record_metric_full_persists_v9_columns_in_order() {
        let s = store();
        s.metrics()
            .record_metric_full(&MetricRow {
                export_name: "orders".into(),
                run_id: "r1".into(),
                duration_ms: 1200,
                total_rows: 50_000,
                status: "success".into(),
                files_committed: 11,
                source_count: Some(50_000),
                pg_temp_bytes_delta: Some(1_048_576),
                batch_size: 32_000,
                chunk_size: Some(100_000),
                parallel: Some(4),
                longest_chunk_ms: Some(1_839),
                ..Default::default()
            })
            .unwrap();

        let got = s
            .metrics()
            .get_metrics(Some(RunScope::new("orders", "pg://a/db")), 1)
            .unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].total_rows, 50_000);
        assert_eq!(got[0].run_id.as_deref(), Some("r1"));

        assert_eq!(
            s.metrics().metric_scalar_i64("r1", "files_committed"),
            Some(11)
        );
        assert_eq!(
            s.metrics().metric_scalar_i64("r1", "source_count"),
            Some(50_000)
        );
        assert_eq!(
            s.metrics().metric_scalar_i64("r1", "pg_temp_bytes_delta"),
            Some(1_048_576)
        );
        assert_eq!(
            s.metrics().metric_scalar_i64("r1", "batch_size"),
            Some(32_000)
        );
        assert_eq!(
            s.metrics().metric_scalar_i64("r1", "chunk_size"),
            Some(100_000)
        );
        assert_eq!(s.metrics().metric_scalar_i64("r1", "parallel"), Some(4));
        assert_eq!(
            s.metrics().metric_scalar_i64("r1", "longest_chunk_ms"),
            Some(1_839)
        );
    }

    #[test]
    fn record_harm_round_trips_per_counter_rows() {
        let s = store();
        let deltas = vec![
            ("pg_tup_returned".to_string(), 1_000_000),
            ("pg_blks_read".to_string(), 2_048),
            ("pg_temp_files".to_string(), 3),
        ];
        s.metrics()
            .record_harm("run-h", "content_items", &deltas)
            .unwrap();

        assert_eq!(
            s.metrics().harm_rows_for_test("run-h"),
            vec![
                ("pg_blks_read".to_string(), 2_048),
                ("pg_temp_files".to_string(), 3),
                ("pg_tup_returned".to_string(), 1_000_000),
            ]
        );

        s.metrics().record_harm("run-empty", "x", &[]).unwrap();
        assert!(s.metrics().harm_rows_for_test("run-empty").is_empty());
    }

    #[test]
    fn query_metrics_all_exports() {
        let s = store();
        s.metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "orders".to_string(),
                run_id: "r1".to_string(),
                duration_ms: 100,
                total_rows: 1000,
                peak_rss_mb: None,
                status: "success".to_string(),
                error_message: None,
                tuning_profile: None,
                format: None,
                mode: None,
                files_produced: 1,
                bytes_written: 500,
                retries: 0,
                validated: None,
                schema_changed: None,
                ..Default::default()
            })
            .unwrap();
        s.metrics()
            .record_metric_full(&crate::state::MetricRow {
                export_name: "users".to_string(),
                run_id: "r2".to_string(),
                duration_ms: 200,
                total_rows: 2000,
                peak_rss_mb: None,
                status: "success".to_string(),
                error_message: None,
                tuning_profile: None,
                format: None,
                mode: None,
                files_produced: 1,
                bytes_written: 800,
                retries: 0,
                validated: None,
                schema_changed: None,
                ..Default::default()
            })
            .unwrap();

        let metrics = s.metrics().get_metrics(None, 10).unwrap();
        assert_eq!(metrics.len(), 2);
    }

    #[test]
    fn metrics_limit_works() {
        let s = store();
        for i in 0..10 {
            s.metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: "t".to_string(),
                    run_id: format!("r{}", i),
                    duration_ms: i * 100,
                    total_rows: i,
                    peak_rss_mb: None,
                    status: "success".to_string(),
                    error_message: None,
                    tuning_profile: None,
                    format: None,
                    mode: None,
                    files_produced: 0,
                    bytes_written: 0,
                    retries: 0,
                    validated: None,
                    schema_changed: None,
                    ..Default::default()
                })
                .unwrap();
        }
        let metrics = s
            .metrics()
            .get_metrics(Some(RunScope::new("t", "pg://a/db")), 3)
            .unwrap();
        assert_eq!(metrics.len(), 3);
    }
}

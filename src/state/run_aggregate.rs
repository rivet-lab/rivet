//! Aggregate run summary store — one row per `rivet run` invocation.
use crate::error::Result;

use super::StateStore;

/// One aggregated `rivet run`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RunAggregate {
    /// Unique id assigned by the pipeline (`agg_<utc_ts>`).
    pub run_aggregate_id: String,
    pub started_at: String,
    pub finished_at: String,
    pub duration_ms: i64,
    pub config_path: Option<String>,
    /// `sequential` | `parallel-threads` | `parallel-processes`.
    pub parallel_mode: String,
    pub total_exports: usize,
    pub success_count: usize,
    pub failed_count: usize,
    pub skipped_count: usize,
    pub total_rows: i64,
    pub total_files: i64,
    pub total_bytes: u64,
    /// Decoded bytes READ (v23) — display/JSON only.
    #[serde(default)]
    pub total_bytes_read: u64,
    pub per_export: Vec<RunAggregateEntry>,
}

/// Per-export row inside an aggregate.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RunAggregateEntry {
    pub export_name: String,
    /// `success` | `failed` | `skipped`, or `already_applied` for a replay of a sealed plan answered by an earlier run.
    pub status: String,
    pub run_id: String,
    /// The run that already applied the replayed plan: set with `status: already_applied`, `null` otherwise.
    #[serde(default)]
    pub answered_by_run: Option<String>,
    pub rows: i64,
    pub files: i64,
    pub bytes: u64,
    /// Decoded bytes READ from the source (v23); 0 in pre-v23 details_json.
    #[serde(default)]
    pub bytes_read: u64,
    pub duration_ms: i64,
    pub mode: String,
    pub error_message: Option<String>,
    /// Why a `skipped` entry wrote nothing; `null` on every other entry and in entries older binaries wrote.
    #[serde(default)]
    pub skip_reason: Option<String>,
    /// Rows of the `initial: snapshot` legs folded into `rows`.
    #[serde(skip)]
    pub snapshot_rows: i64,
}

impl StateStore {
    /// Persist an aggregate.
    pub fn record_run_aggregate(&self, agg: &RunAggregate) -> Result<()> {
        let details = serde_json::to_string(&agg.per_export).map_err(|e| {
            crate::error::coded(
                crate::error::codes::INTERNAL_STATE_INVARIANT,
                format!("run_aggregate: serialize details_json: {:#}", e),
            )
        })?;
        let sql = "INSERT INTO run_aggregate (
                run_aggregate_id, started_at, finished_at, duration_ms,
                config_path, parallel_mode,
                total_exports, success_count, failed_count, skipped_count,
                total_rows, total_files, total_bytes, details_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)";
        self.execute(
            sql,
            &[
                agg.run_aggregate_id.as_str().into(),
                agg.started_at.as_str().into(),
                agg.finished_at.as_str().into(),
                agg.duration_ms.into(),
                agg.config_path.clone().into(),
                agg.parallel_mode.as_str().into(),
                super::row::to_i64(agg.total_exports, "run_aggregate total_exports")?.into(),
                super::row::to_i64(agg.success_count, "run_aggregate success_count")?.into(),
                super::row::to_i64(agg.failed_count, "run_aggregate failed_count")?.into(),
                super::row::to_i64(agg.skipped_count, "run_aggregate skipped_count")?.into(),
                agg.total_rows.into(),
                agg.total_files.into(),
                super::row::to_i64(agg.total_bytes, "run_aggregate total_bytes")?.into(),
                details.into(),
            ],
        )?;
        Ok(())
    }

    /// Most-recent aggregates first.
    #[allow(dead_code)]
    pub fn get_recent_run_aggregates(&self, limit: usize) -> Result<Vec<RunAggregate>> {
        let sql = "SELECT run_aggregate_id, started_at, finished_at, duration_ms,
                    config_path, parallel_mode,
                    total_exports, success_count, failed_count, skipped_count,
                    total_rows, total_files, total_bytes, details_json
             FROM run_aggregate
             ORDER BY finished_at DESC
             LIMIT ?1";
        let rows = self.query(sql, &[super::row::limit_param(limit)], |r| {
            let per_export: Vec<RunAggregateEntry> =
                serde_json::from_str(&r.text(13)).unwrap_or_default();
            let total_bytes_read = per_export.iter().map(|e| e.bytes_read).sum();
            let counts = [r.i64(6), r.i64(7), r.i64(8), r.i64(9), r.i64(12)];
            let agg = RunAggregate {
                run_aggregate_id: r.text(0),
                started_at: r.text(1),
                finished_at: r.text(2),
                duration_ms: r.i64(3),
                config_path: r.opt_text(4),
                parallel_mode: r.text(5),
                total_exports: 0,
                success_count: 0,
                failed_count: 0,
                skipped_count: 0,
                total_rows: r.i64(10),
                total_files: r.i64(11),
                total_bytes: 0,
                total_bytes_read,
                per_export,
            };
            (agg, counts)
        })?;
        rows.into_iter()
            .map(|(agg, [exports, success, failed, skipped, bytes])| {
                Ok(RunAggregate {
                    total_exports: super::row::from_i64(exports, "run_aggregate total_exports")?,
                    success_count: super::row::from_i64(success, "run_aggregate success_count")?,
                    failed_count: super::row::from_i64(failed, "run_aggregate failed_count")?,
                    skipped_count: super::row::from_i64(skipped, "run_aggregate skipped_count")?,
                    total_bytes: super::row::from_i64(bytes, "run_aggregate total_bytes")?,
                    ..agg
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(id: &str) -> RunAggregate {
        RunAggregate {
            total_bytes_read: 0,
            run_aggregate_id: id.into(),
            started_at: "2026-04-27T10:00:00Z".into(),
            finished_at: "2026-04-27T10:11:30Z".into(),
            duration_ms: 690_000,
            config_path: Some("pilot.yaml".into()),
            parallel_mode: "sequential".into(),
            total_exports: 2,
            success_count: 1,
            failed_count: 1,
            skipped_count: 0,
            total_rows: 1_500_000,
            total_files: 12,
            total_bytes: 750 * 1024 * 1024,
            per_export: vec![
                RunAggregateEntry {
                    snapshot_rows: 0,
                    bytes_read: 0,
                    export_name: "orders".into(),
                    status: "success".into(),
                    run_id: "orders_20260427T100000".into(),
                    answered_by_run: None,
                    rows: 1_000_000,
                    files: 10,
                    bytes: 600 * 1024 * 1024,
                    duration_ms: 600_000,
                    mode: "chunked".into(),
                    error_message: None,
                    skip_reason: None,
                },
                RunAggregateEntry {
                    snapshot_rows: 0,
                    bytes_read: 0,
                    export_name: "users".into(),
                    status: "failed".into(),
                    run_id: "users_20260427T100000".into(),
                    answered_by_run: None,
                    rows: 500_000,
                    files: 2,
                    bytes: 150 * 1024 * 1024,
                    duration_ms: 80_000,
                    mode: "full".into(),
                    error_message: Some("connection reset".into()),
                    skip_reason: None,
                },
            ],
        }
    }

    #[test]
    fn record_and_query_round_trip() {
        let s = StateStore::open_in_memory().unwrap();
        s.record_run_aggregate(&sample("agg_001")).unwrap();
        s.record_run_aggregate(&sample("agg_002")).unwrap();

        let rows = s.get_recent_run_aggregates(10).unwrap();
        assert_eq!(rows.len(), 2);
        let ids: Vec<_> = rows.iter().map(|r| r.run_aggregate_id.as_str()).collect();
        assert!(ids.contains(&"agg_001"));
        assert!(ids.contains(&"agg_002"));

        let r = rows
            .iter()
            .find(|r| r.run_aggregate_id == "agg_001")
            .unwrap();
        assert_eq!(r.total_exports, 2);
        assert_eq!(r.success_count, 1);
        assert_eq!(r.failed_count, 1);
        assert_eq!(r.total_rows, 1_500_000);
        assert_eq!(r.per_export.len(), 2);
        assert_eq!(r.per_export[0].export_name, "orders");
        assert_eq!(
            r.per_export[1].error_message.as_deref(),
            Some("connection reset")
        );
    }

    #[test]
    fn limit_is_respected() {
        let s = StateStore::open_in_memory().unwrap();
        for i in 0..5 {
            let mut a = sample(&format!("agg_{i:03}"));
            a.finished_at = format!("2026-04-27T10:{:02}:00Z", i);
            s.record_run_aggregate(&a).unwrap();
        }
        let rows = s.get_recent_run_aggregates(3).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].run_aggregate_id, "agg_004");
        assert_eq!(rows[1].run_aggregate_id, "agg_003");
        assert_eq!(rows[2].run_aggregate_id, "agg_002");
    }

    #[test]
    fn empty_per_export_is_allowed() {
        let s = StateStore::open_in_memory().unwrap();
        let mut a = sample("agg_empty");
        a.per_export.clear();
        a.total_exports = 0;
        a.success_count = 0;
        a.failed_count = 0;
        s.record_run_aggregate(&a).unwrap();

        let rows = s.get_recent_run_aggregates(10).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].per_export.is_empty());
    }
}

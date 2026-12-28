use crate::scalar::to_i64;
use anyhow::OrCode as _;
use std::collections::HashSet;

use crate::error::Result;

use crate::state::StateStore;
use crate::state::run_status_store::prefix_overlaps;

/// One `rivet load` invocation's ledger record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadRecord {
    pub load_id: String,
    pub export_name: String,
    /// Fully-qualified target the rows landed in (`proj.ds.table` / `db.schema.table`).
    pub target_table: String,
    pub warehouse: String,
    pub mode: String,
    pub source_run_ids: Vec<String>,
    pub rows_loaded: i64,
    pub status: String,
    pub finished_at: String,
    /// WHICH SOURCE these rows came from (`engine:schema.table`), so a later load of the same target from a DIFFERENT database is refusable.
    pub source_ident: String,
}

/// One extraction run an earlier load of a table consumed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveredRun {
    pub run_id: String,
    /// Whether the run is an export of the table rather than a drain of its change stream.
    pub export_leg: bool,
    /// Whether the load that consumed it, or the run itself, carried a row.
    pub carried_rows: bool,
}

/// The status of one `load_run` row — the one vocabulary the writers and the ownership rule share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadStatus {
    Success,
    Failed,
    Refused,
    Writing,
}

impl LoadStatus {
    /// The text stored in `load_run.status`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Refused => "refused",
            Self::Writing => "writing",
        }
    }
}

/// The loads into a warehouse.
pub struct Loads<'a> {
    pub(super) store: &'a StateStore,
}

impl Loads<'_> {
    /// Log one load into `load_run` and — only for a **successful** load.
    pub fn store_load(&self, rec: &LoadRecord) -> Result<()> {
        let run_ids_json = serde_json::to_string(&rec.source_run_ids)
            .or_code(&crate::error::codes::INTERNAL_STATE_INVARIANT)?;
        let mark_loaded = rec.status == LoadStatus::Success.as_str();
        self.store.db.transaction(|| {
            self.store.db.execute(
                "INSERT INTO load_run
                   (load_id, export_name, target_table, warehouse, mode,
                    source_run_ids, rows_loaded, status, finished_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT (load_id) DO UPDATE SET
                     export_name    = excluded.export_name,
                     target_table   = excluded.target_table,
                     warehouse      = excluded.warehouse,
                     mode           = excluded.mode,
                     source_run_ids = excluded.source_run_ids,
                     rows_loaded    = excluded.rows_loaded,
                     status         = excluded.status,
                     finished_at    = excluded.finished_at",
                &[
                    rec.load_id.as_str().into(),
                    rec.export_name.as_str().into(),
                    rec.target_table.as_str().into(),
                    rec.warehouse.as_str().into(),
                    rec.mode.as_str().into(),
                    run_ids_json.as_str().into(),
                    rec.rows_loaded.into(),
                    rec.status.as_str().into(),
                    rec.finished_at.as_str().into(),
                ],
            )?;
            if mark_loaded {
                for rid in &rec.source_run_ids {
                    self.store.db.execute(
                        "INSERT INTO loaded_source_run
                           (target_table, source_run_id, load_id, loaded_at, source_ident)
                         VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT (target_table, source_run_id) DO UPDATE SET
                             load_id      = excluded.load_id,
                             loaded_at    = excluded.loaded_at,
                             source_ident = excluded.source_ident",
                        &[
                            rec.target_table.as_str().into(),
                            rid.as_str().into(),
                            rec.load_id.as_str().into(),
                            rec.finished_at.as_str().into(),
                            rec.source_ident.as_str().into(),
                        ],
                    )?;
                }
            }
            Ok(())
        })
    }

    /// The extraction run_ids already loaded into `target_table`.
    pub fn loaded_source_idents(&self, target_table: &str) -> Result<Vec<String>> {
        let mut out = self.store.db.query(
            "SELECT DISTINCT source_ident FROM loaded_source_run \
             WHERE target_table = ?1 AND source_ident IS NOT NULL AND source_ident <> ''",
            &[target_table.into()],
            |r| r.text(0),
        )?;
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Whether a load into `target_table` ever succeeded with runs consumed, the only record that makes the table rivet's own.
    pub fn has_landed_load(&self, target_table: &str) -> Result<bool> {
        let sql = seeded!(
            "failed-first-load-owns-target",
            format!(
                "SELECT COUNT(*) FROM (SELECT 1 AS x FROM load_run WHERE target_table = ?1 \
             AND (status IN ('failed','writing') OR (status = '{}' AND source_run_ids <> '[]')) \
             UNION ALL SELECT 1 AS x FROM loaded_source_run WHERE target_table = ?1) owned",
                LoadStatus::Success.as_str(),
            ),
            format!(
                "SELECT COUNT(*) FROM (SELECT 1 AS x FROM load_run WHERE target_table = ?1 \
             AND status = '{}' AND source_run_ids <> '[]' \
             UNION ALL SELECT 1 AS x FROM loaded_source_run WHERE target_table = ?1) owned",
                LoadStatus::Success.as_str(),
            )
        );
        Ok(self
            .store
            .db
            .query_opt(&sql, &[target_table.into()], |r| r.i64(0))?
            .unwrap_or(0)
            > 0)
    }

    /// Whether a load into `target_table` is on record as started and never as finished.
    pub fn has_unfinished_load(&self, target_table: &str) -> Result<bool> {
        let sql = format!(
            "SELECT COUNT(*) FROM load_run WHERE target_table = ?1 AND mode <> 'compact' \
             AND status IN ('{}', '{}')",
            LoadStatus::Writing.as_str(),
            LoadStatus::Failed.as_str(),
        );
        Ok(self
            .store
            .db
            .query_opt(&sql, &[target_table.into()], |r| r.i64(0))?
            .unwrap_or(0)
            > 0)
    }

    /// The baseline legs loaded into `target_table`, by this state's own run records.
    pub fn loaded_baseline_legs(&self, target_table: &str) -> Result<(i64, i64)> {
        Ok(self
            .store
            .db
            .query_opt(
                "SELECT COUNT(DISTINCT m.run_id), COALESCE(MAX(m.total_rows), 0) \
                 FROM loaded_source_run l JOIN export_metrics m ON m.run_id = l.source_run_id \
                 WHERE l.target_table = ?1 AND m.status = 'success' AND m.mode <> 'cdc'",
                &[target_table.into()],
                |r| (r.i64(0), r.i64(1)),
            )?
            .unwrap_or((0, 0)))
    }

    /// Whether a `rivet compact` ever merged rows into `target_table`.
    pub fn has_merged_rows(&self, target_table: &str) -> Result<bool> {
        let sql = format!(
            "SELECT COUNT(*) FROM load_run WHERE target_table = ?1 AND mode = 'compact' \
             AND status = '{}' AND rows_loaded > 0",
            LoadStatus::Success.as_str(),
        );
        Ok(self
            .store
            .db
            .query_opt(&sql, &[target_table.into()], |r| r.i64(0))?
            .unwrap_or(0)
            > 0)
    }

    /// The runs staged at or around `prefix` that loads of `table` consumed, into whichever database each one named.
    pub fn delivered_runs(&self, table: &str, prefix: &str) -> Result<Vec<DeliveredRun>> {
        let sql = format!(
            "SELECT l.source_run_id, \
                    CAST(MAX(CASE WHEN m.mode <> 'cdc' THEN 1 ELSE 0 END) AS BIGINT), \
                    CAST(MAX(CASE WHEN r.rows_loaded > 0 \
                                    OR (m.mode <> 'cdc' AND m.total_rows > 0) \
                              THEN 1 ELSE 0 END) AS BIGINT) \
             FROM loaded_source_run l \
             JOIN load_run r ON r.load_id = l.load_id \
             JOIN run_status s ON s.run_id = l.source_run_id \
             LEFT JOIN export_metrics m ON m.run_id = l.source_run_id AND m.status = 'success' \
             WHERE r.export_name = ?1 AND {} \
             GROUP BY l.source_run_id ORDER BY l.source_run_id",
            prefix_overlaps("s", "?2")
        );
        self.store
            .db
            .query(&sql, &[table.into(), prefix.into()], |r| DeliveredRun {
                run_id: r.text(0),
                export_leg: r.i64(1) > 0,
                carried_rows: r.i64(2) > 0,
            })
    }

    pub fn loaded_source_run_ids(&self, target_table: &str) -> Result<HashSet<String>> {
        Ok(self
            .store
            .db
            .query(
                "SELECT source_run_id FROM loaded_source_run WHERE target_table = ?1",
                &[target_table.into()],
                |r| r.text(0),
            )?
            .into_iter()
            .collect())
    }

    /// Recent `load_run` rows, newest first; optionally filtered to one target.
    pub fn recent_loads(
        &self,
        target_table: Option<&str>,
        limit: usize,
    ) -> Result<Vec<LoadRecord>> {
        const COLS: &str = "load_id, export_name, target_table, warehouse, mode, \
                            source_run_ids, rows_loaded, status, finished_at";
        let build = |r: &crate::state::row::StateRow<'_>| LoadRecord {
            source_ident: String::new(),
            load_id: r.text(0),
            export_name: r.text(1),
            target_table: r.text(2),
            warehouse: r.text(3),
            mode: r.text(4),
            source_run_ids: serde_json::from_str(&r.text(5)).unwrap_or_default(),
            rows_loaded: r.i64(6),
            status: r.text(7),
            finished_at: r.text(8),
        };
        match target_table {
            Some(t) => self.store.db.query(
                &format!(
                    "SELECT {COLS} FROM load_run WHERE target_table = ?1 \
                     ORDER BY finished_at DESC LIMIT ?2"
                ),
                &[t.into(), to_i64(limit).into()],
                build,
            ),
            None => self.store.db.query(
                &format!("SELECT {COLS} FROM load_run ORDER BY finished_at DESC LIMIT ?1"),
                &[to_i64(limit).into()],
                build,
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only a successful load that consumed runs makes a table rivet's own.
    #[test]
    fn a_table_is_rivets_own_only_after_its_first_successful_load() {
        let s = StateStore::open_in_memory().unwrap();
        assert!(!s.loads().has_landed_load("p.d.t").unwrap());
        let mut compact = rec("compact", "p.d.t", &[], 0, "failed");
        compact.mode = "compact".into();
        s.loads().store_load(&compact).unwrap();
        assert!(
            !s.loads().has_unfinished_load("p.d.t").unwrap(),
            "a failed compact is no load"
        );
        s.loads()
            .store_load(&rec("skip", "p.d.t", &[], 0, "success"))
            .unwrap();
        assert!(
            !s.loads().has_landed_load("p.d.t").unwrap(),
            "an up-to-date skip wrote nothing"
        );
        for status in ["refused", "failed", "writing"] {
            s.loads()
                .store_load(&rec(status, "p.d.t", &["r1"], 0, status))
                .unwrap();
            assert_eq!(
                s.loads().has_unfinished_load("p.d.t").unwrap(),
                status != "refused",
                "a refused load wrote nothing"
            );
            assert!(
                !s.loads().has_landed_load("p.d.t").unwrap(),
                "a {status} load before any success does not make the table rivet's own"
            );
        }
        assert!(
            s.loads().loaded_source_run_ids("p.d.t").unwrap().is_empty(),
            "nor does it consume the run"
        );
        s.loads()
            .store_load(&rec("ok", "p.d.t", &["r1"], 5, "success"))
            .unwrap();
        assert!(s.loads().has_landed_load("p.d.t").unwrap());
        s.loads()
            .store_load(&rec("later", "p.d.t", &["r2"], 0, "failed"))
            .unwrap();
        assert!(
            s.loads().has_landed_load("p.d.t").unwrap(),
            "a later failure does not disown it"
        );
        assert!(!s.loads().has_landed_load("p.d.none").unwrap());
    }

    /// Only a successful compaction that merged rows counts; a load, a skip, a failure or another table does not.
    #[test]
    fn rows_were_merged_only_by_a_successful_compact_that_merged_some() {
        let s = StateStore::open_in_memory().unwrap();
        let compact = |id: &str, target: &str, rows, status: &str| {
            let mut r = rec(id, target, &[], rows, status);
            r.mode = "compact".into();
            r
        };
        s.loads()
            .store_load(&rec("load", "p.d.t", &["r1"], 9, "success"))
            .unwrap();
        s.loads()
            .store_load(&compact("skip", "p.d.t", 0, "success"))
            .unwrap();
        s.loads()
            .store_load(&compact("fail", "p.d.t", 4, "failed"))
            .unwrap();
        s.loads()
            .store_load(&compact("other", "p.d.other", 4, "success"))
            .unwrap();
        assert!(!s.loads().has_merged_rows("p.d.t").unwrap());
        s.loads()
            .store_load(&compact("ok", "p.d.t", 1, "success"))
            .unwrap();
        assert!(s.loads().has_merged_rows("p.d.t").unwrap());
    }

    /// A baseline leg is a loaded run this state recorded as a successful non-stream export.
    #[test]
    fn the_loaded_baseline_legs_are_the_successful_non_stream_runs_of_that_table() {
        let s = StateStore::open_in_memory().unwrap();
        let metric = |run: &str, mode: &str, status: &str, rows| {
            s.metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: "customers".into(),
                    run_id: run.into(),
                    total_rows: rows,
                    status: status.into(),
                    mode: Some(mode.into()),
                    ..Default::default()
                })
                .unwrap();
        };
        assert_eq!(s.loads().loaded_baseline_legs("p.d.t").unwrap(), (0, 0));
        metric("base", "keyset", "success", 0);
        metric("stream", "cdc", "success", 9);
        metric("crashed", "keyset", "failed", 4);
        metric("elsewhere", "keyset", "success", 6);
        assert_eq!(
            s.loads().loaded_baseline_legs("p.d.t").unwrap(),
            (0, 0),
            "a run nothing loaded into the table is not its leg"
        );
        s.loads()
            .store_load(&rec(
                "L1",
                "p.d.t",
                &["base", "stream", "crashed"],
                0,
                "success",
            ))
            .unwrap();
        s.loads()
            .store_load(&rec("L2", "p.d.other", &["elsewhere"], 6, "success"))
            .unwrap();
        assert_eq!(s.loads().loaded_baseline_legs("p.d.t").unwrap(), (1, 0));
        metric("rebase", "full", "success", 2);
        s.loads()
            .store_load(&rec("L3", "p.d.t", &["rebase"], 2, "success"))
            .unwrap();
        assert_eq!(s.loads().loaded_baseline_legs("p.d.t").unwrap(), (2, 2));
    }

    fn rec(load_id: &str, target: &str, runs: &[&str], rows: i64, status: &str) -> LoadRecord {
        LoadRecord {
            source_ident: String::new(),
            load_id: load_id.into(),
            export_name: "customers".into(),
            target_table: target.into(),
            warehouse: "bigquery".into(),
            mode: "cdc".into(),
            source_run_ids: runs.iter().map(|s| s.to_string()).collect(),
            rows_loaded: rows,
            status: status.into(),
            finished_at: format!("2026-01-01T00:00:0{}Z", load_id.len() % 10),
        }
    }

    /// The source-ownership guard reads `loaded_source_idents`.
    #[test]
    fn a_load_records_the_source_identity_the_ownership_guard_reads_back() {
        let s = StateStore::open_in_memory().unwrap();
        let mut r = rec("L1", "p.d.orders", &["r1"], 100, "success");
        r.source_ident = "postgres:public.orders".into();
        s.loads().store_load(&r).unwrap();

        assert_eq!(
            s.loads().loaded_source_idents("p.d.orders").unwrap(),
            vec!["postgres:public.orders".to_string()],
            "the guard cannot refuse a second source if the first one's identity was never stored"
        );

        let mut r2 = rec("L2", "p.d.orders", &["r2"], 50, "success");
        r2.source_ident = "mysql:rivet.orders".into();
        s.loads().store_load(&r2).unwrap();
        let mut got = s.loads().loaded_source_idents("p.d.orders").unwrap();
        got.sort();
        assert_eq!(
            got,
            vec![
                "mysql:rivet.orders".to_string(),
                "postgres:public.orders".to_string()
            ],
            "two sources under one target table must both be recorded — that pair IS the refusal"
        );

        let mut r3 = rec("L3", "p.d.other", &["r3"], 10, "success");
        r3.source_ident = String::new();
        s.loads().store_load(&r3).unwrap();
        assert!(
            s.loads()
                .loaded_source_idents("p.d.other")
                .unwrap()
                .is_empty(),
            "an unidentified load must not manufacture a phantom owner"
        );
    }

    #[test]
    fn a_load_whose_skip_set_write_fails_records_nothing() {
        let s = StateStore::open_in_memory().unwrap();
        s.exec_for_test(
            "CREATE TRIGGER fail_mark BEFORE INSERT ON loaded_source_run \
             BEGIN SELECT RAISE(ABORT, 'injected'); END;",
        );
        s.loads()
            .store_load(&rec("L1", "p.d.t", &["r1"], 10, "success"))
            .unwrap_err();
        assert!(
            s.loads()
                .recent_loads(Some("p.d.t"), 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn store_load_records_run_and_marks_source_runs() {
        let s = StateStore::open_in_memory().unwrap();
        s.loads()
            .store_load(&rec("L1", "p.d.customers", &["r1", "r2"], 100, "success"))
            .unwrap();

        let loaded = s.loads().loaded_source_run_ids("p.d.customers").unwrap();
        assert_eq!(loaded, HashSet::from(["r1".to_string(), "r2".to_string()]));
        assert!(
            s.loads()
                .loaded_source_run_ids("p.d.other")
                .unwrap()
                .is_empty()
        );

        let loads = s.loads().recent_loads(Some("p.d.customers"), 10).unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].rows_loaded, 100);
        assert_eq!(loads[0].source_run_ids, vec!["r1", "r2"]);
    }

    #[test]
    fn failed_load_leaves_its_source_runs_retryable() {
        let s = StateStore::open_in_memory().unwrap();
        s.loads()
            .store_load(&rec("L1", "p.d.t", &["r1", "r2"], 0, "failed"))
            .unwrap();
        assert!(
            s.loads().loaded_source_run_ids("p.d.t").unwrap().is_empty(),
            "a failed load must leave its runs retryable, never mark them loaded"
        );
        let loads = s.loads().recent_loads(Some("p.d.t"), 10).unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].status, "failed");
        assert_eq!(
            loads[0].source_run_ids,
            vec!["r1", "r2"],
            "the audit row still records what the failed load attempted"
        );

        s.loads()
            .store_load(&rec("L2", "p.d.t", &["r1", "r2"], 100, "success"))
            .unwrap();
        assert_eq!(
            s.loads().loaded_source_run_ids("p.d.t").unwrap(),
            HashSet::from(["r1".to_string(), "r2".to_string()])
        );
    }

    #[test]
    fn store_load_is_idempotent_on_load_id_and_source_run() {
        let s = StateStore::open_in_memory().unwrap();
        let r = rec("L1", "p.d.t", &["r1"], 10, "success");
        s.loads().store_load(&r).unwrap();
        s.loads().store_load(&r).unwrap();
        assert_eq!(s.loads().recent_loads(None, 10).unwrap().len(), 1);
        assert_eq!(s.loads().loaded_source_run_ids("p.d.t").unwrap().len(), 1);
    }

    #[test]
    fn recent_loads_filters_by_target_and_orders_newest_first() {
        let s = StateStore::open_in_memory().unwrap();
        s.loads()
            .store_load(&rec("La", "p.d.a", &["r1"], 1, "success"))
            .unwrap();
        s.loads()
            .store_load(&rec("Lbb", "p.d.b", &["r2"], 2, "success"))
            .unwrap();
        s.loads()
            .store_load(&rec("Lccc", "p.d.b", &["r3"], 3, "failed"))
            .unwrap();

        let all = s.loads().recent_loads(None, 10).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].load_id, "Lccc");

        let only_b = s.loads().recent_loads(Some("p.d.b"), 10).unwrap();
        assert_eq!(only_b.len(), 2);
        assert!(only_b.iter().all(|l| l.target_table == "p.d.b"));
    }

    /// Grade [`Loads::delivered_runs`] on `s` under names of `tag`: the runs of one prefix that loads of one table consumed, in any database.
    fn assert_delivered_runs(s: &StateStore, tag: &str) {
        let (table, prefix) = (format!("t{tag}"), format!("gs://b/{tag}/t/"));
        let load = |run: &str, table: &str, prefix: &str, db: &str, rows, mode, exported| {
            let run = format!("{tag}-{run}");
            s.runs()
                .begin_run(&run, "x", prefix, "2026-01-01T00:00:00Z")
                .unwrap();
            s.metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: "x".into(),
                    run_id: run.clone(),
                    total_rows: exported,
                    status: "success".into(),
                    mode: Some(String::from(mode)),
                    ..Default::default()
                })
                .unwrap();
            let id = format!("L-{run}");
            let mut r = rec(&id, &format!("{db}.{table}"), &[&run], rows, "success");
            r.export_name = table.into();
            s.loads().store_load(&r).unwrap();
        };
        let snapshot = format!("{prefix}snapshot/");
        let stream = format!("gs://b/{tag}/");
        load("base", &table, &snapshot, "home", 0, "keyset", 6);
        load("change", &table, &stream, "home", 5, "cdc", 5);
        load("idle", &table, &prefix, "home", 0, "cdc", 9);
        load("moved", &table, &prefix, "other", 2, "incremental", 2);
        load("prefix", &table, "gs://b/elsewhere/", "home", 3, "full", 3);
        load("table", "another", &prefix, "home", 3, "full", 3);
        let mut refused = rec("no", "home.t", &["unloaded"], 0, "refused");
        refused.export_name = table.clone();
        s.loads().store_load(&refused).unwrap();
        let got: Vec<(String, bool, bool)> = s
            .loads()
            .delivered_runs(&table, &prefix)
            .unwrap()
            .into_iter()
            .map(|r| (r.run_id, r.export_leg, r.carried_rows))
            .collect();
        let want = [
            ("base", true, true),
            ("change", false, true),
            ("idle", false, false),
            ("moved", true, true),
        ];
        assert_eq!(
            got,
            want.map(|(run, leg, rows)| (format!("{tag}-{run}"), leg, rows))
        );
    }

    #[test]
    fn sqlite_state_names_the_runs_a_table_was_loaded_from() {
        assert_delivered_runs(&StateStore::open_in_memory().unwrap(), "lite");
    }

    #[test]
    fn postgres_state_names_the_runs_a_table_was_loaded_from() {
        let Some(s) = StateStore::postgres_for_test() else {
            return;
        };
        assert_delivered_runs(&s, &format!("pg{}", std::process::id()));
    }
}

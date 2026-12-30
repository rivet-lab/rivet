//! Parallel-keyset crash-recovery ranges (`keyset_range`), feat/parallel-keyset iteration 2.

use crate::error::Result;
use crate::scalar::to_i64;

use crate::state::StateStore;
use crate::state::file_log;

/// One persisted range of a parallel keyset run.
#[derive(Debug, Clone)]
pub struct KeysetRangeRow {
    pub range_index: i64,
    /// Exclusive lower bound (`None` = -∞, the first range).
    pub lo: Option<String>,
    /// Inclusive upper bound (`None` = +∞, the last range).
    pub hi: Option<String>,
    pub done: bool,
    /// The highest key the committed range delivered (`None`: no rows, or committed before it was recorded).
    pub max_key: Option<String>,
}

/// A part a worker committed for its range — the `file_log` payload written atomically with the range's `done` flip.
pub struct KeysetRangePart {
    pub file_name: String,
    pub rows: i64,
    pub bytes: i64,
    pub content_fingerprint: String,
    pub content_md5: String,
}

/// The key ranges of a parallel keyset run.
pub struct KeysetRanges<'a> {
    pub(super) store: &'a StateStore,
}

impl KeysetRanges<'_> {
    /// Persist the sampled ranges of a FRESH parallel keyset run (all `done=0`), replacing any prior set for this export.
    pub fn persist_keyset_ranges(
        &self,
        export_name: &str,
        source: &str,
        run_id: &str,
        key_column: &str,
        ranges: &[(Option<String>, Option<String>)],
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        self.store.db.transaction(|| {
            self.clear_keyset_ranges(export_name, source)?;
            for (idx, (lo, hi)) in ranges.iter().enumerate() {
                self.store.db.execute(
                    "INSERT INTO keyset_range \
                     (export_name, source, run_id, range_index, lo, hi, done, updated_at, key_column) \
                     VALUES (?1, ?8, ?2, ?3, ?4, ?5, 0, ?6, ?7)",
                    &[
                        export_name.into(),
                        run_id.into(),
                        to_i64(idx).into(),
                        lo.clone().into(),
                        hi.clone().into(),
                        now.as_str().into(),
                        key_column.into(),
                        source.into(),
                    ],
                )?;
            }
            Ok(())
        })
    }

    /// Add the open-ended range `(lo, +inf)` as range `range_index` of the resumed run `run_id`, not done.
    pub fn append_keyset_range(
        &self,
        export_name: &str,
        source: &str,
        run_id: &str,
        key_column: &str,
        range_index: i64,
        lo: &str,
    ) -> Result<()> {
        self.store.db.execute(
            "INSERT INTO keyset_range \
             (export_name, source, run_id, range_index, lo, hi, done, updated_at, key_column) \
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, 0, ?6, ?7)",
            &[
                export_name.into(),
                source.into(),
                run_id.into(),
                range_index.into(),
                lo.into(),
                chrono::Utc::now().to_rfc3339().into(),
                key_column.into(),
            ],
        )?;
        Ok(())
    }

    /// Mark range `range_index` of run `run_id` not done, so a resume reads it again from its lower bound.
    pub fn reopen_keyset_range(
        &self,
        export_name: &str,
        run_id: &str,
        range_index: i64,
    ) -> Result<()> {
        self.store.db.execute(
            "UPDATE keyset_range SET done = 0, max_key = NULL \
             WHERE export_name = ?1 AND run_id = ?2 AND range_index = ?3",
            &[export_name.into(), run_id.into(), range_index.into()],
        )?;
        Ok(())
    }

    /// Load the persisted ranges for a resuming run, ordered by `range_index`.
    pub fn load_keyset_ranges(
        &self,
        export_name: &str,
        run_id: &str,
        key_column: &str,
    ) -> Result<Vec<KeysetRangeRow>> {
        let sql = "SELECT range_index, lo, hi, done, max_key FROM keyset_range \
                   WHERE export_name = ?1 AND run_id = ?2 \
                     AND (key_column IS NULL OR key_column = ?3) \
                   ORDER BY range_index";
        self.store.db.query(
            sql,
            &[export_name.into(), run_id.into(), key_column.into()],
            |r| KeysetRangeRow {
                range_index: r.i64(0),
                lo: r.opt_text(1),
                hi: r.opt_text(2),
                done: r.i64(3) != 0,
                max_key: r.opt_text(4),
            },
        )
    }

    /// Whether ranges are persisted for `run_id` (on `key_column`, or on any key when `None`).
    pub fn has_keyset_ranges(
        &self,
        export_name: &str,
        run_id: &str,
        key_column: Option<&str>,
    ) -> Result<bool> {
        let rows = match key_column {
            Some(key) => self.load_keyset_ranges(export_name, run_id, key)?.len(),
            None => self
                .store
                .db
                .query(
                    "SELECT 1 FROM keyset_range WHERE export_name = ?1 AND run_id = ?2 LIMIT 1",
                    &[export_name.into(), run_id.into()],
                    |r| r.i64(0),
                )?
                .len(),
        };
        Ok(rows > 0)
    }

    /// Clear the persisted ranges of an export's stream under `source`.
    pub fn clear_keyset_ranges(&self, export_name: &str, source: &str) -> Result<()> {
        self.store.db.execute(
            "DELETE FROM keyset_range WHERE export_name = ?1 AND source = ?2",
            &[export_name.into(), source.into()],
        )?;
        Ok(())
    }

    /// Atomically COMMIT a completed range from a worker thread.
    pub fn commit_keyset_range(
        &self,
        run_id: &str,
        export_name: &str,
        (range_index, max_key): (i64, Option<&str>),
        parts: &[KeysetRangePart],
        format: &str,
        compression: Option<&str>,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let file_sql = "INSERT INTO file_log \
             (run_id, export_name, file_name, row_count, bytes, format, compression, created_at, content_fingerprint, content_md5) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)";
        let done_sql = "UPDATE keyset_range SET done = 1, updated_at = ?1, max_key = ?5 \
             WHERE export_name = ?2 AND range_index = ?3 AND run_id = ?4";
        self.store.db.transaction(|| {
            for p in parts {
                self.store.db.execute(
                    file_sql,
                    &[
                        run_id.into(),
                        export_name.into(),
                        p.file_name.as_str().into(),
                        p.rows.into(),
                        p.bytes.into(),
                        format.into(),
                        compression.into(),
                        now.as_str().into(),
                        file_log::recorded(&p.content_fingerprint).into(),
                        file_log::recorded(&p.content_md5).into(),
                    ],
                )?;
            }
            self.store.db.execute(
                done_sql,
                &[
                    now.as_str().into(),
                    export_name.into(),
                    range_index.into(),
                    run_id.into(),
                    max_key.into(),
                ],
            )?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::keyset_range::{KeysetRangePart, KeysetRangeRow};

    fn store() -> StateStore {
        StateStore::open_in_memory().expect("in-memory store")
    }

    #[test]
    fn a_failed_range_set_rewrite_keeps_the_prior_set() {
        let s = store();
        s.keyset_ranges()
            .persist_keyset_ranges(
                "exp",
                "src",
                "run-1",
                "id",
                &[(None, Some("5".into())), (Some("5".into()), None)],
            )
            .unwrap();
        s.exec_for_test(
            "CREATE TRIGGER fail_range BEFORE INSERT ON keyset_range \
             BEGIN SELECT RAISE(ABORT, 'injected'); END;",
        );
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "src", "run-2", "id", &[(None, None)])
            .unwrap_err();
        assert_eq!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-1", "id")
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn a_range_whose_done_flip_fails_records_no_parts() {
        let s = store();
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "src", "run-1", "id", &[(None, None)])
            .unwrap();
        s.exec_for_test(
            "CREATE TRIGGER fail_done BEFORE UPDATE ON keyset_range \
             BEGIN SELECT RAISE(ABORT, 'injected'); END;",
        );
        let part = KeysetRangePart {
            file_name: "p0.parquet".into(),
            rows: 3,
            bytes: 30,
            content_fingerprint: String::new(),
            content_md5: String::new(),
        };
        s.keyset_ranges()
            .commit_keyset_range("run-1", "exp", (0, None), &[part], "parquet", None)
            .unwrap_err();
        assert!(s.parts().get_files(Some("exp"), 10).unwrap().is_empty());
    }

    #[test]
    fn persist_then_load_round_trips_ranges_all_not_done() {
        let s = store();
        let ranges = vec![
            (None, Some("k0500".to_string())),
            (Some("k0500".to_string()), Some("k1000".to_string())),
            (Some("k1000".to_string()), None),
        ];
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "src", "run-1", "id", &ranges)
            .unwrap();
        let loaded = s
            .keyset_ranges()
            .load_keyset_ranges("exp", "run-1", "id")
            .unwrap();
        assert_eq!(loaded.len(), 3);
        assert_eq!(loaded[0].lo, None);
        assert_eq!(loaded[0].hi.as_deref(), Some("k0500"));
        assert_eq!(loaded[2].hi, None);
        assert!(loaded.iter().all(|r| !r.done), "fresh ranges are not done");
    }

    #[test]
    fn a_resumed_run_gains_an_open_range_and_reopens_one_of_its_own() {
        let s = store();
        let two = [
            (None, Some("500".to_string())),
            (Some("500".to_string()), None),
        ];
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "src", "run-1", "id", &two)
            .unwrap();
        s.keyset_ranges()
            .persist_keyset_ranges("other", "src", "run-1", "id", &two)
            .unwrap();
        for export in ["exp", "other"] {
            for range in 0..2 {
                s.keyset_ranges()
                    .commit_keyset_range(
                        "run-1",
                        export,
                        (range, Some("900")),
                        &[],
                        "parquet",
                        None,
                    )
                    .unwrap();
            }
        }
        s.keyset_ranges()
            .append_keyset_range("exp", "src", "run-1", "id", 2, "900")
            .unwrap();
        s.keyset_ranges()
            .reopen_keyset_range("exp", "run-1", 1)
            .unwrap();
        let ranges = |export: &str| -> Vec<String> {
            let rows = s
                .keyset_ranges()
                .load_keyset_ranges(export, "run-1", "id")
                .unwrap();
            let worded = |r: &KeysetRangeRow| {
                let key = |k: &Option<String>| k.clone().unwrap_or_else(|| "-".into());
                let (lo, hi, top) = (key(&r.lo), key(&r.hi), key(&r.max_key));
                format!("{} ({lo}, {hi}] done={} top={top}", r.range_index, r.done)
            };
            rows.iter().map(worded).collect()
        };
        assert_eq!(
            ranges("exp"),
            [
                "0 (-, 500] done=true top=900",
                "1 (500, -] done=false top=-",
                "2 (900, -] done=false top=-",
            ]
        );
        assert_eq!(
            ranges("other"),
            [
                "0 (-, 500] done=true top=900",
                "1 (500, -] done=true top=900",
            ],
            "another export's ranges"
        );
        assert_eq!(
            s.db.query(
                "SELECT source FROM keyset_range WHERE range_index = 2",
                &[],
                |r| r.text(0)
            )
            .unwrap(),
            ["src"]
        );
    }

    /// The recipe's `chunk_by_key` changed between the crash and the resume.
    #[test]
    fn persisted_ranges_are_not_reloaded_for_a_different_key_column() {
        let s = store();
        s.keyset_ranges()
            .persist_keyset_ranges(
                "exp",
                "src",
                "run-1",
                "id",
                &[(None, Some("500".into())), (Some("500".into()), None)],
            )
            .unwrap();
        assert!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-1", "order_no")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-1", "id")
                .unwrap()
                .len(),
            2
        );
        s.db.execute("UPDATE keyset_range SET key_column = NULL", &[])
            .unwrap();
        assert_eq!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-1", "order_no")
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn load_with_a_different_run_id_returns_nothing() {
        let s = store();
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "src", "run-1", "id", &[(None, None)])
            .unwrap();
        assert!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-2", "id")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn commit_range_via_a_worker_held_store_marks_only_its_own_row_done_and_records_parts() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, "# test").unwrap();
        let s = StateStore::open(cfg.to_str().unwrap()).unwrap();
        let ranges = vec![
            (None, Some("k5".to_string())),
            (Some("k5".to_string()), None),
        ];
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "src", "run-1", "id", &ranges)
            .unwrap();

        let worker = StateStore::open_at_ref(s.state_ref()).unwrap();
        worker
            .keyset_ranges()
            .commit_keyset_range(
                "run-1",
                "exp",
                (1, Some("k9")),
                &[KeysetRangePart {
                    file_name: "exp_run-1_pk_w1_0.parquet".to_string(),
                    rows: 42,
                    bytes: 100,
                    content_fingerprint: String::new(),
                    content_md5: String::new(),
                }],
                "parquet",
                Some("zstd"),
            )
            .unwrap();

        let loaded = s
            .keyset_ranges()
            .load_keyset_ranges("exp", "run-1", "id")
            .unwrap();
        assert!(!loaded[0].done, "range 0 untouched");
        assert!(loaded[1].done, "range 1 committed → done");
        assert_eq!(
            loaded[0].max_key, None,
            "an open range has delivered nothing"
        );
        assert_eq!(
            loaded[1].max_key.as_deref(),
            Some("k9"),
            "the committed range keeps the highest key it delivered"
        );
        let files = s.parts().list_files_for_run("run-1").unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].file_name, "exp_run-1_pk_w1_0.parquet");
        assert_eq!(files[0].row_count, 42);
    }

    #[test]
    fn clear_removes_all_ranges_for_the_export() {
        let s = store();
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "src", "run-1", "id", &[(None, None)])
            .unwrap();
        s.keyset_ranges().clear_keyset_ranges("exp", "src").unwrap();
        assert!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-1", "id")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn two_sources_of_one_export_name_keep_their_own_ranges() {
        let s = StateStore::open_in_memory().unwrap();
        let one = [(None, None)];
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "pg/a", "run-a", "id", &one)
            .unwrap();
        s.keyset_ranges()
            .persist_keyset_ranges("exp", "pg/b", "run-b", "id", &one)
            .expect("the same range index under another source");
        assert_eq!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-a", "id")
                .unwrap()
                .len(),
            1
        );
        s.keyset_ranges()
            .clear_keyset_ranges("exp", "pg/b")
            .unwrap();
        assert_eq!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-a", "id")
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            s.keyset_ranges()
                .load_keyset_ranges("exp", "run-b", "id")
                .unwrap()
                .len(),
            0
        );
    }
}

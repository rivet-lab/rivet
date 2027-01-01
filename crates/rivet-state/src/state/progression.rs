//! Committed / verified export progression (Epic G — ADR-0008).

use chrono::{DateTime, Utc};

use crate::error::Result;
use crate::state::StateStore;

/// One export's progression record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportProgression {
    pub export_name: String,
    pub committed: Option<Boundary>,
    pub verified: Option<Boundary>,
}

/// A single boundary snapshot (committed or verified).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Boundary {
    pub strategy: String,
    pub run_id: Option<String>,
    pub cursor: Option<String>,
    pub chunk_index: Option<i64>,
    pub at: DateTime<Utc>,
}

/// How far each export has committed and verified.
pub struct Progression<'a> {
    pub(super) store: &'a StateStore,
}

impl Progression<'_> {
    /// Record a successful incremental commit: `cursor` is the max value written to destination in this run.
    pub fn record_committed_incremental(
        &self,
        export_name: &str,
        source: &str,
        cursor: &str,
        run_id: &str,
    ) -> Result<()> {
        if let Some(stored) = self.committed_cursor(export_name, source)?
            && !cursor_advances(&stored, cursor)
        {
            return Ok(());
        }
        let now = Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_progression (
                export_name, source,
                last_committed_strategy, last_committed_cursor, last_committed_chunk_index,
                last_committed_run_id, last_committed_at
             ) VALUES (?1, ?2, 'incremental', ?3, NULL, ?4, ?5)
             ON CONFLICT(export_name, source) DO UPDATE SET
                last_committed_strategy = 'incremental',
                last_committed_cursor = excluded.last_committed_cursor,
                last_committed_chunk_index = NULL,
                last_committed_run_id = excluded.last_committed_run_id,
                last_committed_at = excluded.last_committed_at";
        self.store.db.execute(
            sql,
            &[
                export_name.into(),
                source.into(),
                cursor.into(),
                run_id.into(),
                now.into(),
            ],
        )?;
        Ok(())
    }

    /// Stored committed cursor of `export_name` on `source`.
    fn committed_cursor(&self, export_name: &str, source: &str) -> Result<Option<String>> {
        let sql = "SELECT last_committed_cursor FROM export_progression \
                   WHERE export_name = ?1 AND source = ?2";
        Ok(self
            .store
            .db
            .query_opt(sql, &[export_name.into(), source.into()], |r| r.opt_text(0))?
            .flatten())
    }

    /// Stored chunked boundary index for `column` (`last_committed_chunk_index` / `last_verified_chunk_index`).
    fn chunk_boundary_index(
        &self,
        export_name: &str,
        source: &str,
        column: &str,
    ) -> Result<Option<i64>> {
        let sql = format!(
            "SELECT {column} FROM export_progression WHERE export_name = ?1 AND source = ?2"
        );
        Ok(self
            .store
            .db
            .query_opt(&sql, &[export_name.into(), source.into()], |r| r.opt_i64(0))?
            .flatten())
    }

    /// Record a successful chunked-run commit: the highest completed `chunk_index` for this run.
    pub fn record_committed_chunked(
        &self,
        export_name: &str,
        source: &str,
        highest_chunk_index: i64,
        run_id: &str,
    ) -> Result<()> {
        if let Some(stored) =
            self.chunk_boundary_index(export_name, source, "last_committed_chunk_index")?
            && highest_chunk_index < stored
        {
            return Ok(());
        }
        let now = Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_progression (
                export_name, source,
                last_committed_strategy, last_committed_cursor, last_committed_chunk_index,
                last_committed_run_id, last_committed_at
             ) VALUES (?1, ?2, 'chunked', NULL, ?3, ?4, ?5)
             ON CONFLICT(export_name, source) DO UPDATE SET
                last_committed_strategy = 'chunked',
                last_committed_cursor = NULL,
                last_committed_chunk_index = excluded.last_committed_chunk_index,
                last_committed_run_id = excluded.last_committed_run_id,
                last_committed_at = excluded.last_committed_at";
        self.store.db.execute(
            sql,
            &[
                export_name.into(),
                source.into(),
                highest_chunk_index.into(),
                run_id.into(),
                now.into(),
            ],
        )?;
        Ok(())
    }

    /// Record a successful reconcile: all partitions in `run_id` matched.
    pub fn record_verified_chunked(
        &self,
        export_name: &str,
        source: &str,
        highest_chunk_index: i64,
        run_id: &str,
    ) -> Result<()> {
        if let Some(stored) =
            self.chunk_boundary_index(export_name, source, "last_verified_chunk_index")?
            && highest_chunk_index < stored
        {
            return Ok(());
        }
        let now = Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_progression (
                export_name, source,
                last_verified_strategy, last_verified_cursor, last_verified_chunk_index,
                last_verified_run_id, last_verified_at
             ) VALUES (?1, ?2, 'chunked', NULL, ?3, ?4, ?5)
             ON CONFLICT(export_name, source) DO UPDATE SET
                last_verified_strategy = 'chunked',
                last_verified_cursor = NULL,
                last_verified_chunk_index = excluded.last_verified_chunk_index,
                last_verified_run_id = excluded.last_verified_run_id,
                last_verified_at = excluded.last_verified_at";
        self.store.db.execute(
            sql,
            &[
                export_name.into(),
                source.into(),
                highest_chunk_index.into(),
                run_id.into(),
                now.into(),
            ],
        )?;
        Ok(())
    }

    /// The boundaries `source` holds for `export_name`.
    pub fn get_progression(&self, export_name: &str, source: &str) -> Result<ExportProgression> {
        let held = self.list_progression(source)?;
        Ok(held
            .into_iter()
            .find(|p| p.export_name == export_name)
            .unwrap_or_else(|| ExportProgression {
                export_name: export_name.to_string(),
                committed: None,
                verified: None,
            }))
    }

    /// Delete the boundaries `source` holds for an export, with those a release up to 0.35 stored without a source.
    pub fn delete_progression(&self, export_name: &str, source: &str) -> Result<usize> {
        self.store.db.execute(
            "DELETE FROM export_progression WHERE export_name = ?1 AND source IN (?2, '')",
            &[export_name.into(), source.into()],
        )
    }

    /// The boundaries of every export on `source`; one it has not recorded yet is the one a release up to 0.35 stored without a source.
    pub fn list_progression(&self, source: &str) -> Result<Vec<ExportProgression>> {
        let sql = "SELECT export_name,
                        last_committed_strategy, last_committed_cursor, last_committed_chunk_index,
                        last_committed_run_id, last_committed_at,
                        last_verified_strategy, last_verified_cursor, last_verified_chunk_index,
                        last_verified_run_id, last_verified_at
                 FROM export_progression WHERE source IN (?1, '')
                 ORDER BY export_name, source DESC";
        let rows = self
            .store
            .db
            .query(sql, &[source.into()], |r| ExportProgression {
                export_name: r.text(0),
                committed: boundary_from_row(
                    r.opt_text(1),
                    r.opt_text(2),
                    r.opt_i64(3),
                    r.opt_text(4),
                    r.opt_text(5),
                ),
                verified: boundary_from_row(
                    r.opt_text(6),
                    r.opt_text(7),
                    r.opt_i64(8),
                    r.opt_text(9),
                    r.opt_text(10),
                ),
            })?;
        let mut held: Vec<ExportProgression> = vec![];
        for row in rows {
            match held.last_mut().filter(|p| p.export_name == row.export_name) {
                Some(own) => {
                    own.committed = own.committed.take().or(row.committed);
                    own.verified = own.verified.take().or(row.verified);
                }
                None => held.push(row),
            }
        }
        Ok(held)
    }
}

/// True when `new` advances strictly past `stored` under cursor ordering.
fn cursor_advances(stored: &str, new: &str) -> bool {
    if let (Ok(a), Ok(b)) = (stored.parse::<i128>(), new.parse::<i128>()) {
        return b > a;
    }
    if let (Ok(a), Ok(b)) = (stored.parse::<f64>(), new.parse::<f64>())
        && let Some(ord) = b.partial_cmp(&a)
    {
        return ord.is_gt();
    }
    new > stored
}

fn boundary_from_row(
    strategy: Option<String>,
    cursor: Option<String>,
    chunk_index: Option<i64>,
    run_id: Option<String>,
    at: Option<String>,
) -> Option<Boundary> {
    let strategy = strategy?;
    let at = at
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))?;
    Some(Boundary {
        strategy,
        run_id,
        cursor,
        chunk_index,
        at,
    })
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::progression::cursor_advances;

    fn store() -> StateStore {
        StateStore::open_in_memory().expect("in-memory store")
    }

    #[test]
    fn progression_unknown_export_returns_empty() {
        let s = store();
        let p = s.progression().get_progression("orders", "a").unwrap();
        assert!(p.committed.is_none());
        assert!(p.verified.is_none());
    }

    #[test]
    fn committed_chunked_boundary_does_not_regress() {
        let s = store();
        s.progression()
            .record_committed_chunked("orders", "a", 40, "runA")
            .unwrap();
        s.progression()
            .record_committed_chunked("orders", "a", 9, "runB")
            .unwrap();
        let p = s.progression().get_progression("orders", "a").unwrap();
        let idx = p
            .committed
            .expect("committed boundary present")
            .chunk_index
            .expect("chunked boundary carries a chunk_index");
        assert_eq!(idx, 40, "boundary must not regress from 40 to 9");
        s.progression()
            .record_committed_chunked("orders", "a", 55, "runC")
            .unwrap();
        let idx2 = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap()
            .chunk_index
            .unwrap();
        assert_eq!(idx2, 55, "a higher index must advance the boundary");

        s.progression()
            .record_committed_chunked("orders", "a", 55, "runD")
            .unwrap();
        let c = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(
            c.chunk_index.unwrap(),
            55,
            "the boundary itself is unchanged — this is not an advance"
        );
        assert_eq!(
            c.run_id.as_deref(),
            Some("runD"),
            "...but the run that last committed it MUST refresh, or the answer to \
             `when was this last committed` freezes at the first run that ever hit \
             this count"
        );
    }

    #[test]
    fn committed_incremental_records_cursor_and_run() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "2024-06-01", "run-1")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.strategy, "incremental");
        assert_eq!(b.cursor.as_deref(), Some("2024-06-01"));
        assert_eq!(b.chunk_index, None);
        assert_eq!(b.run_id.as_deref(), Some("run-1"));
    }

    #[test]
    fn committed_cursor_does_not_regress_lexicographically() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "2024-06-10", "run-10")
            .unwrap();
        s.progression()
            .record_committed_incremental("orders", "a", "2024-01-01", "run-01")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("2024-06-10"));
    }

    #[test]
    fn committed_chunked_records_chunk_index() {
        let s = store();
        s.progression()
            .record_committed_chunked("orders", "a", 41, "run-A")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.strategy, "chunked");
        assert_eq!(b.chunk_index, Some(41));
        assert_eq!(b.cursor, None);
    }

    #[test]
    fn verified_and_committed_are_independent() {
        let s = store();
        s.progression()
            .record_committed_chunked("orders", "a", 10, "run-A")
            .unwrap();
        s.progression()
            .record_verified_chunked("orders", "a", 5, "run-A")
            .unwrap();
        let p = s.progression().get_progression("orders", "a").unwrap();
        assert_eq!(p.committed.as_ref().unwrap().chunk_index, Some(10));
        assert_eq!(p.verified.as_ref().unwrap().chunk_index, Some(5));
    }

    #[test]
    fn switching_strategy_updates_committed_row() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "2024-01-01", "inc-1")
            .unwrap();
        s.progression()
            .record_committed_chunked("orders", "a", 7, "chunk-1")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.strategy, "chunked");
        assert_eq!(b.chunk_index, Some(7));
        assert_eq!(b.cursor, None);
    }

    #[test]
    fn roast_committed_numeric_cursor_advances_past_lexicographic_boundary() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "999", "run-999")
            .unwrap();
        s.progression()
            .record_committed_incremental("orders", "a", "1000", "run-1000")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(
            b.cursor.as_deref(),
            Some("1000"),
            "numeric cursor must advance from 999 to 1000, but the lexicographic \
             TEXT comparison froze the committed boundary at {:?}",
            b.cursor
        );
    }

    #[test]
    fn committed_numeric_cursor_does_not_regress() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "1000", "run-1000")
            .unwrap();
        s.progression()
            .record_committed_incremental("orders", "a", "999", "run-999")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("1000"));
        assert_eq!(
            b.run_id.as_deref(),
            Some("run-1000"),
            "non-advancing commit must leave the boundary row untouched"
        );
    }

    #[test]
    fn committed_float_cursor_advances_across_integer_boundary() {
        let s = store();
        s.progression()
            .record_committed_incremental("scores", "a", "9.9", "run-1")
            .unwrap();
        s.progression()
            .record_committed_incremental("scores", "a", "10", "run-2")
            .unwrap();
        let b = s
            .progression()
            .get_progression("scores", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("10"));
        s.progression()
            .record_committed_incremental("scores", "a", "9.95", "run-3")
            .unwrap();
        let b = s
            .progression()
            .get_progression("scores", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("10"), "9.95 must not regress 10");
    }

    #[test]
    fn committed_equal_cursor_is_a_no_op() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "100", "run-1")
            .unwrap();
        s.progression()
            .record_committed_incremental("orders", "a", "100", "run-2")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("100"));
        assert_eq!(
            b.run_id.as_deref(),
            Some("run-1"),
            "an equal cursor does not advance; the row must stay untouched"
        );
    }

    #[test]
    fn committed_rfc3339_cursor_advances_and_does_not_regress() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "2024-06-01T00:00:00Z", "run-1")
            .unwrap();
        s.progression()
            .record_committed_incremental("orders", "a", "2024-06-02T00:00:00Z", "run-2")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("2024-06-02T00:00:00Z"));
        s.progression()
            .record_committed_incremental("orders", "a", "2024-05-31T00:00:00Z", "run-3")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("2024-06-02T00:00:00Z"));
    }

    #[test]
    fn committed_mixed_kind_cursor_falls_back_to_string_order() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "abc", "run-1")
            .unwrap();
        s.progression()
            .record_committed_incremental("orders", "a", "123", "run-2")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("abc"));
    }

    #[test]
    fn committed_large_integer_cursor_compares_exactly() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "9007199254740992", "run-1")
            .unwrap();
        s.progression()
            .record_committed_incremental("orders", "a", "9007199254740993", "run-2")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.cursor.as_deref(), Some("9007199254740993"));
    }

    #[test]
    fn switching_chunked_to_incremental_writes_cursor() {
        let s = store();
        s.progression()
            .record_committed_chunked("orders", "a", 7, "chunk-1")
            .unwrap();
        s.progression()
            .record_committed_incremental("orders", "a", "100", "inc-1")
            .unwrap();
        let b = s
            .progression()
            .get_progression("orders", "a")
            .unwrap()
            .committed
            .unwrap();
        assert_eq!(b.strategy, "incremental");
        assert_eq!(b.cursor.as_deref(), Some("100"));
        assert_eq!(b.chunk_index, None);
    }

    #[test]
    fn cursor_advances_orders_numbers_strings_and_nan() {
        assert!(cursor_advances("999", "1000"));
        assert!(!cursor_advances("1000", "999"));
        assert!(!cursor_advances("100", "100"));
        assert!(cursor_advances("9.9", "10"));
        assert!(cursor_advances("-5", "-4"));
        assert!(cursor_advances("2024-01-01", "2024-06-10"));
        assert!(cursor_advances("NaN", "inf"));
        assert!(!cursor_advances("inf", "NaN"));
    }

    #[test]
    fn delete_progression_removes_only_the_named_export() {
        let s = store();
        s.progression()
            .record_committed_incremental("orders", "a", "100", "run-o")
            .unwrap();
        s.progression()
            .record_committed_incremental("users", "a", "9", "run-u")
            .unwrap();

        assert_eq!(
            s.progression().delete_progression("orders", "a").unwrap(),
            1,
            "deleting an existing progression row reports one row removed"
        );
        assert!(
            s.progression()
                .get_progression("orders", "a")
                .unwrap()
                .committed
                .is_none()
        );
        assert!(
            s.progression()
                .get_progression("users", "a")
                .unwrap()
                .committed
                .is_some(),
            "delete must be scoped to the named export"
        );
        assert_eq!(
            s.progression().delete_progression("orders", "a").unwrap(),
            0,
            "deleting an absent progression row is a no-op (zero rows)"
        );
    }

    #[test]
    fn list_progression_sorted_by_name() {
        let s = store();
        s.progression()
            .record_committed_incremental("gamma", "a", "3", "r")
            .unwrap();
        s.progression()
            .record_committed_incremental("alpha", "a", "1", "r")
            .unwrap();
        s.progression()
            .record_committed_incremental("beta", "a", "2", "r")
            .unwrap();
        let all = s.progression().list_progression("a").unwrap();
        let names: Vec<_> = all.iter().map(|p| p.export_name.as_str()).collect();
        assert_eq!(names, vec!["alpha", "beta", "gamma"]);
    }

    /// Two configs with an export of one name hold a boundary each; one stored without a source shows until the source records its own.
    #[test]
    fn a_boundary_is_of_its_source() {
        let s = store();
        let p = s.progression();
        let committed = |source: &str| {
            let held = p.get_progression("orders", source).unwrap().committed;
            held.and_then(|b| b.chunk_index)
        };
        let verified = |source: &str| {
            let held = p.get_progression("orders", source).unwrap().verified;
            held.and_then(|b| b.chunk_index)
        };
        p.record_committed_chunked("orders", "", 40, "old").unwrap();
        p.record_verified_chunked("orders", "", 40, "old").unwrap();
        assert_eq!((committed("a"), verified("a")), (Some(40), Some(40)));
        p.record_committed_chunked("orders", "b", 3, "rb").unwrap();
        assert_eq!((committed("b"), verified("b")), (Some(3), Some(40)));
        p.record_committed_chunked("orders", "a", 50, "ra").unwrap();
        assert_eq!((committed("a"), committed("b")), (Some(50), Some(3)));
        assert_eq!(p.list_progression("a").unwrap().len(), 1);
        assert_eq!(p.delete_progression("orders", "a").unwrap(), 2);
        assert_eq!((committed("a"), committed("b")), (None, Some(3)));
    }
}

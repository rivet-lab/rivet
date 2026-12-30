//! Data shape drift tracking (Epic 8).

use crate::scalar::{count_u64, to_f64, to_i64};
use std::collections::BTreeMap;

use crate::error::Result;

use crate::state::schema::Schemas;

/// One column whose observed max byte length grew beyond the configured threshold.
pub struct ShapeWarning {
    pub column: String,
    pub stored_max_bytes: u64,
    pub current_max_bytes: u64,
    /// `current_max_bytes / stored_max_bytes` — always > `warn_factor`.
    pub growth_factor: f64,
}

impl Schemas<'_> {
    /// Return the stored per-column max byte lengths for `export_name`.
    pub(crate) fn get_shape_stats(&self, export_name: &str) -> Result<BTreeMap<String, u64>> {
        Ok(self
            .store
            .db
            .query(
                "SELECT column_name, max_byte_len FROM export_shape WHERE export_name = ?1",
                &[export_name.into()],
                |r| (r.text(0), count_u64(r.i64(1))),
            )?
            .into_iter()
            .collect())
    }

    /// Upsert per-column max byte lengths, keeping the running maximum.
    pub(crate) fn store_shape_stats(
        &self,
        export_name: &str,
        stats: &BTreeMap<String, u64>,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let sql = "INSERT INTO export_shape (export_name, column_name, max_byte_len, updated_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(export_name, column_name) DO UPDATE SET
                     max_byte_len = CASE
                         WHEN excluded.max_byte_len > export_shape.max_byte_len
                         THEN excluded.max_byte_len
                         ELSE export_shape.max_byte_len END,
                     updated_at   = excluded.updated_at";
        for (col, &max_bytes) in stats {
            self.store.db.execute(
                sql,
                &[
                    export_name.into(),
                    col.as_str().into(),
                    to_i64(max_bytes).into(),
                    now.as_str().into(),
                ],
            )?;
        }
        Ok(())
    }

    /// Compare `current` run's per-column maxima against stored history.
    pub fn detect_shape_drift(
        &self,
        export_name: &str,
        current: &BTreeMap<String, u64>,
        warn_factor: f64,
    ) -> Result<Vec<ShapeWarning>> {
        let stored = self.get_shape_stats(export_name)?;
        let mut warnings = Vec::new();

        for (col, &current_max) in current {
            if let Some(&stored_max) = stored.get(col)
                && stored_max > 0
                && to_f64(current_max) > to_f64(stored_max) * warn_factor
            {
                warnings.push(ShapeWarning {
                    column: col.clone(),
                    stored_max_bytes: stored_max,
                    current_max_bytes: current_max,
                    growth_factor: to_f64(current_max) / to_f64(stored_max),
                });
            }
        }

        self.store_shape_stats(export_name, current)?;
        Ok(warnings)
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use std::collections::BTreeMap;

    fn store() -> StateStore {
        StateStore::open_in_memory().expect("in-memory store")
    }

    #[test]
    fn first_run_no_warnings() {
        let s = store();
        let stats: BTreeMap<String, u64> =
            [("notes".into(), 512u64), ("description".into(), 1024u64)].into();
        let warnings = s
            .schemas()
            .detect_shape_drift("orders", &stats, 2.0)
            .unwrap();
        assert!(warnings.is_empty(), "first run must not warn");
    }

    #[test]
    fn growth_below_threshold_no_warning() {
        let s = store();
        let v1: BTreeMap<String, u64> = [("body".into(), 1000u64)].into();
        s.schemas().detect_shape_drift("t", &v1, 2.0).unwrap();

        let v2: BTreeMap<String, u64> = [("body".into(), 1800u64)].into();
        let warnings = s.schemas().detect_shape_drift("t", &v2, 2.0).unwrap();
        assert!(warnings.is_empty());
    }

    /// Growth to exactly the factor is quiet, and so is a column that was empty before.
    #[test]
    fn growth_to_the_factor_or_from_nothing_is_quiet() {
        let s = store();
        let v1: BTreeMap<String, u64> = [("body".into(), 1000), ("note".into(), 0)].into();
        s.schemas().detect_shape_drift("t", &v1, 2.0).unwrap();

        let v2: BTreeMap<String, u64> = [("body".into(), 2000), ("note".into(), 5)].into();
        assert!(
            s.schemas()
                .detect_shape_drift("t", &v2, 2.0)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn growth_above_threshold_warns() {
        let s = store();
        let v1: BTreeMap<String, u64> = [("body".into(), 1000u64)].into();
        s.schemas().detect_shape_drift("t", &v1, 2.0).unwrap();

        let v2: BTreeMap<String, u64> = [("body".into(), 2500u64)].into();
        let warnings = s.schemas().detect_shape_drift("t", &v2, 2.0).unwrap();
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].column, "body");
        assert_eq!(warnings[0].stored_max_bytes, 1000);
        assert_eq!(warnings[0].current_max_bytes, 2500);
        assert!((warnings[0].growth_factor - 2.5).abs() < 0.01);
    }

    #[test]
    fn high_water_mark_advances_after_warning() {
        let s = store();
        let v1: BTreeMap<String, u64> = [("text".into(), 100u64)].into();
        s.schemas().detect_shape_drift("t", &v1, 2.0).unwrap();

        let v2: BTreeMap<String, u64> = [("text".into(), 300u64)].into();
        s.schemas().detect_shape_drift("t", &v2, 2.0).unwrap();

        let v3: BTreeMap<String, u64> = [("text".into(), 450u64)].into();
        let warnings = s.schemas().detect_shape_drift("t", &v3, 2.0).unwrap();
        assert!(
            warnings.is_empty(),
            "must not re-warn after high-water mark advanced"
        );
    }

    #[test]
    fn new_column_in_later_run_no_warning() {
        let s = store();
        let v1: BTreeMap<String, u64> = [("id_str".into(), 36u64)].into();
        s.schemas().detect_shape_drift("t", &v1, 2.0).unwrap();

        let v2: BTreeMap<String, u64> =
            [("id_str".into(), 36u64), ("new_col".into(), 9999u64)].into();
        let warnings = s.schemas().detect_shape_drift("t", &v2, 2.0).unwrap();
        assert!(
            warnings.is_empty(),
            "new columns with no history must not warn"
        );
    }
}

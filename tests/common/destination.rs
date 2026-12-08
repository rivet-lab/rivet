//! A crash cell's destination as a second client reads it: every number comes from DuckDB, and rivet's own claim is checked against it.

use std::collections::BTreeSet;
use std::path::PathBuf;

use super::{declared_part_claims, duckdb_declared_dir_scalar, duckdb_dir_parquet_i64};

/// The out dir of a run, read only through DuckDB.
pub struct Destination {
    dir: PathBuf,
}

/// What DuckDB reads at a destination; the manifest's row claim was compared against it on the way in.
pub struct Delivered {
    declared: [i64; 4],
    physical: Vec<i64>,
}

impl Destination {
    /// The destination under `dir`.
    pub fn of(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// Reads the declared parts and every part on disk through DuckDB; panics when the manifests claim another row count than the declared parts hold.
    pub fn delivered(&self, id_column: &str) -> Delivered {
        let q = |expr: &str| duckdb_declared_dir_scalar(&self.dir, expr);
        let declared = [
            q("count(*)"),
            q(&format!("count(DISTINCT {id_column})")),
            q(&format!("CAST(min({id_column}) AS BIGINT)")),
            q(&format!("CAST(max({id_column}) AS BIGINT)")),
        ];
        let claimed: i64 = declared_part_claims(&self.dir)
            .iter()
            .map(|(_, rows)| rows)
            .sum();
        assert_eq!(
            claimed, declared[0],
            "the success manifests claim {claimed} rows over the parts they declare; DuckDB reads {}",
            declared[0]
        );
        Delivered {
            declared,
            physical: duckdb_dir_parquet_i64(&self.dir, id_column),
        }
    }
}

impl Delivered {
    /// Rows in the declared parts.
    pub fn declared_rows(&self) -> i64 {
        self.declared[0]
    }

    /// The declared parts hold `rows` rows of exactly the ids 1..=`ids`.
    pub fn assert_declared(&self, rows: i64, ids: i64, what: &str) {
        assert_eq!(
            self.declared,
            [rows, ids, 1, ids],
            "{what}: [rows, distinct ids, min id, max id] over the manifest-declared parts"
        );
    }

    /// Every part on disk, orphans included, holds exactly the ids 1..=`ids` and `rows` rows in all.
    pub fn assert_physical(&self, ids: i64, rows: i64, what: &str) {
        let got: BTreeSet<i64> = self.physical.iter().copied().collect();
        assert_eq!(
            got,
            (1..=ids).collect::<BTreeSet<i64>>(),
            "{what}: ids on disk"
        );
        assert_eq!(
            i64::try_from(self.physical.len()).expect("a small count"),
            rows,
            "{what}: physical rows on disk"
        );
    }
}

//! A crash cell's destination as a second client reads it: every number comes from DuckDB, and rivet's own claim is checked against it.

use std::collections::BTreeSet;
use std::path::PathBuf;

use rivet_scenarios::{Delivered, Destination};

use crate::common::{
    declared_part_claims, duckdb_declared_dir_pairs, duckdb_dir_parquet_i64, files_with_extension,
};

/// The out dir of a run, with the id column its parts hold and the DuckDB expression that reads their value.
pub struct DiskDestination {
    dir: PathBuf,
    id_column: &'static str,
    value_expr: &'static str,
}

impl DiskDestination {
    /// The destination under `dir`, whose parts carry `id_column` and a value read by `value_expr`.
    pub fn of(dir: PathBuf, id_column: &'static str, value_expr: &'static str) -> Self {
        Self {
            dir,
            id_column,
            value_expr,
        }
    }
}

impl Destination for DiskDestination {
    /// Parquet files in the out dir.
    fn parts(&self) -> usize {
        files_with_extension(&self.dir, "parquet").len()
    }

    /// `.json` files in the out dir.
    fn manifest_files(&self) -> usize {
        files_with_extension(&self.dir, "json").len()
    }

    /// DuckDB reads the declared parts and every part on disk; the manifests' row claim must equal what the declared parts hold.
    fn delivered(&self) -> Delivered {
        let id = self.id_column;
        let values = duckdb_declared_dir_pairs(&self.dir, id, self.value_expr);
        let ids: BTreeSet<i64> = values.iter().map(|(i, _)| *i).collect();
        let declared = [
            i64::try_from(values.len()).unwrap_or(i64::MAX),
            i64::try_from(ids.len()).unwrap_or(i64::MAX),
            ids.first().copied().unwrap_or(0),
            ids.last().copied().unwrap_or(0),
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
        Delivered::new(declared, values, duckdb_dir_parquet_i64(&self.dir, id))
    }
}

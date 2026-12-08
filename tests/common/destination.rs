//! A crash cell's destination as a second client reads it: every number comes from DuckDB, and rivet's own claim is checked against it.

use std::path::PathBuf;

use rivet_scenarios::{Delivered, Destination};

use super::{
    declared_part_claims, duckdb_declared_dir_scalar, duckdb_dir_parquet_i64, files_with_extension,
};

/// The out dir of a run, with the id column its parts hold.
pub struct DiskDestination {
    dir: PathBuf,
    id_column: &'static str,
}

impl DiskDestination {
    /// The destination under `dir`, whose parts carry `id_column`.
    pub fn of(dir: PathBuf, id_column: &'static str) -> Self {
        Self { dir, id_column }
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
        let q = |expr: &str| duckdb_declared_dir_scalar(&self.dir, expr);
        let declared = [
            q("count(*)"),
            q(&format!("count(DISTINCT {id})")),
            q(&format!("CAST(min({id}) AS BIGINT)")),
            q(&format!("CAST(max({id}) AS BIGINT)")),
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
        Delivered::new(declared, duckdb_dir_parquet_i64(&self.dir, id))
    }
}

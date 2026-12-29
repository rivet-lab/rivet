//! How many workers and how large a row group an export starts with.

use crate::config::SourceType;
use crate::init::TableInfo;
use crate::scalar::to_usize;
use crate::tuning::memory::{DEFAULT_MEM_BUDGET_MB, per_worker_rss_mb};

/// Suggest `target_row_group_mb` based on column shape.
pub(super) fn suggest_row_group_mb(info: &TableInfo) -> u64 {
    let wide_cols = info.columns.iter().filter(|c| {
        matches!(
            c.data_type.to_ascii_lowercase().as_str(),
            "text" | "varchar" | "character varying" | "jsonb" | "json" | "bytea"
        )
    });
    if wide_cols.count() >= 5 { 64 } else { 128 }
}

/// Suggested worker count — cost- *and* engine-aware (see `docs/bench/reports/REPORT_full_vs_parallel.md`).
pub(crate) fn suggest_parallel(
    rows: i64,
    avg_row_bytes: Option<i64>,
    source_type: SourceType,
) -> ParallelChoice {
    /// At/above this width a row is "wide" for the contention trade-off.
    const WIDE_BYTES: i64 = 1024;
    if crate::engines::of(source_type).init().wide_rows_one_worker
        && avg_row_bytes.is_some_and(|b| b >= WIDE_BYTES)
    {
        return ParallelChoice {
            workers: 1,
            wide_mysql_single: true,
        };
    }
    let by_rows = match rows {
        r if r < 500_000 => 1,
        _ => 2,
    };
    let workers = match avg_row_bytes {
        Some(b) => memory_capped_parallel(by_rows, b, DEFAULT_MEM_BUDGET_MB),
        None => by_rows,
    };
    ParallelChoice {
        workers,
        wide_mysql_single: false,
    }
}

/// The worker count `suggest_parallel` picked, *and why*.
pub(crate) struct ParallelChoice {
    pub(crate) workers: usize,
    /// Held at 1 because wide MySQL rows make a single scan beat chunked.
    pub(super) wide_mysql_single: bool,
}

/// Largest worker count whose predicted peak RSS stays within `budget_mb` (never below 1).
fn memory_capped_parallel(suggested: usize, avg_row_bytes: i64, budget_mb: u64) -> usize {
    const PROCESS_BASE_MB: u64 = 16;
    let per_worker = per_worker_rss_mb(avg_row_bytes).max(1);
    let max_by_mem =
        to_usize(((budget_mb.max(PROCESS_BASE_MB) - PROCESS_BASE_MB) / per_worker).max(1));
    suggested.min(max_by_mem)
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::init::InitYamlDestination;
    use crate::init::yaml_scaffold::generate_config;
    use crate::init::yaml_scaffold::parallel::{memory_capped_parallel, suggest_parallel};
    use crate::init::yaml_scaffold::test_support::{chunked_table, col, make_table};
    use crate::tuning::memory::{estimate_peak_rss_mb, per_worker_rss_mb};

    /// Cost+engine-aware parallelism (REPORT_full_vs_parallel.md).
    #[test]
    fn suggest_parallel_is_cost_and_engine_aware() {
        let big = 10_000_000;
        let wide = Some(4096);
        let narrow = Some(40);
        assert_eq!(suggest_parallel(big, wide, SourceType::Mysql).workers, 1);
        assert_eq!(
            suggest_parallel(500_000, wide, SourceType::Mysql).workers,
            1
        );
        assert_eq!(suggest_parallel(big, narrow, SourceType::Mysql).workers, 2);
        assert_eq!(
            suggest_parallel(big, narrow, SourceType::Postgres).workers,
            2
        );
        assert_eq!(suggest_parallel(big, wide, SourceType::Postgres).workers, 2);
        assert_eq!(suggest_parallel(big, wide, SourceType::Mssql).workers, 2);
        assert_eq!(suggest_parallel(big, None, SourceType::Mysql).workers, 2);
        for (rows, workers) in [(100_000, 1), (499_999, 1), (500_000, 2)] {
            assert_eq!(
                suggest_parallel(rows, None, SourceType::Postgres).workers,
                workers,
                "{rows} rows"
            );
        }
    }

    /// Correction #5: the peak-RSS estimate tracks the measured sweep (REPORT_full_vs_parallel.md) within ~10%, and over-estimates past 4 workers (the safe direction).
    #[test]
    fn peak_rss_estimate_matches_sweep() {
        let wide = 4096;
        let narrow = 40;
        let near = |est: u64, measured: u64| {
            let d = est.abs_diff(measured);
            assert!(
                d * 100 / measured <= 12,
                "estimate {est} too far from measured {measured}"
            );
        };
        near(estimate_peak_rss_mb(4, wide), 444);
        near(estimate_peak_rss_mb(1, narrow), 34);
        near(estimate_peak_rss_mb(4, narrow), 92);
        near(estimate_peak_rss_mb(8, narrow), 169);
        assert_eq!(per_worker_rss_mb(40), 18);
        assert!(per_worker_rss_mb(65_536) <= 130, "must clamp to ceiling");
    }

    /// The memory cap reduces workers only when the predicted peak would breach the budget.
    #[test]
    fn memory_cap_binds_only_under_budget() {
        assert_eq!(memory_capped_parallel(4, 4096, 256), 2);
        assert_eq!(memory_capped_parallel(4, 4096, 2048), 4);
        assert_eq!(memory_capped_parallel(4, 65_536, 1), 1);
        let two = 2 * per_worker_rss_mb(4096) + 16;
        assert_eq!(memory_capped_parallel(4, 4096, two), 2);
        assert_eq!(memory_capped_parallel(4, 4096, two - 1), 1);
    }

    #[test]
    fn chunked_large_table_emits_parquet_block() {
        let info = chunked_table(
            2_000_000,
            vec![
                col("id", "bigint"),
                col("name", "text"),
                col("ts", "timestamptz"),
            ],
        );
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("    parquet:"),
            "parquet block must be emitted for chunked large table:\n{yaml}"
        );
        assert!(
            yaml.contains("      row_group_strategy: auto"),
            "auto strategy must be present:\n{yaml}"
        );
        assert!(
            yaml.contains("      target_row_group_mb: 128"),
            "128 MB target expected for narrow table:\n{yaml}"
        );
    }

    #[test]
    fn wide_table_suggests_smaller_row_group_mb() {
        let info = chunked_table(
            5_000_000,
            vec![
                col("id", "bigint"),
                col("body", "text"),
                col("raw_html", "text"),
                col("metadata", "jsonb"),
                col("extra", "json"),
                col("notes", "text"),
            ],
        );
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("      target_row_group_mb: 64"),
            "wide table (≥5 text/json cols) must suggest 64 MB:\n{yaml}"
        );
    }

    #[test]
    fn small_full_mode_table_has_no_parquet_block() {
        let info = make_table(vec![col("id", "bigint"), col("label", "text")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            !yaml.contains("    parquet:"),
            "small full-mode table must not emit parquet block:\n{yaml}"
        );
    }
}

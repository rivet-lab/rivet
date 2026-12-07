//! Strategy explanation — the *why* behind a plan's mode, geometry, and parallelism.

use crate::config::{ExportConfig, ExportMode};
use crate::plan::ExtractionStrategy;
use crate::preflight::ExportDiagnostic;
use crate::tuning::memory::{DEFAULT_MEM_BUDGET_MB, estimate_peak_rss_mb};
use bigdecimal::num_traits::ToPrimitive;

/// Tables at or below this row count are a one-shot full copy, not a workload worth a "DEGRADED" warning.
pub(crate) const SMALL_TABLE_ROW_THRESHOLD: i64 = 100_000;

/// Build a concise (1–3 sentence) narrative explaining why this export's strategy.
pub fn explain_strategy(
    diag: &ExportDiagnostic,
    strategy: &ExtractionStrategy,
    export: &ExportConfig,
) -> String {
    let mut sentences: Vec<String> = Vec::new();

    sentences.push(explain_mode(diag, strategy, export));
    if let Some(geometry) = explain_geometry(diag, strategy) {
        sentences.push(geometry);
    }
    sentences.push(explain_parallelism(diag, strategy));
    sentences.push(explain_risk(diag, strategy));

    sentences.join(" ")
}

/// Why this mode — grounds the choice in the row estimate vs.
fn explain_mode(
    diag: &ExportDiagnostic,
    strategy: &ExtractionStrategy,
    export: &ExportConfig,
) -> String {
    let rows = fmt_rows(diag.row_estimate);
    match strategy {
        ExtractionStrategy::Chunked(cp) => {
            let col = &cp.column;
            let index_note = if diag.uses_index {
                format!("chunk column `{col}` is indexed")
            } else {
                format!("chunk column `{col}` is NOT indexed (each chunk is a full scan)")
            };
            match diag.row_estimate {
                Some(r) if r >= SMALL_TABLE_ROW_THRESHOLD => format!(
                    "Mode chunked: {rows} rows ≥ the {threshold} threshold and {index_note}, so the table is split into key-range windows.",
                    threshold = fmt_rows(Some(SMALL_TABLE_ROW_THRESHOLD)),
                ),
                _ => format!("Mode chunked: configured explicitly ({rows}); {index_note}."),
            }
        }
        ExtractionStrategy::Incremental(ip) => {
            let col = ip.cursor_identity();
            let index_note = if diag.uses_index {
                "the cursor is indexed, so the watermark predicate is an index range scan"
            } else {
                "the cursor is NOT indexed, so the watermark predicate scans the table"
            };
            format!(
                "Mode incremental on `{col}`: resumes from the last stored watermark and pulls only newer rows ({index_note})."
            )
        }
        ExtractionStrategy::Snapshot if export.mode == ExportMode::Chunked => format!(
            "Mode full: `mode: chunked` was downgraded to a single pass because the table ({rows}) fits in one chunk."
        ),
        ExtractionStrategy::Snapshot => match diag.row_estimate {
            Some(r) if r < SMALL_TABLE_ROW_THRESHOLD => format!(
                "Mode full: {rows} rows, below the {threshold} chunked threshold, so a single-pass copy is cheapest.",
                threshold = fmt_rows(Some(SMALL_TABLE_ROW_THRESHOLD)),
            ),
            _ => format!("Mode full: a single-pass copy of the whole result set ({rows})."),
        },
        ExtractionStrategy::TimeWindow {
            column,
            days_window,
            ..
        } => format!(
            "Mode time_window: re-reads a {days_window}-day window of `{column}` each run ({rows})."
        ),
        ExtractionStrategy::Keyset(kp) => format!(
            "Mode keyset: seek-paginates by the indexed key `{col}` ({rows}), bounding peak memory and query hold-time.",
            col = kp.key_column,
        ),
    }
}

/// Why this chunk_size / file geometry — only meaningful for chunked exports.
fn explain_geometry(diag: &ExportDiagnostic, strategy: &ExtractionStrategy) -> Option<String> {
    let ExtractionStrategy::Chunked(cp) = strategy else {
        return None;
    };

    if let Some(count) = cp.chunk_count {
        return Some(format!(
            "Geometry: {count} equal key-range windows (chunk_count={count}); chunk_size is derived from the observed min/max."
        ));
    }

    let size = cp.chunk_size;
    let chunk = fmt_rows(i64::try_from(size).ok());
    match diag
        .row_estimate
        .and_then(|r| usize::try_from(r).ok().map(|n| (r, n)))
    {
        Some((r, n)) if size > 0 => {
            let parts = n.div_ceil(size).max(1);
            Some(format!(
                "Geometry: chunk_size {chunk} over {rows} rows yields ~{parts} part file(s).",
                rows = fmt_rows(Some(r)),
            ))
        }
        Some(_) | None => Some(format!(
            "Geometry: chunk_size {chunk}; part count unknown (row estimate unavailable).",
        )),
    }
}

/// Why this parallelism — ties the configured worker count to the shared RSS budget via `tuning::memory::estimate_peak_rss_mb`, and surfaces the preflight recommendation when it diverges from what is configured.
fn explain_parallelism(diag: &ExportDiagnostic, strategy: &ExtractionStrategy) -> String {
    let parallel = parallel_workers(strategy);

    let (rec_level, rec_reason) = diag.recommended_parallel;

    let budget = DEFAULT_MEM_BUDGET_MB;
    let mem_note = match diag.avg_row_bytes {
        Some(width) => {
            let peak = estimate_peak_rss_mb(parallel, width);
            let fit = if peak <= budget { "fits" } else { "EXCEEDS" };
            format!("parallel={parallel} {fit} the {budget} MB budget at ~{peak} MB peak")
        }
        None => {
            format!(
                "parallel={parallel} (row width unavailable, so peak RSS cannot be bounded here)"
            )
        }
    };

    if parallel == 1 {
        format!("Parallelism: single worker — {rec_reason}; {mem_note}.")
    } else if usize::try_from(rec_level).is_ok_and(|level| level == parallel) {
        format!("Parallelism: {mem_note}; this matches the recommendation ({rec_reason}).")
    } else {
        format!("Parallelism: {mem_note}; preflight recommends {rec_level} ({rec_reason}).")
    }
}

/// Risk profile — resumability and the memory bound.
fn explain_risk(diag: &ExportDiagnostic, strategy: &ExtractionStrategy) -> String {
    let resumable = match strategy {
        ExtractionStrategy::Incremental(_) => {
            "resumable: yes — re-runs continue from the stored watermark"
        }
        ExtractionStrategy::Chunked(cp) if cp.checkpoint => {
            "resumable: per-chunk — the chunk checkpoint resumes a failed run"
        }
        ExtractionStrategy::Chunked(_) => {
            "resumable: no chunk checkpoint — a failed run re-reads the whole table"
        }
        ExtractionStrategy::Keyset(kp) if kp.checkpoint => {
            "resumable: yes — a crashed run resumes from its last committed key"
        }
        ExtractionStrategy::Keyset(_) => {
            "resumable: pages forward by key within a run, but a re-run restarts from the first page"
        }
        ExtractionStrategy::Snapshot | ExtractionStrategy::TimeWindow { .. } => {
            "resumable: no — a failed run restarts from the beginning"
        }
    };

    let parallel = parallel_workers(strategy);
    let mem = match diag.avg_row_bytes {
        Some(width) => format!(
            "memory: bounded to ~{} MB peak",
            estimate_peak_rss_mb(parallel, width)
        ),
        None => "memory: peak unavailable (no row-width estimate)".to_string(),
    };

    format!("Risk — {resumable}; {mem}.")
}

/// Worker count the plan will run: its chunked or keyset `parallel`, else 1.
fn parallel_workers(strategy: &ExtractionStrategy) -> usize {
    match strategy {
        ExtractionStrategy::Chunked(cp) => cp.parallel.max(1),
        ExtractionStrategy::Keyset(kp) => kp.parallel.max(1),
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::TimeWindow { .. } => 1,
    }
}

/// Format an optional row count for prose: thousands-separated with a `M`/`K` shorthand for large values, or an explicit "row estimate unavailable" when `None` so the narrative never invents a number.
fn fmt_rows(rows: Option<i64>) -> String {
    match rows {
        None => "row estimate unavailable".to_string(),
        Some(r) if r < 0 => "row estimate unavailable".to_string(),
        Some(r) if r >= 1_000_000 => {
            let m = nearest_f64(r) / 1_000_000.0;
            format!("~{m:.1}M")
        }
        Some(r) if r >= 10_000 => {
            let k = nearest_f64(r) / 1_000.0;
            format!("~{k:.0}K")
        }
        Some(r) => format!("~{r}"),
    }
}

/// The f64 nearest `n` (ties to even): the value `n as f64` gives.
pub(crate) fn nearest_f64(n: i64) -> f64 {
    n.to_f64().unwrap_or(0.0)
}

/// The f64 nearest `n` (ties to even): the value `n as f64` gives.
pub(crate) fn nearest_f64_u64(n: u64) -> f64 {
    n.to_f64().unwrap_or(0.0)
}

/// The f64 nearest the count `n` (ties to even): the value `n as f64` gives.
pub(crate) fn nearest_f64_usize(n: usize) -> f64 {
    n.to_f64().unwrap_or(0.0)
}

/// `x` truncated toward zero and saturated to `i64`, NaN as 0: the value `x as i64` gives.
pub(crate) fn saturating_trunc_i64(x: f64) -> i64 {
    match x.to_i64() {
        Some(v) => v,
        None if x.is_nan() => 0,
        None if x > 0.0 => i64::MAX,
        None => i64::MIN,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ExportMode, FormatType};
    use crate::preflight::{ExportDiagnostic, HealthVerdict};

    fn base_export(name: &str) -> ExportConfig {
        crate::config::sample_export(name)
    }

    fn chunked(column: &str, chunk_size: usize, parallel: usize) -> ExtractionStrategy {
        ExtractionStrategy::Chunked(crate::plan::ChunkedPlan {
            column: column.into(),
            chunk_size,
            chunk_count: None,
            parallel,
            by_days: None,
            checkpoint: false,
            max_attempts: 1,
        })
    }

    fn keyset(key: &str) -> ExtractionStrategy {
        ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: key.into(),
            chunk_size: 1000,
            checkpoint: false,
            incremental: false,
            parallel: 0,
            key_rest: Vec::new(),
        })
    }

    fn chunked_config_without_column() -> ExportConfig {
        let mut export = base_export("t");
        export.mode = ExportMode::Chunked;
        export.chunk_column = None;
        export.chunk_size = 250_000;
        export
    }

    #[test]
    fn the_rationale_names_the_planned_column_and_size_not_the_yaml() {
        let export = chunked_config_without_column();
        let mut diag = base_diag("chunked (column: ?, size: 250000)");
        diag.row_estimate = Some(370_000);
        let s = explain_strategy(&diag, &chunked("id", 37_000, 1), &export);
        assert!(s.contains("`id`"), "names the auto-resolved PK: {s}");
        assert!(s.contains("~37K"), "cites the planned chunk_size: {s}");
        assert!(s.contains("~10 part"), "370K / 37K = 10 parts: {s}");
        assert!(!s.contains("`?`") && !s.contains("`key`"), "{s}");
        assert!(!s.contains("~250K"), "never the YAML chunk_size: {s}");
    }

    #[test]
    fn a_negative_row_estimate_counts_no_parts_instead_of_wrapping() {
        let export = chunked_config_without_column();
        let mut diag = base_diag("chunked (column: ?, size: 250000)");
        diag.row_estimate = Some(-1);
        let s = explain_strategy(&diag, &chunked("id", 37_000, 1), &export);
        assert!(s.contains("part count unknown"), "{s}");
        assert!(!s.contains("part file(s)"), "{s}");
    }

    #[test]
    fn the_f64_helpers_give_what_as_gives() {
        for n in [
            0,
            1,
            -1,
            1 << 53,
            (1 << 53) + 1,
            (1 << 53) + 3,
            i64::MAX,
            i64::MIN,
            -(1 << 60) - 7,
        ] {
            assert_eq!(nearest_f64(n).to_bits(), (n as f64).to_bits(), "{n}");
        }
        for n in [0u64, 1, u64::MAX, (1 << 53) + 1, (1 << 63) + 1025] {
            assert_eq!(nearest_f64_u64(n).to_bits(), (n as f64).to_bits(), "{n}");
        }
        for x in [
            0.0,
            -0.0,
            0.5,
            -0.5,
            1.0,
            -1.9,
            2.5e18,
            -2.5e18,
            9.3e18,
            -9.3e18,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            123_456.789,
            4_503_599_627_370_497.0,
        ] {
            assert_eq!(saturating_trunc_i64(x), x as i64, "{x}");
        }
    }

    #[test]
    fn a_small_table_downgrade_is_explained_as_a_single_pass() {
        let export = chunked_config_without_column();
        let mut diag = base_diag("chunked (column: ?, size: 250000)");
        diag.row_estimate = Some(500);
        let s = explain_strategy(&diag, &ExtractionStrategy::Snapshot, &export);
        assert!(!s.contains("Mode chunked"), "{s}");
        assert!(s.contains("downgraded"), "names the downgrade: {s}");
        assert!(!s.contains("part file"), "no chunk geometry: {s}");
    }

    #[test]
    fn a_planned_keyset_is_explained_as_keyset_on_its_key() {
        let export = chunked_config_without_column();
        let diag = base_diag("chunked (column: ?, size: 250000)");
        let s = explain_strategy(&diag, &keyset("uk"), &export);
        assert!(s.contains("Mode keyset"), "{s}");
        assert!(s.contains("`uk`"), "names the key: {s}");
        assert!(!s.contains("Mode chunked"), "{s}");
    }

    #[test]
    fn the_risk_line_follows_the_planned_checkpoint() {
        let diag = base_diag("chunked");
        let mut on = chunked("id", 1000, 1);
        if let ExtractionStrategy::Chunked(cp) = &mut on {
            cp.checkpoint = true;
        }
        assert!(explain_risk(&diag, &on).contains("per-chunk"));
        let off = explain_risk(&diag, &chunked("id", 1000, 1));
        assert!(off.contains("re-reads the whole table"), "{off}");
    }

    #[test]
    fn a_keyset_plan_reports_its_own_checkpoint_and_worker_count() {
        let diag = base_diag("keyset");
        let mut on = keyset("id");
        if let ExtractionStrategy::Keyset(kp) = &mut on {
            kp.checkpoint = true;
            kp.parallel = 4;
        }
        assert!(explain_risk(&diag, &on).contains("resumes from its last committed key"));
        assert!(
            explain_risk(&diag, &keyset("id")).contains("a re-run restarts from the first page")
        );
        assert_eq!(parallel_workers(&on), 4);
    }

    fn incremental(column: &str) -> ExtractionStrategy {
        ExtractionStrategy::Incremental(crate::plan::IncrementalCursorPlan {
            primary_column: column.into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        })
    }

    fn base_diag(mode: &str) -> ExportDiagnostic {
        ExportDiagnostic {
            row_source: None,
            export_name: "t".into(),
            strategy: mode.into(),
            mode: mode.into(),
            row_estimate: None,
            avg_row_bytes: None,
            cursor_column: None,
            cursor_min: None,
            cursor_max: None,
            scan_type: None,
            uses_index: false,
            verdict: HealthVerdict::Acceptable,
            recommended_profile: "balanced",
            recommended_parallel: (1, "small dataset"),
            warnings: vec![],
            suggestion: None,
            chunk_min: None,
            chunk_max: None,
            db_max_connections: None,
        }
    }

    #[test]
    fn chunked_indexed_mentions_mode_threshold_and_index() {
        let mut diag = base_diag("chunked");
        diag.row_estimate = Some(5_000_000);
        diag.avg_row_bytes = Some(96);
        diag.uses_index = true;
        diag.recommended_parallel = (4, "large dataset with index support");

        let mut export = base_export("page_views");
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("id".into());
        export.chunk_size = 250_000;
        export.parallel = 4;

        let s = explain_strategy(&diag, &chunked("id", 250_000, 4), &export);
        assert!(s.contains("chunked"), "mentions mode: {s}");
        assert!(s.contains("`id`"), "names the chunk column: {s}");
        assert!(s.contains("indexed"), "calls out the index: {s}");
        assert!(s.contains("~5.0M"), "uses the row estimate: {s}");
        assert!(s.contains("~20 part"), "derives the part count: {s}");
        let peak = estimate_peak_rss_mb(4, 96);
        assert!(
            s.contains(&format!("~{peak} MB")),
            "cites the RSS peak: {s}"
        );
        assert!(s.contains("2048 MB budget"), "cites the budget: {s}");
        assert!(s.contains("fits"), "states it fits: {s}");
    }

    #[test]
    fn incremental_mentions_watermark_and_cursor() {
        let mut diag = base_diag("incremental");
        diag.cursor_column = Some("updated_at".into());
        diag.row_estimate = Some(1_234_567);
        diag.avg_row_bytes = Some(64);
        diag.uses_index = true;

        let mut export = base_export("orders");
        export.mode = ExportMode::Incremental;
        export.cursor_column = Some("updated_at".into());

        let s = explain_strategy(&diag, &incremental("updated_at"), &export);
        assert!(s.contains("incremental"), "mentions mode: {s}");
        assert!(s.contains("`updated_at`"), "names the cursor: {s}");
        assert!(s.contains("watermark"), "explains the resume driver: {s}");
        assert!(
            s.contains("resumable: yes"),
            "incremental is resumable: {s}"
        );
        assert!(!s.contains("part file"), "no chunk geometry leaks in: {s}");
    }

    #[test]
    fn full_small_mentions_below_threshold() {
        let mut diag = base_diag("full");
        diag.row_estimate = Some(40_000);
        diag.avg_row_bytes = Some(50);

        let mut export = base_export("lookup");
        export.mode = ExportMode::Full;
        export.format = FormatType::Csv;

        let s = explain_strategy(&diag, &ExtractionStrategy::Snapshot, &export);
        assert!(s.contains("full"), "mentions mode: {s}");
        assert!(s.contains("below"), "explains it's below threshold: {s}");
        assert!(s.contains("~40K"), "uses the row estimate: {s}");
        assert!(
            s.contains("resumable: no"),
            "full restarts from scratch: {s}"
        );
    }

    #[test]
    fn unknown_rows_falls_back_gracefully() {
        let mut diag = base_diag("chunked");
        diag.uses_index = true;

        let mut export = base_export("mystery");
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("pk".into());
        export.chunk_size = 100_000;
        export.parallel = 2;

        let s = explain_strategy(&diag, &chunked("pk", 100_000, 2), &export);
        assert!(s.contains("chunked"), "mentions mode: {s}");
        assert!(
            s.contains("row estimate unavailable"),
            "says estimate is unavailable: {s}"
        );
        assert!(
            s.contains("part count unknown"),
            "geometry degrades gracefully: {s}"
        );
        assert!(
            s.contains("row width unavailable") || s.contains("peak unavailable"),
            "memory bound degrades gracefully: {s}"
        );
        assert!(!s.contains("~0 "), "must not fabricate a zero figure: {s}");
    }

    #[test]
    fn parallelism_flags_divergence_from_recommendation() {
        let mut diag = base_diag("chunked");
        diag.row_estimate = Some(20_000_000);
        diag.avg_row_bytes = Some(40);
        diag.uses_index = true;
        diag.recommended_parallel = (4, "very large dataset — cap at 4 to control memory");

        let mut export = base_export("events");
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("id".into());
        export.chunk_size = 1_000_000;
        export.parallel = 8;

        let s = explain_strategy(&diag, &chunked("id", 1_000_000, 8), &export);
        assert!(
            s.contains("preflight recommends 4"),
            "surfaces the divergent recommendation: {s}"
        );
    }

    #[test]
    fn over_budget_parallelism_says_exceeds() {
        let mut diag = base_diag("chunked");
        diag.row_estimate = Some(50_000_000);
        diag.avg_row_bytes = Some(8_000);
        diag.uses_index = true;
        diag.recommended_parallel = (4, "large indexed dataset");

        let mut export = base_export("wide");
        export.mode = ExportMode::Chunked;
        export.chunk_column = Some("id".into());
        export.chunk_size = 1_000_000;
        export.parallel = 64;

        let s = explain_strategy(&diag, &chunked("id", 1_000_000, 64), &export);
        let peak = estimate_peak_rss_mb(64, 8_000);
        assert!(peak > DEFAULT_MEM_BUDGET_MB, "sanity: scenario over budget");
        assert!(s.contains("EXCEEDS"), "flags the over-budget peak: {s}");
    }
}

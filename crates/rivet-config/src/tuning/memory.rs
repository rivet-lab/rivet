//! Schema-based memory estimation: per-row bytes and a `batch_size` for a memory budget, without a DB connection.

use arrow::datatypes::{DataType, SchemaRef};

/// Estimate average row size in bytes from an Arrow schema.
pub fn estimate_row_bytes(schema: &SchemaRef) -> usize {
    const STRING_ESTIMATE: usize = 256;
    let mut total: usize = 0;
    #[expect(clippy::wildcard_enum_match_arm)]
    for field in schema.fields() {
        total = total.saturating_add(match field.data_type() {
            DataType::Boolean | DataType::Int8 | DataType::UInt8 => 1,
            DataType::Int16 | DataType::UInt16 => 2,
            DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => 4,
            DataType::Int64
            | DataType::UInt64
            | DataType::Float64
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Time64(_)
            | DataType::Duration(_) => 8,
            DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => 16,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
                STRING_ESTIMATE
            }
            _ => 64,
        });
        total = total.saturating_add(1);
    }
    total.max(1)
}

/// How many rows of `row_bytes` fit in `mb` megabytes; none for a row of no bytes.
pub(crate) fn rows_within(mb: usize, row_bytes: usize) -> usize {
    mb.saturating_mul(1024 * 1024)
        .checked_div(row_bytes)
        .unwrap_or(0)
}

/// Compute batch_size from a memory target in MB and estimated row size, clamped to 1_000..=150_000 rows.
pub(crate) fn compute_batch_size_from_memory(memory_mb: usize, schema: &SchemaRef) -> usize {
    rows_within(memory_mb, estimate_row_bytes(schema)).clamp(1_000, 150_000)
}

/// Default RSS budget (MB) shared by the scaffold's `parallel:` sizing and the UNSAFE/DEGRADED verdict of `preflight::check`.
pub const DEFAULT_MEM_BUDGET_MB: u64 = 2048;

/// Default per-batch Arrow memory budget (MB) when the export sets no `batch_size_memory_mb`.
pub const DEFAULT_BATCH_TARGET_MB: usize = 64;

/// Per-worker peak RSS (MB) under adaptive batching, fitted to the sweep in `docs/bench/reports/REPORT_full_vs_parallel.md`.
pub fn per_worker_rss_mb(avg_row_bytes: i64) -> u64 {
    const FLOOR_MB: u64 = 18;
    #[expect(clippy::as_conversions)]
    const CEIL_MB: u64 = 2 * DEFAULT_BATCH_TARGET_MB as u64;
    #[expect(clippy::as_conversions)]
    let b = avg_row_bytes.max(0) as u64;
    FLOOR_MB
        .saturating_add(b.saturating_mul(87) / 4096)
        .clamp(FLOOR_MB, CEIL_MB)
}

/// Predicted peak process RSS (MB) for a chunked export: `16 + parallel * per_worker_rss_mb(width)`.
#[expect(clippy::as_conversions)]
pub fn estimate_peak_rss_mb(parallel: usize, avg_row_bytes: i64) -> u64 {
    const PROCESS_BASE_MB: u64 = 16;
    PROCESS_BASE_MB
        .saturating_add((parallel as u64).saturating_mul(per_worker_rss_mb(avg_row_bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Schema};
    use std::sync::Arc;

    #[test]
    fn estimate_row_bytes_basic() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let est = estimate_row_bytes(&schema);
        assert_eq!(est, 266);
    }

    #[test]
    fn compute_batch_size_clamped() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "flag",
            DataType::Boolean,
            false,
        )]));
        assert_eq!(compute_batch_size_from_memory(256, &schema), 150_000);

        let fields: Vec<Field> = (0..100)
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        assert_eq!(compute_batch_size_from_memory(1, &schema), 1_000);
    }

    /// Each fixed-width type contributes its width plus one validity byte.
    #[test]
    fn each_fixed_width_type_counts_its_width() {
        for (ty, width) in [
            (DataType::Boolean, 1),
            (DataType::Int8, 1),
            (DataType::UInt8, 1),
            (DataType::Int16, 2),
            (DataType::UInt16, 2),
            (DataType::Int32, 4),
            (DataType::UInt32, 4),
            (DataType::Float32, 4),
            (DataType::Date32, 4),
            (DataType::Int64, 8),
            (DataType::Decimal128(38, 9), 16),
            (DataType::Decimal256(76, 9), 16),
            (DataType::Utf8, 256),
            (DataType::Null, 64),
        ] {
            let schema = Arc::new(Schema::new(vec![Field::new("c", ty.clone(), true)]));
            assert_eq!(estimate_row_bytes(&schema), width + 1, "{ty:?}");
        }
    }
}

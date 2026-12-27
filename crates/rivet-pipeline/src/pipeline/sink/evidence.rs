//! What the columns a sink wrote held: their widest value and their checksums.

use arrow::record_batch::RecordBatch;

use crate::pipeline::sink::value_ceiling::value_lengths;
use crate::plan::FormatType;

/// The per-column facts of the rows written.
#[derive(Default)]
pub(in crate::pipeline) struct ColumnEvidence {
    /// Running per-column max byte length for string/binary columns (Epic 8).
    pub(in crate::pipeline) max_bytes: std::collections::BTreeMap<String, u64>,
    /// Form B value-checksum accumulator: per-column xxh3 (keyed to the cursor column when present).
    pub(in crate::pipeline) checksums: std::collections::BTreeMap<String, u64>,
    /// Index of the cursor/key column in the dest batch (the pk for the keyed checksum), resolved in `on_schema`.
    pub(in crate::pipeline) key: Option<usize>,
}

impl ColumnEvidence {
    /// Add `batch` to the value checksums; only a Parquet part carries them.
    pub(super) fn track_checksum(&mut self, batch: &RecordBatch, format: FormatType) {
        use crate::source::value_checksum::{arrow_batch_checksums, arrow_batch_checksums_keyed};
        if format != FormatType::Parquet {
            return;
        }
        let sums = match self.key {
            Some(k) => arrow_batch_checksums_keyed(batch, k),
            None => arrow_batch_checksums(batch),
        };
        for (field, sum) in batch.schema().fields().iter().zip(sums) {
            let e = self.checksums.entry(field.name().clone()).or_insert(0);
            *e = e.wrapping_add(sum);
        }
    }

    /// Update the running per-column max byte length for string/binary columns.
    pub(super) fn track_shape(&mut self, batch: &RecordBatch) {
        let schema = batch.schema();
        for (idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(idx);
            let batch_max = value_lengths(col).max();
            if let Some(widest) = batch_max {
                let m = u64::try_from(widest).unwrap_or(u64::MAX);
                let entry = self.max_bytes.entry(field.name().clone()).or_insert(0);
                if m > *entry {
                    *entry = m;
                }
            }
        }
    }
}

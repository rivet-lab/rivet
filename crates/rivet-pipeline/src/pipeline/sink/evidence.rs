//! What the columns a sink wrote held: their widest value and their checksums.

use arrow::record_batch::RecordBatch;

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
        use arrow::array::{BinaryArray, LargeBinaryArray, LargeStringArray, StringArray};
        use arrow::datatypes::DataType;

        let schema = batch.schema();
        for (idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(idx);
            #[expect(clippy::wildcard_enum_match_arm)]
            let batch_max: Option<u64> = match field.data_type() {
                #[expect(clippy::as_conversions)]
                DataType::Utf8 => col
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .and_then(|a| a.iter().flatten().map(|s| s.len() as u64).max()),
                #[expect(clippy::as_conversions)]
                DataType::LargeUtf8 => col
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .and_then(|a| a.iter().flatten().map(|s| s.len() as u64).max()),
                #[expect(clippy::as_conversions)]
                DataType::Binary => col
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .and_then(|a| a.iter().flatten().map(|b| b.len() as u64).max()),
                #[expect(clippy::as_conversions)]
                DataType::LargeBinary => col
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .and_then(|a| a.iter().flatten().map(|b| b.len() as u64).max()),
                _ => None,
            };
            if let Some(m) = batch_max {
                let entry = self.max_bytes.entry(field.name().clone()).or_insert(0);
                if m > *entry {
                    *entry = m;
                }
            }
        }
    }
}

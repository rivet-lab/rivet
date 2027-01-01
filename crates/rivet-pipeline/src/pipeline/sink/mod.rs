//! **Layer: Execution**

mod cursor;
mod evidence;
mod mark;
mod pipelined;
mod value_ceiling;
use crate::error::codes;
use crate::scalar::{to_i64, to_u64};
use anyhow::OrCode as _;
pub(crate) use cursor::{extract_first_cursor_value, extract_key_tuple, extract_last_cursor_value};
pub(in crate::pipeline) use evidence::ColumnEvidence;
pub(in crate::pipeline) use mark::CursorMark;
pub(crate) use pipelined::PipelinedSink;

use std::io::BufWriter;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::enrich;
use crate::error::Result;
use crate::format::{self, FormatWriter};
use crate::plan::rollover::PartitionUnit;
use crate::plan::{CompressionType, FormatType, MetaColumns, ResolvedRunPlan};
use crate::quality::QualityTracker;
use crate::source::BatchSink;
use crate::types::{refuse_override_case_miss, refuse_override_of_no_column};

pub(crate) struct CompletedPart {
    pub(in crate::pipeline) tmp: tempfile::NamedTempFile,
    pub(in crate::pipeline) rows: usize,
}

/// Writes the batches of one read into sealed parts and records what the run needs to know of them.
pub(crate) struct ExportSink {
    /// The part being written and the parts already closed.
    pub(in crate::pipeline) parts: PartWriter,
    /// The key read off the batches.
    pub(in crate::pipeline) cursor: CursorMark,
    /// The columns the destination gets.
    pub(in crate::pipeline) shape: DestShape,
    /// Hard ceiling on a single cell in bytes (`max_value_mb * 1024²`).
    pub(in crate::pipeline) max_value_bytes: Option<usize>,
    /// What the written columns held.
    pub(in crate::pipeline) evidence: ColumnEvidence,
    /// The counters the whole run shares.
    pub(in crate::pipeline) shared: RunCounters,
    /// The declared quality rules and everything accumulated against them.
    pub(in crate::pipeline) quality: QualityTracker,
    pub(in crate::pipeline) total_rows: usize,
}

/// The columns the destination gets, resolved from the first schema.
pub(in crate::pipeline) struct DestShape {
    /// Destination-facing schema (stripped of internal columns).
    pub(in crate::pipeline) schema: Option<SchemaRef>,
    /// The same schema with the meta columns.
    pub(super) enriched: Option<SchemaRef>,
    pub(super) meta: MetaColumns,
    pub(super) exported_at_us: i64,
    /// The `columns:` override keys, checked against the result's spelling at `on_schema`.
    pub(super) override_columns: Vec<String>,
    /// The override keys that must each name a column this sink receives.
    pub(super) own_override_keys: Vec<String>,
}

/// The counters every sink of one run adds to, shared from its plan.
pub(in crate::pipeline) struct RunCounters {
    /// The RUN-wide bytes-read counter.
    pub(super) bytes_read: Arc<std::sync::atomic::AtomicU64>,
    /// The RUN-wide count of parts at the destination.
    pub(in crate::pipeline) parts_landed: Arc<std::sync::atomic::AtomicU64>,
    pub(super) nulled_cells: Arc<crate::plan::NulledCells>,
    /// Per-batch row-progress feed (chunked exports).
    pub(super) row_progress: Option<RowProgress>,
}

/// The file format of a part.
pub(super) struct PartFormat {
    pub(super) format: FormatType,
    pub(super) compression: CompressionType,
    pub(super) level: Option<u32>,
    /// Parquet row group config from plan.
    pub(super) parquet: Option<crate::config::ParquetConfig>,
    /// Resolved rows-per-row-group, computed from schema in `on_schema`.
    pub(super) group_rows: Option<usize>,
    /// Memory of the file writer at which the open row group ends.
    pub(super) group_bytes: Option<usize>,
}

/// The open part, the closed ones, and when one ends.
pub(in crate::pipeline) struct PartWriter {
    pub(super) writer: Option<Box<dyn FormatWriter + Send>>,
    pub(super) format: PartFormat,
    pub(super) tmp: tempfile::NamedTempFile,
    pub(super) rows: usize,
    pub(super) max_file_size: Option<u64>,
    /// The warehouse partition budget the CURRENT part is kept inside, and what it has spent.
    pub(super) budget: PartBudget,
    pub(super) completed: Vec<CompletedPart>,
}

/// Whether the byte cap closes the current part.
fn should_split(written: u64, max_file_size: Option<u64>, part_rows: usize) -> bool {
    max_file_size.is_some_and(|max| written >= max) && part_rows > 0
}

/// Each row's partition bucket in `batch` under `rollover`.
pub(crate) fn batch_partition_buckets(
    batch: &RecordBatch,
    rollover: &crate::plan::rollover::PartitionRollover,
) -> Option<Vec<i64>> {
    let idx = batch.schema().index_of(&rollover.column).ok()?;
    let unit = partition_unit_of(batch.schema().field(idx).data_type())?;
    column_buckets(batch.column(idx).as_ref(), unit, rollover.granularity)
}

/// The partition bucket of every value of `col`, NULL rows in the NULL bucket.
fn column_buckets(
    col: &dyn arrow::array::Array,
    unit: PartitionUnit,
    granularity: crate::config::load::Granularity,
) -> Option<Vec<i64>> {
    use crate::plan::rollover::{NULL_BUCKET, bucket_of, to_epoch_seconds};
    let raw = partition_values(col)?;
    Some(
        raw.iter()
            .enumerate()
            .map(|(row, &value)| {
                if col.is_null(row) {
                    NULL_BUCKET
                } else {
                    bucket_of(to_epoch_seconds(value, unit), granularity)
                }
            })
            .collect(),
    )
}

/// The row-group size under which `max_file_size` can rotate a part.
fn row_group_rows_for_cap(
    rows: Option<usize>,
    max_file_size: Option<u64>,
    row_bytes: usize,
) -> Option<usize> {
    let Some(max) = max_file_size else {
        return rows;
    };
    let fit = (usize::try_from(max / 4).unwrap_or(usize::MAX) / row_bytes.max(1)).max(1);
    Some(rows.map_or(fit, |r| r.min(fit)))
}

/// Rows per piece a batch is written in: one row group when a byte cap is set, else the whole batch.
fn cap_piece_rows(
    max_file_size: Option<u64>,
    group_rows: Option<usize>,
    batch_rows: usize,
) -> usize {
    match (max_file_size, group_rows) {
        (Some(_), Some(g)) => g.max(1),
        _ => batch_rows.max(1),
    }
}

/// The `(offset, len)` pieces of an `n`-row batch cut every `step` rows; an empty batch is one empty piece.
fn piece_ranges(n: usize, step: usize) -> Vec<(usize, usize)> {
    let step = step.max(1);
    let mut out: Vec<(usize, usize)> = (0..n).step_by(step).map(|o| (o, step.min(n - o))).collect();
    if out.is_empty() {
        out.push((0, 0));
    }
    out
}

/// The warning for `row_group_rows` set under a strategy that does not read it.
fn ignored_row_group_rows_warning(pc: &crate::config::ParquetConfig) -> Option<String> {
    let strategy = pc.row_group_strategy.unwrap_or_default();
    (pc.row_group_rows.is_some() && strategy != crate::config::RowGroupStrategy::FixedRows).then(
        || {
            format!(
                "parquet.row_group_rows is ignored under row_group_strategy: {}{} — row groups \
                 are sized from target_row_group_mb. Set `row_group_strategy: fixed_rows` to \
                 use a fixed row count.",
                match strategy {
                    crate::config::RowGroupStrategy::Auto => "auto",
                    crate::config::RowGroupStrategy::FixedMemory => "fixed_memory",
                    crate::config::RowGroupStrategy::FixedRows => "fixed_rows",
                },
                if pc.row_group_strategy.is_none() {
                    " (the default)"
                } else {
                    ""
                }
            )
        },
    )
}

/// The unit an Arrow date/timestamp type stores, or `None` for a type no warehouse partitions by.
fn partition_unit_of(data_type: &arrow::datatypes::DataType) -> Option<PartitionUnit> {
    use arrow::datatypes::{DataType, TimeUnit};
    #[expect(clippy::wildcard_enum_match_arm)]
    match data_type {
        DataType::Date32 => Some(PartitionUnit::Days),
        DataType::Date64 => Some(PartitionUnit::Millis),
        DataType::Timestamp(TimeUnit::Second, _) => Some(PartitionUnit::Seconds),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Some(PartitionUnit::Millis),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Some(PartitionUnit::Micros),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Some(PartitionUnit::Nanos),
        _ => None,
    }
}

/// The partition column's raw stored values, widened to `i64`.
fn partition_values(col: &dyn arrow::array::Array) -> Option<Vec<i64>> {
    use arrow::array::{
        Date32Array, Date64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };
    let any = col.as_any();
    if let Some(a) = any.downcast_ref::<Date32Array>() {
        return Some(a.values().iter().map(|v| i64::from(*v)).collect());
    }
    any.downcast_ref::<Date64Array>()
        .map(|a| a.values().to_vec())
        .or_else(|| {
            any.downcast_ref::<TimestampSecondArray>()
                .map(|a| a.values().to_vec())
        })
        .or_else(|| {
            any.downcast_ref::<TimestampMillisecondArray>()
                .map(|a| a.values().to_vec())
        })
        .or_else(|| {
            any.downcast_ref::<TimestampMicrosecondArray>()
                .map(|a| a.values().to_vec())
        })
        .or_else(|| {
            any.downcast_ref::<TimestampNanosecondArray>()
                .map(|a| a.values().to_vec())
        })
}

/// The warehouse partition budget the CURRENT part is kept inside, and what it has spent.
#[derive(Default)]
pub(in crate::pipeline) struct PartBudget {
    /// The declared budget; `None` leaves part sizing to `max_file_size` alone.
    pub(in crate::pipeline) rollover: Option<crate::plan::rollover::PartitionRollover>,
    /// The partition column's index in the DEST batch and the unit its Arrow type stores, resolved by [`Self::resolve`].
    pub(in crate::pipeline) col: Option<(usize, PartitionUnit)>,
    /// Distinct partitions the current part already holds — the budget spent so far.
    pub(in crate::pipeline) buckets: std::collections::HashSet<i64>,
}

impl PartBudget {
    pub(in crate::pipeline) fn new(
        rollover: Option<crate::plan::rollover::PartitionRollover>,
    ) -> Self {
        Self {
            rollover,
            ..Self::default()
        }
    }

    /// Resolve the partition column against the DEST schema.
    fn resolve(&mut self, dest_schema: &arrow::datatypes::Schema) {
        self.col = None;
        if dest_schema.fields().is_empty() {
            return;
        }
        if let Some(r) = self.rollover.clone() {
            match dest_schema.field_with_name(&r.column) {
                Ok(field) => match partition_unit_of(field.data_type()) {
                    Some(unit) => {
                        self.col = dest_schema.index_of(&r.column).ok().map(|i| (i, unit));
                    }
                    None => log::warn!(
                        "the load partitions by `{}`, which this export writes as {} — not a \
                         date or timestamp, so parts cannot be kept within the {}-partition \
                         load budget and a wide history will be refused at load time",
                        r.column,
                        field.data_type(),
                        r.cap
                    ),
                },
                Err(_) => log::warn!(
                    "the load partitions by `{}`, which this export does not produce — parts \
                     cannot be kept within the {}-partition load budget",
                    r.column,
                    r.cap
                ),
            }
        }
    }

    /// The partition bucket of every row of `batch`, with the budget they are counted against.
    fn buckets_for(&self, batch: &RecordBatch) -> Option<(Vec<i64>, usize)> {
        let (idx, unit) = self.col?;
        let r = self.rollover.as_ref()?;
        let buckets = column_buckets(batch.column(idx).as_ref(), unit, r.granularity)?;
        Some((buckets, r.cap))
    }

    /// What the closing part records in its footer.
    fn footer_note(&self) -> Option<String> {
        self.col?;
        let r = self.rollover.as_ref()?;
        Some(crate::plan::rollover::partition_buckets_note(
            &r.column,
            r.granularity,
            self.buckets.len(),
        ))
    }

    /// The budget the current part has already spent.
    fn held(&self) -> &std::collections::HashSet<i64> {
        &self.buckets
    }

    /// Count `buckets` against the current part.
    fn spend(&mut self, buckets: &[i64]) {
        self.buckets.extend(buckets.iter().copied());
    }

    /// A new part starts with its whole budget.
    fn reset(&mut self) {
        self.buckets.clear();
    }
}

/// Per-batch progress feed for chunked exports.
pub(in crate::pipeline) struct RowProgress {
    pub(in crate::pipeline) handle: crate::pipeline::progress::ChunkProgressHandle,
    pub(in crate::pipeline) streamed: Arc<std::sync::atomic::AtomicI64>,
    pub(in crate::pipeline) last_tick: std::time::Instant,
}

impl PartFormat {
    /// The row-group size of `schema`, small enough for `max_file_size` to rotate a part.
    fn resolve(&mut self, schema: &SchemaRef, max_file_size: Option<u64>) {
        if let Some(pc) = &self.parquet {
            self.group_rows = pc.effective_row_group_rows(schema);
            if let Some(rows) = self.group_rows {
                log::debug!(
                    "parquet row_group_rows={} (strategy={:?})",
                    rows,
                    pc.row_group_strategy.unwrap_or_default()
                );
            }
        }
        if self.format == FormatType::Parquet {
            self.group_rows = row_group_rows_for_cap(
                self.group_rows,
                max_file_size,
                crate::tuning::estimate_row_bytes(schema),
            );
            if let Some(w) = self
                .parquet
                .as_ref()
                .and_then(ignored_row_group_rows_warning)
            {
                static WARN_ONCE: std::sync::Once = std::sync::Once::new();
                WARN_ONCE.call_once(|| log::warn!("{w}"));
            }
        }
    }

    /// A writer of `schema` in this format over `file`.
    fn writer(
        &self,
        schema: &SchemaRef,
        file: BufWriter<std::fs::File>,
    ) -> Result<Box<dyn FormatWriter + Send>> {
        format::create_format(self.format, self.compression, self.level, self.group_rows)
            .create_writer(schema, Box::new(file))
    }
}

impl PartWriter {
    /// The first part of `plan`, still without a schema.
    fn of(plan: &ResolvedRunPlan) -> Result<Self> {
        Ok(Self {
            writer: None,
            format: PartFormat {
                format: plan.format,
                compression: plan.compression,
                level: plan.compression_level,
                parquet: plan.parquet.clone(),
                group_rows: None,
                group_bytes: plan.parquet.clone().unwrap_or_default().open_group_bytes(),
            },
            tmp: tempfile::NamedTempFile::new().or_code(&codes::RUN_PART_NOT_WRITTEN)?,
            rows: 0,
            max_file_size: plan.max_file_size_bytes,
            budget: PartBudget::new(plan.partition_rollover.clone()),
            completed: Vec::new(),
        })
    }

    /// Split when the byte cap is reached.
    fn maybe_split(&mut self, enriched: Option<&SchemaRef>) -> Result<()> {
        let written = self.writer.as_ref().map(|w| w.bytes_written()).unwrap_or(0);
        if seeded!(
            "max-file-size-never-checked",
            false,
            should_split(written, self.max_file_size, self.rows)
        ) {
            self.split_now(enriched)?;
        }
        Ok(())
    }

    /// Close the open file, with the partitions it holds in its footer.
    pub(in crate::pipeline) fn finish_writer(&mut self) -> Result<()> {
        if let Some(mut w) = self.writer.take() {
            if let Some(note) = self.budget.footer_note() {
                w.note(crate::plan::rollover::PARTITION_BUCKETS_KEY, &note);
            }
            w.finish()?;
        }
        Ok(())
    }

    /// Close the writer, seal the partial tail as the last part, and hand over every part.
    fn seal(&mut self) -> Result<Vec<CompletedPart>> {
        self.finish_writer()?;
        if self.rows > 0 {
            self.completed.push(CompletedPart {
                tmp: std::mem::replace(
                    &mut self.tmp,
                    tempfile::NamedTempFile::new().or_code(&codes::RUN_PART_NOT_WRITTEN)?,
                ),
                rows: self.rows,
            });
            self.rows = 0;
        }
        Ok(std::mem::take(&mut self.completed))
    }

    /// Close the current part and open the next one, whatever asked for it — the byte cap or the partition budget.
    fn split_now(&mut self, enriched: Option<&SchemaRef>) -> Result<()> {
        self.finish_writer()?;

        let old_tmp = std::mem::replace(
            &mut self.tmp,
            tempfile::NamedTempFile::new().or_code(&codes::RUN_PART_NOT_WRITTEN)?,
        );
        self.completed.push(CompletedPart {
            tmp: old_tmp,
            rows: self.rows,
        });
        self.rows = 0;
        self.budget.reset();

        if let Some(schema) = enriched {
            let file = self
                .tmp
                .as_file()
                .try_clone()
                .or_code(&codes::RUN_PART_NOT_WRITTEN)?;
            let file = BufWriter::with_capacity(256 * 1024, file);
            self.writer = Some(self.format.writer(schema, file)?);
        }

        log::info!("file split: started part {}", self.completed.len() + 1);
        Ok(())
    }
}

impl ExportSink {
    /// ADR-0029 — what this sink SAW: its dest schema and per-column max bytes.
    pub(in crate::pipeline) fn take_observations(
        &mut self,
    ) -> crate::pipeline::commit::Observations {
        crate::pipeline::commit::Observations {
            drift_schema: self.shape.schema.as_deref().cloned(),
            column_max_bytes: std::mem::take(&mut self.evidence.max_bytes),
            quality: std::mem::take(&mut self.quality),
        }
    }

    /// [`Self::take_observations`] without the schema.
    pub(in crate::pipeline) fn take_shape(&mut self) -> crate::pipeline::commit::Observations {
        crate::pipeline::commit::Observations {
            drift_schema: None,
            column_max_bytes: std::mem::take(&mut self.evidence.max_bytes),
            quality: std::mem::take(&mut self.quality),
        }
    }

    /// ADR-0029 — this sink's Form-B checksums and their key column.
    pub(in crate::pipeline) fn take_checksums(&mut self) -> crate::pipeline::commit::UnitChecksums {
        crate::pipeline::commit::UnitChecksums {
            key: self.checksum_key(),
            sums: std::mem::take(&mut self.evidence.checksums),
        }
    }

    /// Feed [`Self::take_observations`] into `ledger`.
    pub(in crate::pipeline) fn drain_observations_into(
        &mut self,
        ledger: &mut crate::pipeline::commit::CommitLedger,
    ) {
        ledger.observe(self.take_observations());
    }

    /// The column this sink's Form-B checksums are keyed to, or `None` when they are un-keyed.
    pub(in crate::pipeline) fn checksum_key(&self) -> Option<String> {
        self.evidence.key.and(self.cursor.column.clone())
    }

    pub(crate) fn new(plan: &ResolvedRunPlan) -> Result<Self> {
        let shape = DestShape {
            schema: None,
            enriched: None,
            meta: plan.meta_columns.clone(),
            exported_at_us: chrono::Utc::now().timestamp_micros(),
            override_columns: plan.column_overrides.keys().cloned().collect(),
            own_override_keys: crate::pipeline::job::open_columns_check::own_override_keys(plan),
        };
        let shared = RunCounters {
            bytes_read: Arc::clone(&plan.bytes_read),
            parts_landed: Arc::clone(&plan.parts_landed),
            nulled_cells: Arc::clone(&plan.nulled_cells),
            row_progress: None,
        };
        Ok(Self {
            parts: PartWriter::of(plan)?,
            cursor: CursorMark::of(plan),
            shape,
            max_value_bytes: plan.tuning.max_value_bytes(),
            evidence: ColumnEvidence::default(),
            shared,
            quality: QualityTracker::new(plan.quality.clone()),
            total_rows: 0,
        })
    }

    /// Attach a per-batch row-progress feed (see [`RowProgress`]).
    pub(in crate::pipeline) fn with_row_progress(
        mut self,
        handle: crate::pipeline::progress::ChunkProgressHandle,
        streamed: Arc<std::sync::atomic::AtomicI64>,
    ) -> Self {
        self.shared.row_progress = Some(RowProgress {
            handle,
            streamed,
            last_tick: std::time::Instant::now(),
        });
        self
    }

    /// Close the writer, seal the partial tail as the last part, and hand over every part.
    pub(in crate::pipeline) fn seal_parts(&mut self) -> Result<Vec<CompletedPart>> {
        self.parts.seal()
    }

    pub(crate) fn track_quality(&mut self, batch: &RecordBatch) -> Result<()> {
        self.quality.track(batch)
    }

    /// This sink's own verdict; the product grades the run-wide merge at the finalize seam.
    #[cfg(test)]
    pub(crate) fn run_quality_checks(&self) -> Vec<crate::quality::QualityIssue> {
        self.quality.issues(self.total_rows)
    }

    /// Core batch processing: keep the part inside the load's partition budget, then track quality/shape, enrich and write.
    fn on_batch_inner(&mut self, dest_batch: &RecordBatch) -> Result<()> {
        let n = dest_batch.num_rows();
        let step = cap_piece_rows(self.parts.max_file_size, self.parts.format.group_rows, n);
        for (offset, len) in piece_ranges(n, step) {
            self.on_piece(&dest_batch.slice(offset, len))?;
        }
        if n > 0 && seeded!("last-row-of-a-batch-written-twice", true, false) {
            self.on_piece(&dest_batch.slice(n - 1, 1))?;
        }
        Ok(())
    }

    /// Write one piece of a batch within the part's partition budget.
    fn on_piece(&mut self, dest_batch: &RecordBatch) -> Result<()> {
        let Some((buckets, cap)) = self.parts.budget.buckets_for(dest_batch) else {
            return self.write_batch_part(dest_batch);
        };
        if buckets.is_empty() {
            return self.write_batch_part(dest_batch);
        }
        let mut offset = 0;
        while let Some(left) = buckets.get(offset..).filter(|left| !left.is_empty()) {
            let fit = crate::plan::rollover::rows_that_fit(self.parts.budget.held(), left, cap);
            if fit == 0 {
                self.parts.split_now(self.shape.enriched.as_ref())?;
                continue;
            }
            let piece = left.get(..fit).ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_RUN_INVARIANT,
                    format!("a piece of {fit} rows was cut from {}", left.len()),
                )
            })?;
            self.parts.budget.spend(piece);
            self.write_batch_part(&dest_batch.slice(offset, fit))?;
            offset += fit;
        }
        Ok(())
    }

    /// Write one slice that is known to fit the current part's partition budget.
    fn write_batch_part(&mut self, dest_batch: &RecordBatch) -> Result<()> {
        let rows = dest_batch.num_rows();
        let rotated;
        let dest_batch = if seeded!(
            "row-lost-at-rotation",
            self.parts.rows == 0 && self.total_rows > 0 && rows > 1,
            false
        ) {
            rotated = dest_batch.slice(1, rows - 1);
            &rotated
        } else {
            dest_batch
        };
        self.total_rows += dest_batch.num_rows();
        if let Some(rp) = self.shared.row_progress.as_mut() {
            let n = to_i64(dest_batch.num_rows());
            let total = rp
                .streamed
                .fetch_add(n, std::sync::atomic::Ordering::Relaxed)
                + n;
            if rp.last_tick.elapsed() >= std::time::Duration::from_millis(120) {
                rp.handle.set_rows(total);
                rp.last_tick = std::time::Instant::now();
            }
        }
        self.parts.rows += dest_batch.num_rows();
        self.track_quality(dest_batch)?;
        self.evidence.track_shape(dest_batch);
        self.evidence
            .track_checksum(dest_batch, self.parts.format.format);

        let output = if let Some(es) = &self.shape.enriched {
            enrich::enrich_batch(dest_batch, &self.shape.meta, es, self.shape.exported_at_us)?
        } else {
            dest_batch.clone()
        };

        if let Some(w) = self.parts.writer.as_mut() {
            w.write_batch(&output)?;
            if let Some(bytes) = seeded!(
                "row-group-held-past-the-writer-memory",
                None::<usize>,
                self.parts.format.group_bytes
            ) {
                w.release_past(bytes)?;
            }
        }
        self.parts.maybe_split(self.shape.enriched.as_ref())
    }
}

impl BatchSink for ExportSink {
    fn note_nulled(&mut self, column: &str, n: u64) {
        self.shared.nulled_cells.add(column, n);
    }

    fn on_schema(&mut self, schema: SchemaRef) -> Result<()> {
        let dest_schema = self.cursor.delivered_schema(&schema)?;
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        self.cursor.refuse_case_miss(&names)?;
        refuse_override_case_miss(&self.shape.override_columns, &names)?;
        refuse_override_of_no_column(&self.shape.own_override_keys, &[("", names)])?;
        self.cursor.refuse_untimed_settle(&schema)?;
        let enriched = enrich::enrich_schema(&dest_schema, &self.shape.meta)?;
        self.parts
            .format
            .resolve(&dest_schema, self.parts.max_file_size);
        let file = BufWriter::new(
            self.parts
                .tmp
                .as_file()
                .try_clone()
                .or_code(&codes::RUN_PART_NOT_WRITTEN)?,
        );
        self.parts.writer = Some(self.parts.format.writer(&enriched, file)?);
        self.quality.resolve_columns(&dest_schema)?;
        self.evidence.key = self
            .cursor
            .column
            .as_ref()
            .and_then(|c| dest_schema.index_of(c).ok());
        self.parts.budget.resolve(&dest_schema);
        let skips = crate::source::value_checksum::coverage_skips(&dest_schema);
        if !skips.is_empty() {
            log::warn!(
                "value checksum covers {}/{} columns; NOT checked: {}",
                dest_schema.fields().len() - skips.len(),
                dest_schema.fields().len(),
                skips
                    .iter()
                    .map(|(n, r)| format!("{n} ({r})"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        self.cursor.schema = Some(schema);
        self.shape.schema = Some(dest_schema);
        self.shape.enriched = Some(enriched);
        Ok(())
    }

    fn on_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.shared.bytes_read.fetch_add(
            to_u64(batch.get_array_memory_size()),
            std::sync::atomic::Ordering::Relaxed,
        );
        let stripped = self.cursor.delivered_batch(batch)?;
        let dest_batch: &RecordBatch = stripped.as_ref().unwrap_or(batch);

        value_ceiling::check_value_ceiling(dest_batch, self.max_value_bytes)?;
        crate::source::refuse_decimal_overflow(dest_batch)?;
        crate::source::refuse_non_json(dest_batch, |c| {
            self.shape.override_columns.iter().any(|o| o == c)
        })?;

        self.on_batch_inner(dest_batch)?;

        self.cursor.observe(batch);
        Ok(())
    }

    fn set_source_cursor(&mut self, token: String) {
        self.cursor.source = Some(token);
    }
}

impl ExportSink {
    /// Whether the export streamed no rows into this sink.
    pub(in crate::pipeline) fn is_empty(&self) -> bool {
        self.total_rows == 0
    }

    /// The keyset high-water mark to advance/checkpoint from.
    pub(in crate::pipeline) fn effective_cursor(&self) -> Option<String> {
        seeded!(
            "keyset-high-water-forgotten",
            None,
            self.cursor
                .source
                .clone()
                .or_else(|| self.cursor.last.clone())
        )
    }
}

#[cfg(test)]
mod tests;

//! The `quality:` measurements a run did not take itself: parts of an earlier attempt, and the other units of a split export.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use crate::config::{FormatType, QualityConfig};
use crate::error::Result;
use crate::manifest::{ManifestPart, PartStatus, RunManifest};
use crate::plan::ResolvedRunPlan;
use crate::quality::QualityTracker;

/// Whether a rule needs the rows themselves, not only their count.
fn needs_the_rows(rules: &QualityConfig) -> bool {
    !rules.null_ratio_max.is_empty() || !rules.unique_columns.is_empty()
}

/// Opens the destination the earlier parts are read back from, only once there is one to read.
type Reopen<'a> = &'a dyn Fn() -> Result<Box<dyn crate::destination::Destination>>;

/// Measure `parts` of an earlier attempt of `plan`, read through `reopen`, into `measured`; the coded stop when a rule over their rows cannot be graded.
pub(crate) fn measure_parts<'a>(
    plan: &ResolvedRunPlan,
    reopen: Reopen<'_>,
    parts: impl Iterator<Item = &'a ManifestPart>,
    measured: &mut QualityTracker,
) -> Result<()> {
    let Some(rules) = plan.quality.as_ref().filter(|q| needs_the_rows(q)) else {
        return Ok(());
    };
    let mut parts = parts
        .filter(|p| p.status == PartStatus::Committed && p.rows > 0)
        .peekable();
    if parts.peek().is_none() || seeded!("resume-grades-only-its-own-rows", true, false) {
        return Ok(());
    }
    match plan.format {
        FormatType::Parquet => {}
        FormatType::Csv => crate::rivet_bail!(
            crate::error::codes::RUN_QUALITY_UNVERIFIED,
            "export '{}': `null_ratio_max` and `unique_columns` could not be graded over {} CSV \
             part(s) an earlier attempt wrote: CSV does not tell NULL from an empty string. Run \
             the export again from the start, without `--resume`, or write Parquet.",
            plan.export_name,
            parts.count()
        ),
    }
    let dest = reopen()?;
    for part in parts {
        measure_part(&*dest, rules, part, measured).map_err(|e| {
            crate::error::recoded(
                &e,
                crate::error::codes::RUN_QUALITY_UNVERIFIED,
                format!(
                    "export '{}': the `quality:` rules could not be graded over part '{}' of an \
                     earlier attempt: {e:#}",
                    plan.export_name, part.path
                ),
            )
        })?;
    }
    Ok(())
}

/// Read one Parquet part back and fold the columns the rules name into `measured`.
fn measure_part(
    dest: &dyn crate::destination::Destination,
    rules: &QualityConfig,
    part: &ManifestPart,
    measured: &mut QualityTracker,
) -> Result<()> {
    use crate::error::OrCode;
    use crate::error::codes::RUN_QUALITY_UNVERIFIED;
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let bytes = crate::pipeline::value_readback::read_part(dest, "", part)?.map_err(|altered| {
        let altered = crate::pipeline::validate_manifest::Failure::from(altered);
        crate::error::coded(RUN_QUALITY_UNVERIFIED, altered.to_string())
    })?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .or_code(&RUN_QUALITY_UNVERIFIED)?;
    let mut tracker = QualityTracker::new(Some(rules.clone()));
    tracker.resolve_columns(builder.schema())?;
    let named = builder
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            rules.null_ratio_max.contains_key(f.name()) || rules.unique_columns.contains(f.name())
        })
        .map(|(i, _)| i);
    let mask = ProjectionMask::roots(builder.parquet_schema(), named);
    let reader = builder
        .with_projection(mask)
        .build()
        .or_code(&RUN_QUALITY_UNVERIFIED)?;
    tracker.resolve_columns(&arrow::record_batch::RecordBatchReader::schema(&reader))?;
    for batch in reader {
        tracker.track(&batch.or_code(&RUN_QUALITY_UNVERIFIED)?)?;
    }
    measured.merge(tracker);
    Ok(())
}

/// The rows of a split export and what was measured over them.
pub(crate) struct WholeSplit {
    pub(crate) measured: QualityTracker,
    pub(crate) rows: i64,
}

/// What the units of a split export measured so far; the last unit to finish grades the whole export.
#[derive(Debug)]
pub(crate) struct SplitQuality {
    /// The export the operator declared, which the units belong to.
    pub(crate) export: String,
    /// The units an earlier attempt completed, which this one skips.
    pub(crate) done: Vec<RunManifest>,
    so_far: Mutex<Measured>,
    /// Whether the whole export did not pass its rules.
    refused: AtomicBool,
}

#[derive(Debug, Default)]
struct Measured {
    waiting: BTreeSet<String>,
    quality: QualityTracker,
    rows: i64,
}

impl SplitQuality {
    /// The export `export` whose units `waiting` run now and whose units `done` an earlier attempt completed.
    pub(crate) fn new(
        export: String,
        waiting: impl Iterator<Item = String>,
        done: Vec<RunManifest>,
    ) -> Self {
        Self {
            export,
            so_far: Mutex::new(Measured {
                waiting: waiting.collect(),
                rows: done.iter().map(|m| m.row_count).sum(),
                quality: QualityTracker::default(),
            }),
            done,
            refused: AtomicBool::new(false),
        }
    }

    /// Record that the whole export did not pass its rules.
    pub(crate) fn refuse(&self) {
        self.refused.store(true, Ordering::Release);
    }

    /// Whether the whole export did not pass its rules, so no unit of it counts as delivered.
    pub(crate) fn refused(&self) -> bool {
        self.refused.load(Ordering::Acquire)
    }

    /// Hand in what the unit of `plan` measured over `rows`; the whole export when no other unit is left to finish.
    pub(crate) fn finish_unit(
        &self,
        plan: &ResolvedRunPlan,
        reopen: Reopen<'_>,
        measured: QualityTracker,
        rows: i64,
    ) -> Result<Option<WholeSplit>> {
        let mut whole = {
            let mut so_far = self.so_far.lock().unwrap_or_else(PoisonError::into_inner);
            so_far.waiting.remove(&plan.export_name);
            so_far.quality.merge(measured);
            so_far.rows += rows;
            if !so_far.waiting.is_empty() {
                return Ok(None);
            }
            WholeSplit {
                measured: std::mem::take(&mut so_far.quality),
                rows: so_far.rows,
            }
        };
        let done = self.done.iter().flat_map(|m| &m.parts);
        measure_parts(plan, reopen, done, &mut whole.measured)?;
        Ok(Some(whole))
    }
}

#[cfg(test)]
mod tests {
    use crate::config::FormatType;
    use crate::error::Result;
    use crate::manifest::{ManifestPart, PartStatus, RunManifest};
    use crate::pipeline::quality_readback::{SplitQuality, measure_parts};
    use crate::plan::ResolvedRunPlan;
    use crate::quality::QualityTracker;
    use arrow::array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
        Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    };
    use std::sync::Arc;

    /// A plan of `orders` into `dir` with `rules`.
    fn plan(dir: &std::path::Path, format: FormatType, rules: &str) -> ResolvedRunPlan {
        ResolvedRunPlan {
            export_name: "orders".into(),
            destination: crate::config::DestinationConfig {
                destination_type: crate::config::DestinationType::Local,
                path: Some(dir.to_string_lossy().into_owned()),
                ..Default::default()
            },
            format,
            quality: Some(serde_yaml_ng::from_str(rules).unwrap()),
            ..crate::plan::test_support::test_plan()
        }
    }

    /// Opens the destination of `plan`.
    fn reopen(
        plan: &ResolvedRunPlan,
    ) -> impl Fn() -> Result<Box<dyn crate::destination::Destination>> {
        let at = plan.destination.clone();
        move || {
            Ok(Box::new(crate::destination::local::LocalDestination::new(
                &at,
            )?))
        }
    }

    /// Two rows and a NULL of every canonical column shape, one column each, the second row repeated in `s`.
    fn every_shape() -> RecordBatch {
        let binary: Vec<Option<&[u8]>> = vec![Some(b"a"), Some(b"\0"), None];
        let fixed = vec![Some([1u8; 16]), Some([2u8; 16]), None];
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "i",
                Arc::new(Int64Array::from(vec![Some(1), Some(2), None])),
            ),
            ("s", Arc::new(StringArray::from(vec!["x", "", ""]))),
            (
                "b",
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
            ),
            (
                "f",
                Arc::new(Float64Array::from(vec![Some(0.5), Some(-0.0), None])),
            ),
            (
                "d",
                Arc::new(Date32Array::from(vec![Some(1), Some(20_000), None])),
            ),
            (
                "t",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![
                        Some(1),
                        Some(1_700_000_000_000_001),
                        None,
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "n",
                Arc::new(
                    Decimal128Array::from(vec![Some(105), Some(-7), None])
                        .with_precision_and_scale(12, 2)
                        .unwrap(),
                ),
            ),
            ("y", Arc::new(BinaryArray::from(binary))),
            (
                "u",
                Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size(fixed.into_iter(), 16)
                        .unwrap(),
                ),
            ),
        ];
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true)))
            .unwrap()
    }

    /// `batch` written as part `id` in `dir` by the writer a run uses.
    fn part(dir: &std::path::Path, id: u32, batch: &RecordBatch) -> ManifestPart {
        let path = format!("part-{id:06}.parquet");
        let file = std::fs::File::create(dir.join(&path)).unwrap();
        let compression = crate::config::CompressionType::Zstd;
        let mut writer = crate::format::create_format(FormatType::Parquet, compression, None, None)
            .create_writer(&batch.schema(), Box::new(file))
            .unwrap();
        writer.write_batch(batch).unwrap();
        writer.finish().unwrap();
        ManifestPart {
            part_id: id,
            path,
            rows: i64::try_from(batch.num_rows()).unwrap(),
            size_bytes: 0,
            content_fingerprint: String::new(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        }
    }

    const EVERY_COLUMN: &str = "{ unique_columns: [i, s, b, f, d, t, n, y, u], null_ratio_max: { i: 0, s: 0, u: 0 }, row_count_min: 1 }";

    /// A part read back gives the hashes and NULL counts the run that wrote it measured, for every column shape.
    #[test]
    fn a_part_read_back_measures_as_its_own_run_did() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan(dir.path(), FormatType::Parquet, EVERY_COLUMN);
        let batch = every_shape();
        let mut own = QualityTracker::new(plan.quality.clone());
        own.resolve_columns(&batch.schema()).unwrap();
        own.track(&batch).unwrap();

        let mut read = QualityTracker::default();
        let parts = [part(dir.path(), 1, &batch)];
        measure_parts(&plan, &reopen(&plan), parts.iter(), &mut read).unwrap();
        assert_eq!(read.unique_sets, own.unique_sets);
        assert_eq!(read.unique_non_null_counts, own.unique_non_null_counts);
        assert_eq!(read.null_counts, own.null_counts);
        assert_eq!(own.unique_sets.len(), 9, "every shape is measured");
    }

    /// Rules over the rows are not graded over what cannot be read; a row count needs no part.
    #[test]
    fn a_part_that_cannot_be_measured_stops_the_run_only_under_a_rule_over_its_rows() {
        let dir = tempfile::tempdir().unwrap();
        let batch = every_shape();
        let good = part(dir.path(), 1, &batch);
        let gone = ManifestPart {
            path: "gone.parquet".into(),
            ..good.clone()
        };
        let altered = ManifestPart {
            content_fingerprint: "xxh3:0000000000000001".into(),
            ..good.clone()
        };
        let empty = ManifestPart {
            rows: 0,
            ..gone.clone()
        };
        let judge = |format, rules: &str, part: &ManifestPart| {
            let plan = plan(dir.path(), format, rules);
            measure_parts(
                &plan,
                &reopen(&plan),
                std::iter::once(part),
                &mut QualityTracker::default(),
            )
        };
        let by_rows = "{ unique_columns: [i] }";
        for (format, part) in [
            (FormatType::Parquet, &gone),
            (FormatType::Parquet, &altered),
            (FormatType::Csv, &good),
        ] {
            let stop = judge(format, by_rows, part).unwrap_err();
            assert!(stop.to_string().contains("export 'orders'"), "{stop:#}");
            assert!(crate::error::error_code(&stop).is_some(), "{stop:#}");
            judge(format, "{ row_count_min: 1 }", part).unwrap();
        }
        let csv = judge(FormatType::Csv, by_rows, &good).unwrap_err();
        crate::error::assert_coded(&csv, "RIVET_RUN_QUALITY_UNVERIFIED", 1);
        judge(FormatType::Csv, by_rows, &empty).unwrap();
    }

    /// Only the last unit of a split gets the whole: what each unit measured, and the rows of the units an earlier attempt completed.
    #[test]
    fn the_last_unit_of_a_split_gets_every_units_rows() {
        let dir = tempfile::tempdir().unwrap();
        let rules = "{ unique_columns: [i] }";
        let unit = |n: usize| ResolvedRunPlan {
            export_name: format!("orders#{n}"),
            ..plan(dir.path(), FormatType::Parquet, rules)
        };
        let batch = every_shape();
        let measured = || {
            let mut q = QualityTracker::new(unit(0).quality);
            q.resolve_columns(&batch.schema()).unwrap();
            q.track(&batch).unwrap();
            q
        };
        let mut done: RunManifest = serde_json::from_value(serde_json::json!({
            "manifest_version": crate::manifest::MANIFEST_VERSION, "run_id": "r2",
            "export_name": "orders#2", "started_at": "", "finished_at": "", "status": "success",
            "source": { "engine": "postgres" },
            "destination": { "kind": "local", "uri": "file:///out" },
            "format": "parquet", "compression": "zstd", "schema_fingerprint": "",
            "row_count": 3, "part_count": 1, "parts": [],
        }))
        .unwrap();
        done.parts = vec![part(dir.path(), 1, &batch)];

        let waiting = ["orders#0", "orders#1"].map(String::from).into_iter();
        let split = SplitQuality::new("orders".into(), waiting, vec![done]);
        assert!(
            split
                .finish_unit(&unit(1), &reopen(&unit(1)), measured(), 3)
                .unwrap()
                .is_none()
        );
        let whole = split
            .finish_unit(&unit(0), &reopen(&unit(0)), measured(), 3)
            .unwrap()
            .unwrap();
        assert_eq!(whole.rows, 9);
        assert_eq!(whole.measured.unique_non_null_counts["i"], 6);
        assert_eq!(whole.measured.unique_sets["i"].len(), 2);
    }
}

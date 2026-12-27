//! **Layer: Coordinator**

use crate::error::codes;
use anyhow::{Context as _, OrCode as _};
use std::io::Read;
use std::path::Path;

use crate::destination::Destination;
use crate::error::Result;
use crate::journal::PlanSnapshot;
use crate::manifest::{
    ColumnChecksum, MANIFEST_FILENAME, ManifestDestination, ManifestPart, ManifestSource,
    ManifestStatus, PartStatus, RunManifest, SUCCESS_FILENAME, run_unique_manifest_name,
    success_marker_body,
};
use crate::pipeline::summary::RunSummary;

/// Per-run accumulator for manifest parts.
pub struct ManifestBuilder {
    run_id: String,
    export_name: String,
    export_family: String,
    started_at: chrono::DateTime<chrono::Utc>,
    source: ManifestSource,
    destination: ManifestDestination,
    format: String,
    compression: String,
    schema_fingerprint: String,
    parts: Vec<ManifestPart>,
    /// Per-column value checksums (Form B), name-keyed, set by [`set_column_checksums`](Self::set_column_checksums) from the sink accumulator.
    column_checksums: Option<Vec<ColumnChecksum>>,
    /// Which fold produced them — see `manifest::RunManifest::checksum_render`.
    checksum_render: Option<String>,
    /// The column the Form B checksum is keyed to (cursor/key column); `None` = un-keyed.
    checksum_key_column: Option<String>,
    /// Cells written as NULL for a zero or partial date, per column, set by [`set_nulled_cells`](Self::set_nulled_cells).
    nulled_cells: Option<Vec<(String, u64)>>,
    /// What this run's `_rivet_row_hash` covers.
    row_hash: Option<crate::enrich::RowHashContract>,
    /// For an `apply --pool --split` range sub-export.
    split_window: Option<crate::manifest::SplitWindow>,
}

impl ManifestBuilder {
    /// Construct a builder for a run.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        plan: &PlanSnapshot,
        export_family: &str,
        run_id: &str,
        started_at: chrono::DateTime<chrono::Utc>,
        schema_fingerprint: String,
        source_engine: &str,
        source_schema: Option<String>,
        source_table: Option<String>,
        destination_uri: String,
    ) -> Self {
        Self {
            checksum_render: None,
            split_window: None,
            run_id: run_id.to_string(),
            export_name: plan.export_name.clone(),
            export_family: export_family.to_string(),
            started_at,
            source: ManifestSource {
                engine: source_engine.to_string(),
                schema: source_schema,
                table: source_table,
                extraction: Some(crate::manifest::ExtractionMetadata {
                    strategy: plan.strategy.clone(),
                    cursor_column: None,
                    cursor_type: None,
                    cursor_low: None,
                    cursor_high: None,
                    source_row_count: None,
                    from_first_key: None,
                }),
            },
            destination: ManifestDestination {
                kind: plan.destination_type.clone(),
                uri: destination_uri,
            },
            format: plan.format.clone(),
            compression: plan.compression.clone(),
            schema_fingerprint,
            parts: Vec::new(),
            column_checksums: None,
            checksum_key_column: None,
            nulled_cells: None,
            row_hash: plan.row_hash.clone(),
        }
    }

    /// Record the run-level per-column value checksums (Form B), name-keyed, surfaced into the manifest by [`finalize`](Self::finalize).
    pub fn set_column_checksums(
        &mut self,
        checksums: Vec<ColumnChecksum>,
        key_column: Option<String>,
    ) {
        self.column_checksums = Some(checksums);
        self.checksum_key_column = key_column;
        self.checksum_render = Some(crate::source::value_checksum::CHECKSUM_RENDER_ID.to_string());
    }

    /// Record the cells this run wrote as NULL for a zero or partial date; an empty list records nothing.
    pub fn set_nulled_cells(&mut self, cells: &[(String, u64)]) {
        self.nulled_cells = (!cells.is_empty()).then(|| cells.to_vec());
    }

    /// Record a committed part.
    pub fn record_part(
        &mut self,
        part_id: u32,
        relative_path: String,
        rows: i64,
        size_bytes: u64,
        content_fingerprint: String,
        content_md5: String,
    ) {
        self.parts.push(ManifestPart {
            part_id,
            path: relative_path,
            rows,
            size_bytes,
            content_fingerprint,
            content_md5,
            status: PartStatus::Committed,
        });
    }

    /// Finalize into a `RunManifest`.
    pub fn set_source_row_count(&mut self, source_row_count: Option<i64>) {
        if let Some(ex) = self.source.extraction.as_mut() {
            ex.source_row_count = source_row_count;
        }
    }

    /// Record whether a keyset run read the table from its first key.
    pub fn set_from_first_key(&mut self, from_first_key: Option<bool>) {
        if let Some(ex) = self.source.extraction.as_mut() {
            ex.from_first_key = from_first_key;
        }
    }

    /// Record the cursor range this run covered (incremental strategies) so the warehouse can prove continuity across runs.
    pub fn set_cursor_range(
        &mut self,
        column: Option<String>,
        cursor_type: Option<String>,
        low: Option<String>,
        high: Option<String>,
        source_row_count: Option<i64>,
    ) {
        if let Some(ex) = self.source.extraction.as_mut() {
            ex.cursor_column = column;
            ex.cursor_type = cursor_type;
            ex.cursor_low = low;
            ex.cursor_high = high;
            ex.source_row_count = source_row_count;
        }
    }

    pub fn finalize(self, status: ManifestStatus) -> RunManifest {
        let row_count: i64 = self
            .parts
            .iter()
            .filter(|p| p.status == PartStatus::Committed)
            .map(|p| p.rows)
            .sum();
        #[expect(clippy::as_conversions)]
        let part_count = self
            .parts
            .iter()
            .filter(|p| p.status == PartStatus::Committed)
            .count() as u32;
        let finished_at = chrono::Utc::now();
        RunManifest {
            checksum_render: self.checksum_render.clone(),
            manifest_version: crate::manifest::MANIFEST_VERSION,
            mode: "batch".to_string(),
            run_id: self.run_id,
            export_family: self.export_family,
            export_name: self.export_name,
            started_at: self.started_at.to_rfc3339(),
            finished_at: finished_at.to_rfc3339(),
            status,
            source: self.source,
            destination: self.destination,
            format: self.format,
            compression: self.compression,
            schema_fingerprint: self.schema_fingerprint,
            row_count,
            part_count,
            parts: self.parts,
            column_checksums: self.column_checksums,
            checksum_key_column: self.checksum_key_column,
            nulled_cells: self.nulled_cells,
            filled_columns: None,
            renamed_columns: None,
            row_hash: self.row_hash,
            split_window: self.split_window,
        }
    }

    /// Record the split window this unit covered (from the plan's `SplitSynth`), so `--split --resume` reconstructs the exact original partition.
    pub fn set_split_window(&mut self, window: Option<crate::manifest::SplitWindow>) {
        self.split_window = window;
    }
}

/// Compute both part-body hashes in a **single pass** over the file.
pub(crate) fn compute_part_checksums(path: &Path) -> Result<(String, String)> {
    use base64::Engine as _;
    use md5::{Digest, Md5};
    use xxhash_rust::xxh3::Xxh3;
    let mut f = std::fs::File::open(path).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    let mut xxh = Xxh3::new();
    let mut md5 = Md5::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        if n == 0 {
            break;
        }
        let read = buf.get(..n).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_RUN_INVARIANT,
                format!("a read of a part file returned {n} bytes into a smaller buffer"),
            )
        })?;
        xxh.update(read);
        md5.update(read);
    }
    Ok((
        format!("xxh3:{:016x}", xxh.digest()),
        base64::engine::general_purpose::STANDARD.encode(md5.finalize()),
    ))
}

/// Capture the run's schema fingerprint on the summary.
pub(crate) fn record_run_schema_fingerprint(
    summary: &mut crate::pipeline::summary::RunSummary,
    dest_schema: &arrow::datatypes::Schema,
) {
    if summary.schema_fingerprint.is_some() {
        return;
    }
    let columns = crate::state::arrow_schema_to_columns(dest_schema);
    summary.schema_fingerprint = Some(crate::state::schema_fingerprint(&columns));
}

/// What [`record_committed_part_with_fingerprint`] did to the manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RecordedPart {
    /// True iff an existing entry with the same path was refreshed in place.
    pub deduped: bool,
    /// The manifest id of the entry (existing on a dedup, freshly minted else).
    pub part_id: u32,
}

/// Same as [`record_committed_part`] but with a precomputed fingerprint.
#[must_use]
pub(crate) fn record_committed_part_with_fingerprint(
    summary: &mut RunSummary,
    relative_path: String,
    rows: i64,
    size_bytes: u64,
    content_fingerprint: String,
    content_md5: String,
) -> RecordedPart {
    if let Some(existing) = summary
        .manifest_parts
        .iter_mut()
        .find(|p| p.path == relative_path)
    {
        existing.rows = rows;
        existing.size_bytes = size_bytes;
        existing.content_fingerprint = content_fingerprint;
        existing.content_md5 = content_md5;
        existing.status = PartStatus::Committed;
        return RecordedPart {
            deduped: true,
            part_id: existing.part_id,
        };
    }
    let part_id = summary
        .manifest_parts
        .iter()
        .map(|p| p.part_id)
        .max()
        .map(|m| m + 1)
        .unwrap_or(1);
    summary.manifest_parts.push(ManifestPart {
        part_id,
        path: relative_path,
        rows,
        size_bytes,
        content_fingerprint,
        content_md5,
        status: PartStatus::Committed,
    });
    RecordedPart {
        deduped: false,
        part_id,
    }
}

/// Whether the prefix-level `_SUCCESS` stands beside a delivered manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Marker {
    /// `_SUCCESS` is at the prefix.
    Written,
    /// The run owes the prefix no `_SUCCESS`: not a plain success, a split unit, or a run copy alone.
    NotOwed,
    /// The destination is streaming: neither `manifest.json` nor `_SUCCESS` was written.
    Streaming,
    /// A `--validate` verdict withheld the `_SUCCESS` the run held: the manifest is at the prefix, the marker is not.
    Withheld,
    /// The body a `--validate` run publishes once its verdict passes.
    Held(String),
    /// `manifest.json` landed, and the run copy or `_SUCCESS` did not; the operator text says what the prefix holds.
    Missing(String),
}

/// The one verdict on what a run's manifest write left at the prefix; every reader of "was it delivered" asks this.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    /// The manifest the run owed landed, so the data is consumable; its `_SUCCESS` may be [`Marker::Missing`].
    Delivered { marker: Marker },
    /// The manifest did not land: the prefix holds parts no manifest names.
    NotDelivered { why: String },
}

impl Delivery {
    /// The delivery of a run that wrote no manifest and left the prefix as it was.
    pub fn nothing_owed() -> Self {
        Self::Delivered {
            marker: Marker::NotOwed,
        }
    }

    /// Whether the data is consumable: the cursor may advance and a kept anchor is released.
    pub fn delivered(&self) -> bool {
        match self {
            Self::Delivered { .. } => true,
            Self::NotDelivered { .. } => false,
        }
    }

    /// Whether the destination streams and no manifest was written.
    pub fn skipped_streaming(&self) -> bool {
        match self {
            Self::Delivered {
                marker: Marker::Streaming,
            } => true,
            Self::Delivered {
                marker:
                    Marker::Written
                    | Marker::NotOwed
                    | Marker::Withheld
                    | Marker::Held(_)
                    | Marker::Missing(_),
            }
            | Self::NotDelivered { .. } => false,
        }
    }

    /// Whether `_SUCCESS` was written.
    pub fn marker_written(&self) -> bool {
        match self {
            Self::Delivered {
                marker: Marker::Written,
            } => true,
            Self::Delivered {
                marker:
                    Marker::NotOwed
                    | Marker::Streaming
                    | Marker::Withheld
                    | Marker::Held(_)
                    | Marker::Missing(_),
            }
            | Self::NotDelivered { .. } => false,
        }
    }

    /// The text of a delivered run whose `_SUCCESS` is missing.
    pub fn marker_missing(&self) -> Option<&str> {
        match self {
            Self::Delivered {
                marker: Marker::Missing(why),
            } => Some(why),
            Self::Delivered {
                marker:
                    Marker::Written
                    | Marker::NotOwed
                    | Marker::Streaming
                    | Marker::Withheld
                    | Marker::Held(_),
            }
            | Self::NotDelivered { .. } => None,
        }
    }

    /// The text of a run whose manifest did not land.
    pub fn not_delivered(&self) -> Option<&str> {
        match self {
            Self::NotDelivered { why } => Some(why),
            Self::Delivered { .. } => None,
        }
    }

    /// The coded stop of a run whose manifest or `_SUCCESS` did not land, else Ok.
    pub fn stop(&self) -> Result<()> {
        use crate::error::coded;
        match self {
            Self::NotDelivered { why } => Err(coded(codes::DEST_MANIFEST_NOT_WRITTEN, why.clone())),
            Self::Delivered {
                marker: Marker::Missing(why),
            } => Err(coded(codes::DEST_SUCCESS_MARKER_NOT_WRITTEN, why.clone())),
            Self::Delivered {
                marker:
                    Marker::Written
                    | Marker::NotOwed
                    | Marker::Streaming
                    | Marker::Withheld
                    | Marker::Held(_),
            } => Ok(()),
        }
    }

    /// A held `_SUCCESS` published (`pass`) or withheld by the verdict, with whether the bytes read back are the body; the one place a held marker is written.
    pub fn release_marker(
        self,
        pass: bool,
        open: impl FnOnce() -> Result<Box<dyn Destination>>,
    ) -> (Self, Option<bool>) {
        let withheld = Self::Delivered {
            marker: Marker::Withheld,
        };
        let unsettled = matches!(
            self,
            Self::Delivered {
                marker: Marker::Held(_) | Marker::Missing(_)
            }
        );
        if !pass && unsettled {
            return (withheld, None);
        }
        let Self::Delivered {
            marker: Marker::Held(body),
        } = self
        else {
            return (self, None);
        };
        let published = open().and_then(|dest| {
            publish_marker(&*dest, &body, &tempfile::NamedTempFile::new)?;
            Ok(dest.read(SUCCESS_FILENAME)? == body.as_bytes())
        });
        match published {
            Ok(read_back) => (
                Self::Delivered {
                    marker: Marker::Written,
                },
                Some(read_back),
            ),
            Err(e) => (
                Self::Delivered {
                    marker: Marker::Missing(marker_missing_text(
                        "--validate passed but _SUCCESS could not be written",
                        RERUN_REMEDY,
                        &e,
                    )),
                },
                None,
            ),
        }
    }
}

/// How a manifest write treats the prefix-level `_SUCCESS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Commit {
    /// `manifest.json`, the run copy, then `_SUCCESS` for a success (a non-success manifest retires it).
    Plain,
    /// The run copy alone: a record of a run still in progress, or the close of one.
    RunCopyOnly,
    /// `manifest.json` and the run copy, never `_SUCCESS`: a split unit, whose marker is written once all units finish.
    SplitUnit,
    /// `manifest.json` and the run copy with `_SUCCESS` retired and held for the verdict that publishes it.
    HoldMarker,
}

/// Write `manifest.json`, then (for `Success` runs only) `_SUCCESS`.
pub fn write_manifest(dest: &dyn Destination, manifest: &RunManifest) -> Result<Delivery> {
    write_manifest_as(dest, manifest, Commit::Plain)
}

/// The manifest write `how` says: `manifest.json` first, which delivers the run; `Err` when it did not land, or when a split unit or a run that failed could not write both it and the run copy.
pub fn write_manifest_as(
    dest: &dyn Destination,
    manifest: &RunManifest,
    how: Commit,
) -> Result<Delivery> {
    write_manifest_staged(dest, manifest, how, &tempfile::NamedTempFile::new)
}

/// Opens the temp file a body is staged in before it is written.
type NewStagingFile<'a> = &'a dyn Fn() -> std::io::Result<tempfile::NamedTempFile>;

/// Stage `bytes` in a temp file from `new_file`.
fn stage(new_file: NewStagingFile<'_>, bytes: &[u8]) -> std::io::Result<tempfile::NamedTempFile> {
    let tmp = new_file()?;
    std::fs::write(tmp.path(), bytes)?;
    Ok(tmp)
}

/// The manifest write staged through `staging`.
fn write_manifest_staged(
    dest: &dyn Destination,
    manifest: &RunManifest,
    how: Commit,
    staging: NewStagingFile<'_>,
) -> Result<Delivery> {
    if !dest.capabilities().commit_protocol.leaves_objects_at_rest() {
        log::info!(
            "destination is streaming; manifest.json / _SUCCESS not written (ADR-0012 §Artifacts)"
        );
        return Ok(Delivery::Delivered {
            marker: Marker::Streaming,
        });
    }

    crate::manifest::guard_manifest_mode(dest, &manifest.mode)?;

    let bytes = serde_json::to_vec_pretty(manifest).or_code(&codes::INTERNAL_RUN_INVARIANT)?;
    let success = matches!(manifest.status, ManifestStatus::Success);

    let manifest_tmp = stage(staging, &bytes)
        .or_code(&codes::RUN_PART_NOT_WRITTEN)
        .with_context(|| {
            let dir = std::env::temp_dir();
            format!(
                "writing a manifest in the temporary directory {}",
                dir.display()
            )
        })?;
    let run_copy = run_unique_manifest_name(&manifest.run_id);
    let put = |name: &str| dest.write(manifest_tmp.path(), name).map(|_| ());
    let retire = || match success && how != Commit::HoldMarker {
        true => Ok(()),
        false => dest.remove(SUCCESS_FILENAME),
    };
    let body = success_marker_body(&bytes);
    let settled = match how {
        Commit::RunCopyOnly => return put(&run_copy).map(|()| Delivery::nothing_owed()),
        Commit::SplitUnit => {
            retire()?;
            put(&run_copy)?;
            return match put(MANIFEST_FILENAME) {
                Ok(()) => Ok(Delivery::nothing_owed()),
                Err(e) => Err(match dest.remove(&run_copy) {
                    Ok(()) => e,
                    Err(kept) => e.context(format!("{run_copy} could not be taken back: {kept:#}")),
                }),
            };
        }
        Commit::Plain | Commit::HoldMarker => {
            retire()?;
            put(MANIFEST_FILENAME)?;
            put(&run_copy).map_err(|e| (format!("{run_copy} could not be written"), e))
        }
    };
    let settled = settled.and_then(|()| match (success, how) {
        (false, _) => Ok(Marker::NotOwed),
        (true, Commit::HoldMarker) => Ok(Marker::Held(body.clone())),
        (true, Commit::Plain | Commit::RunCopyOnly | Commit::SplitUnit) => {
            publish_marker(dest, &body, staging)
                .map(|()| Marker::Written)
                .map_err(|e| ("_SUCCESS could not be written".to_string(), e))
        }
    });
    let marker = match settled {
        Ok(marker) => marker,
        Err((lead, e)) if success => Marker::Missing(marker_missing_text(&lead, RERUN_REMEDY, &e)),
        Err((_, e)) => return Err(e),
    };
    Ok(Delivery::Delivered { marker })
}

/// Write `body` as the prefix-level `_SUCCESS` through `staging`: the one place the marker is written.
fn publish_marker(dest: &dyn Destination, body: &str, staging: NewStagingFile<'_>) -> Result<()> {
    let tmp = stage(staging, body.as_bytes()).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
    dest.write(tmp.path(), SUCCESS_FILENAME)?;
    Ok(())
}

/// What an operator does about a missing `_SUCCESS`.
pub(crate) const RERUN_REMEDY: &str = "A rerun into this prefix is safe and writes the marker";

/// What the prefix holds when a write after `manifest.json` failed: `lead` says what failed, `remedy` what the operator does.
pub(crate) fn marker_missing_text(lead: &str, remedy: &str, e: &anyhow::Error) -> String {
    format!(
        "{lead}; the data is delivered: manifest.json names its durable parts and `rivet load` reads them. \
         {remedy}: {e:#}"
    )
}

/// The line a run records when its delivery is whole but for `_SUCCESS`; an empty `why` is the lead it is found by.
pub(crate) fn unmarked_record(why: &str) -> String {
    let code = crate::error::codes::DEST_SUCCESS_MARKER_NOT_WRITTEN.id;
    format!("[{code}] {}", crate::redact::redact_secrets(why))
}

/// Whether `outcome` is a stop whose run delivered and only lacks its marker.
pub(super) fn is_unmarked(outcome: &Result<()>) -> bool {
    outcome.as_ref().is_err_and(is_unmarked_stop)
}

/// Whether `stop` is the coded stop of a delivery whose only missing piece is `_SUCCESS`.
pub(crate) fn is_unmarked_stop(stop: &anyhow::Error) -> bool {
    crate::error::error_code(stop) == Some(crate::error::codes::DEST_SUCCESS_MARKER_NOT_WRITTEN.id)
}

/// Whether a run that ended in `result` delivered: it passed, or only its `_SUCCESS` is missing.
pub(crate) fn landed(result: &Result<()>) -> bool {
    match result {
        Ok(()) => true,
        Err(stop) => is_unmarked_stop(stop),
    }
}

/// Seal the prefix at `dest` with the `_SUCCESS` that the `manifest.json` bytes name.
pub(crate) fn seal_manifest_bytes(dest: &dyn Destination, manifest_bytes: &[u8]) -> Result<()> {
    publish_marker(
        dest,
        &success_marker_body(manifest_bytes),
        &tempfile::NamedTempFile::new,
    )
}

#[cfg(test)]
impl Delivery {
    /// The `_SUCCESS` body a `--validate` run still holds.
    pub fn held_marker(&self) -> Option<&str> {
        match self {
            Self::Delivered {
                marker: Marker::Held(body),
            } => Some(body),
            Self::Delivered {
                marker:
                    Marker::Written
                    | Marker::NotOwed
                    | Marker::Streaming
                    | Marker::Withheld
                    | Marker::Missing(_),
            }
            | Self::NotDelivered { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{DestinationConfig, DestinationType};
    use crate::destination::local::LocalDestination;
    use std::io::Write;

    fn plan_snapshot() -> PlanSnapshot {
        PlanSnapshot {
            row_hash: None,
            export_name: "public.orders".into(),
            base_query: "SELECT * FROM orders".into(),
            strategy: "snapshot".into(),
            format: "parquet".into(),
            compression: "zstd".into(),
            destination_type: "local".into(),
            tuning_profile: "balanced".into(),
            batch_size: 1000,
            validate: false,
            reconcile: false,
            resume: false,
            chunk_key: None,
            resumable: false,
        }
    }

    fn local_dest(base: &Path) -> LocalDestination {
        LocalDestination::new(&DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(base.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .expect("build LocalDestination")
    }

    #[test]
    fn builder_starts_empty() {
        let b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_001",
            chrono::Utc::now(),
            "xxh3:0000000000000000".into(),
            "postgres",
            Some("public".into()),
            Some("orders".into()),
            "file:///tmp/out/".into(),
        );
        let m = b.finalize(ManifestStatus::Success);
        assert_eq!(m.part_count, 0);
        assert_eq!(m.row_count, 0);
        assert!(m.parts.is_empty());
        assert_eq!(m.validate_self_consistency(), Ok(()));
    }

    #[test]
    fn builder_aggregates_parts_into_self_consistent_manifest() {
        let mut b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_002",
            chrono::Utc::now(),
            "xxh3:0123456789abcdef".into(),
            "postgres",
            None,
            None,
            "file:///tmp/out/".into(),
        );
        b.record_part(
            1,
            "part-000001.parquet".into(),
            50_000,
            4096,
            "xxh3:aaaaaaaaaaaaaaaa".into(),
            String::new(),
        );
        b.record_part(
            2,
            "part-000002.parquet".into(),
            25_000,
            2048,
            "xxh3:bbbbbbbbbbbbbbbb".into(),
            String::new(),
        );

        let m = b.finalize(ManifestStatus::Success);
        assert_eq!(m.part_count, 2);
        assert_eq!(m.row_count, 75_000);
        assert_eq!(m.parts.len(), 2);
        assert_eq!(m.validate_self_consistency(), Ok(()));
    }

    #[test]
    fn builder_records_started_and_finished_in_order() {
        let b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_003",
            chrono::Utc::now(),
            "xxh3:0".into(),
            "postgres",
            None,
            None,
            "file:///x".into(),
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
        let m = b.finalize(ManifestStatus::Success);
        let started = chrono::DateTime::parse_from_rfc3339(&m.started_at).unwrap();
        let finished = chrono::DateTime::parse_from_rfc3339(&m.finished_at).unwrap();
        assert!(finished >= started, "{started:?} > {finished:?}");
    }

    #[test]
    fn builder_carries_status_through_finalize() {
        let b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_004",
            chrono::Utc::now(),
            "xxh3:0".into(),
            "postgres",
            None,
            None,
            "file:///x".into(),
        );
        let m = b.finalize(ManifestStatus::Failed);
        assert_eq!(m.status, ManifestStatus::Failed);
    }

    #[test]
    fn single_pass_checksums_equal_independent_recompute() {
        use base64::Engine as _;
        use md5::{Digest, Md5};
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("part.bin");
        let data = b"the quick brown fox jumps over the lazy dog";
        std::fs::write(&p, data).unwrap();
        let (fp, md5) = compute_part_checksums(&p).unwrap();
        assert_eq!(
            fp,
            format!("xxh3:{:016x}", xxhash_rust::xxh3::xxh3_64(data))
        );
        let mut h = Md5::new();
        h.update(data);
        assert_eq!(
            md5,
            base64::engine::general_purpose::STANDARD.encode(h.finalize())
        );
    }

    #[test]
    fn fingerprint_format_matches_adr_0012() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("part.bin");
        std::fs::write(&p, b"hello world").unwrap();
        let (fp, _) = compute_part_checksums(&p).unwrap();
        assert!(fp.starts_with("xxh3:"));
        assert_eq!(fp.len(), "xxh3:".len() + 16);
        let hex = &fp["xxh3:".len()..];
        assert!(
            hex.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
    }

    #[test]
    fn fingerprint_is_content_dependent() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.bin");
        let b = dir.path().join("b.bin");
        std::fs::write(&a, b"alpha").unwrap();
        std::fs::write(&b, b"beta").unwrap();
        assert_ne!(
            compute_part_checksums(&a).unwrap().0,
            compute_part_checksums(&b).unwrap().0
        );
    }

    #[test]
    fn fingerprint_is_deterministic_for_same_content() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("part.bin");
        std::fs::write(&p, b"deterministic").unwrap();
        let fp1 = compute_part_checksums(&p).unwrap().0;
        let fp2 = compute_part_checksums(&p).unwrap().0;
        assert_eq!(fp1, fp2);
    }

    #[test]
    fn fingerprint_streams_files_larger_than_buffer() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("big.bin");
        let payload: Vec<u8> = (0..(128 * 1024))
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect();
        {
            let mut f = std::fs::File::create(&p).unwrap();
            f.write_all(&payload).unwrap();
        }
        let (fp, _) = compute_part_checksums(&p).unwrap();
        let one_shot = format!("xxh3:{:016x}", xxhash_rust::xxh3::xxh3_64(&payload));
        assert_eq!(fp, one_shot);
    }

    fn build_manifest(status: ManifestStatus) -> RunManifest {
        build_manifest_with_run(status, "run_001")
    }

    fn build_manifest_with_run(status: ManifestStatus, run_id: &str) -> RunManifest {
        let mut b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            run_id,
            chrono::Utc::now(),
            "xxh3:0123456789abcdef".into(),
            "postgres",
            Some("public".into()),
            Some("orders".into()),
            "file:///tmp/out/".into(),
        );
        b.record_part(
            1,
            "part-000001.parquet".into(),
            100,
            4096,
            "xxh3:1111111111111111".into(),
            String::new(),
        );
        b.record_part(
            2,
            "part-000002.parquet".into(),
            200,
            8192,
            "xxh3:2222222222222222".into(),
            String::new(),
        );
        b.finalize(status)
    }

    /// A `_SUCCESS` that cannot be staged after `manifest.json` and the run copy landed is a delivery with its marker missing.
    #[test]
    fn a_success_marker_that_cannot_be_staged_is_missing_from_a_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Success);
        let opened = std::cell::Cell::new(0);
        let staging = || {
            opened.set(opened.get() + 1);
            match opened.get() {
                1 => tempfile::NamedTempFile::new(),
                _ => Err(std::io::Error::other("no space left on the temp dir")),
            }
        };
        let unmarked = write_manifest_staged(&dest, &m, Commit::Plain, &staging).unwrap();
        let why = unmarked.marker_missing().unwrap_or_default();
        assert!(why.ends_with("no space left on the temp dir"), "{why}");
        assert!(dir.path().join(MANIFEST_FILENAME).exists());
        assert!(
            dir.path()
                .join(run_unique_manifest_name(&m.run_id))
                .exists()
        );
        assert!(!dir.path().join(SUCCESS_FILENAME).exists());
    }

    /// A manifest body that cannot be staged fails before any object is written.
    #[test]
    fn a_manifest_that_cannot_be_staged_fails_before_any_object() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Success);
        let staging = || Err(std::io::Error::other("no space left on the temp dir"));
        write_manifest_staged(&dest, &m, Commit::Plain, &staging).unwrap_err();
        assert!(!dir.path().join(MANIFEST_FILENAME).exists());
    }

    /// The body a held `_SUCCESS` is published with is the one the written `manifest.json` earns.
    #[test]
    fn a_held_success_marker_body_is_the_one_manifest_json_earns() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Success);
        let delivery = write_manifest_as(&dest, &m, Commit::HoldMarker).unwrap();
        let body = delivery.held_marker().unwrap().to_string();
        assert!(delivery.delivered());
        let written = std::fs::read(dir.path().join(MANIFEST_FILENAME)).unwrap();
        assert_eq!(body, success_marker_body(&written));
        assert!(!dir.path().join(SUCCESS_FILENAME).exists());
    }

    /// A held `_SUCCESS` is written when the verdict passes and owed nothing when it does not.
    #[test]
    fn a_held_marker_is_released_by_the_verdict_alone() {
        for pass in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let local = local_dest(dir.path());
            let m = build_manifest(ManifestStatus::Success);
            let held = write_manifest_as(&local, &m, Commit::HoldMarker).unwrap();
            let dest: Result<Box<dyn Destination>> = Ok(Box::new(local));
            let (released, read_back) = held.release_marker(pass, || dest);
            assert!(released.delivered());
            assert_eq!(dir.path().join(SUCCESS_FILENAME).exists(), pass);
            assert_eq!(released.held_marker(), None);
            assert_eq!(released.marker_written(), pass);
            assert_eq!(read_back, pass.then_some(true));
            let marker = if pass {
                Marker::Written
            } else {
                Marker::Withheld
            };
            assert_eq!(released, Delivery::Delivered { marker });
        }
    }

    /// A verdict changes only a held or a missing marker: a written one, or one never owed, stays what it was.
    #[test]
    fn a_failed_verdict_leaves_a_settled_marker_alone() {
        for settled in [Marker::Written, Marker::NotOwed, Marker::Streaming] {
            let end = Delivery::Delivered { marker: settled };
            let before = format!("{end:?}");
            let (after, _) = end.release_marker(false, || Err(test_anyhow!("not opened")));
            assert_eq!(format!("{after:?}"), before);
        }
        let marker = Marker::Missing("denied".into());
        let (after, _) = Delivery::Delivered { marker }
            .release_marker(false, || Err(test_anyhow!("not opened")));
        assert_eq!(
            after,
            Delivery::Delivered {
                marker: Marker::Withheld
            }
        );
    }

    /// The recorded line of an unmarked delivery starts with its code, and only the stop of that code reads as one.
    #[test]
    fn an_unmarked_delivery_is_known_by_its_code() {
        let code = "RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN";
        assert_eq!(unmarked_record("no route"), format!("[{code}] no route"));
        let marker = Marker::Missing("no route".into());
        assert!(is_unmarked(&Delivery::Delivered { marker }.stop()));
        assert!(!is_unmarked(&Ok(())));
        assert!(!is_unmarked(&Err(test_anyhow!("no route"))));
    }

    /// A held `_SUCCESS` whose destination cannot be opened is a delivery with its marker missing, worded as the `--validate` stop.
    #[test]
    fn a_held_marker_that_cannot_be_published_is_missing_from_a_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let m = build_manifest(ManifestStatus::Success);
        let held = write_manifest_as(&local_dest(dir.path()), &m, Commit::HoldMarker).unwrap();
        let (released, read_back) = held.release_marker(true, || Err(test_anyhow!("no route")));
        assert!(released.delivered() && !released.marker_written());
        let why = released.marker_missing().unwrap_or_default();
        assert!(
            why.starts_with("--validate passed but _SUCCESS could not be written")
                && why.ends_with("and writes the marker: no route"),
            "{why}"
        );
        assert_eq!(read_back, None);
        assert!(!dir.path().join(SUCCESS_FILENAME).exists());
    }

    /// A `_SUCCESS` that cannot be written leaves the manifest a success, and stops the run by its own code; so does the run copy, and a run whose `manifest.json` cannot be written is no delivery, nor is a split unit without either.
    #[test]
    fn a_run_manifest_json_names_is_a_delivery_with_the_markers_stop() {
        let m = build_manifest(ManifestStatus::Success);
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(SUCCESS_FILENAME)).unwrap();
        let unmarked = write_manifest(&local_dest(dir.path()), &m).unwrap();
        assert!(unmarked.delivered() && !unmarked.marker_written());
        assert_eq!(unmarked.not_delivered(), None);
        let stop = unmarked.stop();
        assert!(landed(&stop) && landed(&Ok(())));
        crate::error::assert_coded(
            &stop.unwrap_err(),
            "RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN",
            1,
        );
        let written = std::fs::read(dir.path().join(MANIFEST_FILENAME)).unwrap();
        let written: RunManifest = serde_json::from_slice(&written).unwrap();
        assert_eq!(written.status, ManifestStatus::Success);

        let copy = run_unique_manifest_name(&m.run_id);
        let names = [MANIFEST_FILENAME, copy.as_str(), SUCCESS_FILENAME];
        let left = |how: Commit, blocked: &str, status: ManifestStatus| {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join(blocked)).unwrap();
            let end = write_manifest_as(&local_dest(dir.path()), &build_manifest(status), how);
            let unmarked = end.is_ok_and(|d| d.marker_missing().is_some());
            (unmarked, names.map(|n| dir.path().join(n).is_file()))
        };
        use ManifestStatus::{Failed, Success};
        let unnamed = (false, [false; 3]);
        for how in [Commit::Plain, Commit::HoldMarker] {
            assert_eq!(left(how, MANIFEST_FILENAME, Success), unnamed);
            assert_eq!(left(how, &copy, Success), (true, [true, false, false]));
            assert_eq!(left(how, &copy, Failed), (false, [true, false, false]));
        }
        for blocked in [MANIFEST_FILENAME, copy.as_str()] {
            assert_eq!(left(Commit::SplitUnit, blocked, Success), unnamed);
        }
    }

    /// A manifest that did not land stops the run under its code, with the text of `why` as the message.
    #[test]
    fn a_manifest_that_did_not_land_stops_with_its_why_under_its_code() {
        let why = "the manifest write FAILED, so the prefix has 3 durable part(s): disk full";
        let err = Delivery::NotDelivered { why: why.into() }
            .stop()
            .unwrap_err();
        assert_eq!(err.to_string(), why);
        assert_eq!(
            crate::error::error_code(&err),
            Some(crate::error::codes::DEST_MANIFEST_NOT_WRITTEN.id)
        );
    }

    /// Nulled cells reach the manifest only when there are some, and a manifest written without them still parses.
    #[test]
    fn nulled_cells_are_recorded_only_when_present_and_the_field_is_additive() {
        let plain = build_manifest(ManifestStatus::Success);
        assert_eq!(plain.nulled_cells, None);
        assert!(
            !serde_json::to_string(&plain)
                .unwrap()
                .contains("nulled_cells")
        );
        let mut b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_002",
            chrono::Utc::now(),
            "xxh3:0123456789abcdef".into(),
            "mysql",
            None,
            Some("orders".into()),
            "file:///tmp/out/".into(),
        );
        b.set_nulled_cells(&[]);
        assert_eq!(b.finalize(ManifestStatus::Success).nulled_cells, None);
        let mut b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_003",
            chrono::Utc::now(),
            "xxh3:0123456789abcdef".into(),
            "mysql",
            None,
            Some("orders".into()),
            "file:///tmp/out/".into(),
        );
        b.set_nulled_cells(&[("d".into(), 2)]);
        let m = b.finalize(ManifestStatus::Success);
        assert_eq!(m.nulled_cells, Some(vec![("d".to_string(), 2)]));
        let back: RunManifest = serde_json::from_str(&serde_json::to_string(&m).unwrap()).unwrap();
        assert_eq!(back.nulled_cells, m.nulled_cells);
    }

    #[test]
    fn builder_carries_column_checksums_and_key_into_the_manifest() {
        let mut b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_ck",
            chrono::Utc::now(),
            "xxh3:0".into(),
            "postgres",
            None,
            None,
            "file:///tmp/out/".into(),
        );
        b.set_column_checksums(
            vec![ColumnChecksum {
                name: "id".into(),
                checksum: "42".into(),
            }],
            Some("id".into()),
        );
        let m = b.finalize(ManifestStatus::Success);
        assert_eq!(
            m.column_checksums,
            Some(vec![ColumnChecksum {
                name: "id".into(),
                checksum: "42".into(),
            }]),
            "recorded column checksums must land in the manifest"
        );
        assert_eq!(m.checksum_key_column, Some("id".into()));
    }

    #[test]
    fn builder_carries_cursor_range_into_the_extraction_section() {
        let mut b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_cr",
            chrono::Utc::now(),
            "xxh3:0".into(),
            "postgres",
            None,
            None,
            "file:///tmp/out/".into(),
        );
        b.set_cursor_range(
            Some("updated_at".into()),
            Some("timestamptz".into()),
            Some("2026-01-01".into()),
            Some("2026-02-01".into()),
            Some(123),
        );
        let m = b.finalize(ManifestStatus::Success);
        let ex = m.source.extraction.expect("extraction section present");
        assert_eq!(ex.cursor_column.as_deref(), Some("updated_at"));
        assert_eq!(ex.cursor_type.as_deref(), Some("timestamptz"));
        assert_eq!(ex.cursor_low.as_deref(), Some("2026-01-01"));
        assert_eq!(ex.cursor_high.as_deref(), Some("2026-02-01"));
        assert_eq!(ex.source_row_count, Some(123));
    }

    /// The source count must reach the extraction section WITHOUT a cursor.
    #[test]
    fn builder_carries_the_source_row_count_without_a_cursor() {
        let mut b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_src",
            chrono::Utc::now(),
            "xxh3:0".into(),
            "postgres",
            None,
            None,
            "file:///tmp/out/".into(),
        );
        b.set_source_row_count(Some(4242));
        let m = b.finalize(ManifestStatus::Success);
        let ex = m.source.extraction.expect("extraction section present");
        assert_eq!(
            ex.source_row_count,
            Some(4242),
            "a run with no cursor must still record the source count — otherwise \
             load::reconcile's source→file leg stays unreachable on every \
             non-incremental export"
        );
        assert_eq!(
            ex.cursor_column, None,
            "and it must not fabricate a cursor to carry it"
        );
    }

    /// `None` must survive as absent, not become 0.
    #[test]
    fn an_unprobed_run_records_no_source_row_count() {
        let mut b = ManifestBuilder::new(
            &plan_snapshot(),
            "e",
            "run_none",
            chrono::Utc::now(),
            "xxh3:0".into(),
            "postgres",
            None,
            None,
            "file:///tmp/out/".into(),
        );
        b.set_source_row_count(None);
        let m = b.finalize(ManifestStatus::Success);
        let ex = m.source.extraction.expect("extraction section present");
        assert_eq!(ex.source_row_count, None);
    }

    #[test]
    fn record_committed_part_assigns_max_plus_one_over_id_gaps() {
        let mut s = crate::pipeline::summary::RunSummary::stub_for_testing(
            "run_pid",
            String::from("orders"),
        );
        for id in [1u32, 2, 4] {
            s.manifest_parts.push(ManifestPart {
                part_id: id,
                path: format!("part-{id:06}.parquet"),
                rows: 1,
                size_bytes: 1,
                content_fingerprint: "xxh3:0".into(),
                content_md5: String::new(),
                status: PartStatus::Committed,
            });
        }
        let _ = record_committed_part_with_fingerprint(
            &mut s,
            "part-next.parquet".into(),
            1,
            1,
            "xxh3:1".into(),
            String::new(),
        );
        let ids: Vec<u32> = s.manifest_parts.iter().map(|p| p.part_id).collect();
        assert_eq!(
            ids,
            vec![1, 2, 4, 5],
            "next part id must be max+1 (5) — len-based or max-1 numbering collides"
        );
    }

    #[test]
    fn a_non_success_canonical_retires_the_prior_success_marker() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        write_manifest(&dest, &build_manifest(ManifestStatus::Success)).unwrap();
        assert!(dir.path().join(SUCCESS_FILENAME).exists(), "premise");
        let mut failed = build_manifest(ManifestStatus::Failed);
        failed.run_id = "run_failed".into();
        write_manifest(&dest, &failed).unwrap();
        assert!(!dir.path().join(SUCCESS_FILENAME).exists());
        let canonical: RunManifest =
            serde_json::from_slice(&std::fs::read(dir.path().join(MANIFEST_FILENAME)).unwrap())
                .unwrap();
        assert_eq!(canonical.status, ManifestStatus::Failed);
        write_manifest_as(
            &dest,
            &build_manifest(ManifestStatus::Running),
            Commit::RunCopyOnly,
        )
        .unwrap();
        write_manifest(&dest, &build_manifest(ManifestStatus::Success)).unwrap();
        write_manifest_as(
            &dest,
            &build_manifest(ManifestStatus::Running),
            Commit::RunCopyOnly,
        )
        .unwrap();
        assert!(
            dir.path().join(SUCCESS_FILENAME).exists(),
            "a run-unique marker write never touches the canonical pair"
        );
    }

    #[test]
    fn write_manifest_leaves_a_run_unique_copy_beside_the_canonical() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Success);
        write_manifest(&dest, &m).unwrap();
        assert!(
            dir.path().join(MANIFEST_FILENAME).exists(),
            "canonical latest-run pointer"
        );
        assert!(
            dir.path()
                .join(run_unique_manifest_name(&m.run_id))
                .exists(),
            "run-unique copy beside it"
        );
    }

    #[test]
    fn mid_roll_manifest_write_does_not_touch_canonical_or_success() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());

        let a = build_manifest_with_run(ManifestStatus::Success, "run_A");
        write_manifest(&dest, &a).unwrap();
        let canonical_after_a = std::fs::read(dir.path().join(MANIFEST_FILENAME)).unwrap();
        let success_after_a = std::fs::read(dir.path().join(SUCCESS_FILENAME)).unwrap();

        let b = build_manifest_with_run(ManifestStatus::Success, "run_B");
        write_manifest_as(&dest, &b, Commit::RunCopyOnly).unwrap();

        assert_eq!(
            std::fs::read(dir.path().join(MANIFEST_FILENAME)).unwrap(),
            canonical_after_a,
            "mid-roll write must NOT overwrite the canonical manifest.json"
        );
        assert_eq!(
            std::fs::read(dir.path().join(SUCCESS_FILENAME)).unwrap(),
            success_after_a,
            "_SUCCESS must stay paired with the canonical it fingerprints"
        );
        assert!(
            dir.path().join(run_unique_manifest_name("run_B")).exists(),
            "run B's run-unique manifest must be durable for the loader"
        );
    }

    #[test]
    fn two_runs_into_one_prefix_leave_two_run_unique_manifests() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        write_manifest(
            &dest,
            &build_manifest_with_run(ManifestStatus::Success, "run_aaa"),
        )
        .unwrap();
        write_manifest(
            &dest,
            &build_manifest_with_run(ManifestStatus::Success, "run_bbb"),
        )
        .unwrap();

        assert!(
            dir.path()
                .join(run_unique_manifest_name("run_aaa"))
                .exists()
        );
        assert!(
            dir.path()
                .join(run_unique_manifest_name("run_bbb"))
                .exists()
        );
        let copies = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                let n = e.file_name();
                let n = n.to_string_lossy();
                n.starts_with("manifest-") && n.ends_with(".json")
            })
            .count();
        assert_eq!(
            copies, 2,
            "each run leaves its own run-unique manifest copy"
        );
    }

    #[test]
    fn write_manifest_creates_manifest_json_on_local() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Success);
        let outcome = write_manifest(&dest, &m).unwrap();
        assert!(outcome.marker_written());
        assert!(dir.path().join(MANIFEST_FILENAME).exists());
        assert!(dir.path().join(SUCCESS_FILENAME).exists());
    }

    #[test]
    fn manifest_json_is_parseable_and_matches_input() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Success);
        write_manifest(&dest, &m).unwrap();
        let read = std::fs::read_to_string(dir.path().join(MANIFEST_FILENAME)).unwrap();
        let parsed: RunManifest = serde_json::from_str(&read).unwrap();
        assert_eq!(parsed, m);
        assert_eq!(parsed.validate_self_consistency(), Ok(()));
    }

    #[test]
    fn success_marker_carries_correct_fingerprint_for_manifest_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Success);
        write_manifest(&dest, &m).unwrap();
        let bytes = std::fs::read(dir.path().join(MANIFEST_FILENAME)).unwrap();
        let marker = std::fs::read_to_string(dir.path().join(SUCCESS_FILENAME)).unwrap();
        let expected = success_marker_body(&bytes);
        assert_eq!(marker, expected);
    }

    #[test]
    fn failed_status_writes_manifest_but_not_success_marker() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Failed);
        let outcome = write_manifest(&dest, &m).unwrap();
        assert!(matches!(
            outcome,
            Delivery::Delivered {
                marker: Marker::NotOwed
            }
        ));
        assert!(dir.path().join(MANIFEST_FILENAME).exists());
        assert!(
            !dir.path().join(SUCCESS_FILENAME).exists(),
            "_SUCCESS must be absent for Failed status"
        );
    }

    /// A split unit commits `manifest.json` alone; a failed unit retires the prior `_SUCCESS`, a successful one leaves it for the seal.
    #[test]
    fn a_split_unit_retires_the_prior_marker_only_when_it_failed() {
        let marker_after = |status: ManifestStatus| {
            let dir = tempfile::tempdir().unwrap();
            let dest = local_dest(dir.path());
            std::fs::write(dir.path().join(SUCCESS_FILENAME), b"prior").unwrap();
            let delivery =
                write_manifest_as(&dest, &build_manifest(status), Commit::SplitUnit).unwrap();
            assert_eq!(
                delivery,
                Delivery::Delivered {
                    marker: Marker::NotOwed
                }
            );
            assert!(dir.path().join(MANIFEST_FILENAME).exists());
            dir.path().join(SUCCESS_FILENAME).exists()
        };

        assert!(marker_after(ManifestStatus::Success));
        assert!(!marker_after(ManifestStatus::Failed));
    }

    #[test]
    fn interrupted_status_writes_manifest_but_not_success_marker() {
        let dir = tempfile::tempdir().unwrap();
        let dest = local_dest(dir.path());
        let m = build_manifest(ManifestStatus::Interrupted);
        let outcome = write_manifest(&dest, &m).unwrap();
        assert!(matches!(
            outcome,
            Delivery::Delivered {
                marker: Marker::NotOwed
            }
        ));
        assert!(!dir.path().join(SUCCESS_FILENAME).exists());
    }

    #[test]
    fn streaming_destination_skips_manifest() {
        use crate::destination::stdout::StdoutDestination;
        let dest = StdoutDestination::new().unwrap();
        let m = build_manifest(ManifestStatus::Success);
        let outcome = write_manifest(&dest, &m).unwrap();
        assert_eq!(
            outcome,
            Delivery::Delivered {
                marker: Marker::Streaming
            }
        );
        assert_ne!(outcome, Delivery::nothing_owed());
        assert!(outcome.skipped_streaming());
    }

    fn dummy_summary() -> crate::pipeline::summary::RunSummary {
        crate::pipeline::summary::RunSummary::stub_for_testing("r", "orders")
    }

    fn schema_with(fields: &[(&str, arrow::datatypes::DataType)]) -> arrow::datatypes::Schema {
        let f: Vec<arrow::datatypes::Field> = fields
            .iter()
            .map(|(n, t)| arrow::datatypes::Field::new(*n, t.clone(), false))
            .collect();
        arrow::datatypes::Schema::new(f)
    }

    #[test]
    fn record_run_schema_fingerprint_sets_field_on_first_call() {
        use arrow::datatypes::DataType;
        let mut s = dummy_summary();
        let schema = schema_with(&[("id", DataType::Int64), ("name", DataType::Utf8)]);
        record_run_schema_fingerprint(&mut s, &schema);
        let fp = s.schema_fingerprint.as_deref().expect("must be set");
        assert!(fp.starts_with("xxh3:"));
        assert_eq!(fp.len(), "xxh3:".len() + 16);
    }

    #[test]
    fn record_run_schema_fingerprint_is_idempotent() {
        use arrow::datatypes::DataType;
        let mut s = dummy_summary();
        let schema_a = schema_with(&[("id", DataType::Int64)]);
        record_run_schema_fingerprint(&mut s, &schema_a);
        let first = s.schema_fingerprint.clone();

        let schema_b = schema_with(&[("id", DataType::Int64), ("extra", DataType::Utf8)]);
        record_run_schema_fingerprint(&mut s, &schema_b);
        assert_eq!(s.schema_fingerprint, first, "later call must not overwrite");
    }

    #[test]
    fn record_run_schema_fingerprint_matches_state_helper_output() {
        use arrow::datatypes::DataType;
        let mut s = dummy_summary();
        let schema = schema_with(&[("id", DataType::Int64), ("email", DataType::Utf8)]);
        record_run_schema_fingerprint(&mut s, &schema);

        let cols = vec![
            crate::state::SchemaColumn {
                name: "id".into(),
                data_type: format!("{:?}", DataType::Int64),
                fill: None,
                mark: None,
            },
            crate::state::SchemaColumn {
                name: "email".into(),
                data_type: format!("{:?}", DataType::Utf8),
                fill: None,
                mark: None,
            },
        ];
        assert_eq!(
            s.schema_fingerprint.unwrap(),
            crate::state::schema_fingerprint(&cols)
        );
    }

    #[test]
    fn record_run_schema_fingerprint_is_order_insensitive() {
        use arrow::datatypes::DataType;
        let mut s1 = dummy_summary();
        let mut s2 = dummy_summary();
        record_run_schema_fingerprint(
            &mut s1,
            &schema_with(&[("id", DataType::Int64), ("name", DataType::Utf8)]),
        );
        record_run_schema_fingerprint(
            &mut s2,
            &schema_with(&[("name", DataType::Utf8), ("id", DataType::Int64)]),
        );
        assert_eq!(s1.schema_fingerprint, s2.schema_fingerprint);
    }
}

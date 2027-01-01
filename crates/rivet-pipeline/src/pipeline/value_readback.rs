//! Form B at the destination: the exported parts re-read against the value checksums their manifests recorded.

use crate::error::Result;
use crate::error::codes;
use crate::source::value_checksum::{Fold, reread_column_checksums};
use anyhow::OrCode as _;

/// Form B: re-read the exported Parquet parts and recompute the per-column checksum ("side C") BY NAME.
pub(crate) fn validate_recorded_checksums(
    recorded: &[crate::manifest::ColumnChecksum],
    part_paths: &[std::path::PathBuf],
    key_col_name: Option<&str>,
    fold: Fold,
) -> Result<Option<String>> {
    let actual = match reread_column_checksums(part_paths, key_col_name, fold)? {
        Ok(actual) => actual,
        Err(detail) => return Ok(Some(detail)),
    };

    for rec in recorded {
        let want: u64 = rec.checksum.parse().map_err(|_not_a_number| {
            crate::error::coded(
                crate::error::codes::DEST_CONTROL_ARTIFACT_INVALID,
                format!(
                    "value checksum: manifest column '{}' hash '{}' is not a u64",
                    rec.name, rec.checksum
                ),
            )
        })?;
        match actual.get(&rec.name) {
            Some(&got) if got == want => {}
            Some(&got) => {
                return Ok(Some(format!(
                    "value checksum mismatch in column '{}': manifest={want} re-read={got} \
                     — the Parquet differs from what was checksummed at write (Arrow→Parquet \
                     encode fault or post-write corruption)",
                    rec.name
                )));
            }
            None => {
                return Ok(Some(format!(
                    "value checksum: manifest column '{}' was not found when re-reading the exported parts",
                    rec.name
                )));
            }
        }
    }
    Ok(None)
}

/// What a destination-side re-read of a delivery found.
#[derive(Debug)]
pub(crate) struct Readback {
    /// The first thing wrong with each run that has something wrong.
    pub(crate) faults: Vec<ReadbackFault>,
    /// Committed parts whose manifest records no fingerprint to compare their bytes with.
    pub(crate) uncompared: usize,
    pub(crate) parts: usize,
}

/// What a destination-side re-read found wrong, typed so the caller classifies it without sniffing the message.
#[derive(Debug)]
pub(crate) enum ReadbackFault {
    /// A per-column value digest disagreed: the bytes are not what was written.
    ValueChecksum(String),
    /// A part's declared row count disagreed: the bytes may be fine and the manifest is wrong.
    PartRowCount(String),
    /// A part's bytes are not the ones the run fingerprinted when it wrote them.
    AlteredPart(AlteredPart),
}

/// A committed part whose bytes no longer give the fingerprint its manifest recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AlteredPart {
    part_id: u32,
    path: String,
    expected: String,
    actual: String,
}

impl From<AlteredPart> for crate::pipeline::validate_manifest::Failure {
    /// The verdict an altered part earns.
    fn from(p: AlteredPart) -> Self {
        Self::PartChecksumMismatch {
            part_id: p.part_id,
            path: p.path,
            expected: p.expected,
            actual: p.actual,
        }
    }
}

/// One part's body as the run wrote it, or the fingerprints that differ; an altered body is never handed to a decoder.
pub(crate) fn read_part(
    dest: &dyn crate::destination::Destination,
    prefix: &str,
    part: &crate::manifest::ManifestPart,
) -> Result<std::result::Result<Vec<u8>, AlteredPart>> {
    let body = dest.read(&crate::manifest::join_key(prefix, &part.path))?;
    let Some(expected) = part.recorded_fingerprint() else {
        return Ok(Ok(body));
    };
    let actual = format!("xxh3:{:016x}", xxhash_rust::xxh3::xxh3_64(&body));
    if seeded!("altered-part-bytes-ignored", true, actual == expected) {
        return Ok(Ok(body));
    }
    Ok(Err(AlteredPart {
        part_id: part.part_id,
        path: part.path.clone(),
        expected: expected.to_string(),
        actual,
    }))
}

/// Each part's DECLARED row count against the rows the file actually holds.
fn part_row_count_mismatch(
    manifest: &crate::manifest::RunManifest,
    paths: &[std::path::PathBuf],
) -> Result<Option<String>> {
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let committed = manifest
        .parts
        .iter()
        .filter(|p| p.status == crate::manifest::PartStatus::Committed);
    for (part, path) in committed.zip(paths) {
        if manifest.format == crate::config::FormatType::Csv.label() {
            let records = crate::format::csv::csv_data_rows(path).map_err(|e| {
                crate::error::coded(
                    crate::error::codes::VALIDATE_UNVERIFIED,
                    format!("part row count: read {}: {e}", part.path),
                )
            })?;
            if crate::config::quantity::Knob::wide(records) != i128::from(part.rows) {
                return Ok(Some(format!(
                    "part '{}' declares {} rows but holds {records} CSV records after the header",
                    part.path, part.rows
                )));
            }
            continue;
        }
        let file = std::fs::File::open(path).map_err(|e| {
            crate::error::coded(
                crate::error::codes::VALIDATE_UNVERIFIED,
                format!("part row count: open {}: {e}", part.path),
            )
        })?;
        let actual = match SerializedFileReader::new(file) {
            Ok(r) => r.metadata().file_metadata().num_rows(),
            Err(e) => {
                return Ok(Some(format!(
                    "part '{}' is present at its declared size but does not decode \
                     as the Parquet the manifest committed ({e}) — the bytes are \
                     corrupt, not missing",
                    part.path
                )));
            }
        };
        let declared = part.rows;
        if actual != declared {
            return Ok(Some(format!(
                "part '{}' declares {declared} rows but holds {actual} — the manifest \
                 disagrees with the data it describes (every consumer that SUMS these \
                 numbers, the loader's expected_delta and reconcile's exported side, \
                 inherits the error)",
                part.path
            )));
        }
    }
    Ok(None)
}

/// Form B at the destination, for the run `manifest.json` names and every `due` one: read the manifest + every part via `dest`, materialise each part to a temp file (a part may be remote), and verify the re-read per-column checksums against the manifest's `column_checksums`.
pub(crate) fn validate_manifest_checksums(
    dest: &dyn crate::destination::Destination,
    prefix: &str,
    due: &[crate::state::PromisedRun],
) -> Result<Readback> {
    use crate::manifest::{MANIFEST_FILENAME, PartStatus, RunManifest, join_key};

    let manifest_key = join_key(prefix, MANIFEST_FILENAME);
    let manifest: RunManifest = serde_json::from_slice(&dest.read(&manifest_key)?)
        .or_code(&codes::DEST_CONTROL_ARTIFACT_INVALID)?;

    let units = manifests_to_read(dest, prefix, manifest, due)?;
    let committed = || {
        let parts = units.iter().flat_map(|unit| &unit.parts);
        parts.filter(|part| part.status == PartStatus::Committed)
    };
    let mut found = Readback {
        faults: Vec::new(),
        uncompared: committed()
            .filter(|part| part.recorded_fingerprint().is_none())
            .count(),
        parts: committed().count(),
    };
    for unit in &units {
        found
            .faults
            .extend(validate_one_manifest_checksums(dest, prefix, unit)?);
    }
    Ok(found)
}

/// The manifests of the units of a split run, `canonical` alone for any other.
pub(crate) fn split_unit_manifests(
    dest: &dyn crate::destination::Destination,
    prefix: &str,
    canonical: crate::manifest::RunManifest,
) -> Result<Vec<crate::manifest::RunManifest>> {
    manifests_to_read(dest, prefix, canonical, &[])
}

/// The manifests whose value-integrity [`validate_manifest_checksums`] must check: `canonical`, its split units, and the copies of the `due` runs whose parts the store does not prove unchanged.
fn manifests_to_read(
    dest: &dyn crate::destination::Destination,
    prefix: &str,
    canonical: crate::manifest::RunManifest,
    due: &[crate::state::PromisedRun],
) -> Result<Vec<crate::manifest::RunManifest>> {
    use crate::manifest::census::ManifestCensus;
    use crate::pipeline::due_delivery::stands_as_logged;
    use crate::pipeline::manifest_reconcile::outside_quarantine;
    use crate::pipeline::validate_manifest::read_run_copies;
    if canonical.export_family.is_empty() && due.is_empty() {
        return Ok(vec![canonical]);
    }
    let listing = dest.list_prefix(prefix)?;
    let copies = read_run_copies(dest, &listing);
    if let Some((key, e)) = copies.unread.into_iter().next() {
        return Err(e.context(format!("run manifest '{key}' was not read")));
    }
    let mut seen = std::collections::BTreeSet::from([canonical.run_id.clone()]);
    let family = canonical.export_family.clone();
    let mut out = vec![canonical];
    let census = ManifestCensus::new(&copies.read);
    let listed = outside_quarantine(&listing, prefix);
    let copied: std::collections::BTreeMap<&str, &crate::manifest::RunManifest> = census
        .succeeded()
        .into_iter()
        .map(|run| (run.manifest.run_id.as_str(), run.manifest))
        .collect();
    let unproven = due.iter().filter_map(|run| {
        let copy = *copied.get(run.run_id.as_str())?;
        (!stands_as_logged(copy, run, &listed, prefix)).then_some(copy)
    });
    let units = census.standing_split_units(&family).into_iter();
    for run in units.map(|unit| unit.manifest).chain(unproven) {
        if seen.insert(run.run_id.clone()) {
            out.push(run.clone());
        }
    }
    Ok(out)
}

/// The latest run of each split unit in `units`, refused when they are not one coherent generation.
pub(crate) fn latest_split_generation(
    units: Vec<crate::manifest::RunManifest>,
) -> Result<Vec<crate::manifest::RunManifest>> {
    use crate::manifest::census::{CensusRun, ManifestCensus, ensure_single_generation};
    let keyed: Vec<(String, crate::manifest::RunManifest)> =
        units.into_iter().map(|m| (m.run_id.clone(), m)).collect();
    let census = ManifestCensus::new(&keyed);
    let latest: Vec<&CensusRun<'_>> = census.latest_generation();
    ensure_single_generation(&latest)?;
    Ok(latest.iter().map(|r| r.manifest.clone()).collect())
}

/// Every committed part of `manifest` copied to a temp file, in manifest order, or the first altered one.
pub(crate) fn materialize_committed_parts(
    dest: &dyn crate::destination::Destination,
    prefix: &str,
    manifest: &crate::manifest::RunManifest,
) -> Result<std::result::Result<Vec<tempfile::NamedTempFile>, AlteredPart>> {
    use std::io::Write;

    let mut tmps: Vec<tempfile::NamedTempFile> = Vec::with_capacity(manifest.parts.len());
    for part in &manifest.parts {
        if part.status != crate::manifest::PartStatus::Committed {
            continue;
        }
        let body = match read_part(dest, prefix, part)? {
            Ok(body) => body,
            Err(altered) => return Ok(Err(altered)),
        };
        let mut tmp = tempfile::NamedTempFile::new().or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        tmp.write_all(&body).or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        tmp.flush().or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        tmps.push(tmp);
    }
    Ok(Ok(tmps))
}

/// Re-read ONE manifest's parts and check per-part row counts + per-column checksums against what THAT manifest recorded.
fn validate_one_manifest_checksums(
    dest: &dyn crate::destination::Destination,
    prefix: &str,
    manifest: &crate::manifest::RunManifest,
) -> Result<Option<ReadbackFault>> {
    let tmps = match materialize_committed_parts(dest, prefix, manifest)? {
        Ok(tmps) => tmps,
        Err(altered) => return Ok(Some(ReadbackFault::AlteredPart(altered))),
    };
    let paths: Vec<std::path::PathBuf> = tmps.iter().map(|t| t.path().to_path_buf()).collect();

    let of_run = |detail: String| format!("run '{}': {detail}", manifest.run_id);
    if let Some(detail) = part_row_count_mismatch(manifest, &paths)? {
        return Ok(Some(ReadbackFault::PartRowCount(of_run(detail))));
    }

    let Some(recorded) = manifest.column_checksums.as_deref() else {
        return Ok(None);
    };
    if manifest.format == crate::config::FormatType::Csv.label() {
        return Ok(None);
    }

    let fold = Fold::from_render_id(manifest.checksum_render.as_deref());
    Ok(validate_recorded_checksums(
        recorded,
        &paths,
        manifest.checksum_key_column.as_deref(),
        fold,
    )?
    .map(|detail| ReadbackFault::ValueChecksum(of_run(detail))))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

    use crate::pipeline::value_readback::{
        AlteredPart, ReadbackFault, latest_split_generation, part_row_count_mismatch, read_part,
        split_unit_manifests, validate_manifest_checksums, validate_one_manifest_checksums,
        validate_recorded_checksums,
    };
    use crate::source::value_checksum::samples::schema3;
    use crate::source::value_checksum::{Fold, arrow_batch_checksums, arrow_batch_checksums_keyed};

    fn csv_manifest(parts: Vec<crate::manifest::ManifestPart>) -> crate::manifest::RunManifest {
        use crate::manifest::*;
        RunManifest {
            split_window: None,
            checksum_render: None,
            row_hash: None,
            mode: "batch".into(),
            manifest_version: MANIFEST_VERSION,
            run_id: "r".into(),
            export_name: "e".into(),
            export_family: String::new(),
            started_at: String::new(),
            finished_at: String::new(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "postgres".into(),
                schema: None,
                table: None,
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "local".into(),
                uri: String::new(),
            },
            format: "csv".into(),
            compression: "none".into(),
            schema_fingerprint: String::new(),
            row_count: 0,
            part_count: 0,
            parts,
            column_checksums: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
        }
    }

    fn csv_part(
        path: &str,
        rows: i64,
        status: crate::manifest::PartStatus,
    ) -> crate::manifest::ManifestPart {
        crate::manifest::ManifestPart {
            part_id: 0,
            path: path.into(),
            rows,
            size_bytes: 0,
            content_fingerprint: String::new(),
            content_md5: String::new(),
            status,
        }
    }

    #[test]
    fn csv_part_rows_are_recounted_after_the_header_and_skip_quarantined_parts() {
        use crate::manifest::PartStatus::{Committed, Quarantined};
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.csv");
        std::fs::write(&file, "id,s\n1,\"x\ny\"\n2,z\n").unwrap();
        let paths = vec![file];

        let ok = csv_manifest(vec![
            csv_part("q.csv", 7, Quarantined),
            csv_part("a.csv", 2, Committed),
        ]);
        assert_eq!(part_row_count_mismatch(&ok, &paths).unwrap(), None);

        let lost = csv_manifest(vec![
            csv_part("q.csv", 7, Quarantined),
            csv_part("a.csv", 3, Committed),
        ]);
        assert_eq!(
            part_row_count_mismatch(&lost, &paths).unwrap().as_deref(),
            Some("part 'a.csv' declares 3 rows but holds 2 CSV records after the header")
        );
    }

    #[test]
    fn validate_folds_multiple_parts_by_summing_them() {
        let b1 = batch3(2);
        let b2 = batch3(7);
        let dir = tempfile::tempdir().unwrap();
        let p1 = dir.path().join("part1.parquet");
        let p2 = dir.path().join("part2.parquet");
        write_parquet(&b1, &p1);
        write_parquet(&b2, &p2);
        let s1 = arrow_batch_checksums(&b1);
        let s2 = arrow_batch_checksums(&b2);
        let recorded: Vec<crate::manifest::ColumnChecksum> = s1
            .iter()
            .zip(s2.iter())
            .zip(b1.schema().fields())
            .map(|((a, b), f)| crate::manifest::ColumnChecksum {
                name: f.name().clone(),
                checksum: a.wrapping_add(*b).to_string(),
            })
            .collect();
        let verdict = validate_recorded_checksums(&recorded, &[p1, p2], None, Fold::Sum)
            .expect("two matching parts must not raise an OPERATIONAL error");
        assert_eq!(
            verdict, None,
            "two matching parts must validate clean (Ok(None)) — the cross-part fold \
             is the same wrapping sum the writer used"
        );
    }

    fn write_parquet(batch: &RecordBatch, path: &std::path::Path) {
        let file = std::fs::File::create(path).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        w.write(batch).unwrap();
        w.close().unwrap();
    }

    fn batch3(b_mid: i64) -> RecordBatch {
        RecordBatch::try_new(
            schema3(),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(Int64Array::from(vec![1, b_mid, 3])),
                Arc::new(Int64Array::from(vec![100, 200, 300])),
            ],
        )
        .unwrap()
    }

    fn recorded_of(batch: &RecordBatch) -> Vec<crate::manifest::ColumnChecksum> {
        arrow_batch_checksums(batch)
            .iter()
            .zip(batch.schema().fields())
            .map(|(v, f)| crate::manifest::ColumnChecksum {
                name: f.name().clone(),
                checksum: v.to_string(),
            })
            .collect()
    }

    #[test]
    fn keyed_form_b_validates_leading_null_keys_after_a_parquet_reread() {
        use arrow::array::TimestampMicrosecondArray;
        let s: SchemaRef = Arc::new(Schema::new(vec![
            Field::new(
                "key",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            s,
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![
                    None,
                    None,
                    Some(5),
                    Some(9),
                ])),
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            ],
        )
        .unwrap();
        let recorded: Vec<crate::manifest::ColumnChecksum> = arrow_batch_checksums_keyed(&batch, 0)
            .iter()
            .zip(batch.schema().fields())
            .map(|(v, f)| crate::manifest::ColumnChecksum {
                name: f.name().clone(),
                checksum: v.to_string(),
            })
            .collect();
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("part.parquet");
        write_parquet(&batch, &p);
        let verdict = validate_recorded_checksums(&recorded, &[p], Some("key"), Fold::Sum).unwrap();
        assert_eq!(
            verdict, None,
            "healthy data with NULL keys first must validate clean"
        );
    }

    #[test]
    fn form_b_validate_passes_on_matching_parts() {
        let batch = batch3(2);
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("part.parquet");
        write_parquet(&batch, &p);
        let verdict = validate_recorded_checksums(&recorded_of(&batch), &[p], None, Fold::Sum)
            .expect("matching parts must not raise an operational error");
        assert_eq!(
            verdict, None,
            "matching parts must validate clean (Ok(None))"
        );
    }

    #[test]
    fn form_b_validate_fires_on_corrupted_part() {
        let recorded = recorded_of(&batch3(2));
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("part.parquet");
        write_parquet(&batch3(999), &p);
        let verdict = validate_recorded_checksums(&recorded, &[p], None, Fold::Sum)
            .expect("a corrupted re-read is verified-wrong, not an operational error");
        let detail = verdict.expect("a corrupted re-read must fire a mismatch");
        assert!(
            detail.contains("column 'b'"),
            "must name the diverged column: {detail}"
        );
    }

    #[test]
    fn form_b_operational_error_is_not_a_mismatch() {
        let batch = batch3(2);
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("part.parquet");
        write_parquet(&batch, &p);
        let mut recorded = recorded_of(&batch);
        recorded[0].checksum = "not-a-u64".into();
        let res = validate_recorded_checksums(&recorded, &[p], None, Fold::Sum);
        assert!(
            res.is_err(),
            "a non-u64 recorded hash is operational (Err/exit 1), not a mismatch: {res:?}"
        );
    }

    fn split_unit(run: &str, name: &str, family: &str) -> crate::manifest::RunManifest {
        use crate::manifest::{
            MANIFEST_VERSION, ManifestDestination, ManifestSource, ManifestStatus, RunManifest,
            SplitWindow,
        };
        RunManifest {
            manifest_version: MANIFEST_VERSION,
            run_id: run.into(),
            export_name: name.into(),
            export_family: family.into(),
            mode: "batch".into(),
            started_at: "t".into(),
            finished_at: "t".into(),
            status: ManifestStatus::Success,
            source: ManifestSource {
                engine: "pg".into(),
                schema: None,
                table: None,
                extraction: None,
            },
            destination: ManifestDestination {
                kind: "local".into(),
                uri: "file:///x".into(),
            },
            format: "parquet".into(),
            compression: "zstd".into(),
            schema_fingerprint: "xxh3:0".into(),
            row_count: 0,
            part_count: 0,
            parts: vec![],
            column_checksums: None,
            checksum_render: None,
            checksum_key_column: None,
            nulled_cells: None,
            filled_columns: None,
            renamed_columns: None,
            row_hash: None,
            split_window: Some(SplitWindow {
                key_column: "id".into(),
                lo: None,
                hi: None,
            }),
        }
    }

    #[test]
    fn split_unit_manifests_folds_every_same_family_split_sibling() {
        use crate::destination::local::LocalDestination;
        use crate::manifest::run_unique_manifest_name;
        let dir = tempfile::tempdir().unwrap();
        for (run, name, fam) in [
            ("r0", "orders#0", "orders"),
            ("r1", "orders#1", "orders"),
            ("rx", "other#0", "other"),
        ] {
            let m = split_unit(run, name, fam);
            std::fs::write(
                dir.path().join(run_unique_manifest_name(run)),
                serde_json::to_vec(&m).unwrap(),
            )
            .unwrap();
        }
        let dest = LocalDestination::new(&crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        })
        .unwrap();

        let canonical = split_unit("r1", "orders#1", "orders");
        let units = split_unit_manifests(&dest, "", canonical).unwrap();
        let mut runs: Vec<&str> = units.iter().map(|m| m.run_id.as_str()).collect();
        runs.sort_unstable();
        assert_eq!(
            runs,
            vec!["r0", "r1"],
            "value-checksum fold must cover every same-family split unit (canonical + siblings), \
             deduped, and never a foreign family"
        );
    }

    fn local_prefix(dir: &std::path::Path) -> crate::destination::local::LocalDestination {
        crate::destination::local::LocalDestination::new(&crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(dir.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .unwrap()
    }

    fn write_copy(dir: &std::path::Path, m: &crate::manifest::RunManifest) {
        std::fs::write(
            dir.join(crate::manifest::run_unique_manifest_name(&m.run_id)),
            serde_json::to_vec(m).unwrap(),
        )
        .unwrap();
    }

    /// A failed or interrupted attempt of a sibling unit declares parts gc may have collected; the fold skips it.
    #[test]
    fn split_unit_manifests_skips_a_failed_sibling_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let mut failed = split_unit("r0-failed", "orders#0", "orders");
        failed.status = crate::manifest::ManifestStatus::Failed;
        let mut interrupted = split_unit("r0-cut", "orders#0", "orders");
        interrupted.status = crate::manifest::ManifestStatus::Interrupted;
        for m in [
            &failed,
            &interrupted,
            &split_unit("r0", "orders#0", "orders"),
        ] {
            write_copy(dir.path(), m);
        }
        let canonical = split_unit("r1", "orders#1", "orders");
        write_copy(dir.path(), &canonical);
        let units = split_unit_manifests(&local_prefix(dir.path()), "", canonical).unwrap();
        let mut runs: Vec<&str> = units.iter().map(|m| m.run_id.as_str()).collect();
        runs.sort_unstable();
        assert_eq!(runs, vec!["r0", "r1"]);
    }

    /// A plain export's historical same-family copy is not a split unit and is not folded.
    #[test]
    fn split_unit_manifests_leaves_a_plain_exports_history_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut plain = split_unit("old", "orders", "orders");
        plain.split_window = None;
        write_copy(dir.path(), &plain);
        let canonical = split_unit("new", "orders", "orders");
        write_copy(dir.path(), &canonical);
        let units = split_unit_manifests(&local_prefix(dir.path()), "", canonical).unwrap();
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].run_id, "new");
    }

    /// A re-run of a split export reads back only the newest run of each unit.
    #[test]
    fn latest_split_generation_keeps_the_newest_run_of_each_unit() {
        use crate::manifest::SplitWindow;
        let unit = |run: &str, name: &str, at: &str, lo: Option<&str>, hi: Option<&str>| {
            let mut m = split_unit(run, name, "orders");
            m.finished_at = at.into();
            m.split_window = Some(SplitWindow {
                key_column: "id".into(),
                lo: lo.map(Into::into),
                hi: hi.map(Into::into),
            });
            m
        };
        let first = "2026-01-01T00:00:00Z";
        let second = "2026-01-02T00:00:00Z";
        let units = vec![
            unit("a0", "orders#0", first, None, Some("5")),
            unit("a1", "orders#1", first, Some("5"), None),
            unit("b0", "orders#0", second, None, Some("5")),
            unit("b1", "orders#1", second, Some("5"), None),
        ];
        let mut runs: Vec<String> = latest_split_generation(units)
            .unwrap()
            .into_iter()
            .map(|m| m.run_id)
            .collect();
        runs.sort_unstable();
        assert_eq!(runs, ["b0", "b1"]);
    }

    /// A part whose bytes no longer give the recorded fingerprint is reported and not handed on; with no comparable fingerprint recorded it is read as it is.
    #[test]
    fn a_part_whose_bytes_changed_is_not_handed_to_a_reader() {
        use crate::manifest::PartStatus::Committed;
        use crate::pipeline::part_file::file_checksums;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.csv");
        let dest = local_prefix(dir.path());
        std::fs::write(&file, b"id\n1\n").unwrap();
        let mut part = csv_part("a.csv", 1, Committed);
        let written = file_checksums(&file).0;
        part.content_fingerprint = written.clone();
        assert_eq!(
            read_part(&dest, "", &part).unwrap(),
            Ok(b"id\n1\n".to_vec())
        );

        std::fs::write(&file, b"id\n3\n").unwrap();
        let altered = AlteredPart {
            part_id: 0,
            path: "a.csv".into(),
            expected: written,
            actual: file_checksums(&file).0,
        };
        assert_eq!(read_part(&dest, "", &part).unwrap(), Err(altered.clone()));
        let manifest = csv_manifest(vec![part.clone()]);
        assert!(matches!(
            validate_one_manifest_checksums(&dest, "", &manifest).unwrap(),
            Some(ReadbackFault::AlteredPart(a)) if a == altered
        ));

        for none in [
            "",
            "xxh3:1",
            crate::manifest::SCHEMA_FINGERPRINT_UNAVAILABLE,
        ] {
            part.content_fingerprint = none.into();
            assert!(read_part(&dest, "", &part).unwrap().is_ok(), "{none:?}");
        }
    }

    /// The committed parts with no fingerprint to compare are counted; a superseded one and a fingerprinted one are not.
    #[test]
    fn parts_without_a_recorded_fingerprint_are_counted() {
        use crate::manifest::PartStatus::{Committed, Superseded};
        use crate::pipeline::part_file::file_checksums;
        let dir = tempfile::tempdir().unwrap();
        let part = |name: &str, status, known: bool| {
            let file = dir.path().join(name);
            std::fs::write(&file, b"id\n1\n").unwrap();
            let mut part = csv_part(name, 1, status);
            if known {
                part.content_fingerprint = file_checksums(&file).0;
            }
            part
        };
        let manifest = csv_manifest(vec![
            part("a.csv", Committed, true),
            part("b.csv", Committed, false),
            part("c.csv", Superseded, false),
        ]);
        std::fs::write(
            dir.path().join(crate::manifest::MANIFEST_FILENAME),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let found = validate_manifest_checksums(&local_prefix(dir.path()), "", &[]).unwrap();
        assert!(found.faults.is_empty(), "{found:?}");
        assert_eq!((found.uncompared, found.parts), (1, 2));
    }

    /// A family-less canonical is checked alone, whatever else the prefix holds.
    #[test]
    fn split_unit_manifests_of_a_familyless_canonical_is_the_canonical() {
        let dir = tempfile::tempdir().unwrap();
        write_copy(dir.path(), &split_unit("s0", "orders#0", "orders"));
        let canonical = split_unit("legacy", "orders", "");
        let units = split_unit_manifests(&local_prefix(dir.path()), "", canonical).unwrap();
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].run_id, "legacy");
    }

    /// A committed Parquet part whose bytes differ from its manifest's checksums is a value fault at the destination, and the same part matching them is clean.
    #[test]
    fn a_parquet_part_that_differs_from_its_manifest_checksums_is_a_value_fault() {
        use crate::manifest::PartStatus::Committed;
        let dir = tempfile::tempdir().unwrap();
        write_parquet(&batch3(9), &dir.path().join("part-0.parquet"));
        let manifest_at = |recorded: &RecordBatch| {
            let mut m = split_unit("r1", "orders", "");
            m.parts = vec![csv_part("part-0.parquet", 3, Committed)];
            m.column_checksums = Some(recorded_of(recorded));
            m.checksum_render = Some(crate::source::value_checksum::CHECKSUM_RENDER_ID.to_string());
            std::fs::write(
                dir.path().join(crate::manifest::MANIFEST_FILENAME),
                serde_json::to_vec(&m).unwrap(),
            )
            .unwrap();
        };
        manifest_at(&batch3(2));
        let faults = validate_manifest_checksums(&local_prefix(dir.path()), "", &[])
            .unwrap()
            .faults;
        assert!(
            matches!(&faults[..], [ReadbackFault::ValueChecksum(_)]),
            "{faults:?}"
        );
        manifest_at(&batch3(9));
        let clean = validate_manifest_checksums(&local_prefix(dir.path()), "", &[]).unwrap();
        assert!(clean.faults.is_empty(), "{clean:?}");
    }

    /// The values of a due run that is not the last are read too, each run with a fault is named, and a run no one is due is left alone.
    #[test]
    fn the_values_of_every_due_run_are_read_and_each_fault_names_its_run() {
        use crate::manifest::PartStatus::Committed;
        let dir = tempfile::tempdir().unwrap();
        let mut due = Vec::new();
        for run in ["r1", "r2", "r3"] {
            let part = format!("{run}.parquet");
            write_parquet(&batch3(9), &dir.path().join(&part));
            let mut m = split_unit(run, "orders", "");
            m.parts = vec![csv_part(&part, 3, Committed)];
            m.column_checksums = Some(recorded_of(&batch3(2)));
            m.checksum_render = Some(crate::source::value_checksum::CHECKSUM_RENDER_ID.to_string());
            write_copy(dir.path(), &m);
            std::fs::write(
                dir.path().join(crate::manifest::MANIFEST_FILENAME),
                serde_json::to_vec(&m).unwrap(),
            )
            .unwrap();
            due.push(crate::state::PromisedRun {
                standing: crate::state::Standing::Own,
                loaded_into: Vec::new(),
                run_id: run.into(),
                prefix: String::new(),
                started_at: String::new(),
                finished_at: String::new(),
                strategy: None,
                cursor_low: None,
                cursor_high: None,
                schema_fingerprint: None,
                files: Vec::new(),
            });
        }
        let named = |due: &[crate::state::PromisedRun]| -> Vec<String> {
            let found = validate_manifest_checksums(&local_prefix(dir.path()), "", due).unwrap();
            assert_eq!(found.parts, found.faults.len());
            let runs = found.faults.into_iter().map(|fault| match fault {
                ReadbackFault::ValueChecksum(told) => told[..8].to_string(),
                other @ (ReadbackFault::PartRowCount(_) | ReadbackFault::AlteredPart(_)) => {
                    panic!("{other:?}")
                }
            });
            runs.collect()
        };
        assert_eq!(named(&[]), ["run 'r3'"]);
        assert_eq!(named(&due[1..]), ["run 'r3'", "run 'r2'"]);
        assert_eq!(named(&due), ["run 'r3'", "run 'r1'", "run 'r2'"]);
    }
}

#[cfg(test)]
mod error_code_tests {
    use std::sync::Arc;

    use crate::pipeline::value_readback::validate_recorded_checksums;
    use crate::source::value_checksum::{Fold, verify};
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

    /// A converter mismatch is internal (exit 6).
    #[test]
    fn a_checksum_mismatch_and_a_malformed_manifest_hash_carry_their_codes() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("c", DataType::Int64, true)]));
        let err = verify(&[1], &[2], &schema).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_INTERNAL_VALUE_CONVERTER", 6);
        let recorded = [crate::manifest::ColumnChecksum {
            name: "c".into(),
            checksum: "not-a-u64".into(),
        }];
        let err = validate_recorded_checksums(&recorded, &[], None, Fold::Sum).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_CONTROL_ARTIFACT_INVALID", 5);
    }
}

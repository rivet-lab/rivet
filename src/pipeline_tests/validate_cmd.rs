//! A source read-back graded over the engine that answers it.

use crate::config::Config;
use crate::manifest::{ManifestPart, PartStatus};
use crate::pipeline::ValidateTarget;
use crate::pipeline::validate_cmd::test_support::{bare_verdict, stage_dataset, success_manifest};
use crate::pipeline::validate_cmd::{ExportVerdict, grade_against_source};
use crate::pipeline::validate_manifest::Failure as VFailure;
use std::path::Path;

/// Land two parts under `prefix`: `id` 1..=5 with no NULL, `v` non-NULL twice, and one `v` cell recorded as written NULL.
fn stage_readable_delivery(prefix: &Path) {
    use arrow::array::Int64Array;

    std::fs::create_dir_all(prefix).unwrap();
    let rows: [(Vec<i64>, Vec<Option<i64>>); 2] = [
        (vec![1, 2, 3], vec![Some(10), None, Some(30)]),
        (vec![4, 5], vec![None, None]),
    ];
    let mut parts = Vec::new();
    for (i, (ids, values)) in rows.into_iter().enumerate() {
        let path = format!("part-{i}.parquet");
        let batch = arrow::record_batch::RecordBatch::try_from_iter_with_nullable([
            (
                "id",
                crate::test_arrow::array_ref(Int64Array::from(ids.clone())),
                false,
            ),
            (
                "v",
                crate::test_arrow::array_ref(Int64Array::from(values)),
                true,
            ),
        ])
        .unwrap();
        let file = std::fs::File::create(prefix.join(&path)).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        parts.push(ManifestPart {
            part_id: u32::try_from(i).unwrap(),
            size_bytes: std::fs::metadata(prefix.join(&path)).unwrap().len(),
            path,
            rows: i64::try_from(ids.len()).unwrap(),
            content_fingerprint: String::new(),
            content_md5: String::new(),
            status: PartStatus::Committed,
        });
    }
    let mut manifest = success_manifest(parts).unwrap();
    manifest.nulled_cells = Some([("v".to_string(), 1)].into());
    stage_dataset(prefix, &manifest).unwrap();
}

/// Grade the staged delivery of `orders` against a source answering `answer`, with the passed verdicts named in `names`.
fn read_back(answer: &'static str, names: &[&str]) -> (Vec<ExportVerdict>, Vec<String>) {
    let engines = crate::engines::ENGINES;
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("out");
    stage_readable_delivery(&prefix);
    let cfg = Config::from_yaml(&format!(
        "source: {{ type: mysql, url: \"{url}\" }}\nexports:\n  - {{ name: orders, query: \"SELECT 1\", mode: full, format: parquet, destination: {{ type: local, path: \"{path}\" }} }}\n",
        url = crate::source::mysql::fake_server::answering_counts(answer),
        path = prefix.display()
    ))
    .unwrap();
    let mut results: Vec<ExportVerdict> = names
        .iter()
        .map(|name| {
            let mut v = bare_verdict(name, "u", false);
            v.resolved_prefix = prefix.display().to_string();
            v.verification.manifest_found = true;
            v.verification.passed = true;
            v
        })
        .collect();
    let mut hard = Vec::new();
    grade_against_source(
        engines,
        &cfg,
        dir.path(),
        &cfg.exports,
        &ValidateTarget::default(),
        &mut results,
        &mut hard,
    );
    (results, hard)
}

/// Source counts that match the delivered parts, less the recorded NULL cell, leave the verdict passed and unmarked.
#[test]
fn a_source_read_back_that_agrees_leaves_the_delivery_passed() {
    for names in [&["orders"][..], &["other", "orders"][..]] {
        let (results, hard) = read_back("5,5,3", names);
        assert_eq!(hard, Vec::<String>::new(), "{names:?}");
        let graded: Vec<(&str, bool, usize)> = results
            .iter()
            .map(|r| {
                let v = &r.verification;
                (r.name.as_str(), v.passed, v.failures.len())
            })
            .collect();
        let want: Vec<(&str, bool, usize)> = names.iter().map(|n| (*n, true, 0)).collect();
        assert_eq!(graded, want);
    }
}

/// Source counts the delivered parts do not hold fail that export's verdict alone, naming each count.
#[test]
fn a_source_read_back_that_disagrees_fails_only_the_export_it_read() {
    for names in [&["orders"][..], &["other", "orders"][..]] {
        let (results, hard) = read_back("6,5,4", names);
        assert!(hard.is_empty(), "{names:?}: {hard:?}");
        for r in &results {
            let v = &r.verification;
            if r.name != "orders" {
                assert!(v.passed && v.failures.is_empty(), "{}: {v:?}", r.name);
                continue;
            }
            assert!(!v.passed, "{v:?}");
            let details: Vec<&str> = v
                .failures
                .iter()
                .map(|f| {
                    let other = f;
                    if let VFailure::SourceReadbackMismatch { detail } = other {
                        detail.as_str()
                    } else {
                        panic!("unexpected failure {other:?}")
                    }
                })
                .collect();
            assert_eq!(
                details,
                [
                    "the source query returns 6 rows, the delivered parts hold 5",
                    "column 'v': the source holds 4 non-NULL values, the delivered parts hold 2 (expected 3)",
                ]
            );
        }
    }
}

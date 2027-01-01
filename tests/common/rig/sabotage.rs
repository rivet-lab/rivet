//! SABOTAGE — damage to what a run reads about itself (docs/sabotage-matrix.yaml): the manifest,
//! marker and parts of a local destination, and the export's rows in the state database. A
//! primitive panics unless the damage happened, so a cell cannot grade an export nobody touched;
//! [`Rig::delivers_or_refuses`] is the one grade after it: exit 0 through the default oracle, or
//! the same coded refusal twice. `rivet validate` reports instead of refusing: [`Rig::validate_fails`]
//! holds it to exit 3 and the `RIVET_VERIFY_*` finding in its report, twice.

use crate::common::rig::remedy;
use crate::common::rig::remedy::{Said, said};
use crate::common::rig::*;

/// One way to damage a file of a destination.
pub enum Damage<'a> {
    /// Keep the first half of its bytes.
    Truncated,
    /// Replace it with text that is not JSON.
    NotJson,
    /// Delete it.
    Removed,
    /// Replace its bytes with another file's.
    ReplacedBy(&'a Path),
    /// Replace it with the rows of another Parquet file, as many as it held, written at exactly its length (no Arrow schema in the footer, which carries padding).
    ReplacedAtItsSize(&'a Path),
    /// Rewrite it as the JSON document this edit leaves.
    Json(&'a dyn Fn(&mut serde_json::Value)),
}

/// How an invocation after a sabotage ended.
#[derive(Clone, Debug, PartialEq)]
pub enum Survived {
    /// Exit 0, graded by the default oracle against the source.
    Delivered,
    /// The same coded refusal twice: everything the first printed.
    Refused(String),
}

/// The bytes `how` leaves of a file holding `before`, `None` for a removal; `Err` when it would change nothing.
pub(crate) fn damaged(before: &[u8], how: &Damage<'_>) -> Result<Option<Vec<u8>>, String> {
    let after = match how {
        Damage::Removed => return Ok(None),
        Damage::Truncated => before[..before.len() / 2].to_vec(),
        Damage::NotJson => b"{not json".to_vec(),
        Damage::ReplacedBy(other) => {
            std::fs::read(other).map_err(|e| format!("read {}: {e}", other.display()))?
        }
        Damage::ReplacedAtItsSize(other) => {
            let donor =
                std::fs::read(other).map_err(|e| format!("read {}: {e}", other.display()))?;
            parquet_at_size(&donor, parquet_rows(before)?, before.len())?
        }
        Damage::Json(edit) => {
            let was: serde_json::Value =
                serde_json::from_slice(before).map_err(|e| format!("not JSON before: {e}"))?;
            let mut doc = was.clone();
            edit(&mut doc);
            if doc == was {
                return Err("the edit left the same document".to_string());
            }
            serde_json::to_vec_pretty(&doc).expect("JSON")
        }
    };
    if after == before {
        return Err("the damage left the same bytes".to_string());
    }
    Ok(Some(after))
}

/// The row count of a Parquet file.
fn parquet_rows(bytes: &[u8]) -> Result<usize, String> {
    let b = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::copy_from_slice(bytes),
    )
    .map_err(|e| format!("not Parquet: {e}"))?;
    usize::try_from(b.metadata().file_metadata().num_rows()).map_err(|e| e.to_string())
}

/// The first `rows` rows of the Parquet file `donor`, written as a Parquet file of exactly `len` bytes: the footer carries padding.
fn parquet_at_size(donor: &[u8], rows: usize, len: usize) -> Result<Vec<u8>, String> {
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::metadata::KeyValue;
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::copy_from_slice(donor),
    )
    .map_err(|e| format!("donor not Parquet: {e}"))?;
    let schema = reader.schema().clone();
    let batches: Vec<_> = reader
        .build()
        .map_err(|e| e.to_string())?
        .collect::<Result<_, _>>()
        .map_err(|e| e.to_string())?;
    let all = arrow::compute::concat_batches(&schema, &batches).map_err(|e| e.to_string())?;
    if all.num_rows() < rows {
        return Err(format!(
            "the donor holds {} rows, {rows} wanted",
            all.num_rows()
        ));
    }
    let batch = all.slice(0, rows);
    let write = |pad: usize| -> Vec<u8> {
        let props = parquet::file::properties::WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(22).expect("level")))
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "pad".to_string(),
                "x".repeat(pad),
            )]))
            .build();
        let mut out = Vec::new();
        let options = parquet::arrow::arrow_writer::ArrowWriterOptions::new()
            .with_properties(props)
            .with_skip_arrow_metadata(true);
        let mut w =
            parquet::arrow::ArrowWriter::try_new_with_options(&mut out, schema.clone(), options)
                .expect("writer");
        w.write(&batch).expect("write");
        w.close().expect("close");
        out
    };
    let mut pad = 0usize;
    for _ in 0..16 {
        let out = write(pad);
        match out.len().cmp(&len) {
            std::cmp::Ordering::Equal => return Ok(out),
            std::cmp::Ordering::Less => pad += len - out.len(),
            std::cmp::Ordering::Greater if pad > 0 => pad -= (out.len() - len).min(pad),
            std::cmp::Ordering::Greater => {
                return Err(format!(
                    "the donor's {rows} rows take {} bytes, more than {len}",
                    out.len()
                ));
            }
        }
    }
    Err(format!("no padding gives {len} bytes"))
}

/// Why two runs of one invocation are neither a delivery nor one refusal, else how it ended.
pub(crate) fn survived(first: &Said, second: Option<&Said>) -> Result<Survived, String> {
    let exit = |s: &Said| {
        s.exit
            .map_or("a signal".to_string(), |c| format!("exit {c}"))
    };
    match (first.exit, second) {
        (Some(0), _) => Ok(Survived::Delivered),
        (Some(1..=5), _) if first.code.is_none() => Err(format!(
            "refused with no RIVET_* code ({}): a refusal is expected by its registry code",
            exit(first)
        )),
        (Some(1..=5), Some(again)) => {
            if (again.exit, &again.code) == (first.exit, &first.code)
                && remedy::same_words(&again.line, &first.line)
            {
                Ok(Survived::Refused(first.text.clone()))
            } else {
                Err(format!(
                    "refused with {}, then ended otherwise ({}) on the same input",
                    exit(first),
                    exit(again)
                ))
            }
        }
        (Some(1..=5), None) => Err("a refusal is read twice".to_string()),
        _ => Err(format!(
            "neither a delivery nor a refusal: ended with {}",
            exit(first)
        )),
    }
}

/// How an invocation ended once a resource was taken away under it or beside it.
#[derive(Clone, Debug, PartialEq)]
pub enum Stopped {
    /// Exit 0, graded by the default oracle against the source.
    Delivered,
    /// A loud failure: everything it printed.
    Failed(String),
}

/// Why an invocation is neither a delivery nor a loud failure (exit 1 to 5 with an `Error:` line), else how it ended.
pub(crate) fn stopped(s: &Said) -> Result<Stopped, String> {
    match s.exit {
        Some(0) => Ok(Stopped::Delivered),
        Some(1..=5) if s.line.is_empty() => Err(format!(
            "failed silently: exit {} with no `Error:` line",
            s.exit.unwrap_or_default()
        )),
        Some(1..=5) => Ok(Stopped::Failed(s.text.clone())),
        Some(c) => Err(format!(
            "neither a delivery nor a loud failure: ended with exit {c}"
        )),
        None => Err("neither a delivery nor a loud failure: ended by a signal".to_string()),
    }
}

/// Why two `rivet validate` reports are not one failed verification naming `finding`, else `None`.
pub(crate) fn not_a_failed_validation(
    first: &Said,
    second: &Said,
    finding: &str,
) -> Option<String> {
    for (n, s) in [first, second].into_iter().enumerate() {
        if s.exit != Some(3) {
            let exit = s
                .exit
                .map_or("a signal".to_string(), |c| format!("exit {c}"));
            return Some(format!(
                "report {} ended with {exit}, expected exit 3 (integrity)",
                n + 1
            ));
        }
        if !s.text.contains(&format!("[{finding}]")) {
            return Some(format!("report {} does not name [{finding}]", n + 1));
        }
    }
    None
}

/// Why a state edit that changed `changed` rows is not the damage a cell declared, else `None`.
pub(crate) fn not_the_edit(sql: &str, changed: u64, rows: u64) -> Option<String> {
    (changed != rows).then(|| {
        format!(
            "sabotage: `{sql}` changed {changed} row(s), expected {rows}: the state was not damaged as the cell says"
        )
    })
}

impl Rig {
    /// The part files `manifest.json` of this rig's local destination names, in manifest order.
    pub fn manifest_parts(&self) -> Vec<PathBuf> {
        let out = self.out_dir();
        let doc: serde_json::Value = serde_json::from_slice(
            &std::fs::read(out.join("manifest.json")).expect("fixture: manifest.json"),
        )
        .expect("fixture: a JSON manifest");
        let parts: Vec<PathBuf> = doc["parts"]
            .as_array()
            .expect("fixture: manifest parts")
            .iter()
            .map(|p| out.join(p["path"].as_str().expect("a part path")))
            .collect();
        assert!(!parts.is_empty(), "fixture: the manifest names a part");
        parts
    }

    /// Panic unless `manifest.json` records, for every part it names, an MD5 and the xxh3 of the bytes the part holds.
    pub fn assert_every_part_records_its_checksums(&self, context: &str) {
        let out = self.out_dir();
        let doc: serde_json::Value = serde_json::from_slice(
            &std::fs::read(out.join("manifest.json")).expect("fixture: manifest.json"),
        )
        .expect("fixture: a JSON manifest");
        let wrong: Vec<String> = doc["parts"]
            .as_array()
            .expect("fixture: manifest parts")
            .iter()
            .filter(|p| {
                let body = std::fs::read(out.join(p["path"].as_str().unwrap_or_default()));
                let held = body.map(|b| format!("xxh3:{:016x}", xxhash_rust::xxh3::xxh3_64(&b)));
                held.ok().as_deref() != p["content_fingerprint"].as_str()
                    || p["content_md5"].as_str().unwrap_or_default().is_empty()
            })
            .map(ToString::to_string)
            .collect();
        assert!(
            wrong.is_empty(),
            "{context}: part(s) the manifest declares without the checksums of their bytes:\n{}",
            wrong.join("\n")
        );
    }

    /// Damage `file`; panics unless it was there and is different afterwards.
    pub fn damage(file: &Path, how: Damage<'_>) {
        let before = std::fs::read(file)
            .unwrap_or_else(|e| panic!("sabotage: {} is not there to damage: {e}", file.display()));
        match damaged(&before, &how) {
            Err(why) => panic!("sabotage: {}: {why}", file.display()),
            Ok(None) => std::fs::remove_file(file).expect("remove"),
            Ok(Some(after)) => std::fs::write(file, after).expect("rewrite"),
        }
    }

    /// Run one statement on the state database this rig's runs use (`{export}` is the export's name); panics unless it changed exactly `rows` rows.
    pub fn edit_state(&self, sql: &str, rows: u64) {
        let sql = sql.replace("{export}", &self.name);
        let changed = self.state_db(&[]).execute(&sql, &[]);
        if let Some(why) = not_the_edit(&sql, changed, rows) {
            panic!("{why}");
        }
    }

    /// One count read from the state database this rig's runs use (`{export}` is the export's name).
    pub fn state_count(&self, sql: &str) -> i64 {
        let sql = sql.replace("{export}", &self.name);
        self.state_db(&[])
            .row(&sql, &[])
            .unwrap_or_else(|| panic!("state read: `{sql}` returned no row"))
            .get(0)
    }

    /// Crashes a parallel keyset run with its open-ended last key range committed: a crash at range 0 shows how many ranges the plan holds, and a resume dies as the last of them commits unless the first crash already left it committed; panics unless that last range is left committed.
    pub fn crash_as_the_last_keyset_range_commits(&self) {
        let crash = |index: i64| {
            let point = format!("keyset_parallel_range_committed:{index}");
            let out = self.run_with_env("RIVET_TEST_PANIC_AT", &point);
            assert!(
                matches!(out.status.code(), Some(101 | 70)),
                "fixture: the run crashes at `{point}`, it ended with {:?}\n{}",
                out.status.code(),
                String::from_utf8_lossy(&out.stderr)
            );
        };
        let last_committed = |ranges: i64| {
            self.state_count(&format!(
                "SELECT COUNT(*) FROM keyset_range WHERE export_name = '{{export}}' \
                 AND range_index = {} AND done = 1 AND hi IS NULL",
                ranges - 1
            ))
        };
        crash(0);
        let ranges =
            self.state_count("SELECT COUNT(*) FROM keyset_range WHERE export_name = '{export}'");
        assert!(
            ranges >= 2,
            "fixture: the plan holds {ranges} key range(s), so none is the last of several"
        );
        if last_committed(ranges) == 0 {
            crash(ranges - 1);
        }
        assert_eq!(
            last_committed(ranges),
            1,
            "fixture: the crash left the open-ended last of {ranges} key ranges not committed"
        );
    }

    /// The schema version of the state database this rig's runs use.
    pub fn state_schema(&self) -> i64 {
        self.state_db(&[]).schema_version()
    }

    /// `rivet validate` on this rig's export fails twice with exit 3 and names exactly `[finding]`, a full `RIVET_VERIFY_*` code, in its report.
    pub fn validate_fails(&self, finding: &str) {
        let first = said(&self.cli(&["validate"]));
        let second = said(&self.cli(&["validate"]));
        if let Some(why) = not_a_failed_validation(&first, &second, finding) {
            panic!("`rivet validate`: {why}\n{}", first.text);
        }
    }

    /// The parts of a run `manifest.json` does not name and the manifest copy that names them, with their bytes.
    fn files_of_an_earlier_run(&self) -> Vec<(PathBuf, Vec<u8>)> {
        let out = self.out_dir();
        let read = |p: &Path| std::fs::read(p).expect("a file at the destination");
        let json = |p: &Path| -> serde_json::Value {
            serde_json::from_slice(&read(p)).expect("a JSON manifest")
        };
        let last = json(&out.join("manifest.json"))["run_id"].clone();
        let copies = std::fs::read_dir(&out).expect("the destination").flatten();
        let mut copies: Vec<PathBuf> = copies
            .map(|f| f.path())
            .filter(|p| p.to_string_lossy().ends_with(".json") && !p.ends_with("manifest.json"))
            .collect();
        copies.sort();
        let parts_of = |copy: &Path| -> Vec<PathBuf> {
            let doc = json(copy);
            let parts = doc["parts"].as_array().expect("the parts of a run").iter();
            let stands =
                |p: &&serde_json::Value| p["status"] == "committed" && doc["run_id"] != last;
            let path = |p: &serde_json::Value| out.join(p["path"].as_str().expect("a part path"));
            parts.filter(stands).map(path).collect()
        };
        let mut runs = copies.into_iter().map(|copy| (parts_of(&copy), copy));
        let (mut files, copy) = runs
            .find(|(parts, _)| !parts.is_empty())
            .expect("fixture: a run before the last one delivered");
        files.push(copy);
        files.into_iter().map(|p| (p.clone(), read(&p))).collect()
    }

    /// `validate` passes, then fails with the files of a run before the last one damaged in each way and prints `way_back`; `restore` walks it, and `validate` passes again.
    pub fn validate_answers_for(&self, way_back: &str, restore: impl Fn(&[(PathBuf, Vec<u8>)])) {
        let passes = || {
            let out = self.cli(&["validate"]);
            assert!(out.status.success(), "{}", said(&out).text);
        };
        passes();
        for (finding, whole, gone) in [
            ("RIVET_VERIFY_DELIVERY_ABSENT", true, true),
            ("RIVET_VERIFY_PART_MISSING", false, true),
            ("RIVET_VERIFY_PART_CHECKSUM_MISMATCH", false, false),
        ] {
            let files = self.files_of_an_earlier_run();
            let parts = files.len() - 1;
            let hit = &files[..if whole { files.len() } else { parts }];
            for (path, bytes) in hit {
                let mut altered = bytes.clone();
                altered[bytes.len() / 2] ^= 0xff;
                std::fs::write(path, altered).expect("alter a file");
            }
            let remove = || {
                let each = hit.iter().map(|(path, _)| path);
                each.for_each(|p| std::fs::remove_file(p).expect("remove a file"));
            };
            if gone {
                remove();
            }
            self.validate_fails(finding);
            let told = said(&self.cli(&["validate"])).text;
            let way = told.lines().find(|l| l.contains("way back:"));
            assert!(way.is_some_and(|w| w.contains(way_back)), "{told}");
            if !gone {
                remove();
            }
            restore(&files);
            passes();
        }
    }

    /// Grade a finished invocation a resource was taken from: exit 0 (graded by the default oracle at the seam) or a loud failure; a crash, an internal error or a silent failure panics.
    pub fn delivered_or_failed_loudly(what: &str, out: &std::process::Output) -> Stopped {
        let s = said(out);
        let how = stopped(&s).unwrap_or_else(|why| panic!("{what} {why}\n{}", s.text));
        eprintln!("sabotage: {what} ended with {:?}: {}", s.exit, s.line);
        how
    }

    /// Grade a finished invocation that met another process: exit 0 (graded by the default oracle at the seam) or a refusal by its registry code; anything else panics.
    pub fn delivered_or_refused(what: &str, out: &std::process::Output) -> Survived {
        let s = said(out);
        let how = survived(&s, Some(&s)).unwrap_or_else(|why| panic!("{what} {why}\n{}", s.text));
        eprintln!("sabotage: {what} ended with {:?}: {}", s.exit, s.line);
        how
    }

    /// Run `argv` with the resource still away, then [`Rig::delivered_or_failed_loudly`].
    pub fn delivers_or_fails_loudly(&self, argv: &[&str], envs: &[(&str, &str)]) -> Stopped {
        let what = format!("`rivet {}`", argv.join(" "));
        Self::delivered_or_failed_loudly(&what, &self.cli_env(argv, envs))
    }

    /// Run `argv` after a sabotage: exit 0 (graded by the default oracle) or the same coded refusal twice; anything else panics.
    pub fn delivers_or_refuses(&self, argv: &[&str], envs: &[(&str, &str)]) -> Survived {
        let what = format!("after the sabotage `rivet {}`", argv.join(" "));
        Self::ends_well(&what, || self.cli_env(argv, envs))
    }

    /// `run` ends with exit 0 (graded by the default oracle at the seam) or, run twice, with one coded refusal; anything else panics.
    pub fn ends_well(what: &str, run: impl Fn() -> std::process::Output) -> Survived {
        let first = said(&run());
        let second = (first.exit != Some(0)).then(|| said(&run()));
        survived(&first, second.as_ref()).unwrap_or_else(|why| {
            panic!(
                "{what} {why}\n--- first:\n{}\n--- second:\n{}",
                first.text,
                second.map(|s| s.text).unwrap_or_default()
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Damage, Rig, Said, Stopped, Survived, damaged, not_a_failed_validation, not_the_edit,
        parquet_rows, said, stopped, survived,
    };

    fn ended(exit: i32, stderr: &str) -> Said {
        use std::os::unix::process::ExitStatusExt as _;
        said(&std::process::Output {
            status: std::process::ExitStatus::from_raw(exit << 8),
            stdout: Vec::new(),
            stderr: stderr.as_bytes().to_vec(),
        })
    }

    #[test]
    fn exit_0_is_a_delivery_and_one_refusal_twice_is_a_refusal() {
        assert_eq!(survived(&ended(0, ""), None), Ok(Survived::Delivered));
        let no = ended(5, "Error: [RIVET_STATE_SCHEMA_NEWER] no\n");
        assert_eq!(
            survived(&no, Some(&no)),
            Ok(Survived::Refused(no.text.clone()))
        );
    }

    #[test]
    fn a_crash_an_internal_error_or_a_refusal_that_does_not_repeat_is_neither() {
        for exit in [6, 101] {
            let crash = ended(exit, "Error: boom\n");
            assert_eq!(
                survived(&crash, Some(&crash)),
                Err(format!(
                    "neither a delivery nor a refusal: ended with exit {exit}"
                ))
            );
        }
        let uncoded = ended(1, "Error: db error: invalid input syntax\n");
        assert_eq!(
            survived(&uncoded, Some(&uncoded)),
            Err(
                "refused with no RIVET_* code (exit 1): a refusal is expected by its registry code"
                    .to_string()
            )
        );
        let no = ended(5, "Error: [RIVET_STATE_SCHEMA_NEWER] no\n");
        assert_eq!(
            survived(&no, Some(&ended(0, ""))),
            Err("refused with exit 5, then ended otherwise (exit 0) on the same input".to_string())
        );
        assert!(survived(&no, Some(&ended(5, "Error: other words\n"))).is_err());
        assert!(survived(&no, None).is_err());
    }

    #[test]
    fn a_refusal_that_names_another_run_id_is_the_same_refusal() {
        let gone = |run: &str| {
            ended(
                5,
                &format!(
                    "Error: [RIVET_STATE_CHUNK_CHECKPOINT_GONE] chunk checkpoint run 't_{run}' has no row\n"
                ),
            )
        };
        let (a, b) = (
            gone("20261008T074244.506_29062"),
            gone("20261008T074244.802_29063"),
        );
        assert_eq!(
            survived(&a, Some(&b)),
            Ok(Survived::Refused(a.text.clone()))
        );
        let other = ended(
            5,
            "Error: [RIVET_STATE_CHUNK_CHECKPOINT_GONE] chunk checkpoint run 'u_20261008T074244.802_29063' has no row\n",
        );
        assert!(survived(&a, Some(&other)).is_err());
    }

    #[test]
    fn a_run_a_resource_was_taken_from_delivers_or_fails_loudly() {
        assert_eq!(stopped(&ended(0, "")), Ok(Stopped::Delivered));
        for exit in 1..=5 {
            let loud = ended(exit, "Error: Permission denied (os error 13)\n");
            assert_eq!(stopped(&loud), Ok(Stopped::Failed(loud.text.clone())));
        }
        assert_eq!(
            stopped(&ended(1, "warning: could not write\n")),
            Err("failed silently: exit 1 with no `Error:` line".to_string())
        );
        for exit in [6, 101] {
            assert_eq!(
                stopped(&ended(exit, "Error: boom\n")),
                Err(format!(
                    "neither a delivery nor a loud failure: ended with exit {exit}"
                ))
            );
        }
        use std::os::unix::process::ExitStatusExt as _;
        let killed = said(&std::process::Output {
            status: std::process::ExitStatus::from_raw(9),
            stdout: Vec::new(),
            stderr: Vec::new(),
        });
        assert_eq!(
            stopped(&killed),
            Err("neither a delivery nor a loud failure: ended by a signal".to_string())
        );
    }

    #[test]
    fn a_validation_fails_only_with_exit_3_and_the_finding_twice() {
        let report = "failure:   [RIVET_VERIFY_PART_MISSING] part 1\nError: rivet validate: 1 export(s) failed verification\n";
        let (bad, passed) = (ended(3, report), ended(0, "status: PASSED\n"));
        let part = "RIVET_VERIFY_PART_MISSING";
        assert_eq!(not_a_failed_validation(&bad, &bad, part), None);
        assert_eq!(
            not_a_failed_validation(&passed, &passed, part).as_deref(),
            Some("report 1 ended with exit 0, expected exit 3 (integrity)")
        );
        assert_eq!(
            not_a_failed_validation(&bad, &passed, part).as_deref(),
            Some("report 2 ended with exit 0, expected exit 3 (integrity)")
        );
        assert_eq!(
            not_a_failed_validation(&bad, &bad, "RIVET_VERIFY_MANIFEST_MISSING").as_deref(),
            Some("report 1 does not name [RIVET_VERIFY_MANIFEST_MISSING]")
        );
        assert_eq!(
            not_a_failed_validation(&bad, &bad, "RIVET_VERIFY_PART_").as_deref(),
            Some("report 1 does not name [RIVET_VERIFY_PART_]")
        );
        assert!(not_a_failed_validation(&ended(1, report), &bad, part).is_some());
    }

    #[test]
    fn damage_that_changes_nothing_is_an_error() {
        assert_eq!(
            damaged(b"abcd", &Damage::Truncated),
            Ok(Some(b"ab".to_vec()))
        );
        assert_eq!(damaged(b"abcd", &Damage::Removed), Ok(None));
        assert!(damaged(b"", &Damage::Truncated).is_err());
        assert!(damaged(b"{not json", &Damage::NotJson).is_err());
        let same = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(same.path(), b"abcd").unwrap();
        assert!(damaged(b"abcd", &Damage::ReplacedBy(same.path())).is_err());
        let part = |ids: std::ops::Range<i64>| {
            let a: std::sync::Arc<dyn arrow::array::Array> =
                std::sync::Arc::new(arrow::array::Int64Array::from_iter_values(ids));
            let batch = arrow::record_batch::RecordBatch::try_from_iter([("id", a)]).unwrap();
            let mut out = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut out, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            out
        };
        let (own, donor) = (part(0..5), part(1000..1050));
        let donor_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(donor_file.path(), &donor).unwrap();
        let after = damaged(&own, &Damage::ReplacedAtItsSize(donor_file.path()))
            .unwrap()
            .unwrap();
        assert_eq!(after.len(), own.len(), "the same length");
        assert_ne!(after, own);
        assert_eq!(parquet_rows(&after).unwrap(), 5, "as many rows as it held");
        assert!(damaged(b"{\"a\": 1}", &Damage::Json(&|_| {})).is_err());
        let edit = |d: &mut serde_json::Value| d["a"] = serde_json::json!(2);
        let after = damaged(b"{\"a\": 1}", &Damage::Json(&edit))
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&after).unwrap()["a"],
            2
        );
    }

    #[test]
    #[should_panic(expected = "is not there to damage")]
    fn damaging_a_file_that_is_not_there_panics() {
        let rig = Rig::pg_batch("sabotage_absent");
        Rig::damage(&rig.out_dir().join("manifest.json"), Damage::NotJson);
    }

    #[test]
    fn a_state_edit_that_touches_another_number_of_rows_is_not_the_damage() {
        assert_eq!(not_the_edit("UPDATE t SET a = 1", 1, 1), None);
        for changed in [0, 2] {
            let why = not_the_edit("UPDATE t SET a = 1", changed, 1).expect("not the damage");
            assert!(
                why.contains(&format!("changed {changed} row(s), expected 1")),
                "{why}"
            );
        }
    }
}

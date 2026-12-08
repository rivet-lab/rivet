//! The batch crash body reads the destination only through `Destination`: no free reader of tests/common/parquet.rs or duckdb.rs is called from it.

use std::collections::BTreeSet;

use regex::Regex;

use super::nonvacuity::{require_enumerated, subject_text};

const BODY: &str = "tests/live/resilience_batch_crash.rs";
const READER_FILES: &[&str] = &["tests/common/parquet.rs", "tests/common/duckdb.rs"];

/// Every free `pub fn` the reader files define.
pub fn readers(files: &[String]) -> BTreeSet<String> {
    let def = Regex::new(r"(?m)^pub fn (\w+)").unwrap_or_else(|e| panic!("reader pattern: {e}"));
    files
        .iter()
        .flat_map(|t| def.captures_iter(t).map(|c| c[1].to_string()))
        .collect()
}

/// The readers `body` calls outside comments.
pub fn called(body: &str, readers: &BTreeSet<String>) -> Vec<String> {
    let code: String = body
        .lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    readers
        .iter()
        .filter(|name| {
            Regex::new(&format!(r"\b{name}\s*\(")).is_ok_and(|call| call.is_match(&code))
        })
        .cloned()
        .collect()
}

/// The body reads the destination through `Destination` alone.
#[test]
fn the_crash_body_reads_the_destination_only_through_destination() {
    let files: Vec<String> = READER_FILES.iter().map(|f| subject_text(f)).collect();
    let known = readers(&files);
    require_enumerated(
        known.len(),
        20,
        "free reader fns in tests/common/{parquet,duckdb}.rs",
        "Re-point this reader at the helper files: a reader list that parses to nothing bans nothing.",
    );
    let bad = called(&subject_text(BODY), &known);
    assert_eq!(
        bad,
        Vec::<String>::new(),
        "{BODY} calls readers that do not go through `Destination`: {bad:?}"
    );
}

/// A call to a free reader, or to the declared-parts claim alone, is reported; `Destination` calls and comments are not.
#[test]
fn a_free_reader_call_in_the_body_is_reported() {
    let known = readers(&[
        "pub fn dir_parquet_ids(dir: &Path) {}\npub fn declared_part_claims(dir: &Path) {}\nfn private() {}".to_string(),
    ]);
    assert_eq!(known.len(), 2);
    let ok = "// dir_parquet_ids(x)\nDestination::of(d).delivered(id);";
    assert!(called(ok, &known).is_empty());
    let rivet_read = "let n = dir_parquet_ids(&dir).len();";
    assert_eq!(called(rivet_read, &known), vec!["dir_parquet_ids"]);
    let claim_only = "let c = declared_part_claims(&dir);";
    assert_eq!(called(claim_only, &known), vec!["declared_part_claims"]);
}

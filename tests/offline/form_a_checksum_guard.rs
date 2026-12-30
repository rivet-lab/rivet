//! Every source engine runs the always-on Form A value checksum (driver cells vs the built Arrow batch).

use std::collections::BTreeMap;
use std::path::Path;

/// The concatenated non-test Rust source of `<parent>/<engine>` (dir) or `<parent>/<engine>.rs`, for every engine module parent.
fn engine_source(engine: &str) -> String {
    let mut out = String::new();
    for parent in crate::nonvacuity::engine_module_parents() {
        out.push_str(&engine_source_under(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join(parent),
            engine,
        ));
    }
    assert!(
        !out.is_empty(),
        "no source found for engine `{engine}` under any engine module parent"
    );
    out
}

/// The concatenated Rust source of `root/<engine>` (dir) or `root/<engine>.rs`.
fn engine_source_under(root: &Path, engine: &str) -> String {
    let mut out = String::new();
    let file = root.join(format!("{engine}.rs"));
    if file.is_file() {
        out.push_str(&std::fs::read_to_string(&file).unwrap());
    }
    append_sources(&root.join(engine), &mut out);
    out
}

/// Appends every Rust file under `dir`, its subdirectories included, to `out`.
fn append_sources(dir: &Path, out: &mut String) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<_> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            append_sources(&path, out);
        } else if path.extension().is_some_and(|x| x == "rs") {
            out.push_str(&std::fs::read_to_string(&path).unwrap());
        }
    }
}

/// Whether `src` implements a `CellSource` AND feeds it to `source_checksums` and `verify`.
fn runs_form_a(src: &str) -> bool {
    let has_impl = src.contains("CellSource for ");
    let computes = src.contains("value_checksum::source_checksums(");
    let verifies = src.contains("value_checksum::verify(");
    has_impl && computes && verifies
}

/// Engine name → whether it runs Form A.
fn census() -> BTreeMap<String, bool> {
    crate::chunking_matrix_guard::source_engine_variants()
        .into_iter()
        .map(|e| {
            let runs = runs_form_a(&engine_source(&e));
            (e, runs)
        })
        .collect()
}

#[test]
fn every_source_engine_runs_form_a() {
    let census = census();
    assert!(census.len() >= 5, "engines found: {census:?}");
    let without: Vec<_> = census.iter().filter(|(_, runs)| !**runs).collect();
    assert!(
        without.is_empty(),
        "no Form A value checksum (implement CellSource and call value_checksum::source_checksums \
         + verify before the batch is written): {without:?}"
    );
}

#[test]
fn form_a_detection_requires_impl_compute_and_verify() {
    let full =
        "impl X::CellSource for A {} value_checksum::source_checksums( value_checksum::verify(";
    assert!(runs_form_a(full));
    for missing in [
        "CellSource for ",
        "value_checksum::source_checksums(",
        "value_checksum::verify(",
    ] {
        assert!(
            !runs_form_a(&full.replace(missing, "")),
            "dropping `{missing}` must count as no Form A"
        );
    }
}

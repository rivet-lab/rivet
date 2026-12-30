//! `docs/cdc-evidence-matrix.yaml` is a report over `dev/seeded/seeds.yaml`: a row per defect of a change stream the seeded recall plants, a column per engine, and the tests that catch it there.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use rivet::config::capability::{Capability, EngineCapabilities as _};
use rivet::config::{ExportMode, SourceType};
use serde_yaml_ng::Value;

const REPORT: &str = "docs/cdc-evidence-matrix.yaml";
const SEEDS: &str = "dev/seeded/seeds.yaml";
const WRITE_VAR: &str = "RIVET_CDC_EVIDENCE_WRITE";

const HEADER: &str = "\
# The defects of a change stream the seeded recall plants, and the tests that catch each one on every engine.
# GENERATED, do not edit: `RIVET_CDC_EVIDENCE_WRITE=1 cargo test --test offline_suite cdc_evidence`
# (tests/offline/cdc_evidence_matrix_guard.rs over dev/seeded/seeds.yaml).
#
# A row is a seed of the `source` scope whose defect stands in the code of a change stream, or that a live test of one catches.
# Under `caught_by:` are the tests of which one goes RED with the defect in the product; `make seeded-recall` runs them, and a defect
# no test catches makes it fail. `every_engine:` is a test of the shared code. `na:` says why the engine has no such code path. To add a row, add a seed (docs/seeded-recall.md).
";

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read(rel: &str) -> String {
    std::fs::read_to_string(root().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

/// The engines of the report: every source that can run a change stream.
fn engines() -> Vec<SourceType> {
    SourceType::ALL
        .iter()
        .copied()
        .filter(|e| e.refusal(Capability::Mode(ExportMode::Cdc)).is_none())
        .collect()
}

/// Every `.rs` file under `dir`.
fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|x| x == "rs") {
            out.push(path);
        }
    }
}

/// The switches with a `seeded!` site in a file of a change stream.
fn stream_switches() -> BTreeSet<String> {
    let mut files = Vec::new();
    rust_files(&root().join("crates"), &mut files);
    let mut out = BTreeSet::new();
    for file in files {
        let rel = file.strip_prefix(root()).expect("under the root");
        if !rel.to_string_lossy().contains("cdc") {
            continue;
        }
        let text = std::fs::read_to_string(&file).expect("read a source file");
        for site in text.split("seeded!(").skip(1) {
            if let Some(name) = site
                .trim_start()
                .strip_prefix('"')
                .and_then(|s| s.split('"').next())
            {
                out.insert(name.to_string());
            }
        }
    }
    assert!(!out.is_empty(), "no `seeded!` site found under crates/");
    out
}

fn text<'a>(of: &'a Value, key: &str) -> Option<&'a str> {
    of.get(key).and_then(Value::as_str)
}

/// The names of the tests `cells` lists; a generated cell is `<scenario>::<boundary>`.
fn tests_of(cells: &Value) -> Vec<String> {
    cells
        .as_sequence()
        .expect("`cells:` is a list")
        .iter()
        .map(|c| match c.as_str() {
            Some(name) => name.to_string(),
            None => format!(
                "{}::{}",
                text(c, "scenario").expect("a selector names its scenario"),
                text(c, "boundary").expect("a selector names its boundary")
            ),
        })
        .collect()
}

/// What `seed` says of `engine`: the tests that catch it, or why it cannot be planted there.
fn cell(seed: &Value, engine: SourceType) -> Result<Vec<String>, String> {
    let label = engine.label();
    let of = seed
        .get("engines")
        .and_then(|e| e.get(label))
        .unwrap_or_else(|| panic!("{:?} has no `{label}`", text(seed, "name")));
    match (
        text(of, "na"),
        of.get("cells").or_else(|| seed.get("cells")),
    ) {
        (Some(why), _) => Err(why.to_string()),
        (None, Some(cells)) => Ok(tests_of(cells)),
        (None, None) => panic!(
            "{:?} / {label}: neither `cells:` nor `na:`",
            text(seed, "name")
        ),
    }
}

/// Whether `seed` is a defect of a change stream.
fn of_a_stream(seed: &Value, switches: &BTreeSet<String>) -> bool {
    let planted = std::iter::once(text(seed, "switch"))
        .chain(engines().iter().map(|e| {
            seed.get("engines")
                .and_then(|m| m.get(e.label()))
                .and_then(|m| text(m, "switch"))
        }))
        .flatten()
        .any(|s| switches.contains(s));
    planted
        || engines()
            .iter()
            .filter_map(|e| cell(seed, *e).ok())
            .flatten()
            .any(|t| !t.starts_with("lib:") && t.contains("cdc"))
}

/// The report the seeds give.
fn report() -> String {
    let doc: Value = serde_yaml_ng::from_str(&read(SEEDS)).expect("parse the seeds");
    let switches = stream_switches();
    let labels: Vec<&str> = engines().iter().map(|e| e.label()).collect();
    let quoted = |s: &str| serde_json::to_string(s).expect("a string");
    let mut out = format!(
        "{HEADER}\naxis: SourceType\nengines: [{}]\n\ndefects:\n",
        labels.join(", ")
    );
    let seeds = doc
        .get("seeds")
        .and_then(Value::as_sequence)
        .expect("`seeds:`");
    for seed in seeds
        .iter()
        .filter(|s| text(s, "scope") == Some("source") && of_a_stream(s, &switches))
    {
        let (name, class) = (text(seed, "name"), text(seed, "class"));
        out.push_str(&format!(
            "  - id: {}\n    what: {}\n",
            name.expect("a seed has a name"),
            quoted(class.expect("a seed has a class").trim())
        ));
        for engine in engines() {
            let graded = match cell(seed, engine) {
                Ok(tests) => {
                    let names: Vec<String> = tests.iter().map(|t| quoted(t)).collect();
                    format!("caught_by: [{}]", names.join(", "))
                }
                Err(why) => format!("na: {}", quoted(why.trim())),
            };
            out.push_str(&format!("    {}: {{ {graded} }}\n", engine.label()));
        }
        if let Some(shared) = seed.get("engines").and_then(|m| m.get("lib")) {
            let names: Vec<String> = tests_of(&shared["cells"])
                .iter()
                .map(|t| quoted(t))
                .collect();
            out.push_str(&format!(
                "    every_engine: {{ caught_by: [{}] }}\n",
                names.join(", ")
            ));
        }
        out.push('\n');
    }
    out.truncate(out.trim_end().len());
    out.push('\n');
    out
}

/// The committed report is the one the seeds give; the variable rewrites it.
#[test]
fn the_cdc_evidence_report_is_what_the_seeds_give() {
    let want = report();
    if std::env::var(WRITE_VAR).as_deref() == Ok("1") {
        std::fs::write(root().join(REPORT), &want).expect("write the report");
    }
    assert!(
        read(REPORT) == want,
        "{REPORT} is not what {SEEDS} gives: run `{WRITE_VAR}=1 cargo test --test offline_suite cdc_evidence`"
    );
}

/// Every row is caught on an engine at least, and a cell names a test.
#[test]
fn every_defect_of_a_stream_is_caught_somewhere() {
    let doc: Value = serde_yaml_ng::from_str(&report()).expect("parse the report");
    let rows = doc
        .get("defects")
        .and_then(Value::as_sequence)
        .expect("`defects:`");
    assert!(!rows.is_empty(), "the report has no row");
    for row in rows {
        let caught: Vec<usize> = engines()
            .iter()
            .map(|e| e.label())
            .chain(["every_engine"])
            .filter_map(|e| row.get(e)?.get("caught_by")?.as_sequence())
            .map(Vec::len)
            .collect();
        assert!(
            !caught.is_empty() && caught.iter().all(|n| *n > 0),
            "{:?} is caught by no test",
            text(row, "id")
        );
    }
}

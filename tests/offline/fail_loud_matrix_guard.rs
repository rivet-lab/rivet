//! docs/fail-loud-matrix.yaml and its cells are the generator's output over `codes::ALL` and `SourceType::ALL`: `dev/pytools/fail_loud_matrix.py`.

use super::fail_loud_cells::owed_exit_class;
use rivet::capability_for_tests::capability_cells;
use rivet::config::SourceType;
use rivet_core::facade::error::{Code, codes};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::process::{Command, Stdio};

/// The variable that makes `the_fail_loud_matrix_is_the_generators_output` rewrite the matrix and its cells.
const WRITE_ENV: &str = "RIVET_FAIL_LOUD_MATRIX_WRITE";
const MATRIX: &str = "docs/fail-loud-matrix.yaml";

#[derive(Deserialize)]
struct Matrix {
    engines: Vec<String>,
    scenarios: Vec<Row>,
}

#[derive(Deserialize)]
struct Row {
    code: String,
    #[serde(flatten)]
    cells: BTreeMap<String, serde_yaml_ng::Value>,
}

/// The codes whose `ErrorKind` owes a fail-loud row: every refusal, integrity and internal code of `codes::ALL`.
fn owed() -> Vec<Code> {
    codes::ALL
        .iter()
        .copied()
        .filter(|c| owed_exit_class(c.kind).is_some())
        .collect()
}

/// The `(engine, code)` pairs the capability seam refuses with a code.
fn refused() -> BTreeSet<(String, String)> {
    capability_cells()
        .into_iter()
        .filter_map(|c| {
            c.refusal
                .map(|r| (c.engine.to_string(), r.code.to_string()))
        })
        .collect()
}

/// The rows and axes the generator reads, from `codes::ALL`, `SourceType::ALL` and the capability seam's refusals.
fn rows() -> serde_json::Value {
    let rows: Vec<serde_json::Value> = owed()
        .iter()
        .map(|c| serde_json::json!({ "code": c.id }))
        .collect();
    let refused: Vec<serde_json::Value> = refused()
        .into_iter()
        .map(|(engine, code)| serde_json::json!({ "engine": engine, "code": code }))
        .collect();
    serde_json::json!({
        "rows": rows,
        "engines": SourceType::ALL.map(SourceType::key_name),
        "refused": refused,
    })
}

/// Run the generator with `args` and `input` on stdin: its exit success and its stdout and stderr.
fn fail_loud_matrix(args: &[&str], input: &str) -> (bool, String) {
    let mut child = Command::new("python3")
        .args(["-m", "dev.pytools.fail_loud_matrix"])
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3 is a prerequisite of every gate script in this repo");
    child
        .stdin
        .take()
        .expect("piped stdin")
        .write_all(input.as_bytes())
        .expect("write the rows");
    let out = child.wait_with_output().expect("the generator exits");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

/// The committed matrix.
fn committed() -> Matrix {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(MATRIX);
    serde_yaml_ng::from_str(&std::fs::read_to_string(path).expect("the matrix is committed"))
        .expect("the matrix parses")
}

#[test]
fn the_fail_loud_generator_grades_its_own_fixture() {
    let (ok, text) = fail_loud_matrix(&["--self-test"], "");
    assert!(ok, "{text}");
    assert_eq!(text.trim(), "fail_loud_matrix self-test: ok");
}

#[test]
fn the_fail_loud_matrix_is_the_generators_output() {
    let write = std::env::var(WRITE_ENV).as_deref() == Ok("1");
    let args: &[&str] = if write { &["--write"] } else { &[] };
    let (ok, text) = fail_loud_matrix(args, &rows().to_string());
    assert!(ok, "{text}");
    let counts: serde_json::Value =
        serde_json::from_str(text.trim()).expect("the generator prints one JSON object");
    let refused = refused();
    let absent = owed()
        .iter()
        .flat_map(|c| SourceType::ALL.map(|e| (e.key_name().to_string(), c.id.to_string())))
        .filter(|pair| refused.contains(pair))
        .count();
    assert_eq!(counts["rows"], owed().len(), "{counts}");
    assert_eq!(counts["columns"], SourceType::ALL.len(), "{counts}");
    assert_eq!(
        counts["cells"],
        owed().len() * SourceType::ALL.len() - absent,
        "{counts}"
    );
}

#[test]
fn every_owed_code_has_a_row_and_every_row_names_an_owed_code() {
    let matrix = committed();
    let have: Vec<&str> = matrix.scenarios.iter().map(|r| r.code.as_str()).collect();
    let want: BTreeSet<&str> = owed().iter().map(|c| c.id).collect();
    let rowed: BTreeSet<&str> = have.iter().copied().collect();
    assert_eq!(have.len(), rowed.len(), "a code is a row twice");
    assert_eq!(
        rowed.difference(&want).collect::<Vec<_>>(),
        Vec::<&&str>::new(),
        "rows that name no refusal, integrity or internal code of codes::ALL"
    );
    assert_eq!(
        want.difference(&rowed).collect::<Vec<_>>(),
        Vec::<&&str>::new(),
        "codes of codes::ALL with no row"
    );
}

#[test]
fn the_columns_are_the_engines_and_a_cell_is_absent_only_where_the_seam_refuses_its_code() {
    let matrix = committed();
    let engines: Vec<&str> = SourceType::ALL.map(SourceType::key_name).to_vec();
    assert_eq!(matrix.engines, engines, "the columns are SourceType::ALL");
    let refused = refused();
    let mut wrong = Vec::new();
    for row in &matrix.scenarios {
        for engine in &engines {
            let present = row.cells.contains_key(*engine);
            let refuses = refused.contains(&(engine.to_string(), row.code.clone()));
            if present == refuses {
                wrong.push(format!(
                    "{} on {engine}: cell present {present}, seam refuses {refuses}",
                    row.code
                ));
            }
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

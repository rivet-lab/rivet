//! docs/config-validation-matrix.yaml and its cells are the generator's output over `ConfigRule::ALL` (ADR-0043 H11): `dev/pytools/rule_matrix.py`.

use rivet::config::ConfigRule;
use std::io::Write as _;
use std::process::{Command, Stdio};

/// The variable that makes `the_config_rule_matrix_is_the_generators_output` rewrite the matrix and its cells.
const WRITE_ENV: &str = "RIVET_RULE_MATRIX_WRITE";

/// The rows the generator reads: each `ConfigRule` variant's id and the code its refusal carries.
fn rules() -> serde_json::Value {
    let rows: Vec<serde_json::Value> = ConfigRule::ALL
        .iter()
        .map(|r| serde_json::json!({ "id": r.id(), "code": r.code().id }))
        .collect();
    serde_json::json!({ "enum": "ConfigRule", "rules": rows })
}

/// Run the generator with `args` and `input` on stdin: its exit success and its stdout and stderr.
fn rule_matrix(args: &[&str], input: &str) -> (bool, String) {
    let mut child = Command::new("python3")
        .args(["-m", "dev.pytools.rule_matrix"])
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
        .expect("write the rules");
    let out = child.wait_with_output().expect("the generator exits");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn the_rule_generator_grades_its_own_fixture() {
    let (ok, text) = rule_matrix(&["--self-test"], "");
    assert!(ok, "{text}");
    assert_eq!(text.trim(), "rule_matrix self-test: ok");
}

#[test]
fn the_config_rule_matrix_is_the_generators_output() {
    let write = std::env::var(WRITE_ENV).as_deref() == Ok("1");
    let args: &[&str] = if write { &["--write"] } else { &[] };
    let (ok, text) = rule_matrix(args, &rules().to_string());
    assert!(ok, "{text}");
    let counts: serde_json::Value =
        serde_json::from_str(text.trim()).expect("the generator prints one JSON object");
    assert_eq!(counts["rows"], ConfigRule::ALL.len(), "{counts}");
    assert_eq!(counts["cells"], 2 * ConfigRule::ALL.len(), "{counts}");
}

#[test]
fn every_config_rule_has_a_wrong_form_and_a_legit_form() {
    let empty: Vec<&str> = ConfigRule::ALL
        .iter()
        .filter(|r| {
            let forms: rivet::config::rule::RuleForms = r.forms();
            forms.wrong.is_empty() || forms.legit.is_empty()
        })
        .map(|r| r.id())
        .collect();
    assert_eq!(
        empty,
        Vec::<&str>::new(),
        "rules with no wrong or no legit form"
    );
}

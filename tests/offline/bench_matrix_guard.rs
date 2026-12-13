//! Drift guard for `docs/bench/matrix.yaml`: every engine it names resolves to a `SourceType`, and every repository file it points to exists.

use std::collections::BTreeSet;

use regex::Regex;
use rivet::config::SourceType;
use serde_yaml_ng::Value;

/// The guarded file, repo-relative.
const BENCH_MATRIX: &str = "docs/bench/matrix.yaml";

/// The `harm_metrics` key that holds the axes every engine shares, not an engine.
const SHARED_HARM_KEY: &str = "universal";

/// The engine the product reads for an engine spelling, through the product's own scheme parser.
fn engine_of(name: &str) -> Option<SourceType> {
    SourceType::from_url_scheme(&format!("{name}://")).filter(|e| SourceType::ALL.contains(e))
}

/// The string at `key` of `v`, or an empty string.
fn text_at<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

/// The rows of the sequence at `path` under `v`, or none.
fn rows<'a>(v: &'a Value, path: &[&str]) -> Vec<&'a Value> {
    let mut at = Some(v);
    for key in path {
        at = at.and_then(|x| x.get(*key));
    }
    at.and_then(Value::as_sequence)
        .map(|s| s.iter().collect())
        .unwrap_or_default()
}

/// Every engine spelling the matrix names, as (where, spelling).
fn engine_spellings(v: &Value) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (i, db) in rows(v, &["databases"]).into_iter().enumerate() {
        out.push((
            format!("databases[{i}].engine"),
            text_at(db, "engine").to_string(),
        ));
    }
    if let Some(m) = v.get("harm_metrics").and_then(Value::as_mapping) {
        for k in m.keys().filter_map(Value::as_str) {
            if k != SHARED_HARM_KEY {
                out.push(("harm_metrics key".to_string(), k.to_string()));
            }
        }
    }
    for (i, sc) in rows(v, &["smoke", "scenarios"]).into_iter().enumerate() {
        out.push((
            format!("smoke.scenarios[{i}].database"),
            text_at(sc, "database").to_string(),
        ));
    }
    out
}

/// Problems with the engines the matrix names: a spelling no `SourceType` reads, a scheme for another engine, a scenario on an undeclared database.
fn engine_problems(v: &Value) -> Vec<String> {
    let mut problems = Vec::new();
    for (at, name) in engine_spellings(v) {
        if engine_of(&name).is_none() {
            problems.push(format!("{at} '{name}' names no SourceType"));
        }
    }
    for (i, db) in rows(v, &["databases"]).into_iter().enumerate() {
        let (name, scheme) = (text_at(db, "engine"), text_at(db, "scheme"));
        let by_scheme = SourceType::from_url_scheme(scheme);
        if by_scheme.is_none() || by_scheme != engine_of(name) {
            problems.push(format!(
                "databases[{i}].scheme '{scheme}' does not read as engine '{name}'"
            ));
        }
    }
    let declared: BTreeSet<&str> = rows(v, &["databases"])
        .into_iter()
        .map(|db| text_at(db, "engine"))
        .collect();
    for (i, sc) in rows(v, &["smoke", "scenarios"]).into_iter().enumerate() {
        let db = text_at(sc, "database");
        if !declared.contains(db) {
            problems.push(format!(
                "smoke.scenarios[{i}].database '{db}' is not a `databases:` engine"
            ));
        }
    }
    problems
}

/// Every repository path the matrix text points to (a `dev/`, `seeds/`, `docs/` path or a `dev.` module), as repo-relative paths.
fn references(text: &str) -> BTreeSet<String> {
    let path = Regex::new(r"\b(?:dev|seeds|docs|scripts|tests|src)/[\w./-]*").unwrap();
    let module = Regex::new(r"\bdev(?:\.\w+)+").unwrap();
    let mut out: BTreeSet<String> = path
        .find_iter(text)
        .map(|m| m.as_str().trim_end_matches(['.', '/']).to_string())
        .collect();
    out.extend(
        module
            .find_iter(text)
            .map(|m| format!("{}.py", m.as_str().replace('.', "/"))),
    );
    out
}

/// The references of `text` that are not a file or directory under `root`.
fn missing_references(root: &std::path::Path, text: &str) -> Vec<String> {
    references(text)
        .into_iter()
        .filter(|r| !root.join(r).exists())
        .collect()
}

#[test]
fn every_engine_the_bench_matrix_names_is_a_source_type() {
    let text = super::nonvacuity::subject_text(BENCH_MATRIX);
    let v: Value = serde_yaml_ng::from_str(&text).unwrap();
    let names = engine_spellings(&v);
    super::nonvacuity::require_enumerated(
        names.len(),
        8,
        &format!("engine spellings in {BENCH_MATRIX}"),
        "`databases:`, `harm_metrics:` or `smoke.scenarios:` moved",
    );
    assert_eq!(engine_problems(&v), Vec::<String>::new(), "{BENCH_MATRIX}");
}

#[test]
fn every_file_the_bench_matrix_points_to_exists() {
    let text = super::nonvacuity::subject_text(BENCH_MATRIX);
    let root = super::nonvacuity::repo_root();
    super::nonvacuity::require_enumerated(
        references(&text).len(),
        3,
        &format!("file references in {BENCH_MATRIX}"),
        "the seed tool or the harness reference moved",
    );
    assert_eq!(
        missing_references(&root, &text),
        Vec::<String>::new(),
        "{BENCH_MATRIX} points to files that are gone"
    );
}

#[test]
fn a_misspelled_engine_or_a_scheme_for_another_engine_is_a_problem() {
    let v: Value = serde_yaml_ng::from_str(
        "databases:\n  - { engine: postgress, scheme: \"postgresql://\" }\n  - { engine: mysql, scheme: \"sqlserver://\" }\n\
         harm_metrics:\n  universal: []\n  mongodb: []\n\
         smoke:\n  scenarios:\n    - { database: mongodb }\n",
    )
    .unwrap();
    assert_eq!(
        engine_problems(&v),
        vec![
            "databases[0].engine 'postgress' names no SourceType",
            "databases[0].scheme 'postgresql://' does not read as engine 'postgress'",
            "databases[1].scheme 'sqlserver://' does not read as engine 'mysql'",
            "smoke.scenarios[0].database 'mongodb' is not a `databases:` engine",
        ]
    );
}

#[test]
fn a_path_and_a_dotted_module_are_references_and_a_gone_one_is_missing() {
    let text = "seed: python3 -m dev.pytools.seed_fixture\n# see seeds/fixture/<engine>.sql and dev/bench/gone.py.\n";
    assert_eq!(
        references(text).into_iter().collect::<Vec<_>>(),
        vec![
            "dev/bench/gone.py",
            "dev/pytools/seed_fixture.py",
            "seeds/fixture"
        ]
    );
    assert_eq!(
        missing_references(&super::nonvacuity::repo_root(), text),
        vec!["dev/bench/gone.py"]
    );
}

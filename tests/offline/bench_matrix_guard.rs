//! Drift guard for `docs/bench/matrix.yaml`: every engine it names resolves to a `SourceType`, every `harm_metrics` key is one `dev/bench/smoke.py` reads, every `seed:` size is a flag of the seed tool, and every repository file it points to exists.

use std::collections::BTreeSet;

use regex::Regex;
use rivet::config::SourceType;
use serde_yaml_ng::Value;

/// The guarded file, repo-relative.
const BENCH_MATRIX: &str = "docs/bench/matrix.yaml";

/// The harness that reads `harm_metrics`, repo-relative.
const SMOKE: &str = "dev/bench/smoke.py";

/// The `harm_metrics` key that holds the axes every engine shares, not an engine.
const SHARED_HARM_KEY: &str = "universal";

/// The keys of `seed:` that are not a flag of the seed tool: the command, its sizes and the Mongo collections.
const SEED_KEYS: [&str; 3] = ["tool", "sizes", "mongo"];

/// The engine the product reads for an engine spelling, through the product's own scheme parser.
fn engine_of(name: &str) -> Option<SourceType> {
    SourceType::from_url_scheme(&format!("{name}://"))
}

/// The `--engine` choices of the harness, as `smoke.py --list-engines` prints them.
fn smoke_engines() -> BTreeSet<String> {
    let out = std::process::Command::new("python3")
        .args([SMOKE, "--list-engines"])
        .current_dir(super::nonvacuity::repo_root())
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "python3 {SMOKE} --list-engines exited {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    listed(&String::from_utf8_lossy(&out.stdout))
}

/// The non-blank lines of a listing.
fn listed(text: &str) -> BTreeSet<String> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect()
}

/// The `harm_metrics` keys the harness cannot read: neither the shared key nor one of its `--engine` choices.
fn unread_harm_keys(v: &Value, engines: &BTreeSet<String>) -> Vec<String> {
    v.get("harm_metrics")
        .and_then(Value::as_mapping)
        .map(|m| {
            m.keys()
                .filter_map(Value::as_str)
                .filter(|k| *k != SHARED_HARM_KEY && !engines.contains(*k))
                .map(|k| {
                    format!(
                        "harm_metrics key '{k}' is no {SMOKE} --engine ({}): its rows are never read",
                        engines.iter().cloned().collect::<Vec<_>>().join(", ")
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The long flags a `python3 -m <module> ...` command takes, as its `--help` prints them.
fn tool_flags(command: &str) -> BTreeSet<String> {
    let module = Regex::new(r"-m\s+([\w.]+)")
        .unwrap()
        .captures(command)
        .map(|c| c[1].to_string())
        .unwrap_or_else(|| panic!("`{command}` runs no `python3 -m <module>`"));
    let out = std::process::Command::new("python3")
        .args(["-m", &module, "--help"])
        .current_dir(super::nonvacuity::repo_root())
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "python3 -m {module} --help exited {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    Regex::new(r"--([a-z][a-z0-9-]*)")
        .unwrap()
        .captures_iter(&String::from_utf8_lossy(&out.stdout))
        .map(|c| c[1].to_string())
        .collect()
}

/// The `seed:` entries the seed tool cannot take: no sizes, a size with no `--<size>` flag, a key that is neither a flag nor in `SEED_KEYS`.
fn seed_problems(v: &Value, flags: &BTreeSet<String>) -> Vec<String> {
    let seed = v.get("seed").and_then(Value::as_mapping);
    let sizes = seed
        .and_then(|s| s.get("sizes"))
        .and_then(Value::as_mapping)
        .filter(|m| !m.is_empty());
    let Some(sizes) = sizes else {
        return vec!["seed.sizes is missing or empty: no size reaches the seed tool".to_string()];
    };
    let unread = |at: &str, key: &str| {
        format!(
            "{at} '{key}' is no --{} flag of the seed tool: it never reaches the seed",
            key.replace('_', "-")
        )
    };
    let mut problems: Vec<String> = seed
        .into_iter()
        .flat_map(|s| s.keys())
        .filter_map(Value::as_str)
        .filter(|k| !SEED_KEYS.contains(k) && !flags.contains(&k.replace('_', "-")))
        .map(|k| unread("seed key", k))
        .collect();
    problems.extend(
        sizes
            .keys()
            .filter_map(Value::as_str)
            .filter(|k| !flags.contains(&k.replace('_', "-")))
            .map(|k| unread("seed.sizes key", k)),
    );
    problems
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
        6,
        &format!("engine spellings in {BENCH_MATRIX}"),
        "`databases:` or `smoke.scenarios:` moved",
    );
    assert_eq!(engine_problems(&v), Vec::<String>::new(), "{BENCH_MATRIX}");
}

#[test]
fn every_harm_metrics_key_is_an_engine_the_harness_reads() {
    let v: Value = serde_yaml_ng::from_str(&super::nonvacuity::subject_text(BENCH_MATRIX)).unwrap();
    let engines = smoke_engines();
    super::nonvacuity::require_enumerated(
        engines.len(),
        4,
        &format!("--engine choices in {SMOKE}"),
        "`--list-engines` moved",
    );
    assert_eq!(
        unread_harm_keys(&v, &engines),
        Vec::<String>::new(),
        "{BENCH_MATRIX}"
    );
}

#[test]
fn a_harm_key_the_harness_does_not_choose_is_unread() {
    let engines = listed("postgres\nmssql\n\nmongo\n");
    assert_eq!(engines.len(), 3, "{engines:?}");
    assert!(engines.contains("mssql") && !engines.contains("sqlserver"));
    let v: Value = serde_yaml_ng::from_str(
        "harm_metrics:\n  universal: []\n  postgres: []\n  mssql: []\n  sqlserver: []\n  mongodb: []\n",
    )
    .unwrap();
    assert_eq!(
        unread_harm_keys(&v, &engines),
        vec![
            "harm_metrics key 'sqlserver' is no dev/bench/smoke.py --engine (mongo, mssql, postgres): its rows are never read",
            "harm_metrics key 'mongodb' is no dev/bench/smoke.py --engine (mongo, mssql, postgres): its rows are never read",
        ]
    );
}

#[test]
fn every_seed_size_is_a_flag_the_seed_tool_takes() {
    let v: Value = serde_yaml_ng::from_str(&super::nonvacuity::subject_text(BENCH_MATRIX)).unwrap();
    let tool = v
        .get("seed")
        .map(|s| text_at(s, "tool"))
        .unwrap_or_default();
    assert_eq!(
        seed_problems(&v, &tool_flags(tool)),
        Vec::<String>::new(),
        "{BENCH_MATRIX}"
    );
}

#[test]
fn a_seed_size_or_key_the_tool_does_not_take_is_a_problem() {
    let flags = tool_flags("python3 -m dev.pytools.seed_fixture --yes --");
    assert!(
        flags.contains("orders-per-user") && flags.contains("tier"),
        "{flags:?}"
    );
    let v: Value = serde_yaml_ng::from_str(
        "seed:\n  tool: x\n  profile: fast\n  tier: release\n  mongo: {}\n  sizes:\n    users: 1\n    orders_per_user: 2\n    coalesce_null_ratio: 0.35\n",
    )
    .unwrap();
    assert_eq!(
        seed_problems(&v, &flags),
        vec![
            "seed key 'profile' is no --profile flag of the seed tool: it never reaches the seed",
            "seed.sizes key 'coalesce_null_ratio' is no --coalesce-null-ratio flag of the seed tool: it never reaches the seed",
        ]
    );
    let bare: Value = serde_yaml_ng::from_str("seed:\n  tool: x\n  sizes: {}\n").unwrap();
    assert_eq!(
        seed_problems(&bare, &flags),
        vec!["seed.sizes is missing or empty: no size reaches the seed tool"]
    );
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

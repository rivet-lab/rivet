//! No matrix, seed or known-red prose names a symbol that no longer exists in the repository.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use regex::Regex;
use serde_yaml_ng::Value;

const KNOWN_RED: &str = "dev/release_oracle/known_red.py";
const SEEDS: &str = "dev/seeded/seeds.yaml";

/// Names of server catalog objects and OS limits that prose cites; none is a rivet symbol.
const NOT_RIVET_SYMBOLS: &[&str] = &[
    "ALL_TAB_COLS",
    "SYS_GUID",
    "expire_logs_days",
    "RLIMIT_AS",
    "RLIMIT_DATA",
    "RLIMIT_RSS",
];

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn identifier() -> Regex {
    Regex::new(r"[A-Za-z_][A-Za-z0-9_]*").expect("identifier pattern")
}

fn symbol_like() -> Regex {
    Regex::new(
        r"(?:^|[^\w./-])([a-z][a-z0-9]*(?:_[a-z0-9]+)+|[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+)(?:$|[^\w-])",
    )
    .expect("symbol pattern")
}

fn qualified() -> Regex {
    Regex::new(r"(src/[\w/]+\.rs)::(\w+)").expect("qualified pattern")
}

fn visit(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.')
            || name == "target"
            || name == "node_modules"
            || name == "__pycache__"
        {
            continue;
        }
        if path.is_dir() {
            visit(&path, out);
        } else {
            out.push(path);
        }
    }
}

/// Every identifier in the code, tests and tooling of the repository except the scanned files themselves.
fn known_symbols(scanned: &BTreeSet<String>) -> BTreeSet<String> {
    let base = root();
    let mut files = Vec::new();
    for dir in ["src", "tests", "dev", ".github"] {
        visit(&base.join(dir), &mut files);
    }
    files.push(base.join("Cargo.toml"));
    files.push(base.join("Makefile"));
    let ident = identifier();
    let mut known = BTreeSet::new();
    for file in files {
        let rel = file
            .strip_prefix(&base)
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default();
        if scanned.contains(&rel) {
            continue;
        }
        if let Ok(text) = std::fs::read_to_string(&file) {
            known.extend(ident.find_iter(&text).map(|m| m.as_str().to_string()));
        }
    }
    known
}

/// Every string leaf of a YAML document.
fn leaves<'a>(value: &'a Value, out: &mut Vec<(&'a str, bool)>, prose: bool) {
    match value {
        Value::String(s) => out.push((s, prose)),
        Value::Sequence(items) => items.iter().for_each(|v| leaves(v, out, prose)),
        Value::Mapping(map) => {
            for (k, v) in map {
                let is_prose = k.as_str().is_some_and(|k| k == "na" || k == "gap");
                leaves(k, out, false);
                leaves(v, out, prose || is_prose);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Tagged(_) => {}
    }
}

/// `(prose texts, names defined by the document itself)` of one YAML file.
fn yaml_texts(text: &str) -> (Vec<String>, BTreeSet<String>) {
    let doc: Value = serde_yaml_ng::from_str(text).expect("the document parses");
    let mut all = Vec::new();
    leaves(&doc, &mut all, false);
    let ident = identifier();
    let mut prose = Vec::new();
    let mut own = BTreeSet::new();
    for (s, is_prose) in all {
        if is_prose {
            prose.push(s.to_string());
        } else {
            own.extend(ident.find_iter(s).map(|m| m.as_str().to_string()));
        }
    }
    (prose, own)
}

/// `(prose, names the file defines)` of a Python file: its long quoted strings, and every identifier outside them.
fn python_texts(text: &str) -> (Vec<String>, BTreeSet<String>) {
    let quoted = Regex::new(r#""([^"\n]{40,})""#).expect("quoted pattern");
    let prose = quoted
        .captures_iter(text)
        .map(|c| c[1].to_string())
        .collect();
    let code = quoted.replace_all(text, "");
    let own = identifier()
        .find_iter(&code)
        .map(|m| m.as_str().to_string())
        .collect();
    (prose, own)
}

/// Names a text uses that nothing defines, and qualified `src/..::name` references that do not resolve.
fn stale_in(
    file: &str,
    texts: &[String],
    known: &BTreeSet<String>,
    own: &BTreeSet<String>,
    read_src: &dyn Fn(&str) -> Option<String>,
) -> Vec<String> {
    let mut bad = Vec::new();
    let sym = symbol_like();
    let qual = qualified();
    for text in texts {
        for c in qual.captures_iter(text) {
            let resolves = read_src(&c[1]).is_some_and(|body| body.contains(&c[2]));
            if !resolves {
                bad.push(format!(
                    "{file}: `{}::{}` names nothing in src",
                    &c[1], &c[2]
                ));
            }
        }
        for c in sym.captures_iter(text) {
            let name = &c[1];
            let family = format!("{name}_");
            let defined = known.contains(name)
                || own.contains(name)
                || NOT_RIVET_SYMBOLS.contains(&name)
                || known
                    .iter()
                    .chain(own.iter())
                    .any(|k| k.starts_with(&family));
            if !defined {
                bad.push(format!(
                    "{file}: `{name}` is defined nowhere in src, tests or dev"
                ));
            }
        }
    }
    bad.sort();
    bad.dedup();
    bad
}

fn scanned_files() -> Vec<String> {
    let mut files = Vec::new();
    visit(&root().join("docs"), &mut files);
    let mut rel: Vec<String> = files
        .iter()
        .filter_map(|f| f.strip_prefix(root()).ok())
        .map(|p| p.to_string_lossy().into_owned())
        .filter(|p| p.starts_with("docs/") && p.ends_with("-matrix.yaml"))
        .collect();
    rel.push(SEEDS.to_string());
    rel.push(KNOWN_RED.to_string());
    rel.sort();
    rel
}

fn read_src(rel: &str) -> Option<String> {
    std::fs::read_to_string(root().join(rel)).ok()
}

#[test]
fn no_matrix_seed_or_known_red_prose_names_a_symbol_that_no_longer_exists() {
    let files = scanned_files();
    let scanned: BTreeSet<String> = files.iter().cloned().collect();
    let known = known_symbols(&scanned);
    let mut parsed = Vec::new();
    let mut own = BTreeSet::new();
    for rel in &files {
        let text =
            std::fs::read_to_string(root().join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        let (prose, defined) = if rel.ends_with(".py") {
            python_texts(&text)
        } else {
            yaml_texts(&text)
        };
        own.extend(defined);
        parsed.push((rel, prose));
    }
    let mut bad = Vec::new();
    for (rel, prose) in parsed {
        bad.extend(stale_in(rel, &prose, &known, &own, &read_src));
    }
    assert_eq!(bad, Vec::<String>::new());
}

#[test]
fn a_name_that_nothing_defines_is_stale() {
    let known: BTreeSet<String> = ["live_name".to_string()].into();
    let own = BTreeSet::new();
    let texts = vec!["`live_name` is fine, `gone_name` is not, gone_name_again too".to_string()];
    let bad = stale_in("m.yaml", &texts, &known, &own, &|_| None);
    assert_eq!(
        bad,
        vec![
            "m.yaml: `gone_name_again` is defined nowhere in src, tests or dev".to_string(),
            "m.yaml: `gone_name` is defined nowhere in src, tests or dev".to_string(),
        ]
    );
}

#[test]
fn a_qualified_reference_must_resolve_to_a_name_in_the_file() {
    let known = BTreeSet::new();
    let own = BTreeSet::new();
    let texts = vec![
        "see src/config/capability.rs::refusal and src/config/capability.rs::cdc_refusal_into"
            .to_string(),
    ];
    let body = "fn refusal() {}".to_string();
    let bad = stale_in("m.yaml", &texts, &known, &own, &|_| Some(body.clone()));
    assert_eq!(
        bad,
        vec![
            "m.yaml: `cdc_refusal_into` is defined nowhere in src, tests or dev".to_string(),
            "m.yaml: `src/config/capability.rs::cdc_refusal_into` names nothing in src".to_string(),
        ]
    );
}

#[test]
fn a_family_prefix_of_a_defined_name_is_defined() {
    let known: BTreeSet<String> =
        ["keyset_incremental_repointed_at_another_table".to_string()].into();
    let bad = stale_in(
        "m.yaml",
        &["the keyset_incremental_repointed row".to_string()],
        &known,
        &BTreeSet::new(),
        &|_| None,
    );
    assert_eq!(bad, Vec::<String>::new());
}

//! No matrix, seed or known-red text names a symbol that no longer exists in the repository.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use regex::Regex;
use serde_yaml_ng::Value;

const KNOWN_RED: &str = "dev/release_oracle/known_red.py";
const SEEDS: &str = "dev/seeded/seeds.yaml";
const THIS_FILE: &str = "tests/offline/doc_symbol_guard.rs";

/// Keys whose text is the dated record of something that happened, which may name what no longer exists.
const RECORD_KEYS: &[&str] = &["history"];

/// Names of server catalog objects and OS limits that prose cites; none is a rivet symbol.
const NOT_RIVET_SYMBOLS: &[&str] = &[
    "ALL_TAB_COLS",
    "SYS_GUID",
    "expire_logs_days",
    "RLIMIT_AS",
    "RLIMIT_DATA",
    "RLIMIT_RSS",
    "append_unescaped",
    "fn_cdc_get_all_changes",
    "lock_not_available",
    "created_tmp_disk_tables",
    "database_guid",
    "docs_scanned",
    "handler_read_rnd_next",
    "innodb_rows_read",
    "PARSE_IP",
    "PARSE_XML",
    "TIME_FORMAT",
    "TO_BINARY",
    "time_based",
];

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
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

fn is_symbol(run: &str) -> bool {
    let mut parts = run.split('_');
    let Some(head) = parts.next() else {
        return false;
    };
    let rest: Vec<&str> = parts.collect();
    let lower = |s: &str, first: bool| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            && (!first || s.starts_with(|c: char| c.is_ascii_lowercase()))
    };
    let upper = |s: &str, first: bool| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            && (!first || s.starts_with(|c: char| c.is_ascii_uppercase()))
    };
    !rest.is_empty()
        && ((lower(head, true) && rest.iter().all(|p| lower(p, false)))
            || (upper(head, true) && rest.iter().all(|p| upper(p, false))))
}

/// The names a text claims as code: a snake_case or SCREAMING_CASE name that is the whole of a backtick span, with or without call parentheses.
fn symbols_claimed(text: &str) -> BTreeSet<String> {
    CODE_SPAN
        .captures_iter(text)
        .map(|c| c[1].to_string())
        .filter(|name| is_symbol(name))
        .collect()
}

/// The text a Python file states in words: its comments and every string literal, whatever the quote and length.
fn python_prose(text: &str) -> String {
    let split = python_split(text);
    format!("{}\n{}", split.comments, split.strings)
}

/// A Python file split into its comments, its string literals and the code between them.
struct PythonSplit {
    comments: String,
    strings: String,
    code: String,
}

fn python_split(text: &str) -> PythonSplit {
    let chars: Vec<char> = text.chars().collect();
    let mut split = PythonSplit {
        comments: String::new(),
        strings: String::new(),
        code: String::new(),
    };
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '#' => {
                while i < chars.len() && chars[i] != '\n' {
                    split.comments.push(chars[i]);
                    i += 1;
                }
                split.comments.push('\n');
            }
            quote @ ('"' | '\'') => {
                let triple = chars.get(i + 1) == Some(&quote) && chars.get(i + 2) == Some(&quote);
                i += if triple { 3 } else { 1 };
                while i < chars.len() {
                    if chars[i] == '\\' {
                        i += 2;
                        continue;
                    }
                    let closes = if triple {
                        chars[i] == quote
                            && chars.get(i + 1) == Some(&quote)
                            && chars.get(i + 2) == Some(&quote)
                    } else {
                        chars[i] == quote || chars[i] == '\n'
                    };
                    if closes {
                        i += if triple { 3 } else { 1 };
                        break;
                    }
                    split.strings.push(chars[i]);
                    i += 1;
                }
                split.strings.push('\n');
                split.code.push(' ');
            }
            c => {
                split.code.push(c);
                i += 1;
            }
        }
    }
    split
}

/// Every string leaf of a YAML document and every mapping key.
fn leaves(value: &Value, leaf: &mut Vec<String>, keys: &mut Vec<String>) {
    match value {
        Value::String(s) => leaf.push(s.clone()),
        Value::Sequence(items) => items.iter().for_each(|v| leaves(v, leaf, keys)),
        Value::Mapping(map) => {
            for (k, v) in map {
                if let Some(k) = k.as_str() {
                    keys.push(k.to_string());
                    if RECORD_KEYS.contains(&k) {
                        continue;
                    }
                }
                leaves(v, leaf, keys);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Tagged(_) => {}
    }
}

/// The comment a YAML line ends in: what follows a `#` that starts the line or follows a space outside any quote.
fn yaml_comment(line: &str) -> Option<&str> {
    let mut quote: Option<char> = None;
    let mut prev = ' ';
    let mut escaped = false;
    for (at, c) in line.char_indices() {
        match quote {
            Some(q) => {
                if escaped {
                    escaped = false;
                } else if c == '\\' && q == '"' {
                    escaped = true;
                } else if c == q {
                    quote = None;
                }
            }
            None if (c == '"' || c == '\'') && !prev.is_alphanumeric() => quote = Some(c),
            None if c == '#' && prev.is_whitespace() => return line.get(at + 1..),
            None => {}
        }
        prev = c;
    }
    None
}

/// `(prose, ids)` of a YAML document: the prose is every leaf of more than one word and every comment; the ids are the keys and the leaves of one bare word, which the document assigns to its own rows.
fn yaml_parts(text: &str) -> (String, BTreeSet<String>) {
    let doc: Value = serde_yaml_ng::from_str(text).expect("the document parses");
    let (mut leaf, mut keys) = (Vec::new(), Vec::new());
    leaves(&doc, &mut leaf, &mut keys);
    let (words, bare): (Vec<String>, Vec<String>) = leaf
        .into_iter()
        .partition(|s| s.trim().contains(char::is_whitespace));
    let mut prose = words;
    prose.extend(text.lines().filter_map(yaml_comment).map(str::to_string));
    (prose.join("\n"), bare.into_iter().chain(keys).collect())
}

/// A Rust source without its comments: line, block and doc comments are dropped, string contents are kept.
fn without_rust_comments(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        match (chars[i], chars.get(i + 1)) {
            ('/', Some('/')) => {
                while i < chars.len() && chars[i] != '\n' {
                    i += 1;
                }
            }
            ('/', Some('*')) => {
                i += 2;
                while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                    i += 1;
                }
                i += 2;
            }
            ('"', _) => {
                out.push('"');
                i += 1;
                while i < chars.len() && chars[i] != '"' {
                    if chars[i] == '\\' {
                        out.push(chars[i]);
                        i += 1;
                    }
                    if let Some(c) = chars.get(i) {
                        out.push(*c);
                    }
                    i += 1;
                }
                out.push('"');
                i += 1;
            }
            (c, _) => {
                out.push(c);
                i += 1;
            }
        }
    }
    out
}

/// A code or configuration file without its comments, strings kept: what the file says in its own language, not about it.
fn code_without_comments(rel: &str, text: &str) -> Option<String> {
    if rel.ends_with(".rs") {
        Some(without_rust_comments(text))
    } else if rel.ends_with(".py") {
        let split = python_split(text);
        Some(format!("{}\n{}", split.code, split.strings))
    } else if rel.ends_with(".yaml")
        || rel.ends_with(".yml")
        || rel.ends_with(".toml")
        || rel == "Makefile"
    {
        Some(
            text.lines()
                .map(|l| yaml_comment(l).map_or(l, |c| &l[..l.len() - c.len() - 1]))
                .collect::<Vec<_>>()
                .join("\n"),
        )
    } else {
        None
    }
}

const W: &str = "[A-Za-z0-9_]";

fn compile(patterns: &[String]) -> Vec<Regex> {
    patterns
        .iter()
        .map(|p| Regex::new(p).expect("definition pattern"))
        .collect()
}

static RUST_DEFINITIONS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    compile(&[
        format!(r"\b(?:fn|struct|enum|const|static|type|trait|mod|union)\s+(?:r#)?([A-Za-z_]{W}*)"),
        format!(r"\bmacro_rules!\s+([A-Za-z_]{W}*)"),
        format!(r"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?([A-Za-z_]{W}*)\s*:[^:]"),
        format!(r"\blet\s+(?:mut\s+)?([A-Za-z_]{W}*)"),
        format!(r"[(,]\s*(?:mut\s+)?([a-z_]{W}*)\s*:[^:]"),
        r#""([A-Za-z_][A-Za-z0-9_]*)""#.to_string(),
    ])
});

static PYTHON_DEFINITIONS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    compile(&[
        format!(r"(?m)^\s*(?:async\s+)?(?:def|class)\s+([A-Za-z_]{W}*)"),
        format!(r"(?m)^\s*([A-Za-z_]{W}*)\s*(?::[^=\n]+)?=[^=]"),
        format!(r"(?m)^\s*([A-Za-z_]{W}*)\s*,"),
        r#"["']([A-Za-z_][A-Za-z0-9_]*)["']"#.to_string(),
    ])
});

static PYTHON_PARAMETERS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(&format!(r"\bdef\s+{W}+\(([^)]*)\)")).expect("parameters"));

static DATA_DEFINITIONS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    compile(&[
        r"(?m)^[\s-]*([A-Za-z_][A-Za-z0-9_-]*)\s*[:=]".to_string(),
        format!(r"(?m)[:=-]\s+([A-Za-z_]{W}*)\s*$"),
        format!(
            r"(?im)\b(?:table|view|index|function|procedure|database|schema|type)\s+(?:if\s+not\s+exists\s+)?([A-Za-z_]{W}*)"
        ),
    ])
});

static CODE_SPAN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("`([A-Za-z0-9_]+)(?:\\(\\))?`").expect("code span pattern"));

static QUALIFIED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r"((?:crates/[A-Za-z0-9_-]+/src|src|tests|dev)/[A-Za-z0-9_/]+\.(?:rs|py))::({W}+)"
    ))
    .expect("qualified")
});

/// Names a file defines at a definition site: Rust items, fields and bindings; Python defs, classes and assignments; YAML and TOML keys; Makefile targets; SQL objects.
fn definitions(rel: &str, text: &str) -> BTreeSet<String> {
    let patterns: &[Regex] = if rel.ends_with(".rs") {
        &RUST_DEFINITIONS
    } else if rel.ends_with(".py") {
        &PYTHON_DEFINITIONS
    } else {
        &DATA_DEFINITIONS
    };
    let mut out = BTreeSet::new();
    for re in patterns {
        out.extend(re.captures_iter(text).map(|c| c[1].to_string()));
    }
    if rel.ends_with(".py") {
        for c in PYTHON_PARAMETERS.captures_iter(text) {
            out.extend(
                c[1].split(',')
                    .filter_map(|p| p.trim().split([':', '=']).next())
                    .map(|p| p.trim().trim_start_matches('*').to_string())
                    .filter(|p| !p.is_empty()),
            );
        }
    }
    out
}

/// Every name the repository defines, and the names each file defines.
struct Defined {
    all: BTreeSet<String>,
    per_file: BTreeMap<String, BTreeSet<String>>,
}

/// The identifiers of `text`: each maximal run of ASCII letters, digits and `_`, past its leading digits, when anything is left.
fn identifiers(text: &str) -> impl Iterator<Item = &str> {
    let bytes = text.as_bytes();
    let mut at = 0;
    std::iter::from_fn(move || {
        while at < bytes.len() {
            while at < bytes.len() && !(bytes[at].is_ascii_alphabetic() || bytes[at] == b'_') {
                at += 1;
            }
            let start = at;
            while at < bytes.len() && (bytes[at].is_ascii_alphanumeric() || bytes[at] == b'_') {
                at += 1;
            }
            if at > start {
                return text.get(start..at);
            }
        }
        None
    })
}

/// The names of `open` that `text` holds as an identifier.
fn named_in<'a>(text: &str, open: &HashSet<&'a str>) -> HashSet<&'a str> {
    let lengths: HashSet<usize> = open.iter().map(|n| n.len()).collect();
    identifiers(text)
        .filter(|id| lengths.contains(&id.len()))
        .filter_map(|id| open.get(id).copied())
        .collect()
}

/// The names of `claimed` the repository defines, and the names defined by each file `referenced` names; a file is read only while it can still settle a name.
fn defined_symbols(
    scanned: &BTreeSet<String>,
    claimed: &BTreeSet<String>,
    referenced: &BTreeSet<String>,
) -> Defined {
    let base = root();
    let mut files = Vec::new();
    for dir in ["src", "crates", "tests", "dev", ".github"] {
        visit(&base.join(dir), &mut files);
    }
    files.push(base.join("Cargo.toml"));
    files.push(base.join("Makefile"));
    let mut all = BTreeSet::new();
    let mut per_file = BTreeMap::new();
    for file in files {
        let rel = file
            .strip_prefix(&base)
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default();
        if rel == THIS_FILE {
            continue;
        }
        if let Some(stem) = file.file_stem() {
            all.insert(stem.to_string_lossy().into_owned());
        }
        for part in rel.split('/') {
            all.insert(part.to_string());
        }
        if scanned.contains(&rel) && !rel.ends_with(".py") {
            continue;
        }
        let wants_defs = !scanned.contains(&rel) && referenced.contains(&rel);
        let open: HashSet<&str> = claimed
            .iter()
            .filter(|n| !all.contains(*n))
            .map(String::as_str)
            .collect();
        if open.is_empty() && !wants_defs {
            continue;
        }
        let Some(text) = super::source_tree::text(&file) else {
            continue;
        };
        let named = named_in(text, &open);
        let joined = rel.ends_with(".rs") && text.contains("/*");
        let code = if scanned.contains(&rel) {
            Some(python_split(text).code)
        } else if !named.is_empty() || joined {
            code_without_comments(&rel, text)
        } else {
            None
        };
        if let Some(code) = code {
            all.extend(
                identifiers(&code)
                    .filter(|m| claimed.contains(*m))
                    .map(str::to_string),
            );
        }
        let unsettled = named.iter().any(|n| !all.contains(*n));
        if scanned.contains(&rel) || !(unsettled || wants_defs) {
            continue;
        }
        let defs = definitions(&rel, text);
        all.extend(defs.iter().filter(|d| claimed.contains(*d)).cloned());
        if wants_defs {
            per_file.insert(rel, defs);
        }
    }
    Defined { all, per_file }
}

/// Names a text uses that nothing defines, and qualified `path::name` references whose file does not define the name.
fn stale_in(
    file: &str,
    text: &str,
    all: &BTreeSet<String>,
    defined_in: &dyn Fn(&str) -> Option<BTreeSet<String>>,
) -> Vec<String> {
    let mut bad = Vec::new();
    for c in QUALIFIED.captures_iter(text) {
        let resolves = defined_in(&c[1]).is_some_and(|defs| defs.contains(&c[2]));
        if !resolves {
            bad.push(format!(
                "{file}: `{}::{}` names nothing in src",
                &c[1], &c[2]
            ));
        }
    }
    for name in symbols_claimed(text) {
        if !all.contains(&name) && !NOT_RIVET_SYMBOLS.contains(&name.as_str()) {
            bad.push(format!(
                "{file}: `{name}` is defined nowhere in src, tests or dev"
            ));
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

#[test]
fn no_matrix_seed_or_known_red_text_names_a_symbol_that_no_longer_exists() {
    let files = scanned_files();
    let scanned: BTreeSet<String> = files.iter().cloned().collect();
    let mut prose = Vec::new();
    let mut ids = BTreeSet::new();
    for rel in &files {
        let text =
            std::fs::read_to_string(root().join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        if rel.ends_with(".py") {
            prose.push(python_prose(&text));
        } else {
            let (words, own) = yaml_parts(&text);
            prose.push(words);
            ids.extend(own);
        }
    }
    let claimed: BTreeSet<String> = prose
        .iter()
        .flat_map(|p| symbols_claimed(p))
        .filter(|n| !ids.contains(n) && !NOT_RIVET_SYMBOLS.contains(&n.as_str()))
        .collect();
    let referenced: BTreeSet<String> = prose
        .iter()
        .flat_map(|p| QUALIFIED.captures_iter(p).map(|c| c[1].to_string()))
        .collect();
    let mut defined = defined_symbols(&scanned, &claimed, &referenced);
    defined.all.extend(ids);
    let in_file = |rel: &str| defined.per_file.get(rel).cloned();
    let mut bad = Vec::new();
    for (rel, text) in files.iter().zip(&prose) {
        bad.extend(stale_in(rel, text, &defined.all, &in_file));
    }
    assert_eq!(bad, Vec::<String>::new());
}

fn defined(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| (*n).to_string()).collect()
}

fn stale(text: &str, names: &[&str]) -> Vec<String> {
    stale_in("m.yaml", text, &defined(names), &|_| None)
}

#[test]
fn a_name_that_nothing_defines_is_stale() {
    assert_eq!(
        stale("`live_name` is fine, `gone_name` is not", &["live_name"]),
        vec!["m.yaml: `gone_name` is defined nowhere in src, tests or dev".to_string()]
    );
}

#[test]
fn a_stale_name_right_after_a_defined_one_is_still_read() {
    assert_eq!(
        stale("(`live_name` `gone_name` is unreachable", &["live_name"]),
        vec!["m.yaml: `gone_name` is defined nowhere in src, tests or dev".to_string()]
    );
}

#[test]
fn a_name_that_only_prefixes_a_defined_name_is_stale() {
    assert_eq!(
        stale(
            "the `keyset_incremental_repointed` row",
            &["keyset_incremental_repointed_at_another_table"]
        ),
        vec![
            "m.yaml: `keyset_incremental_repointed` is defined nowhere in src, tests or dev"
                .to_string()
        ]
    );
}

#[test]
fn a_comment_is_read_like_a_value() {
    assert_eq!(
        stale("key: v # `gone_name` was removed\n", &[]),
        vec!["m.yaml: `gone_name` is defined nowhere in src, tests or dev".to_string()]
    );
}

#[test]
fn a_path_or_a_file_name_is_not_a_symbol() {
    assert_eq!(
        stale(
            "see `docs/some_dir/x.md`, `known_red.py`, `a-b_c` and `x.field_name`",
            &[]
        ),
        Vec::<String>::new()
    );
}

#[test]
fn a_qualified_reference_must_resolve_to_a_definition_in_that_file() {
    let defs = defined(&["refusal"]);
    let bad = stale_in(
        "m.yaml",
        "see crates/rivet-config/src/config/capability.rs::refusal and crates/rivet-config/src/config/capability.rs::until_current",
        &defs,
        &|_| Some(defs.clone()),
    );
    assert_eq!(
        bad,
        vec!["m.yaml: `crates/rivet-config/src/config/capability.rs::until_current` names nothing in src".to_string(),]
    );
}

#[test]
fn a_name_that_a_file_only_mentions_inside_a_sentence_is_not_defined_there() {
    let defs = definitions(
        "src/x.rs",
        "fn live_name() { let _ = \"see mentioned_name here\"; }\n",
    );
    assert!(defs.contains("live_name"));
    assert!(!defs.contains("mentioned_name"));
    let coded = definitions(
        "src/x.rs",
        "fn f() -> &'static str { \"RIVET_SOME_CODE\" }\n",
    );
    assert!(coded.contains("RIVET_SOME_CODE"));
}

#[test]
fn a_python_comment_and_a_short_single_quoted_string_are_read() {
    let prose = python_prose("X = 1  # `gone_name` here\nY = '`old_name`'\nZ = \"`short_one`\"\n");
    let used = symbols_claimed(&prose);
    assert!(used.contains("gone_name") && used.contains("old_name") && used.contains("short_one"));
    assert!(symbols_claimed(&python_prose("some_code = other_code(x)\n")).is_empty());
}

#[test]
fn python_and_yaml_definitions_come_from_definition_sites() {
    let py = definitions(
        "dev/x.py",
        "def live_fn(arg_one, arg_two=1):\n    pass\nLIVE_CONST = 1\n",
    );
    assert!(py.contains("live_fn") && py.contains("LIVE_CONST") && py.contains("arg_one"));
    let yaml = definitions("dev/x.yaml", "live_key: 1\nlist:\n  - item_key: 2\n");
    assert!(yaml.contains("live_key") && yaml.contains("item_key"));
}

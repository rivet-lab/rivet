//! The source tree read once per test process: one walk per root and one read per file, shared by the whole-tree guards.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

/// Every file under `rel` (repo-relative) whose extension is `ext`, sorted by path, walked once per process.
pub fn files(rel: &str, ext: &str) -> &'static [PathBuf] {
    type Walks = HashMap<(String, String), &'static [PathBuf]>;
    static WALKS: OnceLock<Mutex<Walks>> = OnceLock::new();
    let mut walks = WALKS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    walks
        .entry((rel.to_string(), ext.to_string()))
        .or_insert_with(|| {
            let mut out = Vec::new();
            let mut stack = vec![crate::nonvacuity::repo_root().join(rel)];
            while let Some(dir) = stack.pop() {
                for p in std::fs::read_dir(&dir)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .map(|e| e.path())
                {
                    if p.is_dir() {
                        stack.push(p);
                    } else if p.extension().is_some_and(|x| x == ext) {
                        out.push(p);
                    }
                }
            }
            out.sort();
            Box::leak(out.into_boxed_slice())
        })
}

/// The text of the file at `path`, read once per process; `None` when it cannot be read as UTF-8.
pub fn text(path: &Path) -> Option<&'static str> {
    static TEXTS: OnceLock<Mutex<HashMap<PathBuf, Option<&'static str>>>> = OnceLock::new();
    let mut texts = TEXTS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *texts.entry(path.to_path_buf()).or_insert_with(|| {
        std::fs::read_to_string(path)
            .ok()
            .map(|t| &*Box::leak(t.into_boxed_str()))
    })
}

/// `text` with comments removed and the contents of string and char literals blanked, so braces and
/// macro names inside them count for nothing.
pub(crate) fn code_only(text: &str) -> String {
    let b = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'/' if b.get(i + 1) == Some(&b'/') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let mut depth = 0usize;
                while i < b.len() {
                    if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'r' if matches!(b.get(i + 1), Some(b'"' | b'#'))
                && !i
                    .checked_sub(1)
                    .is_some_and(|p| b[p].is_ascii_alphanumeric() || b[p] == b'_') =>
            {
                let mut j = i + 1;
                let mut hashes = 0;
                while b.get(j) == Some(&b'#') {
                    hashes += 1;
                    j += 1;
                }
                if b.get(j) != Some(&b'"') {
                    out.push('r');
                    i += 1;
                    continue;
                }
                j += 1;
                let close: Vec<u8> = std::iter::once(b'"')
                    .chain(std::iter::repeat_n(b'#', hashes))
                    .collect();
                while j < b.len() && !b[j..].starts_with(&close) {
                    j += 1;
                }
                out.push_str("\"\"");
                i = j + close.len();
            }
            b'"' => {
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                out.push_str("\"\"");
                i += 1;
            }
            b'\'' if b.get(i + 1) == Some(&b'\\') || b.get(i + 2) == Some(&b'\'') => {
                i += 1;
                while i < b.len() && b[i] != b'\'' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                out.push_str("' '");
                i += 1;
            }
            _ => {
                let len = text[i..].chars().next().map_or(1, char::len_utf8);
                out.push_str(&text[i..i + len]);
                i += len;
            }
        }
    }
    out
}

/// `text`'s product code: no comments, blank literals, and no item under a `TEST_GATES` gate (a `mod`, `fn` or `impl` with a body).
pub(crate) fn product_code(text: &str) -> String {
    let code = code_only(text);
    let mut out = String::new();
    let mut rest = code.as_str();
    while let Some((at, gate)) = TEST_GATES
        .iter()
        .filter_map(|g| rest.find(g).map(|at| (at, *g)))
        .min()
    {
        out.push_str(&rest[..at]);
        let after = &rest[at..];
        let head_end = after.find(['{', ';']).unwrap_or(after.len());
        if after[head_end..].starts_with('{') {
            let mut depth = 0usize;
            let mut end = after.len();
            for (i, c) in after[head_end..].char_indices() {
                match c {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            end = head_end + i + 1;
                            break;
                        }
                    }
                    _ => {}
                }
            }
            rest = &after[end..];
        } else {
            out.push_str(gate);
            rest = &after[gate.len()..];
        }
    }
    out.push_str(rest);
    out
}

/// Files a `#[cfg(test)] mod name;` or rivet-core `testkit` declaration makes test-only: `name.rs` or `name/` beside it.
fn test_only_paths(file: &Path, text: &str) -> Vec<PathBuf> {
    let dir = match file.file_stem().and_then(|s| s.to_str()) {
        Some("mod" | "lib" | "main") => file.parent().unwrap().to_path_buf(),
        Some(stem) => file.parent().unwrap().join(stem),
        None => return Vec::new(),
    };
    let mut out = Vec::new();
    let mut rest = text;
    let next_gate = |s: &str| TEST_GATES.iter().filter_map(|g| s.find(g)).min();
    while let Some(at) = next_gate(rest) {
        let Some(close) = rest[at..].find(']') else {
            break;
        };
        let after = &rest[at + close + 1..];
        let decl = after.trim_start();
        let decl = decl.strip_prefix("pub(crate) ").unwrap_or(decl);
        let decl = decl.strip_prefix("pub ").unwrap_or(decl);
        if let Some(name) = decl
            .strip_prefix("mod ")
            .and_then(|d| d.split_once(';'))
            .map(|(n, _)| n.trim())
            .filter(|n| n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        {
            out.push(dir.join(format!("{name}.rs")));
            out.push(dir.join(name));
        }
        rest = after;
    }
    out
}

/// The attribute openings that make the next `mod` test-only: `cfg(test)`, and the rivet-core `testkit` gate.
const TEST_GATES: [&str; 2] = ["#[cfg(test)]", "#[cfg(any(test, feature = "];

/// Every `.rs` file under `dir`, recursively.
fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).expect("read src").flatten() {
        let p = e.path();
        if p.is_dir() {
            rust_files(&p, out);
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
}

/// Every product file under the crate-relative `dir`, in path order, with its text as read; test-only modules are left out.
pub(crate) fn product_texts(dir: &str) -> Vec<(PathBuf, String)> {
    let mut files = Vec::new();
    rust_files(&Path::new(env!("CARGO_MANIFEST_DIR")).join(dir), &mut files);
    files.sort();
    let texts: Vec<(PathBuf, String)> = files
        .into_iter()
        .map(|f| {
            let t = std::fs::read_to_string(&f).unwrap();
            (f, t)
        })
        .collect();
    let test_only: Vec<PathBuf> = texts
        .iter()
        .flat_map(|(f, t)| test_only_paths(f, &code_only(t)))
        .collect();
    texts
        .into_iter()
        .filter(|(f, _)| !test_only.iter().any(|t| f.starts_with(t)))
        .collect()
}

/// Every product file under the crate-relative `dir`, in path order, with its product code; test-only modules are left out.
pub(crate) fn product_sources(dir: &str) -> Vec<(PathBuf, String)> {
    product_texts(dir)
        .into_iter()
        .map(|(f, t)| (f, product_code(&t)))
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::source_tree::{product_code, test_only_paths};
    use std::path::{Path, PathBuf};

    #[test]
    fn comments_and_literals_are_blanked_and_test_items_are_dropped() {
        let text = "fn f() { let s = \"x } {{\"; let c = '{'; let r = r#\"y }\"#; /* z */ a() } // b\n\
                    #[cfg(test)]\nmod t { fn g() { let s = \"}\"; h() } }\nfn k<'a>(x: &'a str) { m() }";
        let code = product_code(text);
        assert!(code.contains("a()") && code.contains("m()"));
        assert!(!code.contains("h()") && !code.contains('z') && !code.contains('b'));
    }

    #[test]
    fn a_test_gated_mod_declaration_names_its_files() {
        let file = Path::new("crates/rivet-config/src/config/mod.rs");
        let decl = "#[cfg(test)]\nmod tests;\n#[cfg(test)]\npub(crate) mod replay;\n#[cfg(test)]\nfn helper() {}";
        assert_eq!(
            test_only_paths(file, decl),
            [
                "crates/rivet-config/src/config/tests.rs",
                "crates/rivet-config/src/config/tests",
                "crates/rivet-config/src/config/replay.rs",
                "crates/rivet-config/src/config/replay"
            ]
            .map(PathBuf::from)
        );
    }
}

//! Module layering of `src/` and every `crates/*/src/`, read as one module tree: a top-level module references only the modules below it in `LAYERS`.
//! Today's upward references are `EXCEPTIONS`; that list only shrinks.
//! The pairs of modules that reference each other are `CYCLES`; that list only shrinks too.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Top-level modules of `src/` and every `crates/*/src/`, bottom layer first: (module, what the layer is for).
const LAYERS: &[(&str, &str)] = &[
    ("engine", "the engine identity every layer names"),
    ("error", "error type, exit codes and the bail macros"),
    ("test_hook", "fault-injection points the crash tests arm"),
    ("skip_log", "the one live-test skip recorder"),
    ("object_name", "the one minter of a test object name"),
    (
        "seeded",
        "feature-gated defect switches the seeded-recall harness arms",
    ),
    ("test_num", "integer to float conversions for tests"),
    (
        "test_budget",
        "wall-clock ceilings of unit tests, widened under coverage",
    ),
    (
        "host_env",
        "the seam every new env read goes through, overlaid by unit tests; existing reads are counted by the product-env-surface ratchet",
    ),
    (
        "test_arrow",
        "the one unsized coercion to an Arrow array ref",
    ),
    (
        "test_stub",
        "loopback stub listeners that end with the test thread that bound them",
    ),
    ("scalar", "source scalar text parsed into typed bounds"),
    ("resource", "process memory sampling and limits"),
    ("workers", "the bounded executor every pool runs on"),
    ("url_text", "pure readers of the text of a connection URL"),
    (
        "unreachable",
        "the verdict on a connect that never reached its host, read once for drivers and HTTP clients",
    ),
    ("redact", "the credential redaction chokepoint"),
    (
        "secret",
        "the credential type every formatting prints as REDACTED",
    ),
    ("tuning", "source tuning profiles and adaptive sizing"),
    ("types", "the internal type system and delivered text forms"),
    (
        "gcp_auth",
        "Google credentials and the access tokens minted from them",
    ),
    (
        "config",
        "the YAML config model, its validation and the dial every connection shares",
    ),
    ("enrich", "meta columns added to a batch"),
    ("quality", "quality rules and their streaming tracker"),
    ("journal", "the in-memory record of one run"),
    ("state", "the state store: cursors, checkpoints, ledgers"),
    (
        "connect",
        "the source side of the dial: pinned PostgreSQL reads",
    ),
    ("sql", "dialect SQL text sent to a source"),
    ("source", "source engines: batch extract and CDC"),
    (
        "engines",
        "the engine assembly: the one place a SourceType becomes its engine",
    ),
    ("format", "Parquet and CSV writers"),
    ("destination", "file destinations: local, S3, GCS, stdout"),
    ("manifest", "the public run manifest"),
    ("plan", "the resolved plan of a run and its artifacts"),
    ("preflight", "check and doctor diagnostics"),
    ("init", "config scaffolding from a live source"),
    ("load", "warehouse loaders and the load driver"),
    ("notify", "run notifications"),
    ("pipeline", "the coordinator that runs an export end to end"),
    ("cli", "the command-line surface and dispatch"),
    ("mcp", "the MCP server"),
    ("fuzz", "fuzz entry points"),
    (
        "lib",
        "the crate roots of rivet and the extracted crates and their re-export windows",
    ),
    ("main", "the rivet binary"),
    ("bin", "the side binaries: rivet-mcp, seed"),
];

/// Upward references measured 2026-10-10 on main 3994d3ca, as `from -> to::item`. Shrink-only.
const EXCEPTIONS: &[&str] = &[
    // ratchet-pin: module-layer-exceptions (review 2027-02-01) strings
    // 2026-12-12: error calls the `#[macro_use]` seeded macros and seeded.rs uses error (seeded.rs:39-40, :73); both move to rivet-core at step 1; closes when both seeded.rs uses are cut (ADR-0044)
    "error -> seeded::seeded",
    "error -> seeded::seeded_resolver_text_arm",
    "notify -> pipeline::RunSummary",
]; // ratchet-pin: end

/// Whether the two directions of a pair meet in product code or only through test code.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CycleKind {
    Code,
    TestOnly,
}

/// One pinned pair of top-level modules that reference each other, `a` sorted before `b`.
struct PinnedCycle {
    a: &'static str,
    b: &'static str,
    kind: CycleKind,
    reason: &'static str,
}

/// Module pairs that reference each other, measured 2026-12-12 on main 8394e6c8 (ADR-0044). Shrink-only.
const CYCLES: &[PinnedCycle] = &[
    // ratchet-pin: module-cycles (review 2027-02-01) strings
    PinnedCycle {
        a: "error",
        b: "seeded",
        kind: CycleKind::Code,
        reason: "2026-12-12: error calls the seeded! macros from crates/rivet-core/src/error.rs and crates/rivet-core/src/error/retry.rs and seeded.rs uses codes::SOURCE_VALUE_UNREPRESENTABLE (seeded.rs:39-40) and error::names_unresolved_host (seeded.rs:73); both modules move to rivet-core at step 1 so the pair does not block the extraction; closes when both seeded.rs uses are cut (ADR-0044)",
    },
    PinnedCycle {
        a: "notify",
        b: "pipeline",
        kind: CycleKind::Code,
        reason: "2026-12-12: notify -> pipeline::RunSummary, listed in EXCEPTIONS; closed when the item moves below its caller",
    },
    PinnedCycle {
        a: "redact",
        b: "secret",
        kind: CycleKind::TestOnly,
        reason: "2026-12-12: test code only: redact -> secret in crates/rivet-core/src/redact.rs; closed when the test stops naming the module",
    },
]; // ratchet-pin: end

/// References from a `rivet-core` module to a module outside it, code or test, still open, as (`from -> to`, dated reason). Shrink-only.
const CORE_OPEN: &[(&str, &str)] = &[
    // ratchet-pin: core-open-edges (review 2027-02-01) strings
]; // ratchet-pin: end

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Tok {
    Ident(String),
    Raw(String),
    Sep,
    Punct(char),
    Lit(String),
}

pub(crate) type Toks = Vec<(Tok, usize)>;

/// The index after the char literal opening at `c[i]`, or None when it is a lifetime.
fn char_literal_end(c: &[char], i: usize) -> Option<usize> {
    if c.get(i + 1) == Some(&'\\') {
        let close = c.get(i + 3..)?.iter().position(|x| *x == '\'')?;
        Some(i + 4 + close)
    } else {
        (c.get(i + 2) == Some(&'\'')).then_some(i + 3)
    }
}

/// Consumes a string body starting at `i`, closed by `"` plus `hashes` `#`; returns the index after it.
fn string_body(
    c: &[char],
    mut i: usize,
    hashes: usize,
    raw: bool,
    line: &mut usize,
    out: &mut Toks,
) -> usize {
    let (start, at) = (i, *line);
    let closes = |k: usize| c[k] == '"' && (1..=hashes).all(|h| c.get(k + h) == Some(&'#'));
    while i < c.len() && !closes(i) {
        if !raw && c[i] == '\\' {
            i += 1;
        }
        *line += usize::from(c.get(i) == Some(&'\n'));
        i += 1;
    }
    let body: String = c[start..i.min(c.len())].iter().collect();
    out.push((Tok::Lit(format!("\"{body}\"")), at));
    i + 1 + hashes
}

/// Rust source as tokens with 1-based lines: comments dropped, string literals kept whole as one token; `r#name` reads as the plain word.
pub(crate) fn lex(text: &str) -> Toks {
    lex_with(text, false)
}

/// Like `lex`, but `r#name` is a `Tok::Raw`, which is a name and never a keyword.
pub(crate) fn lex_for_modules(text: &str) -> Toks {
    lex_with(text, true)
}

/// `lex`, with `r#name` kept as a `Tok::Raw` when `for_modules`.
fn lex_with(text: &str, for_modules: bool) -> Toks {
    let c: Vec<char> = text.chars().collect();
    let word = |x: char| x.is_alphanumeric() || x == '_';
    let (mut i, mut line, mut out) = (0, 1, Toks::new());
    while i < c.len() {
        let (ch, next, at) = (c[i], c.get(i + 1).copied(), line);
        if ch.is_whitespace() {
            line += usize::from(ch == '\n');
            i += 1;
        } else if ch == '/' && next == Some('/') {
            while i < c.len() && c[i] != '\n' {
                i += 1;
            }
        } else if ch == '/' && next == Some('*') {
            let mut depth = 0;
            while i < c.len() {
                match (c[i], c.get(i + 1).copied()) {
                    ('/', Some('*')) => {
                        depth += 1;
                        i += 2;
                    }
                    ('*', Some('/')) => {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    }
                    (x, _) => {
                        line += usize::from(x == '\n');
                        i += 1;
                    }
                }
            }
        } else if ch == '"' {
            i = string_body(&c, i + 1, 0, false, &mut line, &mut out);
        } else if ch == '\'' {
            match char_literal_end(&c, i) {
                Some(end) => {
                    out.push((Tok::Lit(c[i..end].iter().collect()), at));
                    i = end;
                }
                None => {
                    i += 1;
                    while i < c.len() && word(c[i]) {
                        i += 1;
                    }
                }
            }
        } else if word(ch) {
            let start = i;
            while i < c.len() && word(c[i]) {
                i += 1;
            }
            let w: String = c[start..i].iter().collect();
            let hashes = c[i..].iter().take_while(|x| **x == '#').count();
            let quote = c.get(i + hashes) == Some(&'"');
            let byte_char = (w == "b" && c.get(i) == Some(&'\''))
                .then(|| char_literal_end(&c, i))
                .flatten();
            if matches!(w.as_str(), "r" | "br" | "cr") && quote {
                i = string_body(&c, i + hashes + 1, hashes, true, &mut line, &mut out);
            } else if matches!(w.as_str(), "b" | "c") && hashes == 0 && quote {
                i = string_body(&c, i + 1, 0, false, &mut line, &mut out);
            } else if let Some(end) = byte_char {
                out.push((
                    Tok::Lit(format!("b{}", c[i..end].iter().collect::<String>())),
                    at,
                ));
                i = end;
            } else if w == "r" && hashes == 1 && c.get(i + 1).is_some_and(|x| word(*x)) {
                let from = i + 1;
                i = from;
                while i < c.len() && word(c[i]) {
                    i += 1;
                }
                let name: String = c[from..i].iter().collect();
                out.push((
                    if for_modules {
                        Tok::Raw(name)
                    } else {
                        Tok::Ident(name)
                    },
                    at,
                ));
            } else if ch.is_ascii_digit() {
                out.push((Tok::Lit(w), at));
            } else {
                out.push((Tok::Ident(w), at));
            }
        } else if ch == ':' && next == Some(':') {
            out.push((Tok::Sep, at));
            i += 2;
        } else {
            out.push((Tok::Punct(ch), at));
            i += 1;
        }
    }
    out
}

/// A path as written: its line, the module it sits in, its segments, and the name a `use` binds.
#[derive(Clone, Debug, PartialEq)]
struct PathRef {
    line: usize,
    ctx: Vec<String>,
    segs: Vec<String>,
    bind: Option<String>,
}

/// What one file contributes: its paths, module declarations, exported and textual-scope macros and bare macro calls; `gated` holds what sits under `#[cfg(test)]`, `test_items` the named items it declares, `kit_paths` those test-gated modules and items that the `testkit` feature also gates, `test_methods` the test-gated methods that take `self`, `methods` the `.name(` calls and `fn_names` the functions it declares outside test gates.
#[derive(Default)]
struct FileScan {
    paths: Vec<PathRef>,
    gated: Vec<FileScan>,
    test_mods: Vec<Vec<String>>,
    test_items: Vec<Vec<String>>,
    kit_paths: Vec<Vec<String>>,
    test_methods: Vec<Vec<String>>,
    methods: Vec<(usize, String)>,
    fn_names: Vec<String>,
    inline_mods: Vec<Vec<String>>,
    macros: Vec<String>,
    scoped_macros: Vec<String>,
    macro_use_mods: Vec<Vec<String>>,
    extern_self: Vec<String>,
    calls: Vec<(usize, String)>,
    unread: Vec<String>,
}

/// The token at `i`, when there is one.
pub(crate) fn tok(t: &[(Tok, usize)], i: usize) -> Option<&Tok> {
    t.get(i).map(|x| &x.0)
}

/// The plain word at `i` (a keyword or a name), when the token is one; a raw identifier is not.
pub(crate) fn ident_at(t: &[(Tok, usize)], i: usize) -> Option<&str> {
    match tok(t, i) {
        Some(Tok::Ident(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// The name at `i`, plain or raw: a raw identifier is a name and never a keyword.
pub(crate) fn name_at(t: &[(Tok, usize)], i: usize) -> Option<&str> {
    match tok(t, i) {
        Some(Tok::Ident(s) | Tok::Raw(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// The index of the delimiter that closes the one at `open`.
pub(crate) fn closer_of(t: &[(Tok, usize)], open: usize) -> usize {
    let mut depth = 0usize;
    for (k, (x, _)) in t.iter().enumerate().skip(open) {
        match x {
            Tok::Punct('(' | '[' | '{') => depth += 1,
            Tok::Punct(')' | ']' | '}') => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return k;
                }
            }
            Tok::Ident(_) | Tok::Raw(_) | Tok::Sep | Tok::Punct(_) | Tok::Lit(_) => {}
        }
    }
    t.len()
}

/// Whether the attribute is exactly `cfg(any(test, feature = "testkit"))`, or that predicate under one `not`.
fn testkit_shape(attr: &[(Tok, usize)]) -> Option<bool> {
    let kinds = |not: bool| -> Vec<Tok> {
        let word = |w: &str| Tok::Ident(w.to_string());
        let any = [
            word("any"),
            Tok::Punct('('),
            word("test"),
            Tok::Punct(','),
            word("feature"),
            Tok::Punct('='),
            Tok::Lit("\"testkit\"".to_string()),
            Tok::Punct(')'),
        ];
        let body: Vec<Tok> = if not {
            [word("not"), Tok::Punct('(')]
                .into_iter()
                .chain(any)
                .chain([Tok::Punct(')')])
                .collect()
        } else {
            any.into()
        };
        [word("cfg"), Tok::Punct('(')]
            .into_iter()
            .chain(body)
            .chain([Tok::Punct(')')])
            .collect()
    };
    let have: Vec<Tok> = attr
        .iter()
        .map(|(t, _)| match t {
            Tok::Raw(w) => Tok::Ident(w.clone()),
            other @ (Tok::Ident(_) | Tok::Sep | Tok::Punct(_) | Tok::Lit(_)) => other.clone(),
        })
        .collect();
    let is = |want: Vec<Tok>| have == want;
    if is(kinds(false)) {
        Some(true)
    } else if is(kinds(true)) {
        Some(false)
    } else {
        None
    }
}

/// Whether an attribute names the `testkit` feature in any shape.
fn names_testkit(attr: &[(Tok, usize)]) -> bool {
    attr.iter()
        .any(|(t, _)| *t == Tok::Lit("\"testkit\"".to_string()))
}

/// Whether an attribute gates its item on `test` or on exactly `any(test, feature = "testkit")`; None for a `cfg` shape this guard does not read, and for every other shape that names `testkit`.
pub(crate) fn test_gate(attr: &[(Tok, usize)]) -> Option<bool> {
    if let Some(on) = testkit_shape(attr) {
        return Some(on);
    }
    if names_testkit(attr) {
        return None;
    }
    let words: Vec<&str> = (0..attr.len()).filter_map(|i| name_at(attr, i)).collect();
    if words.first() != Some(&"cfg") || !words.contains(&"test") {
        return Some(false);
    }
    let all = words.get(1) == Some(&"all") && !words.iter().any(|w| matches!(*w, "not" | "any"));
    match words.as_slice() {
        ["cfg", "test"] => Some(true),
        ["cfg", "not", "test"] => Some(false),
        _ if all => Some(true),
        _ => None,
    }
}

/// Whether a test gate is exactly the `testkit` shape, so the item is reachable from a crate that turns the feature on.
fn testkit_gate(attr: &[(Tok, usize)]) -> bool {
    testkit_shape(attr) == Some(true)
}

/// Attributes that change neither which items exist, where a module's file is, nor which macros a module owns.
const KNOWN_ATTRIBUTES: &[&str] = &[
    "allow",
    "arg",
    "cold",
    "command",
    "default",
    "deny",
    "deprecated",
    "derive",
    "expect",
    "forbid",
    "global_allocator",
    "ignore",
    "inline",
    "must_use",
    "non_exhaustive",
    "proptest_config",
    "repr",
    "rustfmt::skip",
    "schemars",
    "serde",
    "should_panic",
    "test",
    "track_caller",
    "unsafe",
    "warn",
];

/// The path of an attribute (`serde`, `rustfmt::skip`), raw and plain spellings alike.
fn attribute_name(attr: &[(Tok, usize)]) -> String {
    let (mut name, mut i) = (String::new(), 0);
    while let Some(part) = name_at(attr, i) {
        name.push_str(part);
        i += 1;
        if tok(attr, i) != Some(&Tok::Sep) {
            break;
        }
        name.push_str("::");
        i += 1;
    }
    name
}

/// The attributes inside the parentheses of `cfg_attr(predicate, a, b)`, when it has that shape.
fn cfg_attr_payload(attr: &[(Tok, usize)]) -> Option<Vec<&[(Tok, usize)]>> {
    let open = attribute_name(attr).matches("::").count() * 2 + 1;
    let close = closer_of(attr, open);
    (tok(attr, open) == Some(&Tok::Punct('(')) && close < attr.len()).then(|| {
        let (mut parts, mut from, mut depth) = (Vec::new(), open + 1, 0usize);
        for k in open + 1..close {
            match tok(attr, k) {
                Some(Tok::Punct('(' | '[' | '{')) => depth += 1,
                Some(Tok::Punct(')' | ']' | '}')) => depth = depth.saturating_sub(1),
                Some(Tok::Punct(',')) if depth == 0 => {
                    parts.push(&attr[from..k]);
                    from = k + 1;
                }
                _ => {}
            }
        }
        parts.push(&attr[from..close]);
        parts.split_off(1)
    })
}

/// The paths written in the strings of an attribute (`default = "super::f"`, `with = "Option<crate::t::T>"`), read as code; a `doc` string is prose.
fn attribute_paths(attr: &[(Tok, usize)], line: usize, ctx: &[String]) -> Vec<PathRef> {
    (0..attr.len())
        .filter_map(|k| {
            let Tok::Lit(lit) = &attr[k].0 else {
                return None;
            };
            let doc = k >= 2
                && tok(attr, k - 1) == Some(&Tok::Punct('='))
                && name_at(attr, k - 2) == Some("doc");
            let body = lit.strip_prefix('"')?.strip_suffix('"')?;
            (!doc).then(|| paths_in(&lex_for_modules(body), line, ctx))
        })
        .flatten()
        .collect()
}

/// Every path of two or more segments in `t`, each at `line`.
fn paths_in(t: &[(Tok, usize)], line: usize, ctx: &[String]) -> Vec<PathRef> {
    let (mut found, mut i) = (Vec::new(), 0);
    while i < t.len() {
        if name_at(t, i).is_none() {
            i += 1;
            continue;
        }
        let (segs, next) = path_at(t, i);
        if segs.len() > 1 {
            found.push(PathRef {
                line,
                ctx: ctx.to_vec(),
                segs,
                bind: None,
            });
        }
        i = next;
    }
    found
}

/// The segments of the path that starts with the name at `i`, and the index after it.
fn path_at(t: &[(Tok, usize)], i: usize) -> (Vec<String>, usize) {
    let mut segs: Vec<String> = name_at(t, i).map(str::to_string).into_iter().collect();
    let mut j = i + 1;
    while let (Some(Tok::Sep), Some(s)) = (tok(t, j), name_at(t, j + 1)) {
        segs.push(s.to_string());
        j += 2;
    }
    (segs, j)
}

/// Why this guard cannot read an attribute: it moves a file, or it is not one of the attributes known to hide no edge.
fn unreadable_attribute(attr: &[(Tok, usize)]) -> Option<String> {
    let name = attribute_name(attr);
    if name.is_empty() {
        return Some(if tok(attr, 0) == Some(&Tok::Punct('$')) {
            "an attribute that is a macro variable (`#[$m]`): this guard cannot tell what it gates, so spell the attribute out".to_string()
        } else {
            "an attribute with no name this guard can read".to_string()
        });
    }
    match name.as_str() {
        "path" => Some("a `#[path]` on a `mod`: files are matched by module name, so this guard cannot place the file".to_string()),
        "cfg" | "macro_use" | "macro_export" | "doc" => None,
        "cfg_attr" => match cfg_attr_payload(attr) {
            None => Some("a `cfg_attr` this guard cannot read".to_string()),
            Some(inner) => inner.into_iter().find_map(|a| {
                let inner_name = attribute_name(a);
                match inner_name.as_str() {
                    "cfg" | "cfg_attr" | "macro_use" | "macro_export" => Some(format!(
                        "a `{inner_name}` inside `cfg_attr`: put it on the item itself"
                    )),
                    _ => unreadable_attribute(a),
                }
            }),
        },
        known if KNOWN_ATTRIBUTES.contains(&known) => None,
        other => Some(format!(
            "an attribute `{other}` that this guard does not know hides no reference: add it to KNOWN_ATTRIBUTES or remove it"
        )),
    }
}

/// The index of the `>` that closes the generic parameter list opened at `open`.
fn generic_list_end(t: &[(Tok, usize)], open: usize) -> usize {
    let (mut angle, mut nest) = (0usize, 0usize);
    for k in open..t.len() {
        match tok(t, k) {
            Some(Tok::Punct('(' | '[' | '{')) => nest += 1,
            Some(Tok::Punct(')' | ']' | '}')) => nest = nest.saturating_sub(1),
            Some(Tok::Punct('<')) if nest == 0 => angle += 1,
            Some(Tok::Punct('>')) if nest == 0 && tok(t, k - 1) != Some(&Tok::Punct('-')) => {
                angle = angle.saturating_sub(1);
                if angle == 0 {
                    return k;
                }
            }
            Some(Tok::Punct(';')) if nest == 0 => return k,
            _ => {}
        }
    }
    t.len()
}

/// The index of the `<` that opens a generic parameter list when the item header starts at `i` (`fn f<`, `struct S<`, `impl<`, `for<`).
fn generic_list_open(t: &[(Tok, usize)], i: usize) -> Option<usize> {
    let open = match ident_at(t, i)? {
        "fn" | "struct" | "enum" | "union" | "trait" | "type" if name_at(t, i + 1).is_some() => {
            i + 2
        }
        "impl" | "for" => i + 1,
        _ => return None,
    };
    (tok(t, open) == Some(&Tok::Punct('<'))).then_some(open)
}

/// The index after any attributes that start at `i`.
pub(crate) fn after_attributes(t: &[(Tok, usize)], mut i: usize) -> usize {
    while tok(t, i) == Some(&Tok::Punct('#')) && tok(t, i + 1) == Some(&Tok::Punct('[')) {
        i = closer_of(t, i + 1) + 1;
    }
    i
}

/// The index after a visibility (`pub`, `pub(crate)`, `pub(in path)`) that starts at `i`; a tuple type after `pub` is not one.
pub(crate) fn after_visibility(t: &[(Tok, usize)], mut i: usize) -> usize {
    if ident_at(t, i) == Some("pub") {
        i += 1;
        let scoped = matches!(ident_at(t, i + 1), Some("crate" | "self" | "super" | "in"));
        if tok(t, i) == Some(&Tok::Punct('(')) && scoped {
            i = closer_of(t, i) + 1;
        }
    }
    i
}

/// The name declared by an out-of-line `mod name;` that starts at `i`, attributes and visibility skipped.
pub(crate) fn mod_declaration(t: &[(Tok, usize)], i: usize) -> Option<String> {
    let i = after_visibility(t, after_attributes(t, i));
    let declares = ident_at(t, i) == Some("mod") && tok(t, i + 2) == Some(&Tok::Punct(';'));
    declares
        .then(|| name_at(t, i + 1).map(str::to_string))
        .flatten()
}

/// Whether an item or a `let` starts at `i`, where a top-level `,` does not end it: a keyword counts only with the shape an item gives it (`fn(` is a type, `union:` a field).
pub(crate) fn starts_item(t: &[(Tok, usize)], i: usize) -> bool {
    let named = name_at(t, i + 1).is_some();
    match ident_at(t, i) {
        Some("let") => true,
        Some("fn" | "struct" | "enum" | "trait" | "mod" | "type" | "static") => named,
        Some("union") => named && ident_at(t, i + 1) != Some("as"),
        Some("macro_rules") => tok(t, i + 1) == Some(&Tok::Punct('!')),
        Some("const") => named || tok(t, i + 1) == Some(&Tok::Punct('{')),
        Some("impl") => named || tok(t, i + 1) == Some(&Tok::Punct('<')),
        Some("use") => named || matches!(tok(t, i + 1), Some(Tok::Sep | Tok::Punct('{'))),
        Some("unsafe" | "async") => starts_item(t, i + 1),
        Some("extern") => {
            let j = i + 1 + usize::from(matches!(tok(t, i + 1), Some(Tok::Lit(_))));
            tok(t, j) == Some(&Tok::Punct('{'))
                || ident_at(t, j) == Some("crate")
                || starts_item(t, j)
        }
        _ => false,
    }
}

/// The name a `fn`, `struct`, `enum`, `union`, `trait`, `mod`, `type`, `static` or `const` item that starts at `i` declares, attributes and visibility skipped.
fn declared_name(t: &[(Tok, usize)], i: usize) -> Option<&str> {
    let mut k = after_visibility(t, after_attributes(t, i));
    while matches!(ident_at(t, k), Some("unsafe" | "async"))
        || (ident_at(t, k) == Some("const")
            && matches!(ident_at(t, k + 1), Some("fn" | "unsafe" | "async")))
    {
        k += 1;
    }
    match ident_at(t, k)? {
        "fn" | "struct" | "enum" | "union" | "trait" | "mod" | "type" | "static" | "const" => {
            name_at(t, k + 1).filter(|n| *n != "_")
        }
        _ => None,
    }
}

/// The names of the functions in a test-gated item that take `self`: the item is one such method, or an `impl` or `trait` block holding them; a gated module holds none, its own gate covers what it holds.
fn self_methods(item: &[(Tok, usize)]) -> Vec<(String, bool)> {
    let mut head = after_visibility(item, after_attributes(item, 0));
    while matches!(ident_at(item, head), Some("const" | "async" | "unsafe")) {
        head += 1;
    }
    let range = match ident_at(item, head) {
        Some("impl" | "trait") => 0..item.len(),
        Some("fn") => head..item.len(),
        _ => return Vec::new(),
    };
    range
        .filter(|k| ident_at(item, *k) == Some("fn"))
        .filter_map(|k| {
            let name = name_at(item, k + 1)?;
            let open = match tok(item, k + 2) {
                Some(Tok::Punct('<')) => generic_list_end(item, k + 2) + 1,
                _ => k + 2,
            };
            (tok(item, open) == Some(&Tok::Punct('(')))
                .then(|| closer_of(item, open))
                .and_then(|end| {
                    let first = (open + 1..end)
                        .find(|j| matches!(tok(item, *j), Some(Tok::Punct(',' | ':'))));
                    (open + 1..first.unwrap_or(end))
                        .any(|j| ident_at(item, j) == Some("self"))
                        .then(|| (name.to_string(), plain_test_gated_at(item, k)))
                })
        })
        .collect()
}

/// Whether the `fn` at `k` carries its own `#[cfg(test)]` that is not the testkit gate.
fn plain_test_gated_at(item: &[(Tok, usize)], k: usize) -> bool {
    let mut j = k;
    while j > 0
        && matches!(
            ident_at(item, j - 1),
            Some("pub" | "const" | "async" | "unsafe")
        )
    {
        j -= 1;
    }
    while j > 0 && tok(item, j - 1) == Some(&Tok::Punct(']')) {
        let mut depth = 0usize;
        let mut open = j - 1;
        loop {
            match tok(item, open) {
                Some(Tok::Punct(']')) => depth += 1,
                Some(Tok::Punct('[')) => depth -= 1,
                _ => {}
            }
            if depth == 0 || open == 0 {
                break;
            }
            open -= 1;
        }
        if open == 0 || tok(item, open - 1) != Some(&Tok::Punct('#')) {
            return false;
        }
        let attr: Vec<(Tok, usize)> = item[open + 1..j - 1].to_vec();
        if test_gate(&attr) == Some(true) && !testkit_gate(&attr) {
            return true;
        }
        j = open - 1;
    }
    false
}

/// The index after the item, statement, field or arm that starts at `i`.
pub(crate) fn skip_item(t: &[(Tok, usize)], i: usize) -> usize {
    let mut i = after_attributes(t, i);
    let item = starts_item(t, after_visibility(t, i));
    let mut depth = 0usize;
    while let Some(x) = tok(t, i) {
        match x {
            Tok::Punct('(' | '[' | '{') => depth += 1,
            Tok::Punct(')' | ']' | '}') => {
                if depth == 0 {
                    return i;
                }
                depth -= 1;
                if depth == 0 && *x == Tok::Punct('}') {
                    return i + 1;
                }
            }
            Tok::Punct(';') if depth == 0 => return i + 1,
            Tok::Punct(',') if depth == 0 && !item => return i + 1,
            Tok::Ident(_) | Tok::Raw(_) | Tok::Sep | Tok::Punct(_) | Tok::Lit(_) => {}
        }
        i += 1;
    }
    i
}

/// One leaf of a `use` tree: its path, and the name it binds unless it is a glob or `as _`.
fn use_leaf(mut segs: Vec<String>, alias: Option<&str>, line: usize, ctx: &[String]) -> PathRef {
    let glob = segs.last().is_some_and(|s| s == "*");
    if segs.len() > 1 && segs.last().is_some_and(|s| s == "self") {
        segs.pop();
    }
    let bind = match alias {
        Some("_") => None,
        Some(a) => Some(a.to_string()),
        None => segs.last().filter(|_| !glob).cloned(),
    };
    PathRef {
        line,
        ctx: ctx.to_vec(),
        segs,
        bind,
    }
}

/// Reads one `use` tree at `i` into `out`; returns the index after it, or None for a shape it cannot read.
fn use_tree(
    t: &[(Tok, usize)],
    mut i: usize,
    mut pre: Vec<String>,
    ctx: &[String],
    out: &mut Vec<PathRef>,
) -> Option<usize> {
    loop {
        let line = t.get(i)?.1;
        match tok(t, i)? {
            Tok::Punct('$') if pre.is_empty() => i += 1,
            Tok::Sep if pre.is_empty() => {
                pre.push("::".into());
                i += 1;
            }
            Tok::Ident(s) | Tok::Raw(s) => {
                pre.push(s.clone());
                i += 1;
                match tok(t, i) {
                    Some(Tok::Sep) => i += 1,
                    Some(Tok::Ident(a)) if a == "as" => {
                        out.push(use_leaf(pre, Some(name_at(t, i + 1)?), line, ctx));
                        return Some(i + 2);
                    }
                    _ => {
                        out.push(use_leaf(pre, None, line, ctx));
                        return Some(i);
                    }
                }
            }
            Tok::Punct('*') => {
                pre.push("*".into());
                out.push(use_leaf(pre, None, line, ctx));
                return Some(i + 1);
            }
            Tok::Punct('{') => {
                i += 1;
                loop {
                    if tok(t, i)? == &Tok::Punct('}') {
                        return Some(i + 1);
                    }
                    i = use_tree(t, i, pre.clone(), ctx, out)?;
                    match tok(t, i)? {
                        Tok::Punct(',') => i += 1,
                        Tok::Punct('}') => {}
                        Tok::Ident(_) | Tok::Raw(_) | Tok::Sep | Tok::Punct(_) | Tok::Lit(_) => {
                            return None;
                        }
                    }
                }
            }
            Tok::Sep | Tok::Punct(_) | Tok::Lit(_) => return None,
        }
    }
}

/// Scans one file whose module path from its crate root is `base`; `#[cfg(test)]` items are scanned apart into `gated`.
fn scan_file(text: &str, base: &[String], lexer: fn(&str) -> Toks) -> FileScan {
    scan_tokens(&lexer(text), base)
}

/// Folds a scan of test-gated tokens into `out` as one gated scan.
fn keep_gated(out: &mut FileScan, mut sub: FileScan) {
    out.test_mods.append(&mut sub.test_mods);
    out.test_items.append(&mut sub.test_items);
    out.kit_paths.append(&mut sub.kit_paths);
    out.test_methods.append(&mut sub.test_methods);
    out.methods.append(&mut sub.methods);
    out.unread.append(&mut sub.unread);
    out.macros.append(&mut sub.macros);
    out.scoped_macros.append(&mut sub.scoped_macros);
    out.macro_use_mods.append(&mut sub.macro_use_mods);
    out.extern_self.append(&mut sub.extern_self);
    out.gated.append(&mut sub.gated);
    out.gated.push(sub);
}

/// The macro attributes read in front of the next item; the next item takes them and clears them.
#[derive(Clone, Copy, Default)]
struct Pending {
    exported: bool,
    macro_use: bool,
}

/// Scans the tokens of a file or item whose module path from its crate root is `base`.
fn scan_tokens(t: &[(Tok, usize)], base: &[String]) -> FileScan {
    scan_item(t, base, Pending::default())
}

/// The index after the inner attributes (`#![..]`) that open the tokens.
fn leading_inner_end(t: &[(Tok, usize)]) -> usize {
    let mut i = 0;
    while tok(t, i) == Some(&Tok::Punct('#'))
        && tok(t, i + 1) == Some(&Tok::Punct('!'))
        && tok(t, i + 2) == Some(&Tok::Punct('['))
    {
        i = closer_of(t, i + 2) + 1;
    }
    i
}

/// What a gate after `(`, `,` or `|` is refused as.
const LIST_GATE: &str = "a `cfg(test)` on a field, variant, element or parameter after `(`, `,` or `|`: this guard cannot tell what it gates";

/// What a call of the std `include!` is refused as.
const INCLUDE_NOT_FOLLOWED: &str =
    "`include!` is not followed by this guard: write the code in the file";

/// Why an `extern crate self` alias is refused: a `::alias::` path is skipped as an extern crate, so it could hide an in-tree edge.
const EXTERN_CRATE_SELF: &str = "`extern crate self` is refused by this guard: a `::<alias>::` path is read as an extern crate and could hide an in-tree edge; name the root as `crate`";

/// Why a test gate in the attribute chain that starts at `head` cannot be bounded where it stands; None when it can.
fn unbounded_gate(
    t: &[(Tok, usize)],
    head: usize,
    inner: bool,
    lead: usize,
    in_macro: bool,
) -> Option<&'static str> {
    let before = head.checked_sub(1).and_then(|k| tok(t, k));
    if in_macro {
        Some(
            "a `cfg(test)` inside a macro call or `macro_rules!` body: this guard cannot tell what the macro does with it",
        )
    } else if inner {
        (head >= lead).then_some(
            "an inner `#![cfg(test)]` that is not the first thing in a file: gate the item instead",
        )
    } else {
        match before {
            None | Some(Tok::Punct('[' | '{' | '<' | ';' | '}')) => None,
            Some(Tok::Punct('(' | ',' | '|')) => Some(LIST_GATE),
            Some(Tok::Ident(_) | Tok::Raw(_) | Tok::Sep | Tok::Punct(_) | Tok::Lit(_)) => Some(
                "a `cfg(test)` that does not start an item, statement, field, variant or element: this guard cannot tell what it gates",
            ),
        }
    }
}

/// Whether `p` names the std `include!` macro, which a `use` could rename.
fn names_std_include(p: &PathRef) -> bool {
    let segs: Vec<&str> = p
        .segs
        .iter()
        .map(String::as_str)
        .filter(|s| *s != "::")
        .collect();
    matches!(segs.as_slice(), ["std" | "core" | "alloc", .., "include"])
}

/// Scans the tokens of an item that follows the attributes in `pending`.
fn scan_item(t: &[(Tok, usize)], base: &[String], mut pending: Pending) -> FileScan {
    let mut out = FileScan::default();
    let (mut i, mut depth, mut unbalanced) = (0, 0usize, false);
    let lead = leading_inner_end(t);
    let (mut chain_head, mut chain_end) = (0, usize::MAX);
    let (mut groups, mut macro_open): (Vec<bool>, Option<usize>) = (Vec::new(), None);
    let mut mods: Vec<(String, usize)> = Vec::new();
    let ctx = |mods: &[(String, usize)]| -> Vec<String> {
        let inline = mods.iter().map(|m| m.0.clone());
        base.iter().cloned().chain(inline).collect()
    };
    while i < t.len() {
        let line = t[i].1;
        match &t[i].0 {
            Tok::Punct('#') => {
                let inner = tok(t, i + 1) == Some(&Tok::Punct('!'));
                let open = i + 1 + usize::from(inner);
                if tok(t, open) != Some(&Tok::Punct('[')) {
                    i += 1;
                    continue;
                }
                let close = closer_of(t, open);
                let attr = &t[(open + 1).min(close)..close.min(t.len())];
                let head = if i > 0 && i - 1 == chain_end {
                    chain_head
                } else {
                    i
                };
                (chain_head, chain_end) = (head, close);
                if let Some(why) = unreadable_attribute(attr) {
                    out.unread.push(format!("{line}: {why}"));
                }
                out.paths.extend(attribute_paths(attr, line, &ctx(&mods)));
                if attribute_name(attr) == "macro_use" {
                    if inner {
                        out.unread.push(format!(
                            "{line}: an inner `#![macro_use]`: put it on the `mod` declaration"
                        ));
                    }
                    pending.macro_use = true;
                }
                let gate = test_gate(attr);
                let in_macro = groups.last().copied().unwrap_or(false);
                if let (Some(true), Some(why)) =
                    (gate, unbounded_gate(t, head, inner, lead, in_macro))
                {
                    out.unread.push(format!("{line}: {why}"));
                    i = close + 1;
                    continue;
                }
                match gate {
                    None => {
                        out.unread.push(if names_testkit(attr) {
                            format!(
                                "{line}: a `cfg` that names `testkit` and is not exactly `any(test, feature = \"testkit\")`: the testkit gate has one shape"
                            )
                        } else {
                            format!("{line}: a `cfg` on `test` this guard cannot read")
                        });
                        i = close + 1;
                    }
                    Some(false) => {
                        pending.exported |= attribute_name(attr) == "macro_export";
                        i = open;
                    }
                    Some(true) if inner && i < lead => {
                        out.test_mods.push(base.to_vec());
                        if testkit_gate(attr) {
                            out.kit_paths.push(base.to_vec());
                        }
                        keep_gated(&mut out, scan_tokens(&t[(close + 1).min(t.len())..], base));
                        return out;
                    }
                    Some(true) => {
                        if let Some(name) = mod_declaration(t, close + 1) {
                            let mut path = ctx(&mods);
                            path.push(name);
                            if testkit_gate(attr) {
                                out.kit_paths.push(path.clone());
                            }
                            out.test_mods.push(path);
                        }
                        let end = skip_item(t, close + 1);
                        let stop = end + usize::from(tok(t, end) == Some(&Tok::Punct(';')));
                        let item = &t[(close + 1).min(t.len())..stop.min(t.len())];
                        if let Some(name) = declared_name(t, close + 1) {
                            let path = chained(&ctx(&mods), &[name.to_string()]);
                            if testkit_gate(attr) {
                                out.kit_paths.push(path.clone());
                            }
                            out.test_items.push(path);
                        }
                        for (name, own_gate) in self_methods(item) {
                            let path = chained(&ctx(&mods), &[name]);
                            if testkit_gate(attr) && !own_gate {
                                out.kit_paths.push(path.clone());
                            }
                            out.test_items.push(path.clone());
                            out.test_methods.push(path);
                        }
                        let carried = std::mem::take(&mut pending);
                        keep_gated(&mut out, scan_item(item, &ctx(&mods), carried));
                        i = end;
                    }
                }
            }
            Tok::Punct(open @ ('(' | '[' | '{')) => {
                let opaque = macro_open == Some(i) || groups.last().copied().unwrap_or(false);
                groups.push(opaque);
                depth += usize::from(*open == '{');
                i += 1;
            }
            Tok::Punct(close @ (')' | ']' | '}')) => {
                groups.pop();
                if *close == '}' {
                    unbalanced |= depth == 0;
                    depth = depth.saturating_sub(1);
                    if mods.last().is_some_and(|m| m.1 == depth) {
                        mods.pop();
                    }
                }
                i += 1;
            }
            Tok::Ident(w) if w == "mod" => {
                let Pending {
                    macro_use: used, ..
                } = std::mem::take(&mut pending);
                match (name_at(t, i + 1), tok(t, i + 2)) {
                    (Some(name), Some(Tok::Punct('{'))) => {
                        if used {
                            out.unread.push(format!(
                                "{line}: an inline `#[macro_use] mod {name}`: put the module in its own file so its macros can be placed"
                            ));
                        }
                        mods.push((name.to_string(), depth));
                        out.inline_mods.push(ctx(&mods));
                        groups.push(groups.last().copied().unwrap_or(false));
                        depth += 1;
                        i += 3;
                    }
                    (Some(name), Some(Tok::Punct(';'))) => {
                        if used {
                            out.macro_use_mods
                                .push(chained(&ctx(&mods), &[name.to_string()]));
                        }
                        i += 3;
                    }
                    _ => i += 1,
                }
            }
            Tok::Ident(w) if w == "use" && tok(t, i + 1) != Some(&Tok::Punct('<')) => {
                pending = Pending::default();
                let seen = out.paths.len();
                let end = use_tree(t, i + 1, Vec::new(), &ctx(&mods), &mut out.paths);
                if out.paths[seen..].iter().any(names_std_include) {
                    out.unread.push(format!("{line}: {INCLUDE_NOT_FOLLOWED}"));
                }
                match end {
                    Some(end) if tok(t, end) == Some(&Tok::Punct(';')) => i = end + 1,
                    _ => {
                        out.unread
                            .push(format!("{line}: a `use` tree this guard cannot read"));
                        i += 1;
                    }
                }
            }
            Tok::Punct('.') => {
                let call = tok(t, i + 2) == Some(&Tok::Punct('('))
                    || (tok(t, i + 2) == Some(&Tok::Sep)
                        && tok(t, i + 3) == Some(&Tok::Punct('<')));
                if let (Some(name), true) = (name_at(t, i + 1), call) {
                    out.methods.push((line, name.to_string()));
                }
                i += 1;
            }
            Tok::Ident(w) | Tok::Raw(w) => {
                let word = ident_at(t, i);
                if let (Some("fn"), Some(name)) = (word, name_at(t, i + 1)) {
                    out.fn_names.push(name.to_string());
                }
                if let Some(open) = generic_list_open(t, i) {
                    let end = generic_list_end(t, open);
                    let hash = |k: &usize| {
                        tok(t, *k) == Some(&Tok::Punct('#'))
                            && tok(t, k + 1) == Some(&Tok::Punct('['))
                    };
                    if let Some(k) = (open..end).find(hash) {
                        out.unread.push(format!(
                            "{}: an attribute inside a generic parameter list: this guard cannot tell what it gates",
                            t[k].1
                        ));
                    }
                }
                let (segs, j) = path_at(t, i);
                let bang = tok(t, j) == Some(&Tok::Punct('!'));
                let opener = |k: usize| matches!(tok(t, k), Some(Tok::Punct('(' | '[' | '{')));
                let macro_name = if word == Some("macro_rules") {
                    j + 1
                } else {
                    j
                };
                let call = bang && opener(macro_name + 1);
                if call {
                    macro_open = Some(macro_name + 1);
                }
                if word == Some("extern") && ident_at(t, i + 1) == Some("crate") {
                    let alias = (name_at(t, i + 2) == Some("self")
                        && ident_at(t, i + 3) == Some("as"))
                    .then(|| name_at(t, i + 4))
                    .flatten();
                    if name_at(t, i + 2) == Some("self") {
                        out.unread.push(format!("{line}: {EXTERN_CRATE_SELF}"));
                    }
                    out.extern_self
                        .extend(alias.filter(|a| *a != "_").map(str::to_string));
                }
                let variable_after = tok(t, j) == Some(&Tok::Sep)
                    && tok(t, j + 1) == Some(&Tok::Punct('$'))
                    && matches!(segs[0].as_str(), "crate" | "super" | "self");
                if call && segs.last().is_some_and(|s| s == "include") {
                    out.unread.push(format!("{line}: {INCLUDE_NOT_FOLLOWED}"));
                }
                if variable_after {
                    out.unread.push(format!(
                        "{line}: a `$` path segment after `{}::`: this guard cannot tell which module it names",
                        segs.join("::")
                    ));
                }
                if word != Some("macro_rules") && starts_item(t, i) {
                    pending = Pending::default();
                }
                if word == Some("macro_rules") {
                    if let (true, Some(name)) = (bang, name_at(t, j + 1)) {
                        let kept = if pending.exported {
                            &mut out.macros
                        } else {
                            &mut out.scoped_macros
                        };
                        kept.push(name.to_string());
                    }
                    pending = Pending::default();
                } else if segs.len() > 1 {
                    let rooted = i > 0 && tok(t, i - 1) == Some(&Tok::Sep);
                    out.paths.push(PathRef {
                        line,
                        ctx: ctx(&mods),
                        segs: if rooted {
                            chained(&["::".to_string()], &segs)
                        } else {
                            segs
                        },
                        bind: None,
                    });
                } else if call {
                    out.calls.push((line, w.clone()));
                }
                i = j;
            }
            Tok::Sep | Tok::Punct(_) | Tok::Lit(_) => i += 1,
        }
    }
    if unbalanced || depth != 0 {
        out.unread
            .push("1: braces do not balance, the scan lost its place".to_string());
    }
    out
}

/// `a` followed by `b`.
fn chained(a: &[String], b: &[String]) -> Vec<String> {
    a.iter().chain(b).cloned().collect()
}

/// The path from the library root that `p` names, when it resolves inside the library.
fn resolve_path(
    p: &PathRef,
    root: &str,
    aliases: &BTreeMap<String, Vec<String>>,
    modules: &BTreeSet<Vec<String>>,
) -> Option<Vec<String>> {
    let head = p.segs[0].as_str();
    if head == "::" {
        let krate = aliases.get(p.segs.get(1)?.as_str())?;
        return krate.is_empty().then(|| p.segs[2..].to_vec());
    }
    if head == root {
        return Some(p.segs[1..].to_vec());
    }
    if root == "crate" {
        let own = usize::from(head == "self");
        let ups = p.segs[own..].iter().take_while(|s| *s == "super").count();
        if own + ups > 0 {
            let keep = p.ctx.len().checked_sub(ups)?;
            return Some(chained(&p.ctx[..keep], &p.segs[own + ups..]));
        }
    }
    if let Some(target) = aliases.get(head) {
        return Some(chained(target, &p.segs[1..]));
    }
    let child = chained(&p.ctx, &p.segs[..1]);
    (root == "crate" && modules.contains(&child)).then(|| chained(&p.ctx, &p.segs))
}

/// The names a file's `use` declarations bind to library modules or to the root itself, and the names `extern crate self as` binds to the root; an error when one name is bound to two modules.
fn module_aliases(
    paths: &[&PathRef],
    root: &str,
    modules: &BTreeSet<Vec<String>>,
    extern_self: &[String],
) -> Result<BTreeMap<String, Vec<String>>, String> {
    let mut map: BTreeMap<String, Vec<String>> = extern_self
        .iter()
        .map(|name| (name.clone(), Vec::new()))
        .collect();
    loop {
        let before = map.len();
        for p in paths {
            let (Some(name), Some(target)) = (&p.bind, resolve_path(p, root, &map, modules)) else {
                continue;
            };
            if !(target.is_empty() || modules.contains(&target)) {
                continue;
            }
            match map.insert(name.clone(), target.clone()) {
                Some(old) if old != target => {
                    return Err(format!(
                        "{}: `{name}` is bound to two different modules, so the scan cannot tell which path it follows",
                        p.line
                    ));
                }
                Some(_) | None => {}
            }
        }
        if map.len() == before {
            return Ok(map);
        }
    }
}

/// One reference from a top-level module to another; `test` marks one that only test code makes, `test_only` names the `#[cfg(test)]` item or module it reaches.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Reference {
    from: String,
    to: String,
    item: String,
    file: String,
    line: usize,
    test: bool,
    test_only: Option<String>,
    kit: bool,
}

impl Reference {
    /// `src/file:line`.
    fn at(&self) -> String {
        format!("{}:{}", self.file, self.line)
    }
}

/// One scanned file: its repo-relative path, layer, module path, and the path head that names the library root.
struct Unit<'a> {
    rel: &'a str,
    layer: String,
    base: Vec<String>,
    root: &'static str,
    found: FileScan,
}

/// Scans one repo-relative file as part of the library or of a binary.
fn unit_of<'a>(rel: &'a str, text: &str, lexer: fn(&str) -> Toks) -> Unit<'a> {
    let inner = module_rel(rel);
    let mut base: Vec<String> = inner
        .trim_end_matches(".rs")
        .split('/')
        .map(str::to_string)
        .collect();
    let layer = base[0].clone();
    let binary = layer == "bin" || layer == "main";
    if binary {
        base.clear();
    } else if base.last().is_some_and(|p| p == "mod") || inner == "lib.rs" {
        base.pop();
    }
    Unit {
        rel,
        layer,
        root: if binary { "rivet" } else { "crate" },
        found: scan_file(text, &base, lexer),
        base,
    }
}

/// Adds to `test_items` and `kit_paths` the paths a `use` re-exports under another module: a glob exposes each item its module declares, a named `use` the one item it names.
fn fold_reexports(
    lib: &[&Unit],
    modules: &BTreeSet<Vec<String>>,
    extern_self: &[String],
    test_items: &mut BTreeSet<Vec<String>>,
    kit_paths: &mut BTreeSet<Vec<String>>,
) {
    let mut uses: Vec<(Vec<String>, Vec<String>, Option<String>)> = Vec::new();
    for u in lib {
        let all: Vec<&PathRef> = u.found.paths.iter().collect();
        let aliases = module_aliases(&all, u.root, modules, extern_self).unwrap_or_default();
        for p in &u.found.paths {
            let glob = p.segs.last().is_some_and(|s| s == "*");
            if !glob && p.bind.is_none() {
                continue;
            }
            let mut head = p.clone();
            if glob {
                head.segs.pop();
            }
            if head.segs.is_empty() {
                continue;
            }
            if let Some(target) = resolve_path(&head, u.root, &aliases, modules) {
                uses.push((
                    p.ctx.clone(),
                    target,
                    if glob { None } else { p.bind.clone() },
                ));
            }
        }
    }
    loop {
        let before = (test_items.len(), kit_paths.len());
        for (ctx, target, bind) in &uses {
            let exposed: Vec<(Vec<String>, Vec<String>)> = match bind {
                Some(name) if test_items.contains(target) => {
                    vec![(target.clone(), chained(ctx, std::slice::from_ref(name)))]
                }
                Some(_) => Vec::new(),
                None => test_items
                    .iter()
                    .filter(|i| i.len() == target.len() + 1 && i.starts_with(target))
                    .map(|i| (i.clone(), chained(ctx, &i[target.len()..])))
                    .collect(),
            };
            for (item, alias) in exposed {
                if kit_paths.contains(&item) {
                    kit_paths.insert(alias.clone());
                }
                test_items.insert(alias);
            }
        }
        if before == (test_items.len(), kit_paths.len()) {
            return;
        }
    }
}

/// Every reference between top-level modules of `files` (`src/`-relative path, text), test-only ones flagged, and what the scan could not read.
fn all_references(files: &[(String, String)]) -> (Vec<Reference>, Vec<String>) {
    all_references_with(files, lex_for_modules)
}

/// `all_references` with the lexer that turns each file into tokens.
fn all_references_with(
    files: &[(String, String)],
    lexer: fn(&str) -> Toks,
) -> (Vec<Reference>, Vec<String>) {
    let (refs, _, unread) = scan_tree(files, lexer);
    (refs, unread)
}

/// One path a file names, from the module path of the file that names it, code or test.
struct PathEdge {
    from: Vec<String>,
    target: Vec<String>,
    file: String,
    line: usize,
}

/// Every reference between top-level modules, every path a file names inside the library, and what the scan could not read.
fn scan_tree(
    files: &[(String, String)],
    lexer: fn(&str) -> Toks,
) -> (Vec<Reference>, Vec<PathEdge>, Vec<String>) {
    let units: Vec<Unit> = files
        .iter()
        .map(|(rel, text)| unit_of(rel, text, lexer))
        .collect();
    let library = |u: &&Unit| u.root == "crate";
    let test_mods: BTreeSet<&[String]> = units
        .iter()
        .filter(library)
        .flat_map(|u| u.found.test_mods.iter().map(Vec::as_slice))
        .collect();
    let under_test =
        |u: &Unit| library(&u) && (0..=u.base.len()).any(|k| test_mods.contains(&u.base[..k]));
    let mut test_items: BTreeSet<Vec<String>> = units
        .iter()
        .filter(library)
        .flat_map(|u| u.found.test_mods.iter().chain(&u.found.test_items))
        .cloned()
        .collect();
    let mut kit_paths: BTreeSet<Vec<String>> = units
        .iter()
        .filter(library)
        .flat_map(|u| u.found.kit_paths.iter().cloned())
        .collect();
    let lib: Vec<&Unit> = units.iter().filter(library).collect();
    let mut modules: BTreeSet<Vec<String>> = lib.iter().map(|u| u.base.clone()).collect();
    modules.extend(lib.iter().flat_map(|u| u.found.inline_mods.iter().cloned()));
    modules.remove(&Vec::new());
    let tops: BTreeSet<&str> = lib
        .iter()
        .filter_map(|u| u.base.first())
        .map(String::as_str)
        .collect();
    let macro_use_mods: BTreeSet<&[String]> = lib
        .iter()
        .flat_map(|u| u.found.macro_use_mods.iter().map(Vec::as_slice))
        .collect();
    let mut macros: BTreeMap<&str, &str> = BTreeMap::new();
    let mut clashes = BTreeSet::new();
    for u in &lib {
        let scoped = macro_use_mods.contains(u.base.as_slice());
        let names = u.found.macros.iter();
        let textual = u.found.scoped_macros.iter().filter(|_| scoped);
        for name in names.chain(textual) {
            let owner = macros.entry(name.as_str()).or_insert(u.layer.as_str());
            if *owner != u.layer.as_str() {
                clashes.insert(format!(
                    "macro `{name}` is defined in `{owner}` and in `{}`: macros are placed by name, so give one another name",
                    u.layer
                ));
            }
        }
    }
    let mut extern_self: Vec<String> = lib
        .iter()
        .flat_map(|u| u.found.extern_self.iter().cloned())
        .collect();
    extern_self.extend(
        src_roots()
            .iter()
            .filter_map(|r| r.strip_prefix("crates/")?.strip_suffix("/src"))
            .map(|c| c.replace('-', "_")),
    );
    fold_reexports(
        &lib,
        &modules,
        &extern_self,
        &mut test_items,
        &mut kit_paths,
    );
    let mut test_methods: BTreeMap<&str, Vec<&Vec<String>>> = BTreeMap::new();
    for path in lib.iter().flat_map(|u| &u.found.test_methods) {
        if let Some(name) = path.last() {
            test_methods.entry(name.as_str()).or_default().push(path);
        }
    }
    let plain_fns: BTreeSet<&str> = lib
        .iter()
        .filter(|u| !under_test(u))
        .flat_map(|u| u.found.fn_names.iter().map(String::as_str))
        .collect();
    let mut root_names: BTreeMap<&str, Option<Vec<String>>> = BTreeMap::new();
    for u in lib.iter().filter(|u| u.base.is_empty()) {
        let aliases = module_aliases(
            &u.found.paths.iter().collect::<Vec<_>>(),
            u.root,
            &modules,
            &extern_self,
        )
        .unwrap_or_default();
        for p in u.found.paths.iter().filter(|p| p.ctx.is_empty()) {
            if let Some(name) = &p.bind {
                root_names.insert(name, resolve_path(p, u.root, &aliases, &modules));
            }
        }
    }
    let (mut refs, mut unread): (Vec<Reference>, Vec<String>) =
        (Vec::new(), clashes.into_iter().collect());
    let mut edges: Vec<PathEdge> = Vec::new();
    for u in &units {
        let whole = under_test(u);
        let mut scans: Vec<(&FileScan, bool)> = vec![(&u.found, whole)];
        scans.extend(u.found.gated.iter().map(|g| (g, true)));
        let product_paths: Vec<&PathRef> = if whole {
            Vec::new()
        } else {
            u.found.paths.iter().collect()
        };
        let every_path: Vec<&PathRef> = scans.iter().flat_map(|(s, _)| s.paths.iter()).collect();
        unread.extend(u.found.unread.iter().map(|e| format!("{}:{e}", u.rel)));
        for (scan, test) in scans {
            let aliases = module_aliases(
                if test { &every_path } else { &product_paths },
                u.root,
                &modules,
                if library(&u) { &extern_self } else { &[] },
            )
            .unwrap_or_else(|e| {
                unread.push(format!("{}:{e}", u.rel));
                BTreeMap::new()
            });
            let mut push = |target: Vec<String>, line: usize| {
                if library(&u) {
                    edges.push(PathEdge {
                        from: u.base.clone(),
                        target: target.clone(),
                        file: u.rel.to_string(),
                        line,
                    });
                }
                if target[0] != u.layer {
                    let test_only = (1..=target.len()).find(|k| test_items.contains(&target[..*k]));
                    let kit = test_only.is_some_and(|k| kit_paths.contains(&target[..k]));
                    let test_only = test_only.map(|k| target[..k].join("::"));
                    refs.push(Reference {
                        from: u.layer.clone(),
                        to: target[0].clone(),
                        item: target.join("::"),
                        file: u.rel.to_string(),
                        line,
                        test,
                        test_only,
                        kit,
                    });
                }
            };
            for p in &scan.paths {
                let Some(mut target) =
                    resolve_path(p, u.root, &aliases, &modules).filter(|t| !t.is_empty())
                else {
                    continue;
                };
                let head = target[0].clone();
                if !tops.contains(head.as_str()) {
                    target = match (macros.get(head.as_str()), root_names.get(head.as_str())) {
                        (Some(owner), _) => chained(&[owner.to_string()], &target),
                        (None, Some(Some(real))) => chained(real, &target[1..]),
                        (None, Some(None)) => continue,
                        (None, None) => chained(&["lib".to_string()], &target),
                    };
                }
                push(target, p.line);
            }
            for (line, name) in &scan.calls {
                if let Some(owner) = macros.get(name.as_str()) {
                    push(vec![owner.to_string(), name.clone()], *line);
                }
            }
            for (line, name) in scan
                .methods
                .iter()
                .filter(|(_, n)| !plain_fns.contains(n.as_str()))
            {
                for decl in test_methods.get(name.as_str()).into_iter().flatten() {
                    push((*decl).clone(), *line);
                }
            }
        }
    }
    (refs, edges, unread)
}

/// Every product reference between top-level modules of `files`, and what the scan could not read.
fn references(files: &[(String, String)]) -> (Vec<Reference>, Vec<String>) {
    let (refs, unread) = all_references(files);
    (refs.into_iter().filter(|r| !r.test).collect(), unread)
}

/// Every reason the tree breaks the layering: unplaced modules, unreadable shapes, new upward references, stale exceptions.
fn layer_verdict(files: &[(String, String)], layers: &[&str], exceptions: &[&str]) -> Vec<String> {
    let mut errors = Vec::new();
    let rank: BTreeMap<&str, usize> = layers.iter().enumerate().map(|(i, m)| (*m, i)).collect();
    if rank.len() != layers.len() {
        errors.push("LAYERS names a module twice".to_string());
    }
    let present: BTreeSet<&str> = files
        .iter()
        .map(|(rel, _)| {
            module_rel(rel)
                .split('/')
                .next()
                .unwrap()
                .trim_end_matches(".rs")
        })
        .collect();
    for module in &present {
        if !rank.contains_key(module) {
            errors.push(format!(
                "top-level module `{module}` is not placed: add it to LAYERS above everything it references"
            ));
        }
    }
    for module in rank.keys().filter(|m| !present.contains(*m)) {
        errors.push(format!(
            "LAYERS places `{module}`, which neither src/ nor rivet-core has: delete its line"
        ));
    }
    if exceptions.windows(2).any(|w| w[0] >= w[1]) {
        errors.push("EXCEPTIONS must be sorted and free of duplicates".to_string());
    }
    let (refs, unread) = references(files);
    errors.extend(unread);
    let listed: BTreeSet<&str> = exceptions.iter().copied().collect();
    let mut seen = BTreeSet::new();
    for r in &refs {
        let (Some(from), Some(to)) = (rank.get(r.from.as_str()), rank.get(r.to.as_str())) else {
            continue;
        };
        if to <= from {
            continue;
        }
        let key = format!("{} -> {}", r.from, r.item);
        if !listed.contains(key.as_str()) {
            errors.push(format!(
                "{}: `{}` (layer {from}) references `{}` in `{}` (layer {to}) above it: move the item \
                 down or pass it in from above",
                r.at(), r.from, r.item, r.to
            ));
        }
        seen.insert(key);
    }
    for stale in listed.iter().filter(|e| !seen.contains(**e)) {
        errors.push(format!(
            "stale exception `{stale}`: that upward reference is gone, delete its line from EXCEPTIONS"
        ));
    }
    errors
}

/// The pairs of top-level modules that reference each other, with the first reference of each direction.
fn cycles_in(refs: &[Reference]) -> BTreeMap<(String, String), (CycleKind, [Reference; 2])> {
    let first = |from: &str, to: &str, product: bool| -> Option<&Reference> {
        refs.iter()
            .filter(|r| r.from == from && r.to == to && (!product || !r.test))
            .min_by_key(|r| (r.test, &r.file, r.line))
    };
    let pairs: BTreeSet<(&str, &str)> = refs
        .iter()
        .map(|r| (r.from.as_str(), r.to.as_str()))
        .filter(|(from, to)| from < to)
        .collect();
    let mut out = BTreeMap::new();
    for (a, b) in pairs {
        let (Some(a_to_b), Some(b_to_a)) = (first(a, b, false), first(b, a, false)) else {
            continue;
        };
        let code = first(a, b, true).zip(first(b, a, true));
        let (kind, edges) = match code {
            Some((x, y)) => (CycleKind::Code, [x, y]),
            None => (CycleKind::TestOnly, [a_to_b, b_to_a]),
        };
        out.insert(
            (a.to_string(), b.to_string()),
            (kind, edges.map(Reference::clone)),
        );
    }
    out
}

/// One reference as the verdict names it: its edge, its file:line, and `(test)` when only test code makes it.
fn place(r: &Reference) -> String {
    let test = if r.test { " (test)" } else { "" };
    format!("{} -> {} at {}{test}", r.from, r.item, r.at())
}

/// Every reason the module cycles differ from the pin: a new pair, a pair that is gone or changed kind, a malformed row.
fn cycle_verdict(refs: &[Reference], pins: &[PinnedCycle]) -> Vec<String> {
    let mut errors = Vec::new();
    for w in pins.windows(2) {
        if (w[0].a, w[0].b) >= (w[1].a, w[1].b) {
            errors.push("CYCLES must be sorted by (a, b) and free of duplicates".to_string());
        }
    }
    for p in pins {
        if p.a >= p.b || !dated(p.reason) {
            errors.push(format!(
                "CYCLES row `{} <-> {}`: `a` sorts before `b` and the reason starts with `YYYY-MM-DD: `",
                p.a, p.b
            ));
        }
    }
    let found = cycles_in(refs);
    for ((a, b), (kind, [a_to_b, b_to_a])) in &found {
        let pinned = pins.iter().find(|p| p.a == a && p.b == b);
        let named = format!(
            "`{a} <-> {b}` ({kind:?}) via {}; {}",
            place(a_to_b),
            place(b_to_a)
        );
        match pinned.map(|p| p.kind) {
            None => errors.push(format!(
                "new module cycle {named}: cut one direction, or pin the pair in CYCLES with a dated reason"
            )),
            Some(CycleKind::TestOnly) if *kind == CycleKind::Code => errors.push(format!(
                "module cycle {named}: pinned as test-only, now meets in product code, cut the product edge"
            )),
            Some(CycleKind::Code) if *kind == CycleKind::TestOnly => errors.push(format!(
                "module cycle {named}: no longer meets in product code, change its CYCLES kind to TestOnly"
            )),
            Some(CycleKind::Code | CycleKind::TestOnly) => {}
        }
    }
    for p in pins
        .iter()
        .filter(|p| !found.contains_key(&(p.a.to_string(), p.b.to_string())))
    {
        errors.push(format!(
            "stale cycle pin `{} <-> {}`: the pair no longer references each other, delete its row from CYCLES",
            p.a, p.b
        ));
    }
    errors
}

/// Whether `reason` starts with `YYYY-MM-DD: `.
fn dated(reason: &str) -> bool {
    reason.split_once(": ").is_some_and(|(d, _)| {
        d.len() == 10
            && d.bytes().enumerate().all(|(i, c)| {
                matches!(i, 4 | 7) == (c == b'-') && (matches!(i, 4 | 7) || c.is_ascii_digit())
            })
    })
}

/// Every reason a `core` module references a module outside `core` (code or test) that `open` does not pin, and every stale or malformed pin.
fn core_verdict(
    refs: &[Reference],
    layers: &[&str],
    core: &[&str],
    open: &[(&str, &str)],
) -> Vec<String> {
    let mut errors = Vec::new();
    for m in core.iter().filter(|m| !layers.contains(m)) {
        errors.push(format!(
            "rivet-core names `{m}`, which LAYERS does not place"
        ));
    }
    if open.windows(2).any(|w| w[0].0 >= w[1].0) {
        errors.push("CORE_OPEN must be sorted and free of duplicates".to_string());
    }
    for (edge, reason) in open {
        if !dated(reason) {
            errors.push(format!(
                "CORE_OPEN row `{edge}`: the reason starts with `YYYY-MM-DD: `"
            ));
        }
    }
    let mut seen = BTreeSet::new();
    for r in refs
        .iter()
        .filter(|r| core.contains(&r.from.as_str()) && !core.contains(&r.to.as_str()))
    {
        let edge = format!("{} -> {}", r.from, r.to);
        if !open.iter().any(|(e, _)| *e == edge) {
            errors.push(format!(
                "{}: rivet-core module `{}` references `{}`, outside rivet-core: move the item into \
                 rivet-core, pass it in from above, or move the test to `{}`",
                place(r),
                r.from,
                r.item,
                r.to
            ));
        }
        seen.insert(edge);
    }
    for (edge, _) in open.iter().filter(|(e, _)| !seen.contains(*e)) {
        errors.push(format!(
            "stale CORE_OPEN row `{edge}`: rivet-core no longer references that module, delete its row"
        ));
    }
    errors
}

/// Every `#[cfg(test)]` item of `krate` (its modules `own`) a module outside it uses that the crate's `testkit` feature does not gate: the feature declares the rest, so no list pins them.
fn testkit_item_verdict(refs: &[Reference], krate: &str, own: &[&str]) -> Vec<String> {
    let mut seen = BTreeSet::new();
    refs.iter()
        .filter(|r| !own.contains(&r.from.as_str()) && own.contains(&r.to.as_str()) && !r.kit)
        .filter_map(|r| Some((r, r.test_only.as_ref()?)))
        .filter(|(_, item)| seen.insert(item.as_str()))
        .map(|(r, item)| {
            format!(
                "{}: `{}` uses `{item}`, a `#[cfg(test)]` item of {krate} that a crate above it cannot reach: \
                 gate it `#[cfg(any(test, feature = \"testkit\"))]` so the {krate} testkit feature declares it",
                place(r),
                r.from
            )
        })
        .collect()
}

/// The ADR-0044 placement rows as (module, crate): the first cell names the modules (`m.rs` or `m/`), the crate is the first name in backticks of the second.
fn adr_placements(adr: &str) -> Vec<(String, String)> {
    adr.lines()
        .filter_map(|l| {
            let mut cells = l.strip_prefix("| `")?.split(" | ");
            let modules = cells.next()?;
            let krate = cells.next()?.split('`').nth(1)?.to_string();
            let named = modules
                .split('`')
                .filter(|m| m.ends_with(".rs") || m.ends_with('/'))
                .map(|m| m.trim_end_matches(".rs").trim_end_matches('/').to_string());
            Some(named.map(|m| (m, krate.clone())).collect::<Vec<_>>())
        })
        .flatten()
        .collect()
}

/// Every reason the placement rows do not place each module of `layers` exactly once.
fn placement_verdict(placements: &[(String, String)], layers: &[&str]) -> Vec<String> {
    let mut errors = Vec::new();
    let mut seen = BTreeSet::new();
    for (m, _) in placements {
        let top = m.split('/').next().unwrap_or_default();
        if !layers.contains(&top) {
            errors.push(format!("ADR-0044 places `{m}`, which LAYERS does not name"));
        }
        if !seen.insert(m.as_str()) {
            errors.push(format!("ADR-0044 places `{m}` in more than one row"));
        }
    }
    for m in layers.iter().filter(|m| !seen.contains(*m)) {
        errors.push(format!(
            "`{m}` has no row in the ADR-0044 placement table: give it one, its crate decides what rivet-core may reference"
        ));
    }
    errors
}

/// The modules the placement rows put in `rivet-core`, sorted.
fn core_of(placements: &[(String, String)]) -> Vec<&str> {
    modules_of(placements, "rivet-core")
}

/// The modules the placement rows put in `krate`, sorted.
fn modules_of<'a>(placements: &'a [(String, String)], krate: &str) -> Vec<&'a str> {
    let mut modules: Vec<&str> = placements
        .iter()
        .filter(|(_, k)| k == krate)
        .map(|(m, _)| m.as_str())
        .collect();
    modules.sort_unstable();
    modules.dedup();
    modules
}

/// The placement row a module path sits in: the longest sub-module row (`top/sub`) that holds it, else its top-level module.
fn placement_unit(path: &[String], placements: &[(String, String)]) -> String {
    placements
        .iter()
        .map(|(m, _)| m)
        .filter(|m| m.contains('/'))
        .filter(|m| {
            let segs: Vec<&str> = m.split('/').collect();
            path.len() >= segs.len() && path.iter().zip(&segs).all(|(a, b)| a == b)
        })
        .max_by_key(|m| m.len())
        .cloned()
        .unwrap_or_else(|| path.first().cloned().unwrap_or_default())
}

/// The module path of a repo-relative source file: `source/postgres/mod.rs` is `source::postgres`, a crate root is empty.
fn module_path_of(rel: &str) -> Vec<String> {
    let inner = module_rel(rel);
    let mut path: Vec<String> = inner
        .trim_end_matches(".rs")
        .split('/')
        .map(str::to_string)
        .collect();
    if path.last().is_some_and(|p| p == "mod") || inner == "lib.rs" {
        path.pop();
    }
    path
}

/// `refs` with each end named by its placement row, so a sub-module placed in a crate of its own is graded as that crate's.
fn placed(refs: &[Reference], placements: &[(String, String)]) -> Vec<Reference> {
    refs.iter()
        .map(|r| {
            let from = module_path_of(&r.file);
            let to: Vec<String> = r.item.split("::").map(str::to_string).collect();
            Reference {
                from: if from.is_empty() {
                    r.from.clone()
                } else {
                    placement_unit(&from, placements)
                },
                to: placement_unit(&to, placements),
                ..r.clone()
            }
        })
        .collect()
}

/// The `rivet-*` packages the `[dependencies]` table of a crate manifest names.
fn rivet_dependencies(manifest: &str) -> Vec<String> {
    manifest
        .split("\n[")
        .filter(|table| table.starts_with("dependencies]"))
        .flat_map(str::lines)
        .filter_map(|l| l.split_once(" = ").map(|(name, _)| name.trim()))
        .filter(|name| name.starts_with("rivet-"))
        .map(str::to_string)
        .collect()
}

/// The `rivet-*` packages a crate manifest names in its `[dependencies]` and `[dev-dependencies]` tables.
fn rivet_dependencies_and_dev(manifest: &str) -> Vec<String> {
    manifest
        .split("\n[")
        .filter(|table| {
            table.starts_with("dependencies]") || table.starts_with("dev-dependencies]")
        })
        .flat_map(str::lines)
        .filter_map(|l| l.split_once(" = ").map(|(name, _)| name.trim()))
        .filter(|name| name.starts_with("rivet-"))
        .map(str::to_string)
        .collect()
}

/// Every `rivet-*` dependency, normal or dev, of an engine crate (`rivet-source-<engine>`) outside `allowed` (`rivet-source` and the crates below it).
fn engine_crate_verdict(
    manifests: &BTreeMap<String, String>,
    allowed: &BTreeSet<&str>,
) -> Vec<String> {
    manifests
        .iter()
        .filter(|(krate, _)| krate.starts_with("rivet-source-"))
        .flat_map(|(krate, manifest)| {
            rivet_dependencies_and_dev(manifest)
                .into_iter()
                .filter(|d| !allowed.contains(d.as_str()))
                .map(move |d| {
                    format!(
                        "crates/{krate}/Cargo.toml depends on `{d}`: an engine crate depends on `rivet-source` and the crates below it only, \
                         never on another engine crate or the bin (ADR-0044 rule 3)"
                    )
                })
        })
        .collect()
}

/// Every extracted crate under `crates/`, by package directory, with the `rivet-*` crates its manifest depends on.
fn crate_dependencies() -> BTreeMap<String, Vec<String>> {
    let repo = super::nonvacuity::repo_root();
    src_roots()
        .iter()
        .filter_map(|r| r.strip_prefix("crates/")?.strip_suffix("/src"))
        .map(|krate| {
            let manifest =
                std::fs::read_to_string(repo.join("crates").join(krate).join("Cargo.toml"))
                    .unwrap_or_else(|e| panic!("read crates/{krate}/Cargo.toml: {e}"));
            (krate.to_string(), rivet_dependencies(&manifest))
        })
        .collect()
}

/// `krate` and every crate it depends on, directly or through another extracted crate.
fn with_crates_below<'a>(
    deps: &'a BTreeMap<String, Vec<String>>,
    krate: &'a str,
) -> BTreeSet<&'a str> {
    let mut seen = BTreeSet::from([krate]);
    let mut open = vec![krate];
    while let Some(k) = open.pop() {
        for d in deps.get(k).into_iter().flatten() {
            if seen.insert(d.as_str()) {
                open.push(d.as_str());
            }
        }
    }
    seen
}

/// Every reference, code or test, from a module of `own` to a module outside `reachable` (the modules of `krate` and of the crates below it).
fn crate_reach_verdict(
    refs: &[Reference],
    krate: &str,
    own: &[&str],
    reachable: &[&str],
) -> Vec<String> {
    refs.iter()
        .filter(|r| own.contains(&r.from.as_str()) && !reachable.contains(&r.to.as_str()))
        .map(|r| {
            format!(
                "{}: {krate} module `{}` references `{}`, in a crate {krate} does not depend on: move the item down, \
                 pass it in from above, or move the test to `{}`",
                place(r),
                r.from,
                r.item,
                r.to
            )
        })
        .collect()
}

/// The placement rows of ADR-0044 in the tree.
fn tree_placements() -> Vec<(String, String)> {
    let adr = std::fs::read_to_string(
        super::nonvacuity::repo_root().join("docs/adr/0044-layered-crates-in-one-workspace.md"),
    )
    .expect("read ADR-0044");
    adr_placements(&adr)
}

/// Every `.rs` file under `dir` as (`root`-relative path, text), sorted.
pub(crate) fn read_rust_files(root: &Path, dir: &Path, out: &mut Vec<(String, String)>) {
    for e in std::fs::read_dir(dir).expect("read dir").flatten() {
        let p = e.path();
        if p.is_dir() {
            read_rust_files(root, &p, out);
        } else if p.extension().is_some_and(|x| x == "rs") {
            let rel = p
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            out.push((
                rel,
                std::fs::read_to_string(&p).expect("read a source file"),
            ));
        }
    }
    out.sort();
}

/// The `src/` directories of the workspace's product crates, repo-relative: the `rivet` package and every crate under `crates/`.
pub(crate) fn src_roots() -> Vec<String> {
    let repo = super::nonvacuity::repo_root();
    let mut roots = vec!["src".to_string()];
    let mut crates: Vec<String> = std::fs::read_dir(repo.join("crates"))
        .expect("read crates/")
        .flatten()
        .filter(|e| e.path().join("src").is_dir())
        .map(|e| format!("crates/{}/src", e.file_name().to_string_lossy()))
        .collect();
    crates.sort();
    roots.extend(crates);
    roots
}

/// The repo-relative `src/source` directories of `rivet-source` and of every engine crate (`rivet-source-<engine>`).
pub(crate) fn source_dirs() -> Vec<String> {
    let repo = super::nonvacuity::repo_root();
    src_roots()
        .iter()
        .filter(|r| in_a_source_crate(&format!("{r}/")))
        .map(|r| format!("{r}/source"))
        .filter(|d| repo.join(d).is_dir())
        .collect()
}

/// The files of every product crate's `src/`, as (repo-relative path, text), sorted.
pub(crate) fn src_files() -> Vec<(String, String)> {
    let repo = super::nonvacuity::repo_root();
    let mut files = Vec::new();
    read_rust_files(&repo, &repo.join("src"), &mut files);
    for root in src_roots().iter().skip(1) {
        read_rust_files(&repo, &repo.join(root), &mut files);
    }
    files.sort();
    files
}

/// The path of a repo-relative source file inside its crate's `src/`: one module tree, since the `rivet` root re-exports each `rivet-core` module under its own name.
fn module_rel(rel: &str) -> &str {
    rel.strip_prefix("src/")
        .or_else(|| {
            rel.strip_prefix("crates/")
                .and_then(|r| r.split_once("/src/"))
                .map(|(_, inner)| inner)
        })
        .unwrap_or(rel)
}

/// An in-memory tree for the scanner's own tests, its `src/`-relative paths made repo-relative.
fn in_memory_files(files: &[(&str, &str)]) -> Vec<(String, String)> {
    files
        .iter()
        .map(|(rel, text)| (format!("src/{rel}"), text.to_string()))
        .collect()
}

/// The `from -> item` keys of every reference found in an in-memory tree.
fn found_in(files: &[(&str, &str)]) -> Vec<String> {
    let (refs, unread) = references(&in_memory_files(files));
    assert_eq!(unread, Vec::<String>::new());
    let mut keys: Vec<String> = refs
        .iter()
        .map(|r| format!("{} -> {}", r.from, r.item))
        .collect();
    keys.sort();
    keys
}

#[test]
fn src_references_only_point_down_except_the_listed_ones() {
    let files = src_files();
    let layers: Vec<&str> = LAYERS.iter().map(|(m, _)| *m).collect();
    assert!(
        LAYERS.iter().all(|(_, what)| !what.trim().is_empty()),
        "every layer says what it is for"
    );
    let (refs, _) = references(&files);
    super::nonvacuity::require_enumerated(
        refs.len(),
        1000,
        "product references between top-level modules of src/",
        "the scanner in module_layer_guard.rs no longer reads the tree",
    );
    let rank = |m: &str| layers.iter().position(|l| *l == m);
    let up: Vec<&Reference> = refs
        .iter()
        .filter(|r| rank(&r.to) > rank(&r.from))
        .collect();
    let pairs: BTreeSet<(&str, &str)> = up
        .iter()
        .map(|r| (r.from.as_str(), r.to.as_str()))
        .collect();
    println!(
        "module layers: {} references between modules, {} upward occurrences, {} distinct upward \
         items (exceptions listed: {}), {} module pairs",
        refs.len(),
        up.len(),
        up.iter()
            .map(|r| (&r.from, &r.item))
            .collect::<BTreeSet<_>>()
            .len(),
        EXCEPTIONS.len(),
        pairs.len()
    );
    for r in &up {
        println!("upward | {} -> {} | {}", r.from, r.item, r.at());
    }
    let mut weight: BTreeMap<(&str, &str), (usize, BTreeSet<&str>)> = BTreeMap::new();
    for r in &refs {
        let pair = weight.entry((r.from.as_str(), r.to.as_str())).or_default();
        pair.0 += 1;
        pair.1.insert(r.item.as_str());
    }
    for ((from, to), (n, items)) in weight {
        println!("pair | {from} | {to} | {n} | {}", items.len());
    }
    let errors = layer_verdict(&files, &layers, EXCEPTIONS);
    assert!(errors.is_empty(), "\n{}", errors.join("\n"));
}

#[test]
fn module_cycles_are_the_pinned_ones() {
    let (refs, unread) = all_references(&src_files());
    assert_eq!(unread, Vec::<String>::new());
    let found = cycles_in(&refs);
    for ((a, b), (kind, [a_to_b, b_to_a])) in &found {
        println!(
            "cycle | {a} | {b} | {kind:?} | {} | {}",
            place(a_to_b),
            place(b_to_a)
        );
    }
    let errors = cycle_verdict(&refs, CYCLES);
    assert!(errors.is_empty(), "\n{}", errors.join("\n"));
}

#[test]
fn rivet_core_references_nothing_outside_it_except_the_open_rows() {
    let (refs, unread) = all_references(&src_files());
    assert_eq!(unread, Vec::<String>::new());
    let layers: Vec<&str> = LAYERS.iter().map(|(m, _)| *m).collect();
    let placements = tree_placements();
    let core = core_of(&placements);
    super::nonvacuity::require_enumerated(
        core.len(),
        10,
        "rivet-core modules of the ADR-0044 placement table",
        "adr_placements no longer reads the table",
    );
    for r in refs
        .iter()
        .filter(|r| core.contains(&r.from.as_str()) && !core.contains(&r.to.as_str()))
    {
        println!("core-open | {}", place(r));
    }
    let errors = core_verdict(&refs, &layers, &core, CORE_OPEN);
    assert!(errors.is_empty(), "\n{}", errors.join("\n"));
}

/// The repo-relative `src/` of the crate that holds the shared source code and the engine modules under `source`.
const SOURCE_CRATE_SRC: &str = "crates/rivet-source/src/";

/// Whether a repo-relative file sits in `rivet-source` or in an engine crate (`rivet-source-<engine>`).
fn in_a_source_crate(file: &str) -> bool {
    file.strip_prefix("crates/")
        .and_then(|r| r.split_once("/src/"))
        .is_some_and(|(c, _)| c == "rivet-source" || c.starts_with("rivet-source-"))
}

/// The engine module a library path sits in: `source::<engine>` and below.
fn engine_of<'a>(path: &'a [String], engines: &[String]) -> Option<&'a str> {
    match path {
        [top, engine, ..] if top == "source" && engines.contains(engine) => Some(engine.as_str()),
        _ => None,
    }
}

/// Every path a file of the source crate names, code or test, that reaches an engine module from shared source code or from another engine.
fn engine_edge_verdict(edges: &[PathEdge], engines: &[String]) -> Vec<String> {
    edges
        .iter()
        .filter(|e| in_a_source_crate(&e.file))
        .filter_map(|e| {
            let to = engine_of(&e.target, engines)?;
            let from = engine_of(&e.from, engines);
            (from != Some(to)).then(|| {
                let who = match from {
                    Some(other) => format!("the {other} engine module"),
                    None => format!("shared source code (`{}`)", e.from.join("::")),
                };
                format!(
                    "{}:{}: {who} names `{}`, inside the {to} engine module: ask the engine interface \
                     (`source::engine_interface::EngineInterface`) or move the item to a shared module",
                    e.file,
                    e.line,
                    e.target.join("::")
                )
            })
        })
        .collect()
}

#[test]
fn no_shared_source_code_or_other_engine_names_an_engine_module() {
    let files = src_files();
    let engines = super::engine_interface_ratchets::engine_module_names(&files);
    super::nonvacuity::require_enumerated(
        engines.len(),
        5,
        "engine modules under source",
        "engine_module_names no longer reads SourceType",
    );
    let (_, edges, unread) = scan_tree(&files, lex_for_modules);
    assert_eq!(unread, Vec::<String>::new());
    super::nonvacuity::require_enumerated(
        edges
            .iter()
            .filter(|e| engine_of(&e.from, &engines).is_some())
            .count(),
        1000,
        "paths named inside the engine modules",
        "scan_tree no longer reads the engine modules",
    );
    let errors = engine_edge_verdict(&edges, &engines);
    assert!(errors.is_empty(), "\n{}", errors.join("\n"));
}

#[test]
fn no_engine_crate_depends_on_another_engine_crate_or_on_a_crate_above_rivet_source() {
    let repo = super::nonvacuity::repo_root();
    let deps = crate_dependencies();
    let allowed = with_crates_below(&deps, "rivet-source");
    let manifests: BTreeMap<String, String> = deps
        .keys()
        .map(|krate| {
            let path = repo.join("crates").join(krate).join("Cargo.toml");
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            (krate.clone(), text)
        })
        .collect();
    super::nonvacuity::require_enumerated(
        manifests
            .keys()
            .filter(|k| k.starts_with("rivet-source-"))
            .count(),
        1,
        "engine crates (crates/rivet-source-<engine>)",
        "crate_dependencies no longer reads the engine crates",
    );
    assert_eq!(
        engine_crate_verdict(&manifests, &allowed),
        Vec::<String>::new()
    );
}

#[test]
fn an_engine_crate_naming_another_engine_crate_or_the_bin_is_named() {
    let allowed = BTreeSet::from(["rivet-core", "rivet-config", "rivet-source"]);
    let manifests = BTreeMap::from([
        (
            "rivet-source-pg".to_string(),
            "[package]\nname = \"rivet-source-pg\"\n\n[dependencies]\nrivet-source = { path = \"../rivet-source\" }\nrivet-source-my = { path = \"../rivet-source-my\" }\n\n[dev-dependencies]\nrivet-cli = { path = \"../..\" }\n".to_string(),
        ),
        (
            "rivet-source-my".to_string(),
            "[package]\nname = \"rivet-source-my\"\n\n[dependencies]\nrivet-source = { path = \"../rivet-source\" }\nrivet-core = { path = \"../rivet-core\" }\n".to_string(),
        ),
        (
            "rivet-load".to_string(),
            "[dependencies]\nrivet-state = { path = \"../rivet-state\" }\n".to_string(),
        ),
    ]);
    let named: Vec<String> = engine_crate_verdict(&manifests, &allowed)
        .iter()
        .map(|l| l.split(':').next().unwrap_or_default().to_string())
        .collect();
    assert_eq!(
        named,
        vec![
            "crates/rivet-source-pg/Cargo.toml depends on `rivet-source-my`",
            "crates/rivet-source-pg/Cargo.toml depends on `rivet-cli`",
        ]
    );
}

#[test]
fn a_shared_or_cross_engine_path_into_an_engine_module_is_named_and_its_own_engine_is_not() {
    let files = [
        (
            "source/mod.rs",
            "pub mod cdc;\npub mod pg;\npub mod my;\npub fn shared() {}\n",
        ),
        (
            "source/cdc/mod.rs",
            "fn f() { crate::source::pg::open(); }\nfn extern_crate_of_that_name() { ::pg::Error::new(); }\nfn through_the_crate_name() { ::rivet_source::source::my::g(); }\n",
        ),
        (
            "source/pg/mod.rs",
            "pub fn open() { super::shared(); crate::source::pg::open(); }\n",
        ),
        (
            "source/my/mod.rs",
            "pub fn g() { super::pg::open(); }\n#[cfg(test)]\nmod tests { fn t() { crate::source::pg::open(); } }\n",
        ),
    ];
    let tree: Vec<(String, String)> = files
        .iter()
        .map(|(rel, text)| (format!("{SOURCE_CRATE_SRC}{rel}"), text.to_string()))
        .collect();
    let (_, edges, unread) = scan_tree(&tree, lex_for_modules);
    assert_eq!(unread, Vec::<String>::new());
    let engines = vec!["pg".to_string(), "my".to_string()];
    let found: Vec<String> = engine_edge_verdict(&edges, &engines)
        .iter()
        .map(|l| l.split(": ask").next().unwrap_or_default().to_string())
        .collect();
    assert_eq!(
        found,
        vec![
            format!(
                "{SOURCE_CRATE_SRC}source/cdc/mod.rs:1: shared source code (`source::cdc`) names `source::pg::open`, inside the pg engine module"
            ),
            format!(
                "{SOURCE_CRATE_SRC}source/cdc/mod.rs:3: shared source code (`source::cdc`) names `source::my::g`, inside the my engine module"
            ),
            format!(
                "{SOURCE_CRATE_SRC}source/my/mod.rs:1: the my engine module names `source::pg::open`, inside the pg engine module"
            ),
            format!(
                "{SOURCE_CRATE_SRC}source/my/mod.rs:3: the my engine module names `source::pg::open`, inside the pg engine module"
            ),
        ]
    );
}

/// The placement rows whose files sit under `root` (a repo-relative `src/` directory), crate roots left out.
fn top_modules_under(
    files: &[(String, String)],
    root: &str,
    placements: &[(String, String)],
) -> BTreeSet<String> {
    files
        .iter()
        .filter(|(rel, _)| rel.strip_prefix(root).is_some_and(|r| r.starts_with('/')))
        .map(|(rel, _)| module_path_of(rel))
        .filter(|path| !path.is_empty())
        .filter(|path| !matches!(path[0].as_str(), "lib" | "main" | "bin"))
        .map(|path| placement_unit(&path, placements))
        .collect()
}

#[test]
fn every_extracted_crate_holds_exactly_its_rows_of_the_placement_table() {
    let placements = tree_placements();
    let files = src_files();
    let deps = crate_dependencies();
    super::nonvacuity::require_enumerated(
        deps.len(),
        3,
        "extracted crates under crates/",
        "crate_dependencies no longer reads crates/",
    );
    let mut every = 0;
    for krate in deps.keys() {
        let rows: BTreeSet<String> = modules_of(&placements, krate)
            .into_iter()
            .map(str::to_string)
            .collect();
        let in_crate = top_modules_under(&files, &format!("crates/{krate}/src"), &placements);
        every += in_crate.len();
        assert_eq!(
            in_crate, rows,
            "crates/{krate}/src holds a module the placement table does not put in {krate}, or misses one it does"
        );
        let left: Vec<String> = top_modules_under(&files, "src", &placements)
            .intersection(&rows)
            .cloned()
            .collect();
        assert_eq!(
            left,
            Vec::<String>::new(),
            "a {krate} module is still under src/"
        );
    }
    super::nonvacuity::require_enumerated(
        every,
        15,
        "top-level modules of the extracted crates",
        "src_files no longer reads the crates",
    );
}

#[test]
fn every_crate_above_rivet_core_references_only_its_own_modules_and_those_of_the_crates_below_it() {
    let (refs, unread) = all_references(&src_files());
    assert_eq!(unread, Vec::<String>::new());
    let placements = tree_placements();
    let refs = placed(&refs, &placements);
    let deps = crate_dependencies();
    let mut errors = Vec::new();
    let mut graded = 0;
    for krate in deps.keys().filter(|k| *k != "rivet-core") {
        let own = modules_of(&placements, krate);
        let reachable: Vec<&str> = with_crates_below(&deps, krate)
            .into_iter()
            .flat_map(|k| modules_of(&placements, k))
            .collect();
        graded += refs
            .iter()
            .filter(|r| own.contains(&r.from.as_str()))
            .count();
        errors.extend(crate_reach_verdict(&refs, krate, &own, &reachable));
    }
    super::nonvacuity::require_enumerated(
        graded,
        100,
        "references from the crates above rivet-core",
        "all_references no longer reads crates/",
    );
    assert!(errors.is_empty(), "\n{}", errors.join("\n"));
}

#[test]
fn every_module_has_exactly_one_row_in_the_adr_placement_table() {
    let placements = tree_placements();
    super::nonvacuity::require_enumerated(
        placements.len(),
        30,
        "rows of the ADR-0044 placement table",
        "adr_placements no longer reads the table",
    );
    let layers: Vec<&str> = LAYERS.iter().map(|(m, _)| *m).collect();
    assert_eq!(
        placement_verdict(&placements, &layers),
        Vec::<String>::new()
    );
}

#[test]
fn no_module_outside_a_crate_uses_a_test_only_item_its_testkit_feature_does_not_gate() {
    let (refs, unread) = all_references(&src_files());
    assert_eq!(unread, Vec::<String>::new());
    let placements = tree_placements();
    let refs = placed(&refs, &placements);
    let deps = crate_dependencies();
    let mut errors = Vec::new();
    for krate in deps.keys() {
        let own = modules_of(&placements, krate);
        errors.extend(testkit_item_verdict(&refs, krate, &own));
    }
    assert_eq!(errors, Vec::<String>::new());
}

#[test]
fn a_crate_manifest_names_its_rivet_dependencies_and_a_reference_past_them_is_named() {
    let manifest = "[package]\nname = \"rivet-mid\"\n\n[dependencies]\nanyhow = \"1\"\nrivet-low = { path = \"../rivet-low\" }\n\n[dev-dependencies]\nrivet-kit = { path = \"../rivet-kit\" }\n";
    assert_eq!(rivet_dependencies(manifest), vec!["rivet-low"]);
    let deps = BTreeMap::from([
        ("rivet-low".to_string(), Vec::new()),
        ("rivet-mid".to_string(), vec!["rivet-low".to_string()]),
        ("rivet-top".to_string(), vec!["rivet-mid".to_string()]),
    ]);
    assert_eq!(
        with_crates_below(&deps, "rivet-top"),
        BTreeSet::from(["rivet-low", "rivet-mid", "rivet-top"])
    );
    let files = [
        ("lib.rs", "pub mod low;\npub mod mid;\npub mod high;\n"),
        ("low.rs", "pub fn a() {}\n"),
        (
            "mid.rs",
            "pub fn b() { crate::low::a(); }\n#[cfg(test)]\nmod tests { fn t() { crate::high::up(); } }\n",
        ),
        ("high.rs", "pub fn up() {}\n"),
    ];
    let (refs, unread) = all_references(&in_memory_files(&files));
    assert_eq!(unread, Vec::<String>::new());
    let errors = crate_reach_verdict(&refs, "rivet-mid", &["mid"], &["low", "mid"]);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].starts_with(
            "mid -> high::up at src/mid.rs:3 (test): rivet-mid module `mid` references `high::up`"
        ),
        "{errors:?}"
    );
    assert_eq!(
        crate_reach_verdict(&refs, "rivet-mid", &["mid"], &["low", "mid", "high"]),
        Vec::<String>::new()
    );
}

#[test]
fn a_placement_table_missing_doubling_or_inventing_a_module_fails() {
    let adr = "| Module | Crate |\n|---|---|\n| `low.rs`, `mid/` | `rivet-core` | x |\n| `high/` | the `rivet` bin | x |\n| `rivet-core` | `low` | x |\n";
    let placements = adr_placements(adr);
    assert_eq!(
        placements,
        vec![
            ("low".to_string(), "rivet-core".to_string()),
            ("mid".to_string(), "rivet-core".to_string()),
            ("high".to_string(), "rivet".to_string()),
        ]
    );
    assert_eq!(core_of(&placements), vec!["low", "mid"]);
    assert_eq!(
        placement_verdict(&placements, &["low", "mid", "high"]),
        Vec::<String>::new()
    );
    assert_eq!(
        placement_verdict(&placements[1..], &["low", "mid", "high"]),
        vec![
            "`low` has no row in the ADR-0044 placement table: give it one, its crate decides what rivet-core may reference"
        ]
    );
    let doubled = [placements.clone(), placements[..1].to_vec()].concat();
    assert_eq!(
        placement_verdict(&doubled, &["low", "mid", "high"]),
        vec!["ADR-0044 places `low` in more than one row"]
    );
    assert_eq!(
        placement_verdict(&placements, &["low", "high"]),
        vec!["ADR-0044 places `mid`, which LAYERS does not name"]
    );
}

#[test]
fn a_test_item_used_from_another_crate_is_declared_by_its_testkit_gate() {
    let files = [
        (
            "lib.rs",
            "pub mod low;\npub mod high;\n#[cfg(any(test, feature = \"testkit\"))]\nmod kit;\n",
        ),
        (
            "low.rs",
            "pub fn a() {}\n#[cfg(test)]\npub(crate) fn helper() {}\n#[cfg(any(test, feature = \"testkit\"))]\npub fn shared() {}\n",
        ),
        ("kit.rs", "pub fn k() {}\n"),
        (
            "high.rs",
            "pub fn up() { crate::low::a(); }\n#[cfg(test)]\nmod tests {\n    fn t() { crate::low::shared(); crate::kit::k(); }\n}\n",
        ),
    ];
    let (refs, unread) = all_references(&in_memory_files(&files));
    assert_eq!(unread, Vec::<String>::new());
    let own = ["kit", "low"];
    assert_eq!(
        testkit_item_verdict(&refs, "rivet-low", &own),
        Vec::<String>::new()
    );
    let mut ungated = files;
    ungated[0].1 = "pub mod low;\npub mod high;\n#[cfg(test)]\nmod kit;\n";
    ungated[1].1 = "pub fn a() {}\n#[cfg(test)]\npub fn shared() {}\n";
    let (refs, _) = all_references(&in_memory_files(&ungated));
    let errors = testkit_item_verdict(&refs, "rivet-low", &own);
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(errors[0].contains("uses `low::shared`"), "{errors:?}");
    assert!(errors[1].contains("uses `kit`"), "{errors:?}");
}

#[test]
fn a_test_item_reached_through_a_re_export_is_declared_by_its_testkit_gate() {
    let tree = |gate: &str, reexport: &str| {
        let files = [
            ("lib.rs", "pub mod low;\npub mod high;\n"),
            ("low/mod.rs", &format!("mod export;\n{reexport}\n")),
            (
                "low/export.rs",
                &format!("pub fn a() {{}}\n{gate}\npub fn sample() {{}}\n"),
            ),
            (
                "high.rs",
                "#[cfg(test)]\nmod tests { fn t() { crate::low::sample(); } }\n",
            ),
        ];
        let (refs, unread) = all_references(&in_memory_files(&files));
        assert_eq!(unread, Vec::<String>::new());
        testkit_item_verdict(&refs, "rivet-low", &["low"])
    };
    for reexport in [
        "pub use export::*;",
        "pub use export::sample;",
        "pub use self::export::sample as sample;",
    ] {
        assert_eq!(
            tree("#[cfg(any(test, feature = \"testkit\"))]", reexport),
            Vec::<String>::new(),
            "{reexport}"
        );
        let errors = tree("#[cfg(test)]", reexport);
        assert_eq!(errors.len(), 1, "{reexport}: {errors:?}");
        assert!(errors[0].contains("uses `low::sample`"), "{errors:?}");
    }
}

#[test]
fn a_test_method_called_from_another_crate_is_declared_by_its_testkit_gate() {
    let tree = |method_gate: &str, block_gate: &str, other: &str| {
        let files = [
            ("lib.rs", "pub mod low;\npub mod high;\n"),
            (
                "low.rs",
                &format!(
                    "pub struct S;\nimpl S {{\n    {method_gate}\n    pub fn forget(&self) {{}}\n    pub fn kept(&self) {{}}\n}}\n{block_gate}\nimpl S {{\n    pub fn whole(&mut self) {{}}\n}}\n{other}"
                ),
            ),
            (
                "high.rs",
                "#[cfg(test)]\nmod tests { fn t(s: &mut crate::low::S) { s.kept(); s.forget(); s.whole::<u8>(); } }\n",
            ),
        ];
        let (refs, unread) = all_references(&in_memory_files(&files));
        assert_eq!(unread, Vec::<String>::new());
        testkit_item_verdict(&refs, "rivet-low", &["low"])
    };
    let kit = "#[cfg(any(test, feature = \"testkit\"))]";
    assert_eq!(tree(kit, kit, ""), Vec::<String>::new());
    let errors = tree("#[cfg(test)]", kit, "");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("uses `low::forget`"), "{errors:?}");
    let errors = tree(kit, "#[cfg(test)]", "");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("uses `low::whole`"), "{errors:?}");
    let inner = tree_in_gated_block();
    assert_eq!(inner.len(), 1, "{inner:?}");
    assert!(inner[0].contains("uses `low::forget`"), "{inner:?}");
    assert_eq!(
        tree(
            "#[cfg(test)]",
            kit,
            "pub struct Other;\nimpl Other { pub fn forget(&self) {} }\n"
        ),
        Vec::<String>::new(),
        "a name another type declares without a gate is not told apart from it"
    );
}

/// A method that carries its own `#[cfg(test)]` inside an impl block the testkit feature gates.
fn tree_in_gated_block() -> Vec<String> {
    let files = [
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        (
            "low.rs",
            "pub struct S;\n#[cfg(any(test, feature = \"testkit\"))]\nimpl S {\n    #[cfg(test)]\n    pub fn forget(&self) {}\n    pub fn kept(&self) {}\n}\n",
        ),
        (
            "high.rs",
            "#[cfg(test)]\nmod tests { fn t(s: &crate::low::S) { s.kept(); s.forget(); } }\n",
        ),
    ];
    let (refs, unread) = all_references(&in_memory_files(&files));
    assert_eq!(unread, Vec::<String>::new());
    testkit_item_verdict(&refs, "rivet-low", &["low"])
}

#[test]
fn the_testkit_gate_has_exactly_one_shape() {
    let gate = |attr: &str| {
        let toks = lex_for_modules(attr);
        let open = toks
            .iter()
            .position(|(t, _)| *t == Tok::Punct('['))
            .unwrap();
        let close = closer_of(&toks, open);
        test_gate(&toks[open + 1..close])
    };
    assert_eq!(gate("#[cfg(any(test, feature = \"testkit\"))]"), Some(true));
    assert_eq!(
        gate("#[cfg(not(any(test, feature = \"testkit\")))]"),
        Some(false)
    );
    for wrong in [
        "#[cfg(all(test, feature = \"testkit\"))]",
        "#[cfg(any(feature = \"testkit\", test))]",
        "#[cfg(feature = \"testkit\")]",
        "#[cfg(any(test, feature = \"testkit\", feature = \"seeded\"))]",
        "#[cfg(not(all(test, feature = \"testkit\")))]",
    ] {
        assert_eq!(gate(wrong), None, "{wrong}");
    }
    let files = [
        ("lib.rs", "pub mod low;\n"),
        (
            "low.rs",
            "#[cfg(all(test, feature = \"testkit\"))]\npub fn x() {}\n",
        ),
    ];
    let (_, unread) = all_references(&in_memory_files(&files));
    assert_eq!(unread.len(), 1, "{unread:?}");
    assert!(
        unread[0].contains("names `testkit` and is not exactly"),
        "{unread:?}"
    );
}

#[test]
fn a_core_reference_outside_core_is_named_and_a_stale_open_row_fails() {
    let files = [
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        (
            "low.rs",
            "pub fn a() {}\n#[cfg(test)]\nmod tests { fn t() { crate::high::up(); } }\n",
        ),
        ("high.rs", "pub fn up() {}\n"),
    ];
    let (refs, unread) = all_references(&in_memory_files(&files));
    assert_eq!(unread, Vec::<String>::new());
    let layers = ["low", "high", "lib"];
    let errors = core_verdict(&refs, &layers, &["low"], &[]);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].starts_with("low -> high::up at src/low.rs:3 (test): rivet-core module `low`"),
        "{errors:?}"
    );
    let pinned = [("low -> high", "2026-12-14: pinned")];
    assert_eq!(
        core_verdict(&refs, &layers, &["low"], &pinned),
        Vec::<String>::new()
    );
    let stale = [("low -> lib", "2026-12-14: gone")];
    let errors = core_verdict(&refs, &layers, &["low"], &[pinned[0], stale[0]]);
    assert_eq!(
        errors,
        vec![
            "stale CORE_OPEN row `low -> lib`: rivet-core no longer references that module, delete its row"
        ]
    );
    let errors = core_verdict(
        &refs,
        &layers,
        &["low", "nowhere"],
        &[("low -> high", "undated")],
    );
    assert_eq!(errors.len(), 2, "{errors:?}");
}

/// The cycle verdict of an in-memory tree against `pins`.
fn cycles_of(files: &[(&str, &str)], pins: &[PinnedCycle]) -> Vec<String> {
    let (refs, unread) = all_references(&in_memory_files(files));
    assert_eq!(unread, Vec::<String>::new());
    cycle_verdict(&refs, pins)
}

#[test]
fn a_new_cycle_is_named_with_one_place_per_direction() {
    let files = [
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", "pub fn a() {}\nfn b() { crate::high::up(); }\n"),
        ("high.rs", "pub fn up() {}\n\nfn c() { crate::low::a(); }\n"),
    ];
    assert_eq!(
        cycles_of(&files, &[]),
        vec![
            "new module cycle `high <-> low` (Code) via high -> low::a at src/high.rs:3; low -> high::up at \
             src/low.rs:2: cut one direction, or pin the pair in CYCLES with a dated reason"
        ]
    );
}

#[test]
fn a_vanished_or_lowered_cycle_fails_until_its_pin_follows() {
    let pin = |kind| {
        [PinnedCycle {
            a: "high",
            b: "low",
            kind,
            reason: "2026-12-12: a test pair",
        }]
    };
    let both = [
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", "fn b() { crate::high::up(); }\n"),
        ("high.rs", "fn c() { crate::low::a(); }\n"),
    ];
    assert_eq!(
        cycles_of(&both, &pin(CycleKind::Code)),
        Vec::<String>::new()
    );
    let one_way = [
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", "fn b() { crate::high::up(); }\n"),
        ("high.rs", "\n"),
    ];
    assert_eq!(
        cycles_of(&one_way, &pin(CycleKind::Code)),
        vec![
            "stale cycle pin `high <-> low`: the pair no longer references each other, delete its row \
             from CYCLES"
        ]
    );
    let test_back = [
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", "fn b() { crate::high::up(); }\n"),
        (
            "high.rs",
            "#[cfg(test)]\nmod tests { fn c() { crate::low::a(); } }\n",
        ),
    ];
    let lowered = cycles_of(&test_back, &pin(CycleKind::Code));
    assert_eq!(lowered.len(), 1, "{lowered:?}");
    assert!(
        lowered[0].starts_with("module cycle `high <-> low` (TestOnly) via high -> low::a at src/high.rs:2 (test); low -> high::up at src/low.rs:1: no longer meets in product code"),
        "{lowered:?}"
    );
    assert_eq!(
        cycles_of(&test_back, &pin(CycleKind::TestOnly)),
        Vec::<String>::new()
    );
    let raised = cycles_of(&both, &pin(CycleKind::TestOnly));
    assert!(
        raised[0].contains("pinned as test-only, now meets in product code"),
        "{raised:?}"
    );
}

#[test]
fn a_cycle_row_with_no_date_or_out_of_order_fails() {
    let files = [("lib.rs", "pub mod low;\n"), ("low.rs", "\n")];
    let row = |a, b, reason| PinnedCycle {
        a,
        b,
        kind: CycleKind::Code,
        reason,
    };
    let errors = cycles_of(
        &files,
        &[
            row("low", "high", "2026-12-12: x"),
            row("a", "b", "no date"),
        ],
    );
    assert!(
        errors.iter().any(|e| e.contains("sorted by (a, b)")),
        "{errors:?}"
    );
    assert_eq!(
        errors
            .iter()
            .filter(|e| e.contains("`YYYY-MM-DD: `"))
            .count(),
        2,
        "{errors:?}"
    );
}

#[test]
fn the_testing_reference_names_the_same_order() {
    let order: Vec<&str> = LAYERS.iter().map(|(m, _)| *m).collect();
    let line = format!("`{}`", order.join(" < "));
    let doc = super::nonvacuity::subject_text("docs/reference/testing.md");
    assert!(
        doc.contains(&line),
        "docs/reference/testing.md, \"Module layers\", must name the order of LAYERS:\n{line}"
    );
}

#[test]
fn an_upward_reference_through_a_workspace_crate_name_with_a_leading_colon_pair_is_named() {
    let files = in_memory_files(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        (
            "low.rs",
            "fn b() { ::rivet_core::high::up(); }\nfn c() { ::mysql::Error::new(); }\n",
        ),
        ("high.rs", "pub fn up() {}\n"),
    ]);
    assert_eq!(
        layer_verdict(&files, &["low", "high", "lib"], &[]),
        vec![
            "src/low.rs:1: `low` (layer 0) references `high::up` in `high` (layer 1) above it: move \
             the item down or pass it in from above"
        ]
    );
}

#[test]
fn a_new_upward_reference_is_named_with_its_place_and_both_layers() {
    let files = in_memory_files(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        (
            "low.rs",
            "pub fn a() {}\n\nfn b() {\n    crate::high::up();\n}\n",
        ),
        ("high.rs", "pub fn up() { crate::low::a(); }\n"),
    ]);
    let layers = ["low", "high", "lib"];
    assert_eq!(
        layer_verdict(&files, &layers, &[]),
        vec![
            "src/low.rs:4: `low` (layer 0) references `high::up` in `high` (layer 1) above it: move \
             the item down or pass it in from above"
        ]
    );
    assert_eq!(
        layer_verdict(&files, &layers, &["low -> high::up"]),
        Vec::<String>::new()
    );
}

#[test]
fn a_stale_exception_fails_so_the_list_only_shrinks() {
    let files = in_memory_files(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", "pub fn a() {}\n"),
        ("high.rs", "pub fn up() { crate::low::a(); }\n"),
    ]);
    let layers = ["low", "high", "lib"];
    let errors = layer_verdict(&files, &layers, &["low -> high::up"]);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].starts_with("stale exception `low -> high::up`"),
        "{errors:?}"
    );
    let downward = layer_verdict(&files, &layers, &["high -> low::a"]);
    assert!(
        downward[0].starts_with("stale exception `high -> low::a`"),
        "{downward:?}"
    );
    let unsorted = layer_verdict(&files, &layers, &["b -> x", "a -> x"]);
    assert!(unsorted[0].contains("sorted"), "{unsorted:?}");
}

#[test]
fn an_unplaced_or_vanished_module_fails() {
    let files = in_memory_files(&[
        ("lib.rs", "pub mod low;\npub mod fresh;\n"),
        ("low.rs", "pub fn a() {}\n"),
        ("fresh/mod.rs", "pub fn f() { crate::low::a(); }\n"),
    ]);
    let errors = layer_verdict(&files, &["low", "gone", "lib"], &[]);
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(
        errors[0].starts_with("top-level module `fresh` is not placed"),
        "{errors:?}"
    );
    assert!(errors[1].starts_with("LAYERS places `gone`"), "{errors:?}");
    let twice = layer_verdict(&files, &["low", "fresh", "low", "lib"], &[]);
    assert!(twice[0].contains("twice"), "{twice:?}");
}

#[test]
fn every_use_tree_shape_is_read() {
    let low = "\
use crate::{high::format_bytes, low::own, error::Result};
use crate::high::{self, deep::{Thing, Other as Renamed}, *};
pub use crate::high::deep as d;
pub(crate) use ::std::fmt;
use super::high::by_super;
use std::collections::{BTreeMap, BTreeSet};
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\npub mod error;\n"),
        ("low.rs", low),
        ("high/mod.rs", "pub mod deep;\n"),
        ("high/deep.rs", "\n"),
        ("error.rs", "\n"),
    ]);
    assert_eq!(
        found,
        vec![
            "low -> error::Result",
            "low -> high",
            "low -> high::*",
            "low -> high::by_super",
            "low -> high::deep",
            "low -> high::deep::Other",
            "low -> high::deep::Thing",
            "low -> high::format_bytes",
        ]
    );
}

#[test]
fn a_name_bound_to_a_module_carries_its_later_paths() {
    let low = "\
use crate::high;
use crate::high::deep as d;
use high::deep::Chained;
fn f() -> high::Kind {
    let _ = d::make::<u8>();
    other::thing()
}
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", low),
        ("high/mod.rs", "pub mod deep;\n"),
        ("high/deep.rs", "\n"),
    ]);
    assert_eq!(
        found,
        vec![
            "low -> high",
            "low -> high::Kind",
            "low -> high::deep",
            "low -> high::deep::Chained",
            "low -> high::deep::make",
        ]
    );
}

#[test]
fn super_chains_and_inline_modules_resolve_from_where_they_stand() {
    let nested = "\
use super::super::high::A;
mod inner {
    use super::super::super::high::B;
    fn f() { super::sibling(); super::super::super::high::c(); }
}
fn g() { self::inner::f(); }
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low/mod.rs", "mod nested;\n"),
        ("low/nested.rs", nested),
        ("high.rs", "\n"),
    ]);
    assert_eq!(
        found,
        vec!["low -> high::A", "low -> high::B", "low -> high::c"]
    );
}

#[test]
fn test_only_code_is_not_product_code() {
    let low = "\
#[cfg(test)]
use crate::high::{OnlyInTests, Too};
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) mod fixtures;
#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn helper<A, B>(x: [u8; 2]) -> crate::high::T { crate::high::t() }
#[cfg(all(test, feature = \"x\"))]
impl S { fn f() { crate::high::t(); } }
struct S {
    #[cfg(test)]
    probe: crate::high::Probe,
    real: crate::high::Real,
}
#[cfg(not(test))]
fn shipped() { crate::high::shipped(); }
#[cfg(test)]
mod inline {
    fn f() { let s = \"}\"; let c = '}'; let r = r#\"}\"#; crate::high::t(); }
}
fn after() { crate::high::after(); }
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low/mod.rs", low),
        ("low/tests.rs", "use crate::high::InTestFile;\n"),
        ("low/tests/deep.rs", "use crate::high::InTestDir;\n"),
        ("low/fixtures/mod.rs", "use crate::high::InFixtures;\n"),
        (
            "low/whole.rs",
            "#![cfg(test)]\nuse crate::high::InWholeFile;\n",
        ),
        ("high.rs", "\n"),
    ]);
    assert_eq!(
        found,
        vec![
            "low -> high::Real",
            "low -> high::after",
            "low -> high::shipped"
        ]
    );
}

#[test]
fn a_gated_field_ends_at_its_comma_whatever_follows_pub() {
    let low = "\
pub struct Named { #[cfg(test)] pub a: u8, pub b: crate::high::Named }
pub struct Raw { #[cfg(test)] pub r#type: u8, pub c: crate::high::Raw }
pub struct Scoped { #[cfg(test)] pub(crate) d: u8, pub(in crate) e: crate::high::Scoped }
pub struct Pair { #[cfg(test)] pub p: (u8, crate::high::Gated), pub q: crate::high::Pair }
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", low),
        ("high.rs", "\n"),
    ]);
    assert_eq!(
        found,
        vec![
            "low -> high::Named",
            "low -> high::Pair",
            "low -> high::Raw",
            "low -> high::Scoped",
        ]
    );
}

#[test]
fn a_keyword_opens_an_item_only_with_an_item_shape() {
    let shapes = [
        ("fn f<A, B>() {}", true),
        ("pub(crate) async fn f() {}", true),
        ("unsafe extern \"C\" fn f() {}", true),
        ("unsafe impl T for S {}", true),
        ("extern crate x;", true),
        ("extern \"C\" { fn g(); }", true),
        ("union U { a: u8 }", true),
        ("macro_rules! m { () => {}; }", true),
        ("const N: usize = 1;", true),
        ("let a = 1;", true),
        ("fn() -> u8", false),
        ("pub fn() -> u8", false),
        ("unsafe extern \"C\" fn()", false),
        ("extern \"C\" fn(u8)", false),
        ("union: u8", false),
        ("pub union: u8", false),
        ("union", false),
        ("union as u8", false),
        ("macro_rules: u8", false),
        ("r#type: u8", false),
        ("r#fn: u8", false),
        ("unsafe { f() }", false),
        ("async move { f() }", false),
    ];
    for (text, item) in shapes {
        let toks = lex_for_modules(text);
        let at = after_visibility(&toks, 0);
        assert_eq!(starts_item(&toks, at), item, "{text}");
    }
}

#[test]
fn a_gated_element_whose_first_word_is_a_keyword_ends_at_its_comma() {
    let low = "\
pub struct Weak { #[cfg(test)] union: u8, b: crate::high::Weak }
pub struct Pub { #[cfg(test)] pub union: u8, b: crate::high::Pub }
pub struct Mac { #[cfg(test)] macro_rules: u8, b: crate::high::Mac }
pub enum Var { #[cfg(test)] union, B(crate::high::Var) }
fn shorthand() { S { #[cfg(test)] union, b: crate::high::Shorthand }; }
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", low),
        ("high.rs", "\n"),
    ]);
    assert_eq!(
        found,
        vec![
            "low -> high::Mac",
            "low -> high::Pub",
            "low -> high::Shorthand",
            "low -> high::Var",
            "low -> high::Weak",
        ]
    );
}

/// Words that stay as written whatever the spelling: a keyword or a contextual keyword has no raw form.
const KEYWORDS: &[&str] = &[
    "_",
    "abstract",
    "as",
    "async",
    "await",
    "become",
    "box",
    "break",
    "const",
    "continue",
    "crate",
    "do",
    "dyn",
    "else",
    "enum",
    "extern",
    "false",
    "final",
    "fn",
    "for",
    "gen",
    "if",
    "impl",
    "in",
    "let",
    "loop",
    "macro",
    "macro_rules",
    "match",
    "mod",
    "move",
    "mut",
    "override",
    "priv",
    "pub",
    "ref",
    "return",
    "self",
    "Self",
    "static",
    "struct",
    "super",
    "trait",
    "true",
    "try",
    "type",
    "typeof",
    "union",
    "unsafe",
    "unsized",
    "use",
    "virtual",
    "where",
    "while",
    "yield",
];

/// `lex_for_modules` with every name that has a raw spelling written raw.
fn spelled_raw(text: &str) -> Toks {
    lex_for_modules(text)
        .into_iter()
        .map(|(t, line)| {
            let raw = match &t {
                Tok::Ident(w) => (!KEYWORDS.contains(&w.as_str())).then(|| Tok::Raw(w.clone())),
                Tok::Raw(_) | Tok::Sep | Tok::Punct(_) | Tok::Lit(_) => None,
            };
            (raw.unwrap_or(t), line)
        })
        .collect()
}

/// Every reference and unread shape as one sorted line each.
fn verdict_lines((refs, unread): (Vec<Reference>, Vec<String>)) -> Vec<String> {
    let mut lines: Vec<String> = refs
        .iter()
        .map(|r| {
            format!(
                "{} -> {} at {}:{} test={}",
                r.from, r.item, r.file, r.line, r.test
            )
        })
        .chain(unread.into_iter().map(|u| format!("unread {u}")))
        .collect();
    lines.sort();
    lines
}

#[test]
fn spelling_every_name_raw_changes_no_verdict_on_the_tree() {
    let files = src_files();
    let plain = verdict_lines(all_references_with(&files, lex_for_modules));
    let raw = verdict_lines(all_references_with(&files, spelled_raw));
    super::nonvacuity::require_enumerated(
        plain.len(),
        1000,
        "references the guard reads from src/",
        "the scanner in module_layer_guard.rs no longer reads the tree",
    );
    assert_eq!(plain, raw);
}

#[test]
fn a_raw_spelled_attribute_name_reads_like_the_plain_one() {
    let files = |attrs: &str| {
        in_memory_files(&[
            ("lib.rs", &format!("{attrs}\nmod seeded;\npub mod user;\n")),
            ("seeded.rs", "macro_rules! seeded { () => {}; }\n"),
            ("user.rs", "fn f() { seeded!(); }\n"),
        ])
    };
    let keys = |attrs: &str| verdict_lines(all_references(&files(attrs)));
    let plain = keys("#[macro_use]");
    assert!(
        plain
            .iter()
            .any(|l| l.starts_with("user -> seeded::seeded")),
        "{plain:?}"
    );
    assert_eq!(keys("#[r#macro_use]"), plain);
    for attrs in [
        "#[r#path = \"x.rs\"]",
        "#[cfg_attr(unix, r#path = \"x.rs\")]",
        "#[cfg_attr(unix, r#macro_use)]",
        "#[r#cfg_attr(unix, macro_use)]",
    ] {
        let unread: Vec<String> = keys(attrs)
            .into_iter()
            .filter(|l| l.starts_with("unread"))
            .collect();
        assert_eq!(unread.len(), 1, "{attrs}: {unread:?}");
    }
}

#[test]
fn a_generic_parameter_list_is_read_whole_before_its_attributes_are_refused() {
    let lists = [
        "pub fn p<T: AsRef<[u8; 3]>, #[cfg(test)] const N: usize, U: Into<crate::secret::Secret>>(_t: T, _u: U) {}",
        "pub struct P<const M: usize = { 1 }, #[cfg(test)] const N: usize = 0, T: Into<crate::secret::Secret> = crate::secret::Secret>(T);",
        "pub fn p<T: Fn() -> [u8; 2], #[cfg(test)] const N: usize, U>(_t: T) { let _ = crate::secret::Secret::new(String::new()); }",
        "pub struct Foo<const N: usize>;\npub fn p<T: AsRef<Foo<{ 3 }>>, #[cfg(test)] const N: usize, U: Into<crate::secret::Secret>>(_t: T, _u: U) {}",
        "impl<T: AsRef<[u8; 3]>, #[cfg(test)] const N: usize> Q<T> {}",
        "pub trait Tr<#[cfg(test)] const N: usize> {}",
    ];
    for list in lists {
        let files = in_memory_files(&[
            ("lib.rs", "pub mod low;\npub mod secret;\n"),
            ("low.rs", list),
            ("secret.rs", "\n"),
        ]);
        let (_, unread) = all_references(&files);
        assert!(
            unread.iter().any(|u| u.contains("generic parameter list")),
            "{list}: {unread:?}"
        );
        assert!(
            unread
                .iter()
                .all(|u| u.contains("generic parameter list") || u.contains(LIST_GATE)),
            "{list}: {unread:?}"
        );
    }
}

#[test]
fn an_attribute_this_guard_does_not_know_is_an_error_not_a_guess() {
    for (attrs, named) in [
        ("#[strange]\nfn f() {}", "strange"),
        ("#[strange]\nmod m;", "strange"),
        ("#[cfg_attr(unix, strange)]\nfn f() {}", "strange"),
        ("#[r#strange]\nfn f() {}", "strange"),
        ("#[cfg_attr(unix, cfg(test))]\nmod m;", "cfg"),
        (
            "#[cfg_attr(unix, cfg_attr(unix, macro_export))]\nfn f() {}",
            "cfg_attr",
        ),
    ] {
        let files = in_memory_files(&[("lib.rs", attrs), ("m.rs", "\n")]);
        let (_, unread) = all_references(&files);
        assert_eq!(unread.len(), 1, "{attrs}: {unread:?}");
        assert!(unread[0].contains(named), "{attrs}: {unread:?}");
    }
    let known = "#[allow(dead_code)]\n#[derive(Debug)]\n#[r#inline]\nfn f() {}\n#[cfg_attr(unix, allow(dead_code))]\nfn g() {}\n";
    let files = in_memory_files(&[("lib.rs", known)]);
    assert_eq!(all_references(&files).1, Vec::<String>::new());
}

/// A tree with `high` and a `low` holding `low_rs`, plus the extra files.
fn low_over_high(low_rs: &str, extra: &[(&str, &str)]) -> (Vec<Reference>, Vec<String>) {
    let mut files = vec![
        ("lib.rs", "pub mod high;\npub mod low;\n"),
        ("high.rs", "pub fn f() -> u8 { 0 }\n"),
        ("low.rs", low_rs),
    ];
    files.extend_from_slice(extra);
    all_references(&in_memory_files(&files))
}

/// Why the scan did not refuse `low_rs` exactly once with `why` while keeping `low -> high::f` a product edge.
fn refusal_flaw(low_rs: &str, extra: &[(&str, &str)], why: &str) -> Option<String> {
    let (refs, unread) = low_over_high(low_rs, extra);
    let refused = unread.len() == 1 && unread[0].contains(why);
    let product = refs.iter().any(|r| r.item == "high::f" && !r.test);
    (!(refused && product)).then(|| format!("{low_rs}: unread {unread:?}, refs {refs:?}"))
}

#[test]
fn a_test_gate_counts_only_where_its_end_can_be_found() {
    let macro_args = "a `cfg(test)` inside a macro call or `macro_rules!` body";
    let callee = "macro_rules! drop_all { ($($t:tt)*) => {} }\nmacro_rules! keep { ($h:tt $a:tt | $e:expr) => { $e } }\n";
    let drop2 = "macro_rules! drop2 { (# $a:tt # $b:tt $i:item) => { $i }; }\n";
    let keep2 = "macro_rules! keep2 { ($h:tt $a:tt $h2:tt $b:tt | $e:expr) => { $e } }\n";
    let flaws: Vec<String> = [
        refusal_flaw(
            &format!("{callee}drop_all!(#![cfg(test)]);\npub fn g() -> u8 {{ crate::high::f() }}\n"),
            &[],
            macro_args,
        ),
        refusal_flaw(
            &format!("{callee}pub fn g() -> u8 {{ keep!(#[cfg(test)] | crate::high::f()) }}\n"),
            &[],
            macro_args,
        ),
        refusal_flaw(
            "macro_rules! never { () => { #[cfg(test)] mod memory; } }\n",
            &[("low/memory.rs", "pub fn k() -> u8 { crate::high::f() }\n")],
            macro_args,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { let c = |a: u8, #[cfg(test)] _b: u8| crate::high::f(); c(1) }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g(x: u8) -> u8 { let c = match x { _ => |a: u8, #[cfg(test)] _b: u8| crate::high::f() }; c(1) }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { let c = |_a: u8| |b: u8, #[cfg(test)] _c: u8| crate::high::f(); c(1)(2) }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { let c = || |b: u8, #[cfg(test)] _c: u8| crate::high::f(); c()(1) }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g(a: bool) -> u8 { let c = a || |b: u8, #[cfg(test)] _c: u8| crate::high::f(); 0 }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { if true {} |a: u8, #[cfg(test)] _b: u8| crate::high::f(); 0 }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { #[allow(unused)] |a: u8, #[cfg(test)] _b: u8| crate::high::f(); 0 }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { unsafe {} |a: u8, #[cfg(test)] _b: u8| crate::high::f(); 0 }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { loop { break; } |a: u8, #[cfg(test)] _b: u8| crate::high::f(); 0 }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { let _c = |#[cfg(test)] _a: u8| crate::high::f(); 0 }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g(a: u8, #[cfg(test)] _b: u8) -> u8 { crate::high::f() }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g(#[cfg(test)] _a: u8) -> u8 { crate::high::f() }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { h(1, #[cfg(test)] 2); crate::high::f() }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { h(#[cfg(test)] 1); crate::high::f() }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub struct S(u8, #[cfg(test)] u8);\npub fn g() -> u8 { crate::high::f() }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub struct S { a: u8, #[cfg(test)] b: u8 }\npub fn g() -> u8 { crate::high::f() }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub enum E { A, #[cfg(test)] B }\npub fn g() -> u8 { crate::high::f() }\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { #[allow(unused)] #[cfg(test)] let _w = 1; crate::high::f() }\n pub fn h(a: u8, #[allow(unused)] #[cfg(test)] _b: u8) {}\n",
            &[],
            LIST_GATE,
        ),
        refusal_flaw(
            "include!(\"more.rs\");\npub fn g() -> u8 { crate::high::f() }\n",
            &[],
            INCLUDE_NOT_FOLLOWED,
        ),
        refusal_flaw(
            "use std::include as inc;\npub fn g() -> u8 { inc!(\"more.rs\"); crate::high::f() }\n",
            &[],
            INCLUDE_NOT_FOLLOWED,
        ),
        refusal_flaw(
            "use ::core::{include as inc};\npub fn g() -> u8 { inc!(\"more.rs\"); crate::high::f() }\n",
            &[],
            INCLUDE_NOT_FOLLOWED,
        ),
        refusal_flaw(
            &format!("{drop2}drop2! {{ #[allow(dead_code)] #[cfg(test)] pub fn m() -> u8 {{ crate::high::f() }} }}\n"),
            &[],
            macro_args,
        ),
        refusal_flaw(
            &format!("{drop2}drop2! {{ #[derive(Debug)] #[cfg(test)] pub struct S; }}\npub fn g() -> u8 {{ crate::high::f() }}\n"),
            &[],
            macro_args,
        ),
        refusal_flaw(
            &format!("{keep2}pub fn g() -> u8 {{ keep2!(#[doc = \"d\"] #[cfg(test)] | crate::high::f()) }}\n"),
            &[],
            macro_args,
        ),
        refusal_flaw(
            &format!("{keep2}pub fn g() -> u8 {{ keep2!(#[allow(unused)] #[cfg(test)] | crate::high::f()) }}\n"),
            &[],
            macro_args,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { std::include!(\"more.rs\"); crate::high::f() }\n",
            &[],
            INCLUDE_NOT_FOLLOWED,
        ),
        refusal_flaw(
            "pub fn g() -> u8 { crate::high::f(); #![cfg(test)] }\n",
            &[],
            "an inner `#![cfg(test)]` that is not the first thing in a file",
        ),
        refusal_flaw(
            "pub fn g() -> u8 { h(1 #[cfg(test)] 2); crate::high::f() }\n",
            &[],
            "a `cfg(test)` that does not start an item, statement, field, variant or element",
        ),
    ]
    .into_iter()
    .flatten()
    .collect();
    assert_eq!(flaws, Vec::<String>::new());
}

#[test]
fn a_pipe_decides_nothing_about_a_test_gate() {
    let (refs, unread) = low_over_high(
        "pub fn g(a: u8, b: u8, v: [u8; 2]) -> u8 {\n let z = a | b;\n #[cfg(test)]\n let w = 1;\n let y = a || b > 0;\n let m = match a { 1 | 2 => z, _ => 0 };\n let c1 = f(a) | 1;\n #[cfg(test)]\n let t1 = 1;\n let c2 = v[0] | 2;\n #[cfg(test)]\n let t2 = 1;\n let c3 = { a } | 3;\n #[cfg(test)]\n let t3 = 1;\n let c4 = h(a)? | 4;\n #[cfg(test)]\n let t4 = 1;\n let c5 = 5 | 6;\n #[cfg(test)]\n let t5 = 1;\n let c6 = true | false;\n #[cfg(test)]\n let t6 = 1;\n let c7 = r#type | 7;\n #[cfg(test)]\n let t7 = 1;\n let y2 = a || b;\n #[cfg(test)]\n let w2 = 1;\n let z2 = 1u8 | 2;\n let mv = move || 1u8;\n #[cfg(test)]\n let w3 = 1;\n let z3 = 1u8 | 2;\n z | m | crate::high::f()\n}\n",
        &[],
    );
    assert_eq!(unread, Vec::<String>::new());
    assert!(
        refs.iter().any(|r| r.item == "high::f" && !r.test),
        "{refs:?}"
    );
}

#[test]
fn a_gate_after_a_comma_is_refused_naming_the_field_variant_element_or_parameter() {
    let flaws: Vec<String> = [
        "pub enum E { A, #[cfg(test)] B }\npub fn g() -> u8 { crate::high::f() }\n",
        "pub struct S { a: u8, #[cfg(test)] b: u8 }\npub fn g() -> u8 { crate::high::f() }\n",
        "pub struct S { a: u8, b: u8 }\npub fn g() -> S { S { a: 1, #[cfg(test)] b: crate::high::f() } }\n",
    ]
    .iter()
    .filter_map(|low| {
        refusal_flaw(
            low,
            &[],
            "a `cfg(test)` on a field, variant, element or parameter after `(`, `,` or `|`",
        )
    })
    .collect();
    assert_eq!(flaws, Vec::<String>::new());
}

#[test]
fn a_name_that_is_include_is_not_the_macro() {
    let (refs, unread) = low_over_high(
        "pub struct S { include: u8 }\npub fn g(include: u8, s: S) -> u8 {\n if include != 0 && s.include != 0 { crate::high::f() } else { 0 }\n}\n",
        &[],
    );
    assert_eq!(unread, Vec::<String>::new());
    assert!(
        refs.iter().any(|r| r.item == "high::f" && !r.test),
        "{refs:?}"
    );
}

#[test]
fn a_test_gate_where_its_end_is_known_still_gates() {
    let (refs, unread) = low_over_high(
        "#![allow(dead_code)]\n#![cfg(test)]\npub fn g() {}\npub fn h() -> u8 { crate::high::f() }\n",
        &[],
    );
    assert_eq!(unread, Vec::<String>::new());
    assert!(refs.iter().all(|r| r.test) && !refs.is_empty(), "{refs:?}");
    let (refs, unread) = low_over_high(
        "#[cfg(test)]\nmod t { fn h() { crate::high::f(); } }\nstruct S { #[cfg(test)] a: u8 }\nfn k() { #[cfg(test)] let _w = crate::high::f(); }\nfn a() -> [u8; 1] { [#[cfg(test)] crate::high::f(), 1] }\n",
        &[],
    );
    assert_eq!(unread, Vec::<String>::new());
    assert!(refs.iter().all(|r| r.test) && !refs.is_empty(), "{refs:?}");
}

#[test]
fn a_crate_alias_is_followed_and_a_variable_path_segment_is_an_error() {
    let read = |low: &str, lib_extra: &str| {
        let files = in_memory_files(&[
            (
                "lib.rs",
                &format!("pub mod high;\npub mod low;\n{lib_extra}"),
            ),
            ("high.rs", "pub fn f() -> u8 { 0 }\n"),
            ("low.rs", low),
        ]);
        let (refs, unread) = all_references(&files);
        (
            refs.iter().map(|r| r.item.clone()).collect::<Vec<_>>(),
            unread,
        )
    };
    let followed = [
        (
            "use c3 as c4;\nuse c2 as c3;\nuse c1 as c2;\nuse crate as c1;\npub fn g() { c4::high::f(); }\n",
            "",
        ),
        (
            "use c6 as c7;\nuse c5 as c6;\nuse c4 as c5;\nuse c3 as c4;\nuse c2 as c3;\nuse c1 as c2;\nuse crate as c1;\npub fn g() { c7::high::f(); }\n",
            "",
        ),
        ("use crate as c;\npub fn g() { c::high::f(); }\n", ""),
        (
            "use crate::{self as c};\npub fn g() { c::high::f(); }\n",
            "",
        ),
    ];
    let flaws: Vec<String> = followed
        .iter()
        .filter(|(low, lib)| read(low, lib) != (vec!["high::f".to_string()], Vec::new()))
        .map(|(low, lib)| format!("{low} {lib} -> {:?}", read(low, lib)))
        .collect();
    assert_eq!(flaws, Vec::<String>::new());
    for low in [
        "pub fn g() { me::high::f(); }\n",
        "pub fn g() { ::me::high::f(); }\n",
    ] {
        let (_, unread) = read(low, "extern crate self as me;\n");
        assert_eq!(unread.len(), 1, "{low} {unread:?}");
        assert!(unread[0].contains(EXTERN_CRATE_SELF), "{low} {unread:?}");
    }
    let (_, unread) = low_over_high(
        "use crate::high as x;\nuse crate::low as x;\npub fn g() { x::f(); }\n",
        &[],
    );
    assert_eq!(unread.len(), 1, "{unread:?}");
    assert!(
        unread[0].contains("is bound to two different modules"),
        "{unread:?}"
    );
    let (_, unread) = low_over_high(
        "macro_rules! call { ($m:ident) => { crate::$m::f() } }\npub fn g() -> u8 { call!(high) }\n",
        &[],
    );
    assert_eq!(unread.len(), 1, "{unread:?}");
    assert!(unread[0].contains("a `$` path segment"), "{unread:?}");
}

#[test]
fn a_string_in_an_attribute_is_read_as_code_and_its_paths_resolve() {
    let items = |low: &str| {
        let (refs, unread) = low_over_high(low, &[]);
        assert_eq!(unread, Vec::<String>::new(), "{low}");
        refs.iter().map(|r| r.item.clone()).collect::<Vec<_>>()
    };
    let want = "high::f".to_string();
    let flaws: Vec<String> = [
        "pub struct S { #[serde(default = \"super::high::f\")] x: u8 }\n",
        "use crate::high as h;\npub struct S { #[serde(default = \"h::f\")] x: u8 }\n",
        "#[cfg_attr(unix, serde(default = \"crate::high::f\"))]\npub struct S { x: u8 }\n",
        "pub struct S { #[serde(skip_serializing_if = \"Option::is_none\", default = \"super::high::f\")] x: u8 }\n",
        "pub struct S { #[schemars(with = \"Option<crate::high::f>\")] x: u8 }\n",
        "#[serde(bound = \"T: crate::high::f\")]\npub struct S<T> { x: T }\n",
        "pub struct S { #[serde(default = \"crate::high::f::<u8>\")] x: u8 }\n",
        "pub struct S { #[serde(default = \"crate :: high :: f\")] x: u8 }\n",
        "pub struct S { #[serde(default = \"super::high::f::<u8>\")] x: u8 }\n",
        "pub struct S { #[serde(bound(deserialize = \"T: super::high::f\"))] x: u8 }\n",
    ]
    .into_iter()
    .filter(|low| !items(low).contains(&want))
    .map(str::to_string)
    .collect();
    assert_eq!(flaws, Vec::<String>::new());
    for none in [
        "pub struct S { #[serde(default = \"self::own\")] x: u8 }\npub fn own() -> u8 { 0 }\n",
        "pub struct S { #[serde(rename = \"high\", skip_serializing_if = \"Option::is_none\")] x: u8 }\n",
        "#[deprecated(note = \"use the other one\")]\npub fn old() {}\n",
    ] {
        assert_eq!(items(none), Vec::<String>::new(), "{none}");
    }
}

#[test]
fn a_doc_string_is_prose_and_names_no_path() {
    for attr in [
        "#[doc = \"crate::high::f\"]",
        "#[doc = \"super::high::f\"]",
        "#[cfg_attr(unix, doc = \"crate::high::f\")]",
        "#[doc = \"std::fmt::Display\"]",
    ] {
        let (refs, unread) = low_over_high(&format!("{attr}\npub fn g() {{}}\n"), &[]);
        assert_eq!(
            (refs.len(), unread.len()),
            (0, 0),
            "{attr}: {refs:?} {unread:?}"
        );
    }
}

#[test]
fn a_macro_variable_attribute_is_refused_by_its_own_message() {
    let (_, unread) = low_over_high(
        "macro_rules! with_attrs { ($(#[$m:meta])* $i:item) => { $(#[$m])* $i } }\n",
        &[],
    );
    assert!(!unread.is_empty(), "{unread:?}");
    assert!(
        unread
            .iter()
            .all(|u| u.contains("an attribute that is a macro variable")),
        "{unread:?}"
    );
}

#[test]
fn a_raw_identifier_is_a_name_and_never_a_keyword() {
    for word in [
        "let",
        "fn",
        "struct",
        "enum",
        "trait",
        "mod",
        "type",
        "static",
        "union",
        "macro_rules",
        "const",
        "impl",
        "use",
        "unsafe",
        "async",
        "extern",
    ] {
        let toks = lex_for_modules(&format!("r#{word} name {{}}"));
        assert!(!starts_item(&toks, 0), "r#{word}");
        assert_eq!(ident_at(&toks, 0), None, "r#{word}");
        assert_eq!(name_at(&toks, 0), Some(word), "r#{word}");
    }
    let low = "\
pub struct Field { #[cfg(test)] r#let: u8, b: crate::high::Field }
pub enum Var { #[cfg(test)] r#let, B(crate::high::Var) }
fn shorthand() { S { #[cfg(test)] r#let, b: crate::high::Shorthand }; }
fn through() { crate::r#high::Raw::new(); }
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", low),
        ("high.rs", "\n"),
    ]);
    assert_eq!(
        found,
        vec![
            "low -> high::Field",
            "low -> high::Raw::new",
            "low -> high::Shorthand",
            "low -> high::Var",
        ]
    );
}

#[test]
fn an_attribute_in_a_generic_parameter_list_is_an_error() {
    let low = "\
pub struct P<#[cfg(test)] const N: usize, T: Into<crate::secret::Secret>>(T);
pub fn p<#[cfg(test)] const N: usize, T>(t: T) -> T { let _ = crate::secret::Secret::new(String::new()); t }
pub fn q<T, #[cfg(test)] U>(t: T) {}
impl<#[cfg(test)] const N: usize> Q<N> {}
";
    let files = in_memory_files(&[
        ("lib.rs", "pub mod low;\npub mod secret;\n"),
        ("low.rs", low),
        ("secret.rs", "\n"),
    ]);
    let (_, unread) = references(&files);
    let lines: BTreeSet<&str> = unread
        .iter()
        .map(|u| u.split(':').nth(1).unwrap_or(""))
        .collect();
    assert_eq!(lines.len(), 4, "{unread:?}");
    assert!(
        unread.iter().any(|u| u.contains("generic parameter list")),
        "{unread:?}"
    );
}

#[test]
fn an_attribute_outside_generics_is_not_a_generic_parameter_attribute() {
    let low = "\
pub fn f<F: Fn() -> u8>() { #[cfg(test)] let a = crate::high::Gated; let b = crate::high::Param; }
pub struct S { #[cfg(test)] x: Option<crate::high::Gated2>, y: crate::high::Field }
fn g() { let ok = 1 < 2 && 3 > 2; }
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", low),
        ("high.rs", "\n"),
    ]);
    assert_eq!(found, vec!["low -> high::Field", "low -> high::Param"]);
}

#[test]
fn a_macro_use_inside_cfg_attr_is_an_error_not_a_guess() {
    let files = in_memory_files(&[
        (
            "lib.rs",
            "#[cfg_attr(unix, macro_use)]\nmod m;\n#[cfg_attr(unix, allow(dead_code))]\nmod n;\n",
        ),
        ("m.rs", "\n"),
        ("n.rs", "\n"),
    ]);
    let (_, unread) = references(&files);
    assert_eq!(unread.len(), 1, "{unread:?}");
    assert!(
        unread[0].contains("a `macro_use` inside `cfg_attr`"),
        "{unread:?}"
    );
}

#[test]
fn a_macro_in_a_macro_use_module_belongs_to_that_module() {
    let found = found_in(&[
        (
            "lib.rs",
            "#[macro_use]\nmod scoped;\nmod plain;\npub mod user;\n",
        ),
        ("scoped.rs", "macro_rules! twice { () => {}; }\n"),
        ("plain.rs", "macro_rules! lonely { () => {}; }\n"),
        ("user.rs", "fn f() { twice!(); lonely!(); }\n"),
    ]);
    assert_eq!(found, vec!["user -> scoped::twice"]);
}

#[test]
fn macro_use_belongs_to_the_next_item_only() {
    let found = |lib: &str| {
        found_in(&[
            ("lib.rs", lib),
            ("tm.rs", "macro_rules! gated { () => {}; }\n"),
            ("plain.rs", "macro_rules! lonely { () => {}; }\n"),
            ("user.rs", "fn f() { gated!(); lonely!(); }\n"),
        ])
    };
    let user = "pub mod user;\n";
    let after = found(&format!(
        "#[macro_use]\n#[cfg(test)]\nmod tm;\nmod plain;\n{user}"
    ));
    assert_eq!(after, vec!["user -> tm::gated"]);
    let before = found(&format!(
        "#[cfg(test)]\n#[macro_use]\nmod tm;\nmod plain;\n{user}"
    ));
    assert_eq!(before, vec!["user -> tm::gated"]);
}

#[test]
fn a_test_gated_macro_use_module_keeps_its_edges_as_test_edges() {
    let files = in_memory_files(&[
        (
            "lib.rs",
            "#[cfg(test)]\n#[macro_use]\nmod tm;\npub mod user;\npub mod back;\n",
        ),
        (
            "tm.rs",
            "macro_rules! gated { () => {}; }\nfn f() { crate::back::b(); }\n",
        ),
        ("user.rs", "#[cfg(test)]\nfn f() { gated!(); }\n"),
        ("back.rs", "fn b() { crate::user::f(); }\n"),
    ]);
    let (refs, unread) = all_references(&files);
    assert_eq!(unread, Vec::<String>::new());
    let seen: Vec<(String, bool)> = refs
        .iter()
        .filter(|r| r.to == "tm")
        .map(|r| (r.item.clone(), r.test))
        .collect();
    assert_eq!(seen, vec![("tm::gated".to_string(), true)]);
}

#[test]
fn an_inline_macro_use_module_or_an_inner_macro_use_is_an_error() {
    let files = in_memory_files(&[
        (
            "lib.rs",
            "#[macro_use]\nmod inline { macro_rules! m { () => {}; } }\n",
        ),
        ("other.rs", "#![macro_use]\n"),
    ]);
    let (_, unread) = all_references(&files);
    assert_eq!(
        unread,
        vec![
            "src/lib.rs:2: an inline `#[macro_use] mod inline`: put the module in its own file so its macros can be placed".to_string(),
            "src/other.rs:1: an inner `#![macro_use]`: put it on the `mod` declaration".to_string(),
        ]
    );
}

#[test]
fn one_macro_name_defined_in_two_macro_use_modules_is_an_error() {
    let files = in_memory_files(&[
        (
            "lib.rs",
            "#[macro_use]\nmod a;\n#[macro_use]\nmod b;\npub mod user;\n",
        ),
        ("a.rs", "macro_rules! same { () => {}; }\n"),
        ("b.rs", "macro_rules! same { () => {}; }\n"),
        ("user.rs", "fn f() { same!(); }\n"),
    ]);
    let (_, unread) = all_references(&files);
    assert_eq!(
        unread,
        vec!["macro `same` is defined in `a` and in `b`: macros are placed by name, so give one another name".to_string()]
    );
}

#[test]
fn a_path_attribute_on_a_mod_is_an_error_not_a_guess() {
    let files = in_memory_files(&[
        ("lib.rs", "pub mod low;\n"),
        (
            "low.rs",
            "#[path = \"elsewhere.rs\"]\nmod a;\n#[cfg_attr(unix, path = \"b.rs\")]\nmod b;\n#[must_use]\nfn f() {}\n",
        ),
    ]);
    let (_, unread) = references(&files);
    let cannot = "a `#[path]` on a `mod`: files are matched by module name, so this guard cannot place the file";
    assert_eq!(
        unread,
        vec![
            format!("src/low.rs:1: {cannot}"),
            format!("src/low.rs:3: {cannot}")
        ]
    );
}

#[test]
fn the_first_reference_of_a_direction_is_the_lowest_line_not_the_smallest_text() {
    let at = |from: &str, to: &str, line: usize| Reference {
        from: from.to_string(),
        to: to.to_string(),
        item: format!("{to}::x"),
        file: format!("src/{from}.rs"),
        line,
        test: false,
        test_only: None,
        kit: false,
    };
    let refs = [
        at("a", "b", 10),
        at("a", "b", 9),
        at("b", "a", 100),
        at("b", "a", 20),
    ];
    let found = cycles_in(&refs);
    let (_, [a_to_b, b_to_a]) = &found[&("a".to_string(), "b".to_string())];
    assert_eq!((a_to_b.line, b_to_a.line), (9, 20));
}

#[test]
fn comments_strings_and_literals_hide_nothing_and_invent_nothing() {
    let low = "\
// use crate::high::InLineComment;
/* use crate::high::InBlock; /* nested */ crate::high::StillComment */
/// crate::high::InDoc
fn f<'a>(x: &'a str) -> char {
    let _ = \"use crate::high::InString; \\\" crate::high::AfterEscape\";
    let _ = r#\"crate::high::InRaw \" \"#;
    let _ = b\"crate::high::InBytes \\n\";
    let _ = ('\"', '\\'', b'\"', 0..crate::high::BOUND);
    crate::high::real::<u8>()
}
#[serde(with = \"crate::high::codec\")]
struct S;
#[arg(value_parser = crate::high::parse)]
struct A;
";
    let found = found_in(&[
        ("lib.rs", "pub mod low;\npub mod high;\n"),
        ("low.rs", low),
        ("high.rs", "\n"),
    ]);
    assert_eq!(
        found,
        vec![
            "low -> high::BOUND",
            "low -> high::codec",
            "low -> high::parse",
            "low -> high::real",
        ]
    );
}

#[test]
fn crate_root_names_are_followed_to_their_owner() {
    let lib = "\
pub mod low;
pub mod high;
pub use arrow;
pub use high::Lifted;
pub mod window { pub use crate::high::Seen; }
";
    let high = "\
#[macro_export]
macro_rules! shout { () => { $crate::low::a() }; }
macro_rules! private { () => {}; }
";
    let low = "\
use crate::Lifted;
fn f() { crate::shout!(); shout!(); private!(); crate::window::Seen; crate::arrow::array::X; }
";
    let found = found_in(&[("lib.rs", lib), ("low.rs", low), ("high.rs", high)]);
    assert_eq!(
        found,
        vec![
            "high -> low::a",
            "lib -> high::Lifted",
            "lib -> high::Seen",
            "low -> high::Lifted",
            "low -> high::shout",
            "low -> high::shout",
            "low -> lib::window::Seen",
        ]
    );
}

#[test]
fn a_binary_references_the_library_by_its_crate_name() {
    let found = found_in(&[
        ("lib.rs", "pub mod cli;\n"),
        ("cli.rs", "\n"),
        ("main.rs", "fn main() { rivet::cli::run(); }\n"),
        (
            "bin/tool/main.rs",
            "mod args;\nuse rivet::cli;\nfn main() { cli::go(); crate::args::x(); }\n",
        ),
        ("bin/tool/args.rs", "use crate::cli::NotTheLibrary;\n"),
    ]);
    assert_eq!(
        found,
        vec!["bin -> cli", "bin -> cli::go", "main -> cli::run"]
    );
}

#[test]
fn a_shape_the_scanner_cannot_read_is_an_error_not_a_pass() {
    let files = in_memory_files(&[
        ("lib.rs", "pub mod low;\n"),
        (
            "low.rs",
            "#[cfg(any(test, feature = \"x\"))]\nfn f() {}\nuse crate::low::{a b};\nfn g() -> impl Sized + use<> {}\n",
        ),
        (
            "lost.rs",
            "fn f() { let s = \"never closed; }\nfn g() { crate::low::f(); }\n",
        ),
    ]);
    assert_eq!(
        layer_verdict(&files, &["lost", "low", "lib"], &[]),
        vec![
            "src/low.rs:1: a `cfg` on `test` this guard cannot read",
            "src/low.rs:3: a `use` tree this guard cannot read",
            "src/lost.rs:1: braces do not balance, the scan lost its place",
        ]
    );
}

//! The Seam map of docs/dev/design-rules.md names only paths that exist and items those paths define.

use std::fmt;
use std::path::{Path, PathBuf};

use regex::Regex;

const MAP_PATH: &str = "docs/dev/design-rules.md";
const MAP_HEADING: &str = "## Seam map";
const HEADER: &str = "| I need to ... | The seam | Do not write instead | ADR |";
const SEPARATOR: &str = "|---|---|---|---|";
const COLUMNS: usize = 4;
const ADR_DIGITS: usize = 4;

/// Paths the ADRs require the map to name; a seam leaves this list in the PR that removes its row (dated 2026-12-12, ADR-0042 and ADR-0043).
const REQUIRED: &[&str] = &[
    "src/engine.rs",
    "src/sql/dialect.rs",
    "src/pipeline/unit_driver.rs",
    "src/config/source.rs",
    "src/secret.rs",
    "src/error.rs",
    "docs/seams.yaml",
    "docs/type-capability-matrix.yaml",
    "tests/common/state_db.rs",
    "tests/offline/compose_stand.rs",
    "tests/scenarios/src/lib.rs",
];

/// One table row: the seam cell's backticked paths with the items each must define, and the ADR cell.
#[derive(Debug, PartialEq, Eq)]
struct Row {
    concern: String,
    seams: Vec<(String, Vec<String>)>,
    adr: String,
}

/// Why the Seam map section cannot be read as a table.
#[derive(Debug, PartialEq, Eq)]
enum MapError {
    NoSection,
    HeaderMissing,
    SeparatorMissing,
    BadLine(String),
    Cells { found: usize, line: String },
    ItemBeforePath { item: String, line: String },
    NoPath(String),
    Empty,
}

impl fmt::Display for MapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MapError::NoSection => write!(f, "{MAP_PATH} has no `{MAP_HEADING}` section"),
            MapError::HeaderMissing => write!(f, "the table header `{HEADER}` is missing"),
            MapError::SeparatorMissing => write!(f, "the header is not followed by `{SEPARATOR}`"),
            MapError::BadLine(l) => write!(f, "a line of the section is not a table row: {l:?}"),
            MapError::Cells { found, line } => {
                write!(f, "seam map row has {found} cells, not {COLUMNS}: {line}")
            }
            MapError::ItemBeforePath { item, line } => {
                write!(f, "item `{item}` comes before any path: {line}")
            }
            MapError::NoPath(l) => write!(f, "seam map row names no path: {l}"),
            MapError::Empty => write!(f, "`{MAP_HEADING}` holds no table rows"),
        }
    }
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).to_path_buf()
}

/// Whether a backticked token is a repository path rather than an item name.
fn is_path(token: &str) -> bool {
    token.contains('/') || Path::new(token).extension().is_some()
}

/// The backticked tokens of a cell, in order.
fn ticks(cell: &str) -> Vec<&str> {
    cell.split('`').skip(1).step_by(2).collect()
}

/// One row line as its four cells; a line that is not exactly `| a | b | c | d |` is an error.
fn cells(line: &str) -> Result<Vec<&str>, MapError> {
    let inner = line
        .strip_prefix("| ")
        .and_then(|l| l.strip_suffix(" |"))
        .ok_or_else(|| MapError::BadLine(line.to_string()))?;
    let cells: Vec<&str> = inner.split(" | ").collect();
    if cells.len() != COLUMNS {
        return Err(MapError::Cells {
            found: cells.len(),
            line: line.to_string(),
        });
    }
    Ok(cells)
}

/// One data line as a row.
fn row(line: &str) -> Result<Row, MapError> {
    let cells = cells(line)?;
    let mut seams: Vec<(String, Vec<String>)> = Vec::new();
    for token in ticks(cells[1]) {
        if is_path(token) {
            seams.push((token.to_string(), Vec::new()));
        } else {
            let (_, items) = seams.last_mut().ok_or_else(|| MapError::ItemBeforePath {
                item: token.to_string(),
                line: line.to_string(),
            })?;
            items.push(token.to_string());
        }
    }
    if seams.is_empty() {
        return Err(MapError::NoPath(line.to_string()));
    }
    Ok(Row {
        concern: cells[0].to_string(),
        seams,
        adr: cells[3].to_string(),
    })
}

/// The table under the Seam map heading as rows: prose may precede the exact header, every line after the separator must be a row.
fn parse(text: &str) -> Result<Vec<Row>, MapError> {
    let mut lines = text
        .lines()
        .skip_while(|l| *l != MAP_HEADING)
        .skip(1)
        .take_while(|l| !l.starts_with("## "));
    let mut in_table = false;
    let mut rows = Vec::new();
    if text.lines().all(|l| l != MAP_HEADING) {
        return Err(MapError::NoSection);
    }
    for line in lines.by_ref() {
        if !in_table {
            if line == HEADER {
                in_table = true;
                break;
            }
            if line.trim_start().starts_with('|') {
                return Err(MapError::HeaderMissing);
            }
        }
    }
    if !in_table {
        return Err(MapError::HeaderMissing);
    }
    if lines.next() != Some(SEPARATOR) {
        return Err(MapError::SeparatorMissing);
    }
    for line in lines.filter(|l| !l.trim().is_empty()) {
        rows.push(row(line)?);
    }
    if rows.is_empty() {
        return Err(MapError::Empty);
    }
    Ok(rows)
}

/// `source` with every comment, string literal and char literal blanked to spaces, newlines kept; `rust` selects the Rust lexical rules, else Python's.
fn code_only(rust: bool, source: &str) -> String {
    let c: Vec<char> = source.chars().collect();
    let mut out: Vec<char> = c.clone();
    let blank = |out: &mut Vec<char>, from: usize, to: usize| {
        for ch in out.iter_mut().take(to).skip(from) {
            if *ch != '\n' {
                *ch = ' ';
            }
        }
    };
    let mut i = 0;
    while i < c.len() {
        let at = |k: usize| c.get(i + k).copied();
        if rust && at(0) == Some('/') && at(1) == Some('/') || !rust && at(0) == Some('#') {
            let end = c[i..]
                .iter()
                .position(|&x| x == '\n')
                .map_or(c.len(), |p| i + p);
            blank(&mut out, i, end);
            i = end;
        } else if rust && at(0) == Some('/') && at(1) == Some('*') {
            let (mut depth, mut j) = (1, i + 2);
            while j < c.len() && depth > 0 {
                if c[j] == '/' && c.get(j + 1) == Some(&'*') {
                    depth += 1;
                    j += 2;
                } else if c[j] == '*' && c.get(j + 1) == Some(&'/') {
                    depth -= 1;
                    j += 2;
                } else {
                    j += 1;
                }
            }
            blank(&mut out, i, j);
            i = j;
        } else if rust && at(0) == Some('r') && raw_open(&c, i).is_some() {
            let (hashes, body) = raw_open(&c, i).unwrap_or((0, i + 1));
            let close: Vec<char> = std::iter::once('"')
                .chain(std::iter::repeat_n('#', hashes))
                .collect();
            let end = (body..c.len())
                .find(|&j| c[j..].starts_with(&close))
                .map_or(c.len(), |j| j + close.len());
            blank(&mut out, i, end);
            i = end;
        } else if !rust
            && (c[i..].starts_with(&['"', '"', '"']) || c[i..].starts_with(&['\'', '\'', '\'']))
        {
            let quote: Vec<char> = c[i..i + 3].to_vec();
            let end = (i + 3..c.len())
                .find(|&j| c[j..].starts_with(&quote))
                .map_or(c.len(), |j| j + 3);
            blank(&mut out, i, end);
            i = end;
        } else if at(0) == Some('"') || (!rust && at(0) == Some('\'')) {
            let quote = c[i];
            let mut j = i + 1;
            while j < c.len() && c[j] != quote && (rust || c[j] != '\n') {
                j += if c[j] == '\\' { 2 } else { 1 };
            }
            let end = (j + 1).min(c.len());
            blank(&mut out, i, end);
            i = end;
        } else if rust && at(0) == Some('\'') {
            let len = if at(1) == Some('\\') {
                c[i + 2..].iter().position(|&x| x == '\'').map(|p| p + 3)
            } else {
                (at(2) == Some('\'')).then_some(3)
            };
            match len {
                Some(n) => {
                    blank(&mut out, i, i + n);
                    i += n;
                }
                None => i += 1,
            }
        } else {
            i += 1;
        }
    }
    out.into_iter().collect()
}

/// For a raw string opening at `i`, its hash count and the index where its body starts.
fn raw_open(c: &[char], i: usize) -> Option<(usize, usize)> {
    if i > 0 && (c[i - 1].is_alphanumeric() || c[i - 1] == '_') {
        return None;
    }
    let hashes = c[i + 1..].iter().take_while(|&&x| x == '#').count();
    (c.get(i + 1 + hashes) == Some(&'"')).then_some((hashes, i + hashes + 2))
}

/// The text of the brace block opening at the first `{` of `code[from..]`, when one opens before any `;`.
fn block(code: &str, from: usize) -> Option<&str> {
    let rest = &code[from..];
    let open = rest.find('{')?;
    if rest[..open].contains(';') {
        return None;
    }
    let mut depth = 0usize;
    for (k, ch) in rest[open..].char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&rest[open + 1..open + k]);
                }
            }
            _ => {}
        }
    }
    None
}

/// The self type an `impl` header names: the part after the last ` for `, past any generics.
fn impl_self_type(header: &str) -> &str {
    let tail = header
        .rsplit_once(" for ")
        .map_or(header, |(_, t)| t)
        .trim_start();
    let tail = tail.strip_prefix("impl").unwrap_or(tail).trim_start();
    if tail.starts_with('<') {
        let mut depth = 0usize;
        for (k, ch) in tail.char_indices() {
            match ch {
                '<' => depth += 1,
                '>' => {
                    depth -= 1;
                    if depth == 0 {
                        return tail[k + 1..].trim_start();
                    }
                }
                _ => {}
            }
        }
    }
    tail
}

/// The bodies that belong to type `ty` in Rust code: its own definition and every `impl` of it.
fn bodies<'a>(code: &'a str, ty: &str) -> Vec<(&'a str, bool)> {
    let name = regex::escape(ty);
    let mut out = Vec::new();
    let own = Regex::new(&format!(
        r"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?(struct|enum|trait|union)\s+{name}\b"
    ));
    for m in own.iter().flat_map(|re| re.captures_iter(code)) {
        let whole = m.get(0).map_or(0, |w| w.end());
        out.extend(block(code, whole).map(|b| (b, &m[1] == "enum")));
    }
    let imp = Regex::new(r"(?m)^\s*(?:unsafe\s+)?impl\b");
    for m in imp.iter().flat_map(|re| re.find_iter(code)) {
        let Some(open) = code[m.start()..].find('{').map(|p| m.start() + p) else {
            continue;
        };
        let header = &code[m.start()..open];
        if header.contains(';') {
            continue;
        }
        let selfty = impl_self_type(header);
        let ident: String = selfty
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        if ident == ty {
            out.extend(block(code, m.start()).map(|b| (b, false)));
        }
    }
    out
}

/// The anchored definition of `name` as a pattern: a definition keyword at the start of a line, past visibility and qualifiers.
fn definition(name: &str) -> String {
    format!(
        r"(?m)^[ \t]*(?:#\[[^\]]*\][ \t]*)*(?:pub(?:\([^)]*\))?[ \t]+)?(?:(?:const|unsafe|async)[ \t]+)*(?:fn|struct|enum|trait|type|const|static|mod|union)[ \t]+{name}\b|^[ \t]*macro_rules!\s+{name}\b"
    )
}

/// Whether `source` of a file with `ext` defines the item path `item` (`name` or `Type::name`); `None` when the file kind cannot be checked.
fn defines(ext: &str, source: &str, item: &str) -> Option<bool> {
    let pieces: Vec<&str> = item.split("::").collect();
    let name = regex::escape(pieces[pieces.len() - 1].trim_end_matches('!'));
    match ext {
        "rs" => {
            let code = code_only(true, source);
            let found = match pieces.as_slice() {
                [_] => Regex::new(&definition(&name)).is_ok_and(|re| re.is_match(&code)),
                [ty, _] => {
                    let def = Regex::new(&definition(&name));
                    let variant = Regex::new(&format!(r"(?m)^[ \t]*{name}[ \t]*(?:$|[,({{=])"));
                    bodies(&code, ty).iter().any(|(body, is_enum)| {
                        def.iter().any(|re| re.is_match(body))
                            || (*is_enum && variant.iter().any(|re| re.is_match(body)))
                    })
                }
                _ => false,
            };
            Some(found)
        }
        "py" => {
            let code = code_only(false, source);
            let re = Regex::new(&format!(
                r"(?m)^[ \t]*(?:async[ \t]+)?(?:def|class)[ \t]+{name}\b|^{name}\b[ \t]*(?::[^=\n]*)?="
            ));
            Some(pieces.len() == 1 && re.is_ok_and(|re| re.is_match(&code)))
        }
        _ => None,
    }
}

/// The four-digit numbers of every `ADR-` mention in a cell, or the first mention that is not four digits.
fn adr_numbers(cell: &str) -> Result<Vec<&str>, String> {
    let mut out = Vec::new();
    for (i, _) in cell.match_indices("ADR-") {
        let digits = cell[i + 4..]
            .split(|c: char| !c.is_ascii_digit())
            .next()
            .unwrap_or("");
        if digits.len() != ADR_DIGITS {
            return Err(format!(
                "`ADR-{digits}` is not a {ADR_DIGITS}-digit ADR number"
            ));
        }
        out.push(digits);
    }
    Ok(out)
}

/// Every way the rows disagree with the tree under `root`.
fn problems(root: &Path, rows: &[Row]) -> Vec<String> {
    let mut out = Vec::new();
    for row in rows {
        for (path, items) in &row.seams {
            let full = root.join(path);
            if !full.exists() {
                out.push(format!("`{path}` ({}) does not exist", row.concern));
                continue;
            }
            let ext = full.extension().and_then(|e| e.to_str()).unwrap_or("");
            let source = std::fs::read_to_string(&full).unwrap_or_default();
            for item in items {
                match defines(ext, &source, item) {
                    Some(true) => {}
                    Some(false) => out.push(format!("`{path}` does not define `{item}`")),
                    None => out.push(format!(
                        "`{path}` is a .{ext} file: items cannot be checked in it (`{item}`)"
                    )),
                }
            }
        }
        out.extend(adr_problem(root, row));
    }
    out
}

/// The ADR cell names ADR files that exist, or starts with `none`.
fn adr_problem(root: &Path, row: &Row) -> Option<String> {
    let numbers = match adr_numbers(&row.adr) {
        Ok(n) => n,
        Err(why) => return Some(format!("{why} ({})", row.concern)),
    };
    if numbers.is_empty() {
        return (!row.adr.starts_with("none")).then(|| {
            format!(
                "ADR cell `{}` names no ADR and does not start with `none` ({})",
                row.adr, row.concern
            )
        });
    }
    let files: Vec<String> = std::fs::read_dir(root.join("docs/adr"))
        .map(|d| {
            d.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    numbers
        .iter()
        .find(|n| !files.iter().any(|f| f.starts_with(&format!("{n}-"))))
        .map(|n| format!("ADR-{n} has no file in docs/adr ({})", row.concern))
}

#[test]
fn every_seam_map_path_exists_and_defines_its_items() {
    let text = std::fs::read_to_string(root().join(MAP_PATH)).unwrap();
    let rows = parse(&text).unwrap();
    let found = problems(&root(), &rows);
    assert_eq!(
        found,
        Vec::<String>::new(),
        "the Seam map names what the tree does not hold"
    );
}

#[test]
fn the_seam_map_names_the_seams_the_adrs_require() {
    let text = std::fs::read_to_string(root().join(MAP_PATH)).unwrap();
    let rows = parse(&text).unwrap();
    let missing: Vec<&str> = REQUIRED
        .iter()
        .copied()
        .filter(|path| !rows.iter().flat_map(|r| &r.seams).any(|(p, _)| p == path))
        .collect();
    assert_eq!(
        missing,
        Vec::<&str>::new(),
        "the Seam map lost the row for a required path"
    );
}

#[test]
fn a_moved_or_renamed_seam_fails_the_map() {
    let dir = std::env::temp_dir().join(format!("seam-map-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("docs/adr")).unwrap();
    std::fs::create_dir_all(dir.join("src")).unwrap();
    std::fs::write(dir.join("docs/adr/0042-x.md"), "").unwrap();
    std::fs::write(
        dir.join("src/engine.rs"),
        concat!(
            "pub enum SourceType {\n    Alpha,\n    Beta(u8),\n}\n",
            "macro_rules! cells {}\n",
            "impl SourceType {\n    pub const ALL: &'static [SourceType] = &[];\n    pub fn key_name(self) -> &'static str { \"pub mod codes\" }\n}\n",
            "impl From<SourceType> for Other {\n    fn from(_: SourceType) -> Other { Other }\n    fn of() {}\n}\n",
            "// type alias of a thing\n",
            "/* fn hidden() {} */\n",
            "const NOTE: &str = r#\"pub fn quoted() {}\"#;\n",
            "pub struct Other;\n",
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("src/lib.py"),
        "def kept():\n    pass\nNAME = 1\n# def gone():\n",
    )
    .unwrap();
    let table = |cell: &str, adr: &str| {
        format!("{MAP_HEADING}\n{HEADER}\n{SEPARATOR}\n| a | {cell} | b | {adr} |\n")
    };
    let held = |cell: &str, adr: &str| problems(&dir, &parse(&table(cell, adr)).unwrap());
    let none = Vec::<String>::new();

    assert_eq!(
        held("`src/engine.rs`: `SourceType`, `cells!`", "ADR-0042 D3"),
        none
    );
    assert_eq!(
        held(
            "`src/engine.rs`: `SourceType::ALL`, `SourceType::key_name`, `SourceType::Alpha`, `SourceType::Beta`",
            "ADR-0042"
        ),
        none
    );
    assert_eq!(
        held("`src/lib.py`: `kept`, `NAME`", "none (a ledger)"),
        none
    );
    assert_eq!(
        held("`src/moved.rs`: `SourceType`", "ADR-0042"),
        vec!["`src/moved.rs` (a) does not exist"]
    );
    assert_eq!(
        held("`src/engine.rs`: `SourceKind`", "ADR-0042"),
        vec!["`src/engine.rs` does not define `SourceKind`"]
    );
    assert_eq!(
        held("`src/engine.rs`: `codes`", "ADR-0042"),
        vec!["`src/engine.rs` does not define `codes`"],
        "a string literal is not a definition"
    );
    assert_eq!(
        held("`src/engine.rs`: `alias`, `hidden`, `quoted`", "ADR-0042"),
        vec![
            "`src/engine.rs` does not define `alias`",
            "`src/engine.rs` does not define `hidden`",
            "`src/engine.rs` does not define `quoted`",
        ],
        "a comment or a raw string is not a definition"
    );
    assert_eq!(
        held("`src/engine.rs`: `SourceType::of`", "ADR-0042"),
        vec!["`src/engine.rs` does not define `SourceType::of`"],
        "an item of another type's impl is not an item of this type"
    );
    assert_eq!(
        held("`src/lib.py`: `gone`", "ADR-0042"),
        vec!["`src/lib.py` does not define `gone`"]
    );
    assert_eq!(
        held("`src/engine.rs`: `SourceType`", "ADR-0099"),
        vec!["ADR-0099 has no file in docs/adr (a)"]
    );
    assert_eq!(
        held("`src/engine.rs`: `SourceType`", "ADR-42"),
        vec!["`ADR-42` is not a 4-digit ADR number (a)"]
    );
    assert_eq!(
        held("`src/engine.rs`: `SourceType`", "see the doc"),
        vec!["ADR cell `see the doc` names no ADR and does not start with `none` (a)"]
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_table_line_the_parser_cannot_read_is_an_error() {
    let head = format!("{MAP_HEADING}\nprose first\n\n{HEADER}\n{SEPARATOR}\n");
    let good = "| a | `src/x.rs`: `X` | b | none |";
    assert_eq!(parse(&format!("{head}{good}\n")).unwrap().len(), 1);
    assert_eq!(parse("# no section").unwrap_err(), MapError::NoSection);
    assert_eq!(
        parse(&format!("{MAP_HEADING}\n| a | b |\n")).unwrap_err(),
        MapError::HeaderMissing
    );
    assert_eq!(
        parse(&format!("{MAP_HEADING}\n{HEADER}\n{good}\n")).unwrap_err(),
        MapError::SeparatorMissing
    );
    assert_eq!(parse(&head).unwrap_err(), MapError::Empty);
    assert_eq!(
        parse(&format!("{head} {good}\n")).unwrap_err(),
        MapError::BadLine(format!(" {good}"))
    );
    assert_eq!(
        parse(&format!("{head}a stray sentence\n")).unwrap_err(),
        MapError::BadLine("a stray sentence".to_string())
    );
    assert_eq!(
        parse(&format!("{head}| I need to | x | y |\n")).unwrap_err(),
        MapError::Cells {
            found: 3,
            line: "| I need to | x | y |".to_string()
        }
    );
    assert_eq!(
        parse(&format!(
            "{head}| I need to ... | The seam | Do not write instead | ADR |\n"
        ))
        .unwrap_err(),
        MapError::NoPath("| I need to ... | The seam | Do not write instead | ADR |".to_string())
    );
    assert_eq!(
        parse(&format!("{head}| a | `SourceType` | b | none |\n")).unwrap_err(),
        MapError::ItemBeforePath {
            item: "SourceType".to_string(),
            line: "| a | `SourceType` | b | none |".to_string()
        }
    );
    assert_eq!(
        parse(&format!("{head}| a | no ticks | b | none |\n")).unwrap_err(),
        MapError::NoPath("| a | no ticks | b | none |".to_string())
    );
}

//! The Seam map of docs/dev/design-rules.md names only paths that exist and items those paths define.

use std::path::{Path, PathBuf};

use regex::Regex;

const MAP_PATH: &str = "docs/dev/design-rules.md";
const MAP_HEADING: &str = "## Seam map";
const COLUMNS: usize = 4;

/// One table row: the seam cell's backticked paths with the items each must define, and the ADR cell.
#[derive(Debug, PartialEq, Eq)]
struct Row {
    concern: String,
    seams: Vec<(String, Vec<String>)>,
    adr: String,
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

/// The table under the Seam map heading as rows; an error names the first row it cannot read.
fn parse(text: &str) -> Result<Vec<Row>, String> {
    let section = text
        .split_once(MAP_HEADING)
        .ok_or_else(|| format!("{MAP_PATH} has no `{MAP_HEADING}` section"))?
        .1;
    let section = section.split("\n## ").next().unwrap_or(section);
    let mut rows = Vec::new();
    for line in section.lines().filter(|l| l.starts_with('|')) {
        if line.chars().all(|c| matches!(c, '|' | '-' | ' ')) {
            continue;
        }
        let cells: Vec<&str> = line
            .trim()
            .trim_matches('|')
            .split(" | ")
            .map(str::trim)
            .collect();
        if cells[0].starts_with("I need to") {
            continue;
        }
        if cells.len() != COLUMNS {
            return Err(format!(
                "seam map row has {} cells, not {COLUMNS}: {line}",
                cells.len()
            ));
        }
        let mut seams: Vec<(String, Vec<String>)> = Vec::new();
        for token in ticks(cells[1]) {
            if is_path(token) {
                seams.push((token.to_string(), Vec::new()));
            } else {
                let (_, items) = seams
                    .last_mut()
                    .ok_or_else(|| format!("item `{token}` comes before any path: {line}"))?;
                items.push(token.to_string());
            }
        }
        if seams.is_empty() {
            return Err(format!("seam map row names no path: {line}"));
        }
        rows.push(Row {
            concern: cells[0].to_string(),
            seams,
            adr: cells[3].to_string(),
        });
    }
    if rows.is_empty() {
        return Err(format!("`{MAP_HEADING}` holds no table rows"));
    }
    Ok(rows)
}

/// Whether `source` of a file with `ext` defines an item called `name`.
fn defines(ext: &str, source: &str, name: &str) -> bool {
    let name = regex::escape(name.trim_end_matches('!'));
    let pattern = match ext {
        "rs" => format!(
            r"(?m)\b(fn|struct|enum|trait|type|const|static|mod|union)\s+{name}\b|macro_rules!\s+{name}\b"
        ),
        "py" => format!(r"(?m)^\s*(def|class)\s+{name}\b|^{name}\b\s*(:[^=\n]*)?="),
        _ => return false,
    };
    Regex::new(&pattern).is_ok_and(|re| re.is_match(source))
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
            if items.is_empty() {
                continue;
            }
            let source = std::fs::read_to_string(&full).unwrap_or_default();
            for item in items {
                for segment in item.split("::") {
                    if !defines(ext, &source, segment) {
                        out.push(format!(
                            "`{path}` does not define `{segment}` (named as `{item}`)"
                        ));
                    }
                }
            }
        }
        out.extend(adr_problem(root, row));
    }
    out
}

/// The ADR cell names an ADR file that exists, or starts with `none`.
fn adr_problem(root: &Path, row: &Row) -> Option<String> {
    let numbers: Vec<&str> = row
        .adr
        .match_indices("ADR-")
        .map(|(i, _)| &row.adr[i + 4..i + 8])
        .collect();
    if numbers.is_empty() {
        return (!row.adr.starts_with("none")).then(|| {
            format!(
                "ADR cell `{}` names no ADR and does not start with `none` ({})",
                row.adr, row.concern
            )
        });
    }
    let dir = root.join("docs/adr");
    let files: Vec<String> = std::fs::read_dir(&dir)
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
    let named = |path: &str| rows.iter().flat_map(|r| &r.seams).any(|(p, _)| p == path);
    for path in [
        "src/engine.rs",
        "src/sql/dialect.rs",
        "src/pipeline/unit_driver.rs",
        "src/secret.rs",
        "src/error.rs",
        "docs/seams.yaml",
        "docs/type-capability-matrix.yaml",
        "tests/common/state_db.rs",
        "tests/offline/compose_stand.rs",
    ] {
        assert!(named(path), "the Seam map lost the row for `{path}`");
    }
}

#[test]
fn a_moved_or_renamed_seam_fails_the_map() {
    let dir = std::env::temp_dir().join(format!("seam-map-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("docs/adr")).unwrap();
    std::fs::create_dir_all(dir.join("src")).unwrap();
    std::fs::write(dir.join("docs/adr/0042-x.md"), "").unwrap();
    std::fs::write(
        dir.join("src/engine.rs"),
        "pub enum SourceType {}\nmacro_rules! cells {}\n",
    )
    .unwrap();
    let table = |cell: &str, adr: &str| {
        format!(
            "{MAP_HEADING}\n| I need to ... | The seam | Not | ADR |\n|---|---|---|---|\n| a | {cell} | b | {adr} |\n"
        )
    };
    let held = |cell: &str, adr: &str| problems(&dir, &parse(&table(cell, adr)).unwrap());

    assert!(held("`src/engine.rs`: `SourceType`, `cells!`", "ADR-0042 D3").is_empty());
    assert_eq!(held("`src/moved.rs`: `SourceType`", "ADR-0042").len(), 1);
    assert_eq!(held("`src/engine.rs`: `SourceKind`", "ADR-0042").len(), 1);
    assert_eq!(
        held("`src/engine.rs`: `SourceType::ALL`", "ADR-0042").len(),
        1
    );
    assert_eq!(held("`src/engine.rs`: `SourceType`", "ADR-0099").len(), 1);
    assert_eq!(
        held("`src/engine.rs`: `SourceType`", "see the doc").len(),
        1
    );
    assert!(held("`src/engine.rs`: `SourceType`", "none (a ledger)").is_empty());
    assert!(parse(&table("`SourceType`", "none")).is_err());
    assert!(parse(&table("no ticks", "none")).is_err());
    assert!(parse("# no section").is_err());
    assert!(parse(&format!("{MAP_HEADING}\n| a | b |\n")).is_err());
    std::fs::remove_dir_all(&dir).unwrap();
}

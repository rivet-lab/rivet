//! The one reader of the clap tree's commands and flags: the generated `docs/reference/cli-reference.md`.

use std::collections::BTreeSet;
use std::path::PathBuf;

/// The generated reference, split into one block per `## \`rivet ...\`` heading; the root block is keyed "".
fn blocks() -> Vec<(String, String)> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("docs/reference/cli-reference.md");
    let md = std::fs::read_to_string(&path).expect("read the generated cli reference");
    let out: Vec<(String, String)> = md
        .split("\n## `rivet")
        .skip(1)
        .filter_map(|b| {
            let (name, body) = b.split_once('`')?;
            Some((name.trim().to_string(), body.to_string()))
        })
        .collect();
    assert!(
        out.len() >= 10 && out.iter().any(|(n, _)| n.is_empty()),
        "the reference yielded {} command blocks; the reader is pointed at the wrong artefact",
        out.len()
    );
    out
}

/// The long flags of one block's option lines, spec only (a flag named in prose is not read).
fn block_flags(block: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for t in block.lines().map(str::trim_start) {
        if !t.starts_with("* `") {
            continue;
        }
        let spec = t.split(" — ").next().unwrap_or(t);
        for piece in spec.split('`') {
            if let Some(flag) = piece.split_whitespace().next()
                && flag.starts_with("--")
            {
                out.insert(flag.to_string());
            }
        }
    }
    out
}

/// Every subcommand path the reference documents (`run`, `state show`, ...), the root excluded.
pub fn subcommands() -> Vec<String> {
    blocks()
        .into_iter()
        .map(|(name, _)| name)
        .filter(|n| !n.is_empty())
        .collect()
}

/// Every long flag the reference documents on any command, the root's global flags included.
pub fn all_flags() -> BTreeSet<String> {
    blocks().iter().flat_map(|(_, b)| block_flags(b)).collect()
}

/// The long flags `rivet <subcommand>` defines, read from the generated reference.
pub fn subcommand_flags(subcommand: &str) -> BTreeSet<String> {
    let (_, block) = blocks()
        .into_iter()
        .find(|(n, _)| n == subcommand)
        .unwrap_or_else(|| panic!("the reference must document `rivet {subcommand}`"));
    let out = block_flags(&block);
    assert!(
        !out.is_empty(),
        "derived no flags for `rivet {subcommand}`; a broken derivation grades nothing while looking green"
    );
    out
}

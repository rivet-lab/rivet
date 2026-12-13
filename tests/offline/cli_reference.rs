//! The one reader of the clap command tree's flags: `docs/reference/cli-reference.md`,
//! which `dev/pytools/docgen.py` regenerates from the clap `Cli` derive on every commit.

use std::collections::BTreeSet;
use std::path::PathBuf;

/// The long flags `rivet <subcommand>` defines, read from the generated reference.
pub fn subcommand_flags(subcommand: &str) -> BTreeSet<String> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("docs/reference/cli-reference.md");
    let md = std::fs::read_to_string(&path).expect("read the generated cli reference");
    let head = format!("{subcommand}`");
    let block = md
        .split("\n## `rivet ")
        .find(|b| b.starts_with(&head))
        .unwrap_or_else(|| {
            panic!(
                "the reference must document `rivet {subcommand}` — if it does not, the \
                 reader is pointed at the wrong artefact and would pass over anything"
            )
        });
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
    assert!(
        !out.is_empty(),
        "derived no flags for `rivet {subcommand}` — the parse is broken, and a broken \
         derivation grades nothing while looking green"
    );
    out
}

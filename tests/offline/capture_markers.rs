//! The spellings of a rivet capture the batch and CDC oracle gates grade by, derived from the
//! rig and the runner, and the one way a gate finds a call to one (included by both gates).

use std::collections::BTreeSet;
use std::path::PathBuf;

/// `name(` for every `pub fn` of the rig and the runner whose name starts a capture (`run`, `cli`, `spawn`, `drain`, `apply`).
pub fn capture_markers() -> BTreeSet<String> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut sources: Vec<PathBuf> = std::fs::read_dir(root.join("tests/common/rig"))
        .expect("derive capture markers: read tests/common/rig")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "rs"))
        .collect();
    sources.push(root.join("tests/common/runner.rs"));
    let mut out = BTreeSet::new();
    for src in sources {
        let text = std::fs::read_to_string(&src)
            .unwrap_or_else(|e| panic!("derive capture markers: read {}: {e}", src.display()));
        for line in text.lines() {
            if let Some(rest) = line.trim_start().strip_prefix("pub fn ")
                && let Some(name) = rest.split('(').next()
                && ["run", "cli", "spawn", "drain", "apply"]
                    .iter()
                    .any(|p| name.starts_with(p))
            {
                out.insert(format!("{name}("));
            }
        }
    }
    assert!(
        out.len() >= 12,
        "capture-marker derivation collapsed to {} markers — the harness sources moved or the \
         derivation rotted, and a gate would skip every test: {out:?}",
        out.len()
    );
    out
}

/// Whether `text` holds `marker` as a call: a marker that starts with a name matches only where no longer name ends in it (`x_run(` is not `run(`).
pub fn calls(text: &str, marker: &str) -> bool {
    let ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let named = marker.chars().next().is_some_and(ident);
    text.match_indices(marker)
        .any(|(at, _)| !named || !text[..at].chars().next_back().is_some_and(ident))
}

/// Whether a test file runs a CDC capture: it calls a `<engine>_cdc` constructor of the rig or writes a CDC mode.
pub fn cdc_shaped(text: &str) -> bool {
    let rig = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/common/rig/mod.rs");
    let rig = std::fs::read_to_string(rig).expect("derive CDC constructors: read the rig");
    let constructors: Vec<&str> = rig
        .lines()
        .filter_map(|l| l.trim_start().strip_prefix("pub fn ")?.split('(').next())
        .filter(|name| name.ends_with("_cdc"))
        .collect();
    assert!(
        constructors.len() >= 5,
        "the rig declares only {constructors:?} as CDC constructors, so a CDC file would be missed"
    );
    ["mode: cdc", "mode(\"cdc\")"]
        .iter()
        .any(|m| text.contains(m))
        || constructors.iter().any(|c| text.contains(&format!("{c}(")))
}

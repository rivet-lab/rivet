//! Every long CLI flag must be exercised somewhere in the test tree — or carry
//! a named exemption with the reason.
//!
//! This was a ONE-OFF sweep on 2026-08-18: deriving the flag list from
//! `src/cli/args.rs` (instead of the list anyone remembered) found EIGHT flags
//! with zero references anywhere, among them `--json-errors` (the machine
//! contract a wrapper parses), `--rollover` (part naming on the CDC CLI, the
//! clobber class), and four init cloud-destination flags. A sweep that found
//! that much is a gate, not a script; this is the sweep, permanent.
//!
//! The exemptions are judgments, not coverage — each carries WHY, and the guard
//! fails if an exempt flag disappears from the clap tree (a stale exemption is a list
//! drifting in the other direction).

use std::collections::BTreeSet;

/// Flags deliberately not referenced by the test tree, each with its reason.
const EXEMPT: &[(&str, &str)] = &[
    (
        "tls",
        "needs a TLS-enabled source to mean anything — passing it at a plaintext server \
         proves only that clap accepted the argument (recorded 2026-08-18)",
    ),
    (
        "tls-ca",
        "same fixture gap as --tls: a CA file against a plaintext server exercises nothing",
    ),
];

/// Every long flag the clap tree declares, without its `--`, from the shared `cli_reference` reader.
fn declared_long_flags() -> BTreeSet<String> {
    super::cli_reference::all_flags()
        .into_iter()
        .map(|f| f.trim_start_matches("--").to_string())
        .collect()
}

/// Does `--flag` occur, with a boundary, anywhere under `tests/`? Boundary
/// matters: `--source` must not be satisfied by `--source-env`.
fn referenced_in_tests(haystack: &str, flag: &str) -> bool {
    let needle = format!("--{flag}");
    haystack.match_indices(&needle).any(|(i, _)| {
        haystack[i + needle.len()..]
            .chars()
            .next()
            .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '-'))
    })
}

fn test_tree_text() -> String {
    let mut out = String::new();
    let mut files = 0usize;
    let mut stack = vec![super::nonvacuity::repo_root().join("tests")];
    while let Some(dir) = stack.pop() {
        if dir.ends_with(".live-tmp") {
            continue;
        }
        for e in std::fs::read_dir(&dir).expect("read tests dir").flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == "rs") {
                files += 1;
                out.push_str(&std::fs::read_to_string(&p).unwrap_or_default());
            }
        }
    }
    // This haystack decides which flags count as covered. A truncated walk
    // fails LOUD in the coverage direction (every flag reads unreferenced), so
    // the vacuity risk is the other way round only for the STALE-exemption half
    // — but a walk that lost the tree should say so as a missing subject rather
    // than through a hundred false "untested flag" lines. 150+ files today.
    super::nonvacuity::require_enumerated(
        files,
        60,
        "`.rs` files walked under tests/",
        "The test tree moved; this sweep is deciding flag coverage from a fraction of it.",
    );
    out
}

#[test]
fn every_declared_long_flag_is_tested_or_exempted_with_a_reason() {
    let flags = declared_long_flags();
    assert!(
        flags.len() >= 40,
        "read only {} long flags from the cli reference — the sweep below is grading a \
         truncated list: {flags:?}",
        flags.len()
    );
    let tests = test_tree_text();
    let exempt: BTreeSet<&str> = EXEMPT.iter().map(|(f, _)| *f).collect();

    let unreferenced: Vec<&String> = flags
        .iter()
        .filter(|f| !exempt.contains(f.as_str()) && !referenced_in_tests(&tests, f))
        .collect();
    assert!(
        unreferenced.is_empty(),
        "long flags with no reference anywhere under tests/ and no exemption: \
         {unreferenced:?}. Either add a test (the 2026-08-18 sweep found a wedge, a \
         clobber and a broken machine contract behind exactly such flags) or add an \
         EXEMPT entry with the reason a test cannot be written."
    );

    // Stale exemptions are the same defect pointed the other way.
    let stale: Vec<&&str> = exempt.iter().filter(|f| !flags.contains(**f)).collect();
    assert!(
        stale.is_empty(),
        "EXEMPT names flags the clap tree no longer declares: {stale:?} — delete the entries"
    );
}

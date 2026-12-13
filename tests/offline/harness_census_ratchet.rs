//! Shrink-only census of the harness's hand-written engine axis (ADR-0043 H9): cell macros, engine lists, sibling families and copied bodies.
//! The measure lives in `dev/pytools/harness_census.py`; this runs it and holds each count under its ceiling.

use std::process::Command;

// 5 -> 1 (2026-12-13): ADR-0043 H9 PR 1 folds runner_cells!, phase_cells!, state_cells!, backend_axis! and backend_fn_cell! into cells!.
const CELL_MACRO_CEILING: u64 = 1; // ratchet-pin: harness-cell-macros (review 2027-02-01)

// 0 -> 199 (2026-12-13): the census at 2e487284 (ADR-0043 H9 PR 1); H9 PR 2 and 3 read engine lists from the binary.
// 199 -> 200 (2026-12-13): #1508 (merged to main) adds the SQL engine tuple of dev/release_oracle/typed_seed.py; H9 PR 2 reads it from the binary.
const ENGINE_LIST_CEILING: u64 = 200; // ratchet-pin: harness-engine-lists (review 2027-02-01)

// 0 -> 14 (2026-12-13): the census at 2e487284 (ADR-0043 H9 PR 1); H9 PR 3 generates the sibling families from the engine axis.
const SIBLING_FAMILY_CEILING: u64 = 14; // ratchet-pin: harness-sibling-families (review 2027-02-01)

// 0 -> 3528 (2026-12-13): the census at 2e487284 (ADR-0043 H9 PR 1); each family folded into one parametrised body lowers it.
// 3528 -> 5363 (2026-12-13): census now counts body-renamed copies (fns clustered by normalised body, engine read from the body); was hidden.
const COPIED_LINE_CEILING: u64 = 5363; // ratchet-pin: harness-copied-lines (review 2027-02-01)

// 0 -> 1654 (2026-12-13): the census at 2e487284 (ADR-0043 H9 PR 1); the crash and resume share of the copied lines, closes with the crash bodies folded.
// 1654 -> 1946 (2026-12-13): census now counts body-renamed copies (fns clustered by normalised body, engine read from the body); was hidden.
const COPIED_CRASH_LINE_CEILING: u64 = 1946; // ratchet-pin: harness-copied-crash-lines (review 2027-02-01)

/// Run the census tool with `args`, returning its stdout.
fn census(args: &[&str]) -> String {
    let out = Command::new("python3")
        .arg("dev/pytools/harness_census.py")
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "harness_census {args:?} failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn the_census_grades_its_own_fixture() {
    assert_eq!(census(&["--self-test"]), "harness_census self-test: ok");
}

#[test]
fn the_hand_written_engine_axis_only_shrinks() {
    let counts: serde_json::Value =
        serde_json::from_str(&census(&[])).expect("the census prints one JSON object");
    let pins = [
        ("cell_macros", CELL_MACRO_CEILING),
        ("engine_lists", ENGINE_LIST_CEILING),
        ("sibling_families", SIBLING_FAMILY_CEILING),
        ("copied_lines", COPIED_LINE_CEILING),
        ("copied_crash_lines", COPIED_CRASH_LINE_CEILING),
    ];
    for (key, ceiling) in pins {
        let measured = counts[key]
            .as_u64()
            .unwrap_or_else(|| panic!("the census prints no number for {key}: {counts}"));
        assert!(
            measured <= ceiling,
            "{key} is {measured}, ceiling {ceiling}: fold the new copy into the generator (dev/pytools/harness_census.py --detail lists them)"
        );
        assert!(
            measured >= ceiling,
            "{key} is {measured}, below its ceiling {ceiling}: lower the pin in tests/offline/harness_census_ratchet.rs to {measured}"
        );
    }
}

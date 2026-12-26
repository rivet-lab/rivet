//! The known-red ledger (dev/release_oracle/known_red.py) is held by three guards: every entry
//! carries a dated reason (its count is the `known-red-entries` pin that pr_ready.py grades
//! against the base), its horizon never moves unseen, and every open-defect entry names a live
//! cell that exists. A red gate is red ONLY for recorded reasons; this keeps the
//! record from quietly becoming a place where reds go to be forgotten.

use std::path::PathBuf;

const LEDGER: &str = "dev/release_oracle/known_red.py";
const EXCUSES: &str = "dev/release_oracle/skip_allow.py";
const AXES: &str = "dev/release_oracle/red_axes.json";

// ratchet-pin: known-red-entries (review 2027-02-01) count dev/release_oracle/known_red.py ^    (_open|KnownRed)\(

/// The horizon every known-red entry and every excused skip expires at; moves only here and in both ledgers together.
const EXPIRES: &str = "2027-01-31";

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn ledger() -> String {
    std::fs::read_to_string(root().join(LEDGER)).expect("the known-red ledger")
}

/// The body of `KNOWN_RED: tuple[KnownRed, ...] = ( ... )`.
fn entries_block(text: &str) -> &str {
    let start = text
        .find("KNOWN_RED: tuple[KnownRed, ...] = (")
        .expect("the ledger declares KNOWN_RED");
    let rest = &text[start..];
    let end = rest
        .find("\n)\n")
        .expect("the tuple closes on its own line");
    &rest[..end]
}

/// `(open cells, gate rows, nightly matrices)`: the `module::fn` of every `_open(` entry, the `Stage` member of every `KnownRed(RedKey(Stage.` entry or the stage head of every `KnownRed(held(` entry, and the matrix of every `KnownRed(nightly_red(` entry.
fn entries(text: &str) -> (Vec<String>, Vec<String>, Vec<String>) {
    let block = entries_block(text);
    let mut open = Vec::new();
    let mut rows = Vec::new();
    let mut nightly = Vec::new();
    for line in block.lines() {
        let t = line.trim_start();
        if let Some(rest) = t.strip_prefix("_open(\"") {
            open.push(rest.split('"').next().unwrap().to_string());
        } else if let Some(rest) = t.strip_prefix("KnownRed(nightly_red(\"") {
            nightly.push(rest.split('"').next().unwrap().to_string());
        } else if let Some(rest) = t.strip_prefix("KnownRed(RedKey(Stage.") {
            rows.push(rest.split(',').next().unwrap().to_string());
        } else if let Some(rest) = t
            .strip_prefix("KnownRed(held(\"")
            .or_else(|| t.strip_prefix("KnownRed(held(f\""))
        {
            rows.push(rest.split(['[', ':']).next().unwrap().to_string());
        }
    }
    (open, rows, nightly)
}

/// Run a Python module of the gate from the repo root.
fn python(args: &[&str]) -> std::process::Output {
    std::process::Command::new("python3")
        .args(args)
        .current_dir(root())
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo")
}

/// The entry count the ledger's own check prints once every reason is dated.
fn ledger_count() -> usize {
    let out = python(&["-m", "dev.release_oracle.known_red"]);
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "a known-red entry carries no dated reason (YYYY-MM-DD saying why it is accepted and what closes it):\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    said.trim()
        .strip_prefix("known_red: ")
        .and_then(|r| r.split(' ').next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("unreadable ledger check output: {said}"))
}

#[test]
fn every_known_red_entry_carries_a_dated_reason() {
    let (open, rows, nightly) = entries(&ledger());
    super::nonvacuity::require_enumerated(
        open.len() + rows.len() + nightly.len(),
        2,
        "known-red entries",
        "the ledger moved or changed shape",
    );
    assert_eq!(
        open.len() + rows.len() + nightly.len(),
        ledger_count(),
        "the entry parser of this guard and the ledger disagree on how many entries there are"
    );
}

#[test]
fn the_ledger_check_grades_its_own_fixture() {
    let out = python(&["-m", "dev.release_oracle.known_red", "--self-test"]);
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        said.trim()
            .lines()
            .last()
            .is_some_and(|l| l.starts_with("known_red self-test: ok"))
            && said.contains(" producer lines over "),
        "a ledger stage no producer prints, or a producer line no RedKey holds:\n{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn the_entry_pin_counts_every_ledger_entry() {
    let out = python(&["dev/pytools/pr_ready.py", "pins"]);
    let said = String::from_utf8_lossy(&out.stdout);
    let pinned: usize = said
        .lines()
        .find_map(|l| l.strip_prefix("tests/offline/known_red_guard.rs:known-red-entries "))
        .and_then(|n| n.trim().parse().ok())
        .unwrap_or_else(|| {
            panic!(
                "pr_ready.py pins lists no known-red-entries pin:\n{said}{}",
                String::from_utf8_lossy(&out.stderr)
            )
        });
    assert_eq!(
        pinned,
        ledger_count(),
        "the known-red-entries census (the `ratchet-pin:` line in this file) misses an entry shape the ledger holds"
    );
}

#[test]
fn the_known_red_horizon_moves_only_with_this_guard() {
    let is_date = |s: &str| {
        s.len() == 10
            && s.bytes().enumerate().all(|(i, b)| {
                if i == 4 || i == 7 {
                    b == b'-'
                } else {
                    b.is_ascii_digit()
                }
            })
    };
    for path in [LEDGER, EXCUSES] {
        let text = std::fs::read_to_string(root().join(path)).expect("a dated ledger");
        assert!(
            text.contains(&format!("\n_EXPIRES = \"{EXPIRES}\"\n")),
            "{path}: the horizon is {EXPIRES} and moves only together with this guard: an extension is a reviewed diff, not an edit"
        );
        let later: Vec<&str> = text
            .match_indices('"')
            .filter_map(|(i, _)| {
                text.get(i + 1..i + 11)
                    .filter(|s| is_date(s) && text[i + 11..].starts_with('"'))
            })
            .filter(|s| *s > EXPIRES)
            .collect();
        assert!(
            later.is_empty(),
            "{path}: dates {later:?} past the horizon {EXPIRES}. An entry that must outlive the horizon moves the horizon here, in the open."
        );
    }
}

#[test]
fn every_open_entry_names_a_live_cell_that_exists() {
    let (open, _, nightly) = entries(&ledger());
    let tests = super::chunking_matrix_guard::all_test_fn_names();
    let missing: Vec<&String> = open
        .iter()
        .filter(|cell| {
            let (module, fn_name) = cell.rsplit_once("::").unwrap_or(("", cell));
            let file = root().join("tests/live").join(format!("{module}.rs"));
            !fn_name.starts_with("open_defect_")
                || !tests.contains(fn_name)
                || !std::fs::read_to_string(&file)
                    .is_ok_and(|t| t.contains(&format!("fn {fn_name}(")))
        })
        .collect();
    assert_eq!(
        missing,
        Vec::<&String>::new(),
        "known-red entries that name no `open_defect_*` test under tests/live/<module>.rs. \
         A fixed defect deletes its entry; a renamed cell renames its entry."
    );
    let dead_nightly: Vec<&String> = nightly
        .iter()
        .filter(|m| {
            !root()
                .join(format!("tests/offline/property_{m}.rs"))
                .is_file()
        })
        .collect();
    assert_eq!(
        dead_nightly,
        Vec::<&String>::new(),
        "nightly known-red entries whose matrix has no tests/offline/property_<matrix>.rs"
    );
}

#[test]
fn the_entry_parser_reads_every_shape() {
    let text = "x\nKNOWN_RED: tuple[KnownRed, ...] = (\n    _open(\"live_a::open_defect_one\",\n          \"s\", \"r\"),\n    KnownRed(RedKey(Stage.UPGRADE, Engine.ORACLE, \"x\", \"boom\"),\n             \"why\",\n             \"2026-10-31\"),\n    KnownRed(RedKey(Stage.AB_DIFF, None, None, \"z\"), \"why\", \"2026-10-31\"),\n    KnownRed(held(\"ab-diff[x]: y\", \"y\"), Cause.PRODUCT,\n             \"why\", \"2026-10-31\"),\n    KnownRed(held(f\"upgrade[oracle/x]: {_Y}\", \"y\"), Cause.PRODUCT, \"why\", \"2026-10-31\"),\n    KnownRed(nightly_red(\"m_x\", \"k\", \"c\"),\n             \"why\", \"2026-10-31\"),\n)\n\ndef match():\n";
    let (open, rows, nightly) = entries(text);
    assert_eq!(open, ["live_a::open_defect_one"]);
    assert_eq!(rows, ["UPGRADE", "AB_DIFF", "ab-diff", "upgrade"]);
    assert_eq!(nightly, ["m_x"]);
}

/// The typed axes a ledger key is read against, from the product's and the harness's own declarations: `codes::ALL`, `Leftover::ALL`, `Side::ALL` with the refusal each side prints, and the `(code, exit, printed)` of every end `refusal` spells.
fn axes_view() -> String {
    use rivet_scenarios::side::{Side, refusal};
    let ends = [
        (Some("RIVET_CODE"), Some(1)),
        (None, Some(2)),
        (None, Some(101)),
        (Some("RIVET_CODE"), None),
        (None, None),
    ];
    let view = serde_json::json!({
        "codes": rivet_core::facade::error::codes::ALL.iter().map(|c| c.id).collect::<Vec<_>>(),
        "leftovers": rivet_scenarios::leftover::Leftover::ALL.iter().map(|l| l.slug()).collect::<Vec<_>>(),
        "sides": Side::ALL.iter().map(|s| (s.slug(), s.refused(Some("RIVET_CODE"), Some(1)))).collect::<std::collections::BTreeMap<_, _>>(),
        "refusals": ends.iter().map(|&(code, exit)| serde_json::json!([code, exit, refusal(code, exit)])).collect::<Vec<_>>(),
    });
    let mut out = serde_json::to_string_pretty(&view).expect("view serialises");
    out.push('\n');
    out
}

#[test]
fn the_ledger_axes_view_is_the_committed_red_axes_json() {
    let path = root().join(AXES);
    let want = axes_view();
    if std::env::var_os("RIVET_BLESS_RED_AXES").is_some() {
        std::fs::write(&path, &want).expect("write the red axes view");
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        have, want,
        "{AXES} drifted from codes::ALL, Leftover::ALL or Side::ALL; regenerate with RIVET_BLESS_RED_AXES=1"
    );
}

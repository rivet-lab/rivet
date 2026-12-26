//! The generated typed seeds are the generator's output, every ledger row has a column, and no file defines `rivet_type_matrix` by hand (ADR-0043 H12).

use std::process::{Command, Output};

fn python(args: &[&str]) -> Output {
    Command::new("python3")
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap_or_else(|e| {
            panic!(
                "run `python3 {}`: {e}; python3 is a prerequisite, not a reason to skip",
                args.join(" ")
            )
        })
}

/// The generator grades its own output: determinism, one readable column per ledger row, a changed value, a dropped column or a hand copy is caught.
#[test]
fn the_typed_seed_generator_passes_its_self_test() {
    let out = python(&["-m", "dev.release_oracle.typed_seed", "--self-test"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "typed_seed self-test fails:\n{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Each committed generated seed equals the generator output, each ledger row has its column, and no file outside seeds/generated defines the table.
#[test]
fn the_committed_typed_seeds_are_the_generator_output() {
    let out = python(&["-m", "dev.release_oracle.typed_seed", "--check"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "a typed seed drifted from docs/type-capability-matrix.yaml (run `python3 -m dev.release_oracle.typed_seed --write` after reviewing the diff):\n{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

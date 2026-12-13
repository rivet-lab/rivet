//! The generated typed seeds are the generator's output and every ledger row has a column (ADR-0043 H12, PR A).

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

/// The generator grades its own output: determinism, one column per ledger row, a changed value or a dropped column is caught.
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

/// Each committed generated seed equals the generator output, each ledger row has its column, and each hand copy is generated or pending.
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

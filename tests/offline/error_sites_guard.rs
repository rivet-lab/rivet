//! The early-exit extractor `dev/pytools/error_sites.py`, which `dev/pytools/seams.py` reads.

fn error_sites(arg: &str) -> std::process::Output {
    std::process::Command::new("python3")
        .args(["dev/pytools/error_sites.py", arg])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo")
}

#[test]
fn the_extractor_grades_its_own_fixture() {
    let out = error_sites("--self-test");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "error_sites self-test: ok",
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

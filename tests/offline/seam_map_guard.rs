//! The Seam map of docs/dev/design-rules.md names only paths that exist and items those paths define.
//! The reader of the table, the scan of each file kind and the checks live in `dev/pytools/seam_map.py`; this runs them.

use std::process::Command;

fn run(args: &[&str]) -> std::process::Output {
    Command::new("python3")
        .arg("dev/pytools/seam_map.py")
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo")
}

#[test]
fn every_seam_map_path_exists_and_defines_its_items() {
    let out = run(&[]);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "seam_map: ok",
        "the Seam map names what the tree does not hold: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn the_seam_map_reader_and_scan_grade_their_own_fixtures() {
    let out = run(&["--self-test"]);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "seam_map self-test: ok",
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

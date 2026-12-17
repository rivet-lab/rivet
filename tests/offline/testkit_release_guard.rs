//! No build of the product turns a workspace crate's `testkit` feature on: the dependency resolution without dev-dependencies, read from `cargo tree`, holds no `rivet-*` `testkit` feature.

use std::process::Command;

/// Every `rivet-*` package with its `testkit` feature on in a `cargo tree --prefix depth -f '{p} [{f}]'` listing, with the chain of packages that leads to it.
fn testkit_chains(tree: &str) -> Vec<String> {
    let mut chain: Vec<&str> = Vec::new();
    let mut found = Vec::new();
    for line in tree.lines() {
        let digits = line.chars().take_while(char::is_ascii_digit).count();
        let (Ok(depth), entry) = (line[..digits].parse::<usize>(), &line[digits..]) else {
            continue;
        };
        let name = entry.split(" v").next().unwrap_or(entry);
        chain.truncate(depth);
        chain.push(name);
        let features = entry
            .rsplit_once(" [")
            .and_then(|(_, f)| f.split(']').next())
            .unwrap_or("");
        if name.starts_with("rivet-") && features.split(',').any(|f| f == "testkit") {
            found.push(chain.join(" > "));
        }
    }
    found.sort();
    found.dedup();
    found
}

/// The `cargo tree` listing of the workspace under `args`, one line per edge with its depth.
fn tree(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--offline",
            "--locked",
            "--prefix",
            "depth",
            "-f",
            "{p} [{f}]",
        ])
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("run cargo tree: {e}"));
    assert!(
        out.status.success(),
        "cargo tree {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn refusal(args: &[&str]) -> Vec<String> {
    testkit_chains(&tree(args))
        .into_iter()
        .map(|c| {
            format!(
                "`testkit` is on without dev-dependencies ({c}): `features = [\"testkit\"]` belongs on a `[dev-dependencies]` line only, \
                 and `\"<crate>/testkit\"` in the crate's own `testkit` feature only; \
                 remove it from the `[dependencies]` line or the `[features]` list that enables it"
            )
        })
        .collect()
}

#[test]
fn the_listing_reader_names_the_chain_to_a_testkit_feature() {
    let tree = "0rivet-cli v0.1.0 (/x) [default]\n1rivet-source v0.1.0 (/y) [oracle]\n2rivet-core v0.1.0 (/z) [oracle,testkit]\n1serde v1.0.0 [testkit]\n1rivet-state v0.1.0 (/w) [seeded] (*)\n";
    assert_eq!(
        testkit_chains(tree),
        ["rivet-cli > rivet-source > rivet-core"]
    );
    assert_eq!(
        testkit_chains("0rivet-cli v0.1.0 (/x)\n"),
        Vec::<String>::new()
    );
}

#[test]
fn the_listing_with_dev_dependencies_shows_testkit_so_the_reader_is_not_blind() {
    assert!(
        !testkit_chains(&tree(&["--workspace", "-e", "dev"])).is_empty(),
        "cargo tree with dev-dependencies lists no `rivet-*` package with `testkit` on: the reader no longer sees the listing"
    );
}

#[test]
fn no_workspace_crate_resolves_testkit_without_its_dev_dependencies() {
    assert_eq!(
        refusal(&["--workspace", "-e", "no-dev"]),
        Vec::<String>::new()
    );
}

#[test]
fn no_feature_of_the_rivet_package_turns_testkit_on_without_dev_dependencies() {
    assert_eq!(
        refusal(&["-p", "rivet-cli", "--all-features", "-e", "no-dev"]),
        Vec::<String>::new()
    );
}

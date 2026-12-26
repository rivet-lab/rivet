//! No build of the product turns a workspace crate's `testkit` feature on: the dependency resolution without dev-dependencies, read from `cargo tree`, holds no `rivet-*` `testkit` feature.

use std::path::{Path, PathBuf};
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

/// Every line of a manifest that names `testkit` outside a dev-dependencies table and outside the crate's own `testkit` feature, as `path:line: text`.
fn manifest_testkit_lines(path: &str, text: &str) -> Vec<String> {
    let (mut dev, mut features, mut own) = (false, false, false);
    let mut found = Vec::new();
    for (n, line) in text.lines().enumerate() {
        let trimmed = line.trim();
        if let Some(header) = trimmed.strip_prefix('[') {
            let header = header.trim_end_matches(']');
            dev = header.contains("dev-dependencies");
            features = header == "features";
            own = false;
            continue;
        }
        if features {
            let key = trimmed.split_once('=').map(|(k, _)| k.trim());
            if let Some(key) = key {
                own = key == "testkit";
            }
        }
        if !dev && !own && trimmed.contains("testkit") && !trimmed.starts_with('#') {
            found.push(format!("{path}:{}: {trimmed}", n + 1));
        }
    }
    found
}

/// The manifests of the workspace: the root, `crates/*` and `tests/*`.
fn workspace_manifests() -> Vec<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut out = vec![root.join("Cargo.toml")];
    for dir in ["crates", "tests"] {
        let mut members: Vec<PathBuf> = std::fs::read_dir(root.join(dir))
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path().join("Cargo.toml"))
            .filter(|p| p.is_file())
            .collect();
        members.sort();
        out.extend(members);
    }
    out
}

/// The manifest lines that turn `testkit` on outside a dev-dependencies table, across the workspace.
fn workspace_testkit_lines() -> Vec<String> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    workspace_manifests()
        .iter()
        .flat_map(|p| {
            let text = std::fs::read_to_string(p).unwrap_or_default();
            let shown = p.strip_prefix(root).unwrap_or(p).display().to_string();
            manifest_testkit_lines(&shown, &text)
        })
        .collect()
}

fn refusal(args: &[&str]) -> Vec<String> {
    let chains = testkit_chains(&tree(args));
    if chains.is_empty() {
        return Vec::new();
    }
    let lines = workspace_testkit_lines().join("\n  ");
    chains
        .into_iter()
        .map(|c| {
            format!(
                "`testkit` is on without dev-dependencies ({c}): `features = [\"testkit\"]` belongs on a `[dev-dependencies]` line only, \
                 and `\"<crate>/testkit\"` in the crate's own `testkit` feature only; \
                 remove it from the line that enables it:\n  {lines}"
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
fn the_manifest_reader_names_the_line_that_turns_testkit_on() {
    let manifest = "[package]\nname = \"x\"\n\n[dependencies]\nserde = \"1\"\nrivet-core = { path = \"../c\", features = [\"testkit\"] }\n\n[dev-dependencies]\nrivet-core = { path = \"../c\", features = [\"testkit\"] }\n\n[features]\ndefault = [\n  \"testkit\",\n]\ntestkit = [\"rivet-core/testkit\",\n  \"dep:x\"]\nother = [\"rivet-core/testkit\"]\n";
    assert_eq!(
        manifest_testkit_lines("crates/x/Cargo.toml", manifest),
        [
            "crates/x/Cargo.toml:6: rivet-core = { path = \"../c\", features = [\"testkit\"] }",
            "crates/x/Cargo.toml:13: \"testkit\",",
            "crates/x/Cargo.toml:17: other = [\"rivet-core/testkit\"]",
        ]
    );
}

#[test]
fn no_manifest_line_outside_dev_dependencies_names_testkit_but_the_crates_own_feature() {
    assert_eq!(workspace_testkit_lines(), Vec::<String>::new());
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

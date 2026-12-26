//! Scans whose subject is the source of more than one crate: they live in the suite that depends on every crate, so no lower crate reads the tree above it (ADR-0044 step 8).

use super::source_tree;
use rivet_core::facade::sql::dialect::SqlEngine;

/// The `const NAME: ...Code` declarations of `text` outside comments.
fn code_constants(text: &str) -> usize {
    text.lines()
        .map(str::trim_start)
        .filter(|l| !l.starts_with("//"))
        .filter_map(|l| l.split_once("const ").map(|(_, rest)| rest))
        .filter_map(|rest| rest.split_once(':'))
        .filter(|(name, ty)| {
            !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
                && ty
                    .split('=')
                    .next()
                    .is_some_and(|t| t.trim().rsplit("::").next() == Some("Code"))
        })
        .count()
}

/// Every `Code` constant of rivet-core and of rivet is declared by the one `codes!` declaration, so it is in `codes::ALL`.
#[test]
fn every_code_constant_is_in_the_registry() {
    let declared: usize = ["crates/rivet-core/src", "src"]
        .iter()
        .flat_map(|dir| source_tree::files(dir, "rs"))
        .map(|p| code_constants(source_tree::text(p).expect("read a source file")))
        .sum();
    assert_eq!(
        declared,
        rivet_core::facade::error::codes::ALL.len(),
        "a `Code` constant is declared outside the `codes!` declaration, so it is missing from codes::ALL"
    );
}

/// No file under `src/` or `crates/` outside the seam names a socket type that binds, so every stub comes from `bind`.
#[test]
fn no_file_outside_the_seam_names_a_socket_that_binds() {
    let needles = ["TcpListener", "UdpSocket", "UnixListener"];
    let strays: Vec<String> = ["src", "crates"]
        .iter()
        .flat_map(|dir| source_tree::files(dir, "rs"))
        .filter(|p| !p.ends_with("test_stub.rs"))
        .flat_map(|p| {
            source_tree::text(p)
                .expect("read a source file")
                .lines()
                .enumerate()
                .filter(|(_, l)| needles.iter().any(|n| l.contains(n)))
                .map(move |(n, _)| format!("{}:{}", p.display(), n + 1))
        })
        .collect();
    assert_eq!(
        strays,
        Vec::<String>::new(),
        "bind through crate::test_stub::bind"
    );
}

/// Each SQL engine's module, in whichever crate holds it, builds its cap rule for its own engine.
#[test]
fn each_engine_module_builds_its_rule_for_its_own_engine() {
    for engine in SqlEngine::ALL {
        let home = format!("{}/mod.rs", engine.source_type().label());
        let texts: Vec<String> = source_tree::files("crates", "rs")
            .iter()
            .filter(|p| p.ends_with(&home))
            .map(|p| {
                let text = source_tree::text(p).expect("read a source file");
                text.split_whitespace().collect()
            })
            .collect();
        assert_eq!(texts.len(), 1, "one crates/**/{home}");
        let call = format!("CapRule::for_engine(SqlEngine::{engine:?},");
        assert!(texts[0].contains(&call), "{home} must contain {call}");
    }
}

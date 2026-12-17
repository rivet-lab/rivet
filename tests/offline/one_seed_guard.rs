//! ADR-0043 H14 step 2, one seed per engine: three shrink-only counts of the seed files and stand entries that are not yet the one seed.

use super::stand::{ComposeService, Seed, Stand, read_services, stand, tracked_paths};
use regex::Regex;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::LazyLock;

// 0 -> 14 (2026-12-17): ADR-0043 H14 step 2 slice 1; 16 at origin/main 31072ec9, the Postgres seeds folded into seeds/postgres.sql.
const SHARED_TABLE_FILES_PIN: usize = 14; // ratchet-pin: one-seed-shared-table-files (review 2027-02-01)

// 0 -> 9 (2026-12-17): ADR-0043 H14 step 2 slice 1; 10 at origin/main 31072ec9, postgres-cdc names seeds/postgres.sql.
const SEED_CELLS_PIN: usize = 9; // ratchet-pin: one-seed-cells-entries (review 2027-02-01)

// 0 -> 41 (2026-12-17): ADR-0043 H14 step 2 slice 1; 48 at origin/main 31072ec9, every root Postgres source container names seeds/postgres.sql.
const UNSEEDED_PIN: usize = 41; // ratchet-pin: one-seed-unseeded-containers (review 2027-02-01)

/// Whether a SQL text creates `users`, `orders` or `events` outside a database or schema the same text creates.
fn creates_shared_table(text: &str) -> bool {
    static TABLE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)\bcreate\s+table\s+(?:if\s+not\s+exists\s+)?(?:["`\[]?(\w+)["`\]]?\s*\.\s*)?["`\[]?(?:users|orders|events)["`\]]?\s*\("#)
            .expect("table regex")
    });
    static OWN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)\bcreate\s+(?:database|schema)\s+(?:if\s+not\s+exists\s+)?["`\[]?(\w+)"#)
            .expect("own regex")
    });
    let own: BTreeSet<String> = OWN
        .captures_iter(text)
        .filter_map(|c| c.get(1).map(|m| m.as_str().to_lowercase()))
        .collect();
    TABLE.captures_iter(text).any(|c| {
        c.get(1)
            .is_none_or(|q| !own.contains(&q.as_str().to_lowercase()))
    })
}

/// Every tracked `.sql` file under `root` that creates `users`, `orders` or `events`.
fn shared_table_files(root: &Path) -> Vec<String> {
    tracked_paths(root)
        .into_iter()
        .filter(|p| p.ends_with(".sql"))
        .filter(|p| std::fs::read_to_string(root.join(p)).is_ok_and(|t| creates_shared_table(&t)))
        .collect()
}

/// The stand entries whose cells create every object they read.
fn cells_entries(stand: &Stand) -> Vec<String> {
    stand
        .entries()
        .iter()
        .filter(|e| e.seed == Seed::Cells)
        .map(|e| e.service.clone())
        .collect()
}

/// Every service, as `file:service`, whose image is the image of a row-holding entry and that is neither a seeded entry nor an entry of a role that holds no rows.
fn unseeded(stand: &Stand, files: &[(String, Vec<ComposeService>)]) -> Vec<String> {
    let entry = |file: &str, name: &str| {
        stand
            .entries()
            .iter()
            .find(|e| e.file == file && e.service == name)
    };
    let images: BTreeSet<&str> = files
        .iter()
        .flat_map(|(file, services)| {
            services.iter().filter(move |s| {
                entry(file, &s.name).is_some_and(|e| e.role.holds_rows() && e.seed != Seed::NoRows)
            })
        })
        .filter_map(|s| s.image.as_deref())
        .collect();
    files
        .iter()
        .flat_map(|(file, services)| {
            services
                .iter()
                .filter(|s| s.image.as_deref().is_some_and(|i| images.contains(i)))
                .filter(|s| {
                    entry(file, &s.name).is_none_or(|e| {
                        e.role.holds_rows() && !matches!(e.seed, Seed::Files { .. })
                    })
                })
                .map(move |s| format!("{file}:{}", s.name))
        })
        .collect()
}

/// The compose files the stand reads, each with its services.
fn stand_files(root: &Path, stand: &Stand) -> Vec<(String, Vec<ComposeService>)> {
    let files: BTreeSet<&str> = stand.entries().iter().map(|e| e.file.as_str()).collect();
    files
        .into_iter()
        .map(|f| {
            let text = std::fs::read_to_string(root.join(f)).expect("a stand compose file reads");
            (f.to_string(), read_services(&text, f))
        })
        .collect()
}

/// `what: got against pin` when they differ, naming the direction and the sites.
fn verdict(what: &str, got: &[String], pin: usize) -> Option<String> {
    let verb = match got.len().cmp(&pin) {
        std::cmp::Ordering::Equal => return None,
        std::cmp::Ordering::Greater => "grew: fold the new site into the engine's one seed",
        std::cmp::Ordering::Less => "shrank: lower the pin in this diff",
    };
    Some(format!(
        "{what}: {} against pin {pin} ({verb}): {}",
        got.len(),
        got.join(", ")
    ))
}

/// The three counts equal their pins: SQL files creating `users`/`orders`/`events`, `seed: cells` entries, and row-holding containers that name no seed.
#[test]
fn the_seeds_not_yet_one_per_engine_never_grow() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let stand = stand();
    let problems: Vec<String> = [
        verdict(
            "SQL files that create users/orders/events",
            &shared_table_files(root),
            SHARED_TABLE_FILES_PIN,
        ),
        verdict(
            "`seed: cells` entries",
            &cells_entries(stand),
            SEED_CELLS_PIN,
        ),
        verdict(
            "row-holding containers that name no seed",
            &unseeded(stand, &stand_files(root, stand)),
            UNSEEDED_PIN,
        ),
    ]
    .into_iter()
    .flatten()
    .collect();
    assert_eq!(problems.join("\n"), "", "a step-2 count moved");
}

/// A table of the shared names counts bare, quoted or under a schema the text does not create; one in the text's own database does not.
#[test]
fn a_shared_table_counts_unless_it_lives_in_the_files_own_database() {
    assert!(creates_shared_table("CREATE TABLE users (id INT);"));
    assert!(creates_shared_table(
        "create table if not exists `orders`(id int);"
    ));
    assert!(creates_shared_table("CREATE TABLE dbo.events (id INT);"));
    assert!(creates_shared_table("CREATE TABLE [dbo].[users] (id INT);"));
    assert!(!creates_shared_table(
        "CREATE DATABASE st_ascii;\nCREATE TABLE `st_ascii`.`orders` (id INT);"
    ));
    assert!(!creates_shared_table(
        "CREATE TABLE users_archive (id INT);"
    ));
    assert!(!creates_shared_table("INSERT INTO users VALUES (1);"));
}

/// A container of a row-holding image counts unless its entry names seed files or holds no rows.
#[test]
fn a_row_holding_container_without_seed_files_counts() {
    let compose = "x-stand:\n  project: p\n  services:\n    pg:\n      role: batch\n      seed: {files: [seeds/postgres.sql], read_back: rows}\n      engine: postgres\n    pgc:\n      role: cdc\n      seed: cells\n      engine: postgres\n    bouncer:\n      role: pooler\n      engine: postgres\nservices:\n  pg: {image: \"postgres:16\"}\n  pgc: {image: \"postgres:16@sha256:ab\"}\n  bare: {image: postgres}\n  bouncer: {image: postgres}\n  other: {image: \"redis:7\"}\n";
    let stand = Stand::parse(&[("c.yaml", compose)]).expect("fixture stand parses");
    let files = vec![("c.yaml".to_string(), read_services(compose, "c.yaml"))];
    assert_eq!(unseeded(&stand, &files), ["c.yaml:pgc", "c.yaml:bare"]);
    assert_eq!(cells_entries(&stand), ["pgc"]);
}

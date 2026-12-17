//! ADR-0043 H14 step 2, one seed per engine: four shrink-only counts of the seed files and stand entries that are not yet the one seed.

use super::stand::{ComposeService, Seed, Stand, read_services, stand, tracked_paths};
use regex::Regex;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::LazyLock;

// 0 -> 14 (2026-12-17): ADR-0043 H14 step 2 slice 1; 16 at origin/main 31072ec9, the Postgres seeds folded into seeds/postgres.sql.
const SHARED_TABLE_FILES_PIN: usize = 14; // ratchet-pin: one-seed-shared-table-files (review 2027-02-01)

// 0 -> 2 (2026-12-17): ADR-0043 H14 step 2 slice 1; the SQL files outside seeds/postgres.sql that name postgres and create a table it creates.
const SEED_TABLE_FILES_PIN: usize = 2; // ratchet-pin: one-seed-seed-table-files (review 2027-02-01)

// 0 -> 9 (2026-12-17): ADR-0043 H14 step 2 slice 1; 10 at origin/main 31072ec9, postgres-cdc names seeds/postgres.sql.
const SEED_CELLS_PIN: usize = 9; // ratchet-pin: one-seed-cells-entries (review 2027-02-01)

// 0 -> 41 (2026-12-17): ADR-0043 H14 step 2 slice 1; 48 at origin/main 31072ec9, every root Postgres source container names seeds/postgres.sql.
const UNSEEDED_PIN: usize = 41; // ratchet-pin: one-seed-unseeded-containers (review 2027-02-01)

const SHARED_TABLES: [&str; 3] = ["users", "orders", "events"];

/// Every `(schema, table)` a SQL text creates, lowercased, with an empty schema for a bare name.
fn created_tables(text: &str) -> BTreeSet<(String, String)> {
    static TABLE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)\bcreate\s+table\s+(?:if\s+not\s+exists\s+)?(?:["`\[]?(\w+)["`\]]?\s*\.\s*)?["`\[]?(\w+)["`\]]?\s*\("#)
            .expect("table regex")
    });
    TABLE
        .captures_iter(text)
        .filter_map(|c| {
            let table = c.get(2)?.as_str().to_lowercase();
            let schema = c
                .get(1)
                .map_or_else(String::new, |m| m.as_str().to_lowercase());
            Some((schema, table))
        })
        .collect()
}

/// Whether a SQL text creates `users`, `orders` or `events` outside a database or schema the same text creates.
fn creates_shared_table(text: &str) -> bool {
    static OWN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)\bcreate\s+(?:database|schema)\s+(?:if\s+not\s+exists\s+)?["`\[]?(\w+)"#)
            .expect("own regex")
    });
    let own: BTreeSet<String> = OWN
        .captures_iter(text)
        .filter_map(|c| c.get(1).map(|m| m.as_str().to_lowercase()))
        .collect();
    created_tables(text)
        .into_iter()
        .any(|(schema, table)| SHARED_TABLES.contains(&table.as_str()) && !own.contains(&schema))
}

/// Every tracked `.sql` file under `root` that creates `users`, `orders` or `events`.
fn shared_table_files(root: &Path) -> Vec<String> {
    tracked_paths(root)
        .into_iter()
        .filter(|p| p.ends_with(".sql"))
        .filter(|p| std::fs::read_to_string(root.join(p)).is_ok_and(|t| creates_shared_table(&t)))
        .collect()
}

/// The engine an `seeds/<engine>.sql` path is the one seed of.
fn seed_engine(path: &str) -> Option<&str> {
    path.strip_prefix("seeds/")?
        .strip_suffix(".sql")
        .filter(|e| !e.contains('/'))
}

/// Whether the path names the engine as one of its words (`dev/garbage/postgres.sql`, `dev/postgres/init.sql`).
fn names_engine(path: &str, engine: &str) -> bool {
    path.split(|c: char| !c.is_ascii_alphanumeric())
        .any(|w| w.eq_ignore_ascii_case(engine))
}

/// Every tracked `.sql` file outside an engine's one seed that names the engine and creates a table that seed creates.
fn seed_tables_created_elsewhere(root: &Path) -> Vec<String> {
    let paths: Vec<String> = tracked_paths(root)
        .into_iter()
        .filter(|p| p.ends_with(".sql"))
        .collect();
    let created = |p: &String| {
        std::fs::read_to_string(root.join(p))
            .map(|t| created_tables(&t))
            .unwrap_or_default()
    };
    paths
        .iter()
        .filter_map(|seed| seed_engine(seed).map(|engine| (seed, engine, created(seed))))
        .flat_map(|(seed, engine, tables)| {
            paths
                .iter()
                .filter(|p| *p != seed && names_engine(p, engine))
                .filter(|p| !created(p).is_disjoint(&tables))
                .cloned()
                .collect::<Vec<_>>()
        })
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

/// The four counts equal their pins: SQL files creating `users`/`orders`/`events`, SQL files recreating a seed's table, `seed: cells` entries, and row-holding containers that name no seed.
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
            "SQL files outside an engine's seeds/<engine>.sql that create a table it creates",
            &seed_tables_created_elsewhere(root),
            SEED_TABLE_FILES_PIN,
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

/// A file that names the engine and creates a table its one seed creates counts; the seed itself, a table of another name or another engine's file does not.
#[test]
fn a_table_of_the_seed_created_elsewhere_counts() {
    assert_eq!(seed_engine("seeds/postgres.sql"), Some("postgres"));
    assert_eq!(seed_engine("seeds/common/mysql.sql"), None);
    assert!(names_engine("dev/garbage/postgres.sql", "postgres"));
    assert!(names_engine("dev/postgres/init.sql", "postgres"));
    assert!(!names_engine("dev/garbage/mysql.sql", "postgres"));
    let seed = created_tables(
        "CREATE SCHEMA ext;\nCREATE TABLE ext.t1 (id INT);\nCREATE TABLE users (id INT);",
    );
    assert!(!created_tables("CREATE TABLE ext.t1 (id INT);").is_disjoint(&seed));
    assert!(!created_tables("create table \"users\" (id int);").is_disjoint(&seed));
    assert!(created_tables("CREATE TABLE ext.t2 (id INT);").is_disjoint(&seed));
    assert!(created_tables("CREATE TABLE other.users (id INT);").is_disjoint(&seed));
}

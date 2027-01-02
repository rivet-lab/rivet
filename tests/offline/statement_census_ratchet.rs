//! Shrink-only census of the statements the cells and dev tools spell inline outside the seed files, and a ledger of their writes into a seed table (ADR-0043 H14 step 1).

use crate::site_ledger::{hold, number, squash};
use crate::stand::tracked_paths;
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

/// Path prefixes of the tree the census reads.
const CENSUS_DIRS: [&str; 2] = ["tests/", "dev/"];

/// Extensions of the files the census reads.
const CENSUS_EXT: [&str; 3] = [".rs", ".py", ".sh"];

/// Paths under the census dirs that are guards, fixtures or research notes, not cells or dev tools.
const NOT_CELLS: [&str; 4] = [
    "tests/offline/",
    "tests/fixtures/",
    "dev/research/",
    "dev/spikes/",
];

/// The statement kinds the census counts, each a case-insensitive regex over the text; comments count.
const KINDS: [(&str, &str); 6] = [
    (
        "CREATE TABLE",
        r"\bcreate\s+(?:or\s+replace\s+)?(?:(?:global|local)\s+)?(?:(?:temp|temporary|unlogged)\s+)?table\b",
    ),
    ("INSERT", r"\binsert\s+(?:all\s+)?into\b"),
    (
        "DROP",
        r"\bdrop\s+(?:table|view|database|schema|user|role|publication|index|sequence|procedure|function|trigger|login)\b",
    ),
    (
        "CREATE USER/ROLE/LOGIN",
        r"\bcreate\s+(?:user|role|login)\b",
    ),
    (
        "CREATE DATABASE/SCHEMA",
        r"\bcreate\s+(?:database|schema)\b",
    ),
    (
        "Mongo create/insert",
        r"\b(?:create_collection|createcollection|insert_one|insert_many|insertone|insertmany)\b",
    ),
];

/// The statements that write rows into a named table.
const WRITE_VERBS: &str = r"\b((?:insert\s+(?:ignore\s+)?(?:all\s+)?into|update(?:\s+only)?|delete(?:\s+from)?|truncate(?:\s+table)?|merge(?:\s+into)?|replace\s+into))\s+";

// 0 -> 1037 (2026-12-17): the census at 4b119719 (ADR-0043 H14 step 1); H14 step 4 moves the probes into the seed and clones a template, step 4's dated DDL-subject ledger holds the rest.
// 1037 -> 1035 (2026-12-19): ADR-0043 H14 step 4 PR 1, the live-test create sites of tests/common/sql_engine.rs and the clone helper share one statement.
// 1035 -> 1024 (2026-12-21): the per-engine copies of the chunking rows are one seeded body each.
// 1024 -> 1023 (2026-12-22): the shipped-tables init cell takes its table from the database of its own.
// 1023 -> 1020 (2026-12-22): the update and delete cells of PostgreSQL, MySQL and SQL Server call one body.
// 1016 -> 1010 (2026-12-23): the chunked crash twins, the parallel keyset crash tests and the rapid-run tests of the generated resilience matrix share seeded bodies.
// 1010 -> 1006 (2026-12-24): the CDC differential writes its tables and rows through one helper each.
// 1006 -> 1005 (2026-12-24): the dropped-table CDC cells of three engines share one seeded body.
// 1005 -> 1003 (2026-12-25): the live cells create their own ClickHouse tables by one helper.
// 1003 -> 1001 (2026-12-25): three PostgreSQL CDC cells of the ClickHouse load share one seeded table.
// 1001 -> 1000 (2026-12-25): the bounded scalar read of MySQL takes its table from the engine helper.
// 1000 -> 996 (2026-12-25): the `rivet cdc` flag cells are generated over one body per command.
// 996 -> 992 (2026-12-25): the CDC sweep script and the hand crash sweep on MySQL are deleted for the cdc-axis cells.
// 992 -> 991 (2026-12-26): the cells of the removed batch memory policies are gone.
// 990 -> 989 (2026-12-29): the oracle reads MongoDB documents by pymongo and spells no table for them.
// 988 -> 986 (2026-12-31): ADR-0043 H14 step 4, the cells with fixed object names take a minted table, login or database from its guard.
// 986 -> 959 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
// 959 -> 953 (2026-12-31): ADR-0043 H9, the scenario runner's table statement is written once per engine in dev/stand/registry.yaml.
// 953 -> 948 (2026-12-31): ADR-0043 H9, the MySQL, SQL Server and MongoDB copies of the resume, reconcile, crash recovery, network fault and type round-trip files are one body per scenario.
// 948 -> 945 (2026-12-31): ADR-0043 H9, the two live files on a `json` override make their tables through the harness.
// 945 -> 942 (2027-01-01): ADR-0043 H9, the TLS downgrade stage reads the seeded `users` and creates no table.
// 938 -> 934 (2027-01-01): the two MySQL CDC tests of JSON documents make their tables through the scenario rig.
// 934 -> 931 (2027-01-01): dev/pytools/ab_regression.py takes each engine's server and statements from the walk's stand.
// 931 -> 926 (2027-01-01): ADR-0043 H14 step 5, the batch performance harnesses read the seeded `rivet_perf`.
// 926 -> 925 (2027-01-01): the CDC cells of the same step make their tables from its spec.
// 925 -> 924 (2027-01-01): the PostgreSQL failover cells with and without a checkpoint file are one.
const CREATE_TABLE_PIN: usize = 924; // ratchet-pin: statement-create-table (review 2027-02-01)

// 0 -> 1500 (2026-12-17): the census at 4b119719 (ADR-0043 H14 step 1); H14 step 2 folds the seed paths into one seed per engine and step 4 fills the probes from the seed.
// 1499 -> 1482 (2026-12-22): the per-engine copies of the chunking rows are one seeded body each.
// 1480 -> 1478 (2026-12-22): the update and delete cells of PostgreSQL, MySQL and SQL Server call one body.
// 1474 -> 1467 (2026-12-23): the chunked crash twins, the parallel keyset crash tests and the rapid-run tests of the generated resilience matrix share seeded bodies.
// 1467 -> 1466 (2026-12-23): the cross-database parity pairs are one seeded body.
// 1466 -> 1461 (2026-12-24): the CDC differential writes its tables and rows through one helper each.
// 1461 -> 1460 (2026-12-24): the dropped-table CDC cells of three engines share one seeded body.
// 1460 -> 1459 (2026-12-25): the two declared-numeric CDC cells share one body.
// 1459 -> 1458 (2026-12-25): the bounded scalar read of MySQL seeds through the engine helper.
// 1458 -> 1455 (2026-12-25): the `rivet cdc` flag cells are generated over one body per command.
// 1455 -> 1448 (2026-12-25): the CDC sweep script and the hand crash sweep on MySQL are deleted for the cdc-axis cells.
// 1448 -> 1447 (2026-12-26): the cells of the removed batch memory policies are gone.
// 1445 -> 1442 (2026-12-31): ADR-0043 H14 step 4, the cells with fixed object names take a minted table, login or database from its guard.
// 1445 -> 1441 (2026-12-28): the performance and harm cells make their tables in one place, dev/release_oracle/perf_table.py.
// 1442 -> 1383 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
// 1383 -> 1378 (2026-12-31): ADR-0043 H9, the MySQL, SQL Server and MongoDB copies of the resume, reconcile, crash recovery, network fault and type round-trip files are one body per scenario.
// 1378 -> 1376 (2026-12-31): ADR-0043 H9, the two live files on a `json` override make their tables through the harness.
// 1376 -> 1375 (2027-01-01): ADR-0043 H15, the old chain tests that repeated an operator journey are gone.
// 1375 -> 1372 (2027-01-01): ADR-0043 H9, the TLS downgrade stage reads the seeded `users` and creates no table.
// 1354 -> 1352 (2027-01-01): the two MySQL CDC tests of JSON documents make their tables through the scenario rig.
// 1352 -> 1351 (2027-01-01): dev/pytools/ab_regression.py takes each engine's server and statements from the walk's stand.
// 1351 -> 1346 (2027-01-01): ADR-0043 H14 step 5, the batch performance harnesses read the seeded `rivet_perf`.
// 1346 -> 1345 (2027-01-01): the CDC cells of the same step make their tables from its spec.
// 1345 -> 1344 (2027-01-01): the PostgreSQL failover cells with and without a checkpoint file are one.
const INSERT_PIN: usize = 1344; // ratchet-pin: statement-insert (review 2027-02-01)

// 0 -> 822 (2026-12-17): the census at 4b119719 (ADR-0043 H14 step 1); H14 step 4 drops only clones named by the S4 grammar, which the sweep owns.
// 820 -> 812 (2026-12-22): the per-engine copies of the chunking rows are one seeded body each.
// 812 -> 810 (2026-12-22): the update and delete cells of PostgreSQL, MySQL and SQL Server call one body.
// 810 -> 804 (2026-12-23): the chunked crash twins, the parallel keyset crash tests and the rapid-run tests of the generated resilience matrix share seeded bodies.
// 804 -> 803 (2026-12-24): the CDC differential writes its tables and rows through one helper each.
// 803 -> 802 (2026-12-24): two cells take their schema from `ScratchSchema`.
// 802 -> 800 (2026-12-24): the four SQL Server table drops of tests/common spell one statement; the view a type cell reads has its own.
// 800 -> 799 (2026-12-24): the two PostgreSQL stream scenarios make their table in one place.
// 799 -> 798 (2026-12-25): the dropped-table CDC cells of three engines share one seeded body.
// 795 -> 793 (2026-12-25): the bounded scalar read of MySQL leaves the drop to the table's guard.
// 793 -> 791 (2026-12-25): the `rivet cdc` flag cells are generated over one body per command.
// 791 -> 785 (2026-12-25): the CDC sweep script and the hand crash sweep on MySQL are deleted for the cdc-axis cells.
// 785 -> 784 (2026-12-26): the cells of the removed batch memory policies are gone.
// 782 -> 780 (2026-12-31): the chunking stand's cleanup drops its tables through their guards.
// 782 -> 780 (2026-12-28): the performance and harm cells make their tables in one place, dev/release_oracle/perf_table.py.
// 780 -> 762 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
// 762 -> 756 (2026-12-31): ADR-0043 H9, the scenario runner's table statement is written once per engine in dev/stand/registry.yaml.
// 756 -> 751 (2026-12-31): ADR-0043 H9, the MySQL, SQL Server and MongoDB copies of the resume, reconcile, crash recovery, network fault and type round-trip files are one body per scenario.
// 751 -> 745 (2027-01-01): ADR-0043 H9, the TLS downgrade stage reads the seeded `users` and creates no table.
// 735 -> 731 (2027-01-01): the two MySQL CDC tests of JSON documents make their tables through the scenario rig.
// 731 -> 728 (2027-01-01): dev/pytools/ab_regression.py takes each engine's server and statements from the walk's stand.
// 728 -> 716 (2027-01-01): ADR-0043 H14 step 5, the batch, CDC and load cells make their tables from its one spec.
// 716 -> 715 (2027-01-01): the undeclared fine-timestamp cell keeps one table for its run.
// 715 -> 712 (2027-01-01): the CDC refusals of a view on MySQL and Oracle leave their drops to the guards.
// 712 -> 711 (2027-01-01): the PostgreSQL failover cells with and without a checkpoint file are one.
const DROP_PIN: usize = 711; // ratchet-pin: statement-drop (review 2027-02-01)

// 0 -> 64 (2026-12-17): the census at 4b119719 (ADR-0043 H14 step 1); H14 steps 2 and 4 move the fixed accounts into the one seed per engine.
// 64 -> 63 (2026-12-26): the two Oracle accounts are made by one `OracleUser`.
// 63 -> 61 (2026-12-31): ADR-0043 H14 step 4, the cells with fixed object names take a minted table, login or database from its guard.
const CREATE_USER_PIN: usize = 61; // ratchet-pin: statement-create-user (review 2027-02-01)

// 69 -> 67 (2026-12-17): the rivet database is created in one place for mssql-cdc and mssql-governor; H14 step 2 seeds the rest, step 4 removes ensure_fixture_schemas.
// 67 -> 64 (2026-12-17): ADR-0043 H14 step 2, the SQL Server seed, the AG setup and the batch stand no longer spell CREATE DATABASE.
// 64 -> 61 (2026-12-31): ADR-0043 H14 step 4, the GIF fixtures make their schema in one place.
// 61 -> 60 (2027-01-01): ADR-0043 H15, a schema of a login and a schema beside a walk are created by one statement.
// 60 -> 58 (2027-01-01): every scratch database of the SQL harness is created by one statement.
// 58 -> 57 (2027-01-01): a scratch database on either server of an engine is created by that statement too.
const CREATE_DATABASE_PIN: usize = 57; // ratchet-pin: statement-create-database (review 2027-02-01)

// 0 -> 95 (2026-12-17): the census at 4b119719 (ADR-0043 H14 step 1); H14 step 2 loads seeds/mongo.js into every Mongo container and step 4 clones its collections.
// 95 -> 92 (2026-12-25): the CDC sweep script and the hand crash sweep on MySQL are deleted for the cdc-axis cells.
// 92 -> 89 (2026-12-27): the cell of `_id`s of three types seeds them in one insert.
// 89 -> 87 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
// 87 -> 86 (2027-01-01): ADR-0043 H9, the TLS downgrade stage reads the seeded `users` and creates no table.
// 86 -> 85 (2027-01-01): ADR-0043 H14 step 5, the batch performance harnesses read the seeded `rivet_perf`.
const MONGO_WRITE_PIN: usize = 85; // ratchet-pin: statement-mongo-create-insert (review 2027-02-01)

/// The pins, in the order of `KINDS`.
const PINS: [usize; 6] = [
    CREATE_TABLE_PIN,
    INSERT_PIN,
    DROP_PIN,
    CREATE_USER_PIN,
    CREATE_DATABASE_PIN,
    MONGO_WRITE_PIN,
];

/// What the stand's seed files are, as the seed seam reads them.
struct Seed {
    files: BTreeSet<String>,
    tables: Vec<String>,
    qualifiers: Vec<String>,
}

/// What the census measured: per kind the count and the count per file, and every write into a seed table as a ledger id.
struct Census {
    counts: [usize; 6],
    per_file: [BTreeMap<String, usize>; 6],
    writes: Vec<String>,
}

/// The seed files, the tables their CREATE TABLE statements make and the databases and schemas they load into (`dev/pytools/stand_seed.py --tables`).
fn seed() -> Seed {
    let out = Command::new("python3")
        .args(["-m", "dev.pytools.stand_seed", "--tables"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "stand_seed --tables failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("stand_seed --tables prints one JSON object");
    let list = |key: &str| -> Vec<String> {
        v[key]
            .as_array()
            .unwrap_or_else(|| panic!("stand_seed --tables prints no `{key}` list: {v}"))
            .iter()
            .filter_map(|s| s.as_str().map(str::to_owned))
            .collect()
    };
    Seed {
        files: list("files").into_iter().collect(),
        tables: list("tables"),
        qualifiers: list("qualifiers"),
    }
}

/// Whether the census reads this tracked path.
fn in_scope(path: &str, seed_files: &BTreeSet<String>) -> bool {
    CENSUS_DIRS.iter().any(|d| path.starts_with(d))
        && CENSUS_EXT.iter().any(|e| path.ends_with(e))
        && !NOT_CELLS.iter().any(|d| path.starts_with(d))
        && !seed_files.contains(path)
}

/// One regex whose group `k` matches statement kind `k`.
fn kinds_regex() -> Regex {
    let alt: Vec<String> = KINDS.iter().map(|(_, re)| format!("({re})")).collect();
    Regex::new(&format!("(?i){}", alt.join("|"))).expect("kinds regex compiles")
}

/// A write into one of `tables`: a bare name takes one of `qualifiers` or none, a qualified name is matched whole; each part may be quoted.
fn write_regex(tables: &[String], qualifiers: &[String]) -> Regex {
    let part = |p: &str| format!(r#"[`"\[]?{}[`"\]]?"#, regex::escape(p));
    let mut schemas: Vec<&String> = qualifiers.iter().collect();
    schemas.sort_by_key(|q| std::cmp::Reverse(q.len()));
    let schema = if schemas.is_empty() {
        String::new()
    } else {
        let alt: Vec<String> = schemas.iter().map(|q| part(q)).collect();
        format!(r"(?:(?:{})\s*\.\s*)?", alt.join("|"))
    };
    let mut sorted: Vec<&String> = tables.iter().collect();
    sorted.sort_by_key(|t| std::cmp::Reverse(t.len()));
    let alt: Vec<String> = sorted
        .iter()
        .map(|t| {
            if t.contains('.') {
                t.split('.').map(part).collect::<Vec<_>>().join(r"\s*\.\s*")
            } else {
                format!("{schema}{}", part(t))
            }
        })
        .collect();
    Regex::new(&format!(
        r"(?i){WRITE_VERBS}((?:{}))(?:[^\w$#.]|$)",
        alt.join("|")
    ))
    .expect("write regex compiles")
}

/// The census over `(path, text)` pairs; each text is scanned once per regex.
fn measure(files: &[(String, String)], kinds: &Regex, writes: &Regex) -> Census {
    let mut c = Census {
        counts: [0; 6],
        per_file: Default::default(),
        writes: Vec::new(),
    };
    for (path, text) in files {
        for caps in kinds.captures_iter(text) {
            if let Some(k) = (0..KINDS.len()).find(|k| caps.get(k + 1).is_some()) {
                c.counts[k] += 1;
                *c.per_file[k].entry(path.clone()).or_insert(0) += 1;
            }
        }
        for m in writes.captures_iter(text) {
            let (Some(at), Some(verb), Some(name)) = (m.get(0), m.get(1), m.get(2)) else {
                continue;
            };
            let name: String = name
                .as_str()
                .chars()
                .filter(|ch| !matches!(ch, '`' | '"' | '[' | ']') && !ch.is_whitespace())
                .collect();
            let site = format!("{} {name}", squash(verb.as_str())).to_lowercase();
            let within = if path.ends_with(".rs") {
                crate::site_ledger::enclosing_fn(text, at.start())
            } else {
                "-".to_string()
            };
            c.writes.push(format!("{path}::{within}: {site}"));
        }
    }
    c.writes = number(c.writes);
    c
}

/// The `n` files with the most hits of one kind, most first.
fn top(per_file: &BTreeMap<String, usize>, n: usize) -> String {
    let mut rows: Vec<(&String, &usize)> = per_file.iter().collect();
    rows.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
    rows.iter()
        .take(n)
        .map(|(p, k)| format!("{p} {k}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The in-scope files of the tree with their text, each read once.
fn read_scope(seed_files: &BTreeSet<String>) -> Vec<(String, String)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    tracked_paths(root)
        .into_iter()
        .filter(|p| in_scope(p, seed_files))
        .filter_map(|p| {
            let bytes = std::fs::read(root.join(&p)).ok()?;
            Some((p, String::from_utf8_lossy(&bytes).into_owned()))
        })
        .collect()
}

/// The six counts equal their pins, and every write into a seed table is a ledger line; growth and a new write fail.
#[test]
fn the_statement_census_never_grows() {
    let seed = seed();
    crate::nonvacuity::require_enumerated(
        seed.tables.len(),
        20,
        "seed tables",
        "stand_seed --tables lost the seeded entries",
    );
    crate::nonvacuity::require_enumerated(
        seed.qualifiers.len(),
        20,
        "seed databases and schemas",
        "stand_seed --tables lost the qualifiers of the seeded entries",
    );
    let files = read_scope(&seed.files);
    crate::nonvacuity::require_enumerated(
        files.len(),
        400,
        "cell and dev files read by the statement census",
        "the scope predicate lost tests/ or dev/",
    );
    let got = measure(
        &files,
        &kinds_regex(),
        &write_regex(&seed.tables, &seed.qualifiers),
    );
    let failures: Vec<String> = KINDS
        .iter()
        .zip(got.counts.iter().zip(PINS))
        .zip(&got.per_file)
        .filter(|((_, (n, pin)), _)| *n != pin)
        .map(|(((what, _), (n, pin)), per)| {
            let verb = if *n > pin {
                "grew: clone a seeded template or move the object into the seed"
            } else {
                "shrank: lower the pin in this diff"
            };
            format!(
                "{what}: {n} against pin {pin} ({verb}); top files: {}",
                top(per, 5)
            )
        })
        .collect();
    assert_eq!(
        got.counts,
        PINS,
        "the statement census moved (ADR-0043 H14 step 1): a cell reads the seed or clones a seeded template, it does not spell the statement inline.\n{}",
        failures.join("\n")
    );
    hold(
        "seed-table-writes",
        &got.writes,
        "a cell or dev tool writes into a table the seed files create (ADR-0043 H14): clone a seeded template under an S4 name and write there",
    );
}

/// A statement shape, the count per kind it holds and the writes into a fixture seed table it holds.
type Shape = (&'static str, &'static str, [usize; 6], usize);

/// The shapes the census is checked against, over the fixture seed of `the_census_counts_every_statement_shape`.
const SHAPES: [Shape; 33] = [
    (
        "plain create",
        "CREATE TABLE t (id int)",
        [1, 0, 0, 0, 0, 0],
        0,
    ),
    (
        "lower case",
        "create table t (id int)",
        [1, 0, 0, 0, 0, 0],
        0,
    ),
    (
        "or replace",
        "CREATE OR REPLACE TABLE t",
        [1, 0, 0, 0, 0, 0],
        0,
    ),
    (
        "global temporary",
        "CREATE GLOBAL TEMPORARY TABLE t",
        [1, 0, 0, 0, 0, 0],
        0,
    ),
    (
        "unlogged over a line break",
        "CREATE UNLOGGED\n  TABLE t",
        [1, 0, 0, 0, 0, 0],
        0,
    ),
    (
        "create in a comment",
        "// then CREATE TABLE t",
        [1, 0, 0, 0, 0, 0],
        0,
    ),
    (
        "insert all",
        "INSERT ALL INTO t VALUES (1)",
        [0, 1, 0, 0, 0, 0],
        0,
    ),
    (
        "insert into a seed table",
        "INSERT INTO orders VALUES (1)",
        [0, 1, 0, 0, 0, 0],
        1,
    ),
    (
        "seed table under a seed schema",
        "insert into rivet.\"orders\" values (1)",
        [0, 1, 0, 0, 0, 0],
        1,
    ),
    (
        "seed table under a schema of its own",
        "UPDATE my_private_sandbox.users SET x = 1",
        [0; 6],
        0,
    ),
    (
        "seed table under an unseeded schema",
        "INSERT INTO rivet_gif.orders VALUES (1)",
        [0, 1, 0, 0, 0, 0],
        0,
    ),
    (
        "quoted seed schema",
        "UPDATE `rivet`.`users` SET x = 1",
        [0; 6],
        1,
    ),
    (
        "qualified seed key",
        "DELETE FROM st_probe.p WHERE id = 1",
        [0; 6],
        1,
    ),
    (
        "quoted qualified seed key",
        "DELETE FROM `st_probe`.`p` WHERE id = 1",
        [0; 6],
        1,
    ),
    (
        "bare part of a qualified key the table set does not hold",
        "DELETE FROM p WHERE id = 1",
        [0; 6],
        0,
    ),
    ("update a seed table", "UPDATE orders SET x = 1", [0; 6], 1),
    ("update only", "UPDATE ONLY orders SET x = 1", [0; 6], 1),
    ("truncate a seed table", "TRUNCATE TABLE orders", [0; 6], 1),
    (
        "insert ignore",
        "INSERT IGNORE INTO orders VALUES (1)",
        [0; 6],
        1,
    ),
    (
        "delete without from",
        "DELETE orders WHERE id = 1",
        [0; 6],
        1,
    ),
    (
        "merge without into",
        "MERGE orders AS t USING s ON t.id = s.id",
        [0; 6],
        1,
    ),
    (
        "merge into",
        "MERGE INTO orders t USING s ON (t.id = s.id)",
        [0; 6],
        1,
    ),
    (
        "longer name",
        "INSERT INTO orders_copy VALUES (1)",
        [0, 1, 0, 0, 0, 0],
        0,
    ),
    ("read of a seed table", "SELECT * FROM orders", [0; 6], 0),
    (
        "drop view",
        "DROP VIEW v; DROP PUBLICATION p",
        [0, 0, 2, 0, 0, 0],
        0,
    ),
    (
        "drop column is not counted",
        "ALTER TABLE t DROP COLUMN c",
        [0; 6],
        0,
    ),
    (
        "create login and role",
        "CREATE LOGIN l; create role r",
        [0, 0, 0, 2, 0, 0],
        0,
    ),
    (
        "create schema",
        "CREATE SCHEMA s; CREATE DATABASE d",
        [0, 0, 0, 0, 2, 0],
        0,
    ),
    (
        "mongo",
        "db.c.insertOne({}); coll.insert_many(x); db.createCollection('c')",
        [0, 0, 0, 0, 0, 3],
        0,
    ),
    ("mongo inside a longer word", "insert_one_row(x)", [0; 6], 0),
    (
        "create index is not counted",
        "CREATE INDEX i ON t (c)",
        [0; 6],
        0,
    ),
    ("templated name", "TRUNCATE TABLE {T}", [0; 6], 0),
    (
        "seed name inside a longer word",
        "x_update orders",
        [0; 6],
        0,
    ),
];

/// One fixture file per statement shape; each is counted exactly as `SHAPES` says.
#[test]
fn the_census_counts_every_statement_shape() {
    let tables = ["orders", "users", "st_probe.p"].map(String::from);
    let qualifiers = ["rivet", "st_probe"].map(String::from);
    let (kinds, writes) = (kinds_regex(), write_regex(&tables, &qualifiers));
    let mut wrong = Vec::new();
    for (shape, text, want, want_writes) in SHAPES {
        let got = measure(
            &[("dev/x.py".to_string(), text.to_string())],
            &kinds,
            &writes,
        );
        if got.counts != want || got.writes.len() != want_writes {
            wrong.push(format!(
                "{shape}: counted {:?} and {} writes, wanted {want:?} and {want_writes}",
                got.counts,
                got.writes.len()
            ));
        }
    }
    assert_eq!(
        wrong,
        Vec::<String>::new(),
        "[counts per kind], writes per shape"
    );
}

/// A write site is named by file, enclosing fn and statement, and a repeat gets its own number.
#[test]
fn a_write_site_is_named_by_file_fn_and_statement() {
    let text = "fn reload() {\n    q(\"INSERT INTO orders VALUES (1)\");\n    q(\"insert  into Orders values (2)\");\n}\n";
    let got = measure(
        &[("tests/live/a.rs".to_string(), text.to_string())],
        &kinds_regex(),
        &write_regex(&["orders".to_string()], &[]),
    );
    assert_eq!(
        got.writes,
        [
            "tests/live/a.rs::reload: insert into orders",
            "tests/live/a.rs::reload: insert into orders #2"
        ]
    );
}

/// The census reads cells and dev tools, never the offline guards, fixtures, research notes or a seed file.
#[test]
fn the_census_reads_only_cells_and_dev_tools_outside_the_seed() {
    let seeds: BTreeSet<String> = ["dev/seed/x.py".to_string()].into();
    assert!(
        in_scope("tests/live/a.rs", &seeds)
            && in_scope("dev/pytools/a.py", &seeds)
            && in_scope("dev/stand/up.sh", &seeds)
    );
    assert!(
        !in_scope("tests/offline/a.rs", &seeds)
            && !in_scope("tests/fixtures/a.py", &seeds)
            && !in_scope("dev/research/a.py", &seeds)
            && !in_scope("dev/spikes/a.rs", &seeds)
            && !in_scope("dev/seed/x.py", &seeds)
            && !in_scope("dev/postgres/init.sql", &seeds)
            && !in_scope("src/main.rs", &seeds)
    );
}

/// A megabyte of each hostile shape is counted exactly within a time budget.
#[test]
fn a_megabyte_of_hostile_text_is_counted_in_time() {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let (kinds, writes) = (kinds_regex(), write_regex(&["orders".to_string()], &[]));
        let shapes = [
            "create ".repeat(150_000),
            "insert into ".repeat(90_000),
            "update orders ".repeat(80_000),
            "x".repeat(1 << 20),
        ];
        let got: Vec<(usize, usize)> = shapes
            .iter()
            .map(|s| {
                let c = measure(&[("dev/x.py".to_string(), s.clone())], &kinds, &writes);
                (c.counts.iter().sum(), c.writes.len())
            })
            .collect();
        let _ = tx.send(got);
    });
    let got = rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the census over a megabyte of hostile text took more than 20 s");
    assert_eq!(got, [(0, 0), (90_000, 0), (0, 80_000), (0, 0)]);
}

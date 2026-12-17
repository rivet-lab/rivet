//! A database a stand service's compose init hook creates is created by that seed alone: no other harness file creates it on that service, and the service is healthy only while it exists.

use super::stand::{ComposeService, compose_files, read_services, repo_files, stand};
use regex::Regex;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

/// Harness roots read for hand copies, beside the compose files and the Makefile.
const HARNESS_ROOTS: [&str; 5] = [".github", "dev", "tests", "scripts", "seeds"];

/// A compose service whose init hook creates databases: its name, its seed files and the databases they create.
struct Owner {
    service: String,
    seeds: Vec<PathBuf>,
    databases: Vec<String>,
}

/// The repository root.
fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Every database name a text creates.
fn created(text: &str) -> Vec<String> {
    static CREATE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r#"(?i)\bCREATE\s+DATABASE\s+(?:IF\s+NOT\s+EXISTS\s+)?[\[`"]?([A-Za-z_][A-Za-z0-9_]*)"#,
        )
        .expect("create regex")
    });
    let mut out: Vec<String> = CREATE
        .captures_iter(text)
        .filter_map(|c| c.get(1).map(|m| m.as_str().to_string()))
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The files a mounted source names: the file itself, or each file of a directory.
fn seed_files(compose_dir: &Path, source: &str) -> Vec<PathBuf> {
    let path = compose_dir.join(source.trim_start_matches("./"));
    if path.is_dir() {
        let mut out = Vec::new();
        repo_files(&path, &|_| true, &mut out);
        out.sort();
        out
    } else {
        vec![path]
    }
}

/// The owners one compose file declares: each service whose init-hook seeds create a database.
fn owners_in(compose: &Path, services: &[ComposeService]) -> Vec<Owner> {
    let dir = compose.parent().unwrap_or(Path::new("."));
    services
        .iter()
        .filter_map(|svc| {
            let seeds: Vec<PathBuf> = svc
                .init_seeds
                .iter()
                .flat_map(|s| seed_files(dir, s))
                .collect();
            let mut databases: Vec<String> = seeds
                .iter()
                .filter_map(|p| std::fs::read_to_string(p).ok())
                .flat_map(|t| created(&t))
                .collect();
            databases.sort();
            databases.dedup();
            (!databases.is_empty()).then(|| Owner {
                service: svc.name.clone(),
                seeds,
                databases,
            })
        })
        .collect()
}

/// Every owner across the repository's compose files.
fn owners() -> Vec<Owner> {
    compose_files(&root())
        .iter()
        .flat_map(|path| {
            let text = std::fs::read_to_string(path).expect("read compose file");
            let label = path
                .strip_prefix(root())
                .unwrap_or(path)
                .display()
                .to_string();
            owners_in(path, &read_services(&text, &label))
        })
        .collect()
}

/// Whether a text names the service, by its compose name or its registry key.
fn names(text: &str, service: &str) -> bool {
    text.contains(service) || text.contains(&service.replace('-', "_"))
}

/// Each line of `text` at `path` that creates a database an owner the file names holds, when the file is not that owner's seed.
fn hand_copies(path: &Path, text: &str, owners: &[Owner]) -> Vec<String> {
    let named: Vec<&Owner> = owners
        .iter()
        .filter(|o| !o.seeds.iter().any(|s| s == path) && names(text, &o.service))
        .collect();
    text.lines()
        .enumerate()
        .filter_map(|(i, line)| {
            let made = created(line);
            let holders: Vec<String> = named
                .iter()
                .filter(|o| o.databases.iter().any(|db| made.contains(db)))
                .map(|o| {
                    let seeds: Vec<String> = o
                        .seeds
                        .iter()
                        .map(|s| s.strip_prefix(root()).unwrap_or(s).display().to_string())
                        .collect();
                    format!("`{}` ({})", o.service, seeds.join(", "))
                })
                .collect();
            (!holders.is_empty()).then(|| {
                format!(
                    "{}:{}: creates a database the init hook of {} creates: {}",
                    path.display(),
                    i + 1,
                    holders.join(", "),
                    line.trim()
                )
            })
        })
        .collect()
}

/// Every harness file the guard reads: the harness roots, the compose files and the Makefile, less this guard.
fn harness_files() -> Vec<PathBuf> {
    let root = root();
    let mut out = compose_files(&root);
    out.push(root.join("Makefile"));
    for dir in HARNESS_ROOTS {
        repo_files(&root.join(dir), &|_| true, &mut out);
    }
    let me = root.join(file!());
    out.retain(|p| *p != me);
    out.sort();
    out.dedup();
    out
}

#[test]
fn no_harness_file_creates_a_database_a_compose_init_hook_owns() {
    let owners = owners();
    assert!(
        owners.iter().any(|o| o.service == "mssql-cdc"),
        "the compose reader found no init hook seed that creates the mssql-cdc database; the guard would grade nothing"
    );
    let copies: Vec<String> = harness_files()
        .iter()
        .filter_map(|p| std::fs::read_to_string(p).ok().map(|t| (p, t)))
        .flat_map(|(p, t)| hand_copies(p, &t, &owners))
        .collect();
    assert!(
        copies.is_empty(),
        "{} hand cop(ies) of a database the compose init hook creates; delete them and rely on the service being healthy \
         (`docker compose up --wait` or `python3 -m dev.pytools.stand_wait`):\n{}",
        copies.len(),
        copies.join("\n")
    );
}

/// The database a stand entry's DSN connects to, `None` when the service is no stand entry or its DSN names none.
fn dsn_database(service: &str) -> Option<String> {
    let dsn = stand().entry(service).ok()?.dsn.clone()?;
    let (_, path) = dsn.split_once("{addr}/")?;
    let db = path.split(['?', '/']).next().unwrap_or("");
    (!db.is_empty()).then(|| db.to_string())
}

#[test]
fn an_owner_is_healthy_only_while_the_database_its_dsn_names_exists() {
    let root = root();
    let mut graded = Vec::new();
    for path in compose_files(&root) {
        let text = std::fs::read_to_string(&path).expect("read compose file");
        let services = read_services(&text, &path.display().to_string());
        for owner in owners_in(&path, &services) {
            let Some(db) = dsn_database(&owner.service).filter(|d| owner.databases.contains(d))
            else {
                continue;
            };
            let check = services
                .iter()
                .find(|s| s.name == owner.service)
                .and_then(|s| s.healthcheck.clone())
                .unwrap_or_default();
            assert!(
                check.contains(&format!("'{db}'")),
                "{}: `{}` creates `{db}`, the database its DSN names, in its init hook, but its healthcheck does not \
                 require it, so `up --wait` returns before callers can use it: {check:?}",
                path.display(),
                owner.service
            );
            graded.push(owner.service);
        }
    }
    assert!(
        graded.iter().any(|s| s == "mssql-cdc"),
        "the healthcheck of mssql-cdc was not graded; graded: {graded:?}"
    );
}

#[test]
fn the_hand_copy_check_goes_red_on_each_spelling_it_guards() {
    let seed = PathBuf::from("/r/dev/mssql/stand-init.sql");
    let owners = [Owner {
        service: "mssql-cdc".to_string(),
        seeds: vec![seed.clone()],
        databases: vec!["rivet".to_string()],
    }];
    let at = Path::new("/r/.github/workflows/x.yml");
    let copy = "docker compose exec -T mssql-cdc sqlcmd -b -Q \"IF DB_ID('rivet') IS NULL CREATE DATABASE rivet;\"";
    assert_eq!(
        hand_copies(at, copy, &owners).len(),
        1,
        "the workflow spelling passed"
    );
    let py = "MSC = \"rivet-mssql-cdc-1\"\nms_sql(\"IF DB_ID('rivet') IS NULL CREATE DATABASE [rivet];\")";
    assert_eq!(
        hand_copies(at, py, &owners).len(),
        1,
        "a bracketed name in a file naming the container passed"
    );
    let key = "stand_container(\"mssql_cdc\")\nsql(\"create database rivet\")";
    assert_eq!(
        hand_copies(at, key, &owners).len(),
        1,
        "a registry key and a lower-case statement passed"
    );
    assert!(
        hand_copies(at, "mssql-cdc\nCREATE DATABASE rivet_state_ci", &owners).is_empty(),
        "another database was graded"
    );
    assert!(
        hand_copies(
            at,
            "docker exec stand-mssql2022-batch-1 sqlcmd -Q 'CREATE DATABASE rivet'",
            &owners
        )
        .is_empty(),
        "a file that names no owner was graded"
    );
    assert!(
        hand_copies(&seed, "mssql-cdc\nCREATE DATABASE rivet", &owners).is_empty(),
        "the owner's own seed was graded"
    );
}

#[test]
fn the_compose_reader_finds_init_hook_mounts_in_both_volume_forms() {
    let text = "services:\n  a:\n    image: x\n    volumes:\n      - ./s.sql:/docker-entrypoint-initdb.d/s.sql:ro\n      - data:/var/lib\n  \
                b:\n    image: x\n    volumes:\n      - {type: bind, source: ./d, target: /container-entrypoint-initdb.d}\n    \
                healthcheck:\n      test: [\"CMD-SHELL\", \"probe 'rivet'\"]\n";
    let services = read_services(text, "t.yaml");
    let by = |n: &str| services.iter().find(|s| s.name == n).expect("service");
    assert_eq!(by("a").init_seeds, ["./s.sql"]);
    assert_eq!(by("b").init_seeds, ["./d"]);
    assert_eq!(
        by("b").healthcheck.as_deref(),
        Some("CMD-SHELL probe 'rivet'")
    );
    assert_eq!(by("a").healthcheck, None);
}

//! A database a stand service's compose init hook creates is created by that seed alone: no other harness file creates it on that service, and the service is healthy only while it exists.

use crate::stand::{
    ComposeService, compose_files, read_services, repo_files, stand, tracked_paths,
};
use regex::Regex;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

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
                .init_seeds()
                .into_iter()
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

/// The services of every compose file of the repository, with the file each is read from.
fn compose_services() -> Vec<(PathBuf, Vec<ComposeService>)> {
    compose_files(&root())
        .into_iter()
        .map(|path| {
            let text = std::fs::read_to_string(&path).expect("read compose file");
            let label = path
                .strip_prefix(root())
                .unwrap_or(&path)
                .display()
                .to_string();
            let services = read_services(&text, &label);
            (path, services)
        })
        .collect()
}

/// Every owner across the repository's compose files.
fn owners_of(compose: &[(PathBuf, Vec<ComposeService>)]) -> Vec<Owner> {
    compose
        .iter()
        .flat_map(|(path, services)| owners_in(path, services))
        .collect()
}

/// The pattern that finds `spelling` as a whole service name, compiled once per spelling.
fn spelling_regex(spelling: &str) -> Arc<Regex> {
    static SEEN: LazyLock<Mutex<HashMap<String, Arc<Regex>>>> = LazyLock::new(Mutex::default);
    SEEN.lock()
        .expect("regex cache")
        .entry(spelling.to_string())
        .or_insert_with(|| {
            let pattern = format!(
                r"(?:^|[^A-Za-z0-9_-])(?:[A-Za-z0-9_]+-)?{}(?:-[0-9]+)?(?:$|[^A-Za-z0-9_-])",
                regex::escape(spelling)
            );
            Arc::new(Regex::new(&pattern).expect("service regex"))
        })
        .clone()
}

/// Whether a text names the service by its compose name, its container name, its registry key or its `LiveService` variant.
fn mentions(text: &str, service: &str) -> bool {
    let variant: String = service
        .split('-')
        .map(|w| {
            let mut c = w.chars();
            c.next()
                .map(|f| f.to_uppercase().chain(c).collect::<String>())
                .unwrap_or_default()
        })
        .collect();
    [service.to_string(), service.replace('-', "_"), variant]
        .iter()
        .any(|spelling| spelling_regex(spelling).is_match(text))
}

/// The statements of a text with the line each starts on: a line joined with the lines its trailing backslashes continue.
fn statements(text: &str) -> Vec<(usize, String)> {
    let mut out: Vec<(usize, String)> = Vec::new();
    let mut open = false;
    for (i, line) in text.lines().enumerate() {
        match out.last_mut().filter(|_| open) {
            Some((_, joined)) => {
                joined.push(' ');
                joined.push_str(line);
            }
            None => out.push((i + 1, line.to_string())),
        }
        open = line.trim_end().ends_with('\\');
    }
    out
}

/// Each statement of `text` at `path` that creates a database an owner holds on the service it names (the file's services when it names none), unless the file is that owner's seed.
fn hand_copies(path: &Path, text: &str, owners: &[Owner], services: &[String]) -> Vec<String> {
    if created(text).is_empty() {
        return Vec::new();
    }
    let foreign: Vec<&Owner> = owners
        .iter()
        .filter(|o| !o.seeds.iter().any(|s| s == path))
        .collect();
    let in_file: Vec<&Owner> = foreign
        .iter()
        .copied()
        .filter(|o| mentions(text, &o.service))
        .collect();
    statements(text)
        .into_iter()
        .filter_map(|(line, statement)| {
            let made = created(&statement);
            if made.is_empty() {
                return None;
            }
            let named: Vec<&String> = services
                .iter()
                .filter(|svc| mentions(&statement, svc))
                .collect();
            let candidates: Vec<&Owner> = if named.is_empty() {
                in_file.clone()
            } else {
                foreign
                    .iter()
                    .copied()
                    .filter(|o| named.contains(&&o.service))
                    .collect()
            };
            let holders: Vec<String> = candidates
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
                    "{}:{line}: creates a database the init hook of {} creates: {}",
                    path.display(),
                    holders.join(", "),
                    statement.trim()
                )
            })
        })
        .collect()
}

/// Every tracked file the guard reads, less this guard.
fn harness_files() -> Vec<PathBuf> {
    let root = root();
    let me = root.join(file!());
    let mut out: Vec<PathBuf> = tracked_paths(&root)
        .iter()
        .map(|p| root.join(p))
        .filter(|p| *p != me)
        .collect();
    out.sort();
    out
}

#[test]
fn no_harness_file_creates_a_database_a_compose_init_hook_owns() {
    let compose = compose_services();
    let owners = owners_of(&compose);
    let services: Vec<String> = compose
        .iter()
        .flat_map(|(_, svcs)| svcs.iter().map(|s| s.name.clone()))
        .collect();
    assert!(
        owners.iter().any(|o| o.service == "mssql-cdc"),
        "the compose reader found no init hook seed that creates the mssql-cdc database; the guard would grade nothing"
    );
    let copies: Vec<String> = harness_files()
        .iter()
        .filter_map(|p| std::fs::read_to_string(p).ok().map(|t| (p, t)))
        .flat_map(|(p, t)| hand_copies(p, &t, &owners, &services))
        .collect();
    assert!(
        copies.is_empty(),
        "{} hand cop(ies) of a database the compose init hook creates; delete them and rely on the service being healthy \
         (`docker compose up --wait` or `python3 -m dev.pytools.stand_wait`):\n{}",
        copies.len(),
        copies.join("\n")
    );
}

/// Whether a healthcheck probe fails while the database is missing: sqlcmd connects with `-d <db>`, or runs with `-b` and raises when `DB_ID('<db>')` is null.
fn probe_requires(check: &str, db: &str) -> bool {
    let tokens: Vec<&str> = check.split_whitespace().collect();
    let sqlcmd = tokens.iter().any(|t| t.ends_with("sqlcmd"));
    let connects = tokens.windows(2).any(|w| w[0] == "-d" && w[1] == db);
    let aborts = tokens.contains(&"-b");
    let raise = Regex::new(&format!(
        r"(?i)DB_ID\s*\(\s*'{}'\s*\)\s+IS\s+NULL\s+(?:THROW\b|RAISERROR\s*\([^)]*,\s*(?:1[1-9]|2[0-5])\s*,)",
        regex::escape(db)
    ))
    .expect("probe regex");
    sqlcmd && (connects || (aborts && raise.is_match(check)))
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
                probe_requires(&check, &db),
                "{}: `{}` creates `{db}`, the database its DSN names, in its init hook, but its healthcheck does not \
                 fail while it is missing (sqlcmd with `-b` raising on `DB_ID('{db}') IS NULL`, or `-d {db}`), so `up --wait` \
                 returns before callers can use it: {check:?}",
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

/// The owner and the services the hand-copy self-tests grade against.
fn fixture() -> (Vec<Owner>, Vec<String>) {
    let owners = vec![Owner {
        service: "mssql-cdc".to_string(),
        seeds: vec![PathBuf::from("/r/dev/mssql/stand-init.sql")],
        databases: vec!["rivet".to_string()],
    }];
    let services = ["mssql-cdc", "mssql-ag-primary", "mssql"]
        .map(str::to_string)
        .to_vec();
    (owners, services)
}

#[test]
fn the_hand_copy_check_goes_red_on_each_spelling_it_guards() {
    let (owners, services) = fixture();
    let at = Path::new("/r/.github/workflows/x.yml");
    let count = |path: &Path, text: &str| hand_copies(path, text, &owners, &services).len();
    let copy = "docker compose exec -T mssql-cdc sqlcmd -b -Q \"IF DB_ID('rivet') IS NULL CREATE DATABASE rivet;\"";
    assert_eq!(count(at, copy), 1, "the workflow spelling passed");
    let py = "MSC = \"rivet-mssql-cdc-1\"\nms_sql(\"IF DB_ID('rivet') IS NULL CREATE DATABASE [rivet];\")";
    assert_eq!(
        count(at, py),
        1,
        "a bracketed name in a file naming the container passed"
    );
    let key = "stand_container(\"mssql_cdc\")\nsql(\"create database rivet\")";
    assert_eq!(
        count(at, key),
        1,
        "a registry key and a lower-case statement passed"
    );
    let variant = "conn(LiveService::MssqlCdc).exec(\"CREATE DATABASE rivet\");";
    assert_eq!(
        count(Path::new("/r/tests/x.rs"), variant),
        1,
        "a LiveService variant passed"
    );
    let split = "docker compose exec -T mssql-cdc sqlcmd \\\n  -Q \"CREATE DATABASE rivet\"";
    assert_eq!(count(at, split), 1, "a continued command passed");
    assert_eq!(
        count(at, "mssql-cdc\nCREATE DATABASE rivet_state_ci"),
        0,
        "another database was graded"
    );
    assert_eq!(
        count(
            at,
            "docker exec stand-mssql2022-batch-1 sqlcmd -Q 'CREATE DATABASE rivet'"
        ),
        0,
        "a file that names no owner was graded"
    );
    assert_eq!(
        count(&owners[0].seeds[0], "mssql-cdc\nCREATE DATABASE rivet"),
        0,
        "the owner's own seed was graded"
    );
}

#[test]
fn a_create_is_attributed_to_the_service_its_own_statement_names() {
    let (owners, services) = fixture();
    let at = Path::new("/r/dev/x.sh");
    let other = "# the mssql-cdc service has its own hook\ndocker exec rivet-mssql-ag-primary-1 sqlcmd -Q \"CREATE DATABASE rivet\"";
    assert!(
        hand_copies(at, other, &owners, &services).is_empty(),
        "a create on another service was blamed on the owner a comment names"
    );
}

#[test]
fn the_probe_check_goes_red_on_each_healthcheck_that_passes_while_the_database_is_missing() {
    let sql =
        |q: &str| format!("CMD-SHELL /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C {q}");
    let good = sql(
        "-b -Q \"SET NOCOUNT ON; IF DB_ID('rivet') IS NULL RAISERROR('missing', 16, 1)\" || exit 1",
    );
    assert!(probe_requires(&good, "rivet"), "the raising probe failed");
    assert!(
        probe_requires(&sql("-d rivet -Q \"SELECT 1\""), "rivet"),
        "the -d probe failed"
    );
    let red = [
        sql("-Q \"SELECT DB_ID('rivet')\""),
        sql("-Q \"SELECT 1 -- 'rivet'\""),
        sql("-Q \"IF DB_ID('rivet') IS NULL RAISERROR('missing', 16, 1)\""),
        sql("-b -Q \"IF DB_ID('rivet') IS NULL RAISERROR('missing', 10, 1)\""),
        sql("-b -Q \"IF DB_ID('rivet') IS NOT NULL RAISERROR('missing', 16, 1)\""),
        sql("-b -Q \"IF DB_ID('rivet_state') IS NULL RAISERROR('missing', 16, 1)\""),
        "CMD-SHELL echo -b DB_ID('rivet') IS NULL THROW".to_string(),
    ];
    for check in red {
        assert!(
            !probe_requires(&check, "rivet"),
            "a probe that exits 0 without the database passed: {check}"
        );
    }
}

#[test]
fn the_compose_reader_finds_init_hook_mounts_in_both_volume_forms() {
    let text = "services:\n  a:\n    image: x\n    volumes:\n      - ./s.sql:/docker-entrypoint-initdb.d/s.sql:ro\n      - data:/var/lib\n  \
                b:\n    image: x\n    volumes:\n      - {type: bind, source: ./d, target: /container-entrypoint-initdb.d}\n    \
                healthcheck:\n      test: [\"CMD-SHELL\", \"probe 'rivet'\"]\n";
    let services = read_services(text, "t.yaml");
    let by = |n: &str| services.iter().find(|s| s.name == n).expect("service");
    assert_eq!(by("a").init_seeds(), ["./s.sql"]);
    assert_eq!(by("b").init_seeds(), ["./d"]);
    assert_eq!(
        by("b").healthcheck.as_deref(),
        Some("CMD-SHELL probe 'rivet'")
    );
    assert_eq!(by("a").healthcheck, None);
}

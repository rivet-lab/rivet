//! Shrink-only census of the stand knowledge written by hand outside tests/offline (ADR-0043 H0).

use regex::Regex;
use serde::Deserialize;
use serde_yaml_ng::Value;
use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

/// The two compose files and the compose project each one runs under.
const COMPOSE: [(&str, &str); 2] = [
    ("docker-compose.yaml", "rivet"),
    ("dev/stand/docker-compose.yaml", "stand"),
];

/// The registry the compose files feed; read by the census, never counted by it.
const REGISTRY: &str = "dev/stand/registry.yaml";

/// Path prefixes of the harness tree the census reads.
const HARNESS_DIRS: [&str; 5] = ["tests/", "dev/", ".github/", ".githooks/", "scripts/"];

/// Extensions of the harness files the census reads.
const HARNESS_EXT: [&str; 10] = [
    ".rs", ".py", ".yml", ".yaml", ".sh", ".toml", ".json", ".sql", "Makefile", ".js",
];

/// Harness paths that are fixtures or research notes, not stand knowledge.
const NOT_STAND: [&str; 4] = [
    "tests/offline/",
    "tests/fixtures/",
    "dev/research/",
    "dev/spikes/",
];

/// The hand nextest names live in this file.
const NEXTEST: &str = ".config/nextest.toml";

// 0 -> 562 (2026-12-11): the census at da28da9c (ADR-0043 H0); each migration to the stand registry lowers it.
const PORT_LITERAL_PIN: usize = 562; // ratchet-pin: stand-port-literals (review 2027-02-01)

// 0 -> 229 (2026-12-11): the census at da28da9c (ADR-0043 H0); names are read from the two compose files.
const CONTAINER_LITERAL_PIN: usize = 229; // ratchet-pin: stand-container-literals (review 2027-02-01)

// 0 -> 345 (2026-12-11): the census at da28da9c (ADR-0043 H0); each DSN a cell takes from its need lowers it.
const DSN_LITERAL_PIN: usize = 345; // ratchet-pin: stand-dsn-literals (review 2027-02-01)

// 0 -> 1225 (2026-12-11): the census at da28da9c (ADR-0043 H0); H3 replaces the call with a typed need.
const REQUIRE_ALIVE_PIN: usize = 1225; // ratchet-pin: stand-require-alive-calls (review 2027-02-01)

// 0 -> 3696 (2026-12-11): the census at da28da9c (ADR-0043 H0); H3 derives the reason from the need.
const IGNORE_REASON_PIN: usize = 3696; // ratchet-pin: stand-ignore-container-reasons (review 2027-02-01)

// 0 -> 297 (2026-12-11): the census at da28da9c (ADR-0043 H0); H5 generates the groups from the needs.
const NEXTEST_NAME_PIN: usize = 297; // ratchet-pin: stand-hand-nextest-names (review 2027-02-01)

/// What the compose files declare: service names, container names and published host ports.
struct Compose {
    services: BTreeSet<String>,
    containers: BTreeSet<String>,
    ports: BTreeSet<String>,
}

/// The six measured counts.
#[derive(Debug, PartialEq)]
struct Counts {
    ports: usize,
    containers: usize,
    dsns: usize,
    require_alive: usize,
    ignore_reasons: usize,
    nextest_names: usize,
}

fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

/// Every tracked path of the repo.
fn tracked() -> Vec<String> {
    let out = Command::new("git")
        .args(["ls-files", "-z"])
        .current_dir(root())
        .output()
        .expect("git is a prerequisite of this repo's offline guards");
    assert!(out.status.success(), "git ls-files failed");
    String::from_utf8_lossy(&out.stdout)
        .split('\0')
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Whether the census reads this tracked path.
fn in_scope(path: &str) -> bool {
    let harness = HARNESS_DIRS.iter().any(|d| path.starts_with(d)) || path == "Makefile";
    harness
        && HARNESS_EXT.iter().any(|e| path.ends_with(e))
        && path != REGISTRY
        && !COMPOSE.iter().any(|(f, _)| *f == path)
        && !NOT_STAND.iter().any(|d| path.starts_with(d))
}

/// The host port a compose `ports:` entry publishes, digits only.
fn host_port(entry: &Value) -> Option<String> {
    let spec = match entry {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Mapping(m) => match m.get("published")? {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            _ => return None,
        },
        _ => return None,
    };
    let parts: Vec<&str> = spec.split(':').collect();
    let host = if parts.len() >= 2 {
        parts[parts.len() - 2]
    } else {
        parts[0]
    };
    let digits: String = host
        .rsplit('-')
        .next()
        .unwrap_or("")
        .chars()
        .filter(char::is_ascii_digit)
        .collect();
    (!digits.is_empty()).then_some(digits)
}

/// Services, container names and published ports of one compose text under a project name.
fn read_compose_text(text: &str, project: &str, into: &mut Compose) {
    for document in serde_yaml_ng::Deserializer::from_str(text) {
        let mut doc = Value::deserialize(document).expect("compose parses");
        doc.apply_merge().expect("compose merge keys apply");
        let Some(Value::Mapping(services)) = doc.get("services") else {
            continue;
        };
        for (name, svc) in services {
            let name = name.as_str().expect("service names are strings");
            into.services.insert(name.to_string());
            let container = svc
                .get("container_name")
                .and_then(Value::as_str)
                .map_or_else(|| format!("{project}-{name}-1"), str::to_string);
            into.containers.insert(container);
            if let Some(Value::Sequence(ports)) = svc.get("ports") {
                into.ports.extend(ports.iter().filter_map(host_port));
            }
        }
    }
}

/// The two compose files read as one stand description.
fn read_compose() -> Compose {
    let mut into = Compose {
        services: BTreeSet::new(),
        containers: BTreeSet::new(),
        ports: BTreeSet::new(),
    };
    for (file, project) in COMPOSE {
        let text = super::nonvacuity::subject_text(file);
        read_compose_text(&text, project, &mut into);
    }
    into
}

/// An alternation regex over `names`, longest first, between the `lead` and `trail` edges.
fn names_regex(names: &BTreeSet<String>, lead: &str, trail: &str) -> Regex {
    let mut sorted: Vec<&String> = names.iter().collect();
    sorted.sort_by_key(|n| std::cmp::Reverse(n.len()));
    let alt: Vec<String> = sorted.iter().map(|n| regex::escape(n)).collect();
    Regex::new(&format!("{lead}(?:{}){trail}", alt.join("|"))).expect("names regex compiles")
}

/// The census over the files it is given as `(path, text)` pairs plus the nextest config text.
fn measure(files: &[(String, String)], nextest: &str, compose: &Compose) -> Counts {
    let port_re = Regex::new(
        r#"(?:127\.0\.0\.1|localhost|0\.0\.0\.0|host\.docker\.internal|\$\{?HOST\}?|@[\w.-]+)[:,]\s*(\d{4,5})\b|["'= ](\d{4,5})["',)\s]"#,
    )
    .expect("port regex compiles");
    let port_line = Regex::new(r"(?i)port|url|addr|127\.0\.0\.1|localhost|://|host|:\d{4}")
        .expect("port line regex compiles");
    let dsn_re = Regex::new(
        r#"\b(?:postgres(?:ql)?|mysql|sqlserver|mssql|oracle|mongodb)://[^\s"'`]*?(?:@|127\.0\.0\.1|localhost)"#,
    )
    .expect("dsn regex compiles");
    let container_re = names_regex(&compose.containers, r"\b", r"\b");
    let service_re = names_regex(
        &compose.services,
        r"(?:^|[^A-Za-z0-9_-])",
        r"(?:$|[^A-Za-z0-9_-])",
    );
    let ignore_re = Regex::new(r#"#\[ignore\s*=\s*"([^"]*)""#).expect("ignore regex compiles");
    let alive_re = Regex::new(r"(?:^|[^A-Za-z0-9_])require_alive\(").expect("alive regex compiles");
    let nextest_re = Regex::new(r"test\(=[^)]+\)").expect("nextest regex compiles");

    let mut c = Counts {
        ports: 0,
        containers: 0,
        dsns: 0,
        require_alive: 0,
        ignore_reasons: 0,
        nextest_names: nextest_re.find_iter(nextest).count(),
    };
    for (path, text) in files {
        for line in text.lines() {
            c.containers += container_re.find_iter(line).count();
            c.dsns += dsn_re.find_iter(line).count();
            c.ports += port_re
                .captures_iter(line)
                .filter_map(|m| m.get(1).or_else(|| m.get(2)))
                .filter(|p| compose.ports.contains(p.as_str()) && port_line.is_match(line))
                .count();
            if path.ends_with(".rs") && !line.trim_start().starts_with("//") {
                c.require_alive += alive_re
                    .find_iter(line)
                    .filter(|m| {
                        !line[..m.end()]
                            .trim_end_matches("require_alive(")
                            .ends_with("fn ")
                    })
                    .count();
                c.ignore_reasons += ignore_re
                    .captures_iter(line)
                    .filter(|m| service_re.is_match(&m[1]))
                    .count();
            }
        }
    }
    c
}

/// The in-scope files of the tree with their text.
fn read_scope() -> Vec<(String, String)> {
    tracked()
        .into_iter()
        .filter(|p| in_scope(p))
        .filter_map(|p| {
            let bytes = std::fs::read(root().join(&p)).ok()?;
            Some((p, String::from_utf8_lossy(&bytes).into_owned()))
        })
        .collect()
}

#[test]
fn the_stand_census_never_grows() {
    let files = read_scope();
    super::nonvacuity::require_enumerated(
        files.len(),
        500,
        "harness files read by the stand census",
        "the scope predicate lost the harness tree",
    );
    let compose = read_compose();
    super::nonvacuity::require_enumerated(
        compose.services.len(),
        60,
        "compose services",
        "read both files",
    );
    super::nonvacuity::require_enumerated(
        compose.ports.len(),
        60,
        "published host ports",
        "read both files",
    );
    let nextest = super::nonvacuity::subject_text(NEXTEST);
    let got = measure(&files, &nextest, &compose);
    let rows = [
        ("port literals", got.ports, PORT_LITERAL_PIN),
        (
            "container-name literals",
            got.containers,
            CONTAINER_LITERAL_PIN,
        ),
        ("DSN literals", got.dsns, DSN_LITERAL_PIN),
        ("require_alive calls", got.require_alive, REQUIRE_ALIVE_PIN),
        (
            "ignore reasons naming a compose service",
            got.ignore_reasons,
            IGNORE_REASON_PIN,
        ),
        (
            "hand nextest test names",
            got.nextest_names,
            NEXTEST_NAME_PIN,
        ),
    ];
    let failures: Vec<String> = rows
        .iter()
        .filter(|(_, n, pin)| n != pin)
        .map(|(what, n, pin)| {
            let verb = if n > pin {
                "grew"
            } else {
                "shrank: lower the pin in this diff"
            };
            format!("{what}: {n} against pin {pin} ({verb})")
        })
        .collect();
    let measured: Vec<usize> = rows.iter().map(|(_, n, _)| *n).collect();
    let pinned: Vec<usize> = rows.iter().map(|(_, _, pin)| *pin).collect();
    assert_eq!(
        measured,
        pinned,
        "the stand census moved (ADR-0043 H0): a cell takes its stand through the registry and its need, not a literal.\n{}",
        failures.join("\n")
    );
}

/// A small compose text and a harness file the census must read exactly.
#[test]
fn the_census_counts_what_the_compose_files_declare() {
    let mut compose = Compose {
        services: BTreeSet::new(),
        containers: BTreeSet::new(),
        ports: BTreeSet::new(),
    };
    let text = "services:\n  pg:\n    ports: [\"127.0.0.1:${PG_PORT:-5440}:5432\"]\n  duck:\n    container_name: rivet-duck\n    ports:\n      - target: 80\n        published: 8123\n";
    read_compose_text(text, "rivet", &mut compose);
    assert_eq!(
        compose.containers.iter().cloned().collect::<Vec<_>>(),
        ["rivet-duck", "rivet-pg-1"]
    );
    assert_eq!(
        compose.ports.iter().cloned().collect::<Vec<_>>(),
        ["5440", "8123"]
    );
    let file = |p: &str, t: &str| (p.to_string(), t.to_string());
    let files = [
        file(
            "tests/live/a.rs",
            "let u = \"postgresql://u:p@127.0.0.1:5440/db\"; // rivet-pg-1\nrequire_alive(LiveService::Pg);\nfn require_alive(s: S) {}\n#[ignore = \"needs the compose pg\"]\n#[ignore = \"needs pgx\"]\n",
        ),
        file(
            "dev/x.py",
            "url = 'http://localhost:6000'\nname = 'rivet-duck'\n",
        ),
    ];
    let got = measure(&files, "filter = 'test(=a::b) or test(/c/)'", &compose);
    assert_eq!(
        got,
        Counts {
            ports: 1,
            containers: 2,
            dsns: 1,
            require_alive: 1,
            ignore_reasons: 1,
            nextest_names: 1
        }
    );
}

#[test]
fn the_census_reads_only_the_harness_outside_the_offline_fixtures() {
    assert!(
        in_scope("tests/live/a.rs")
            && in_scope("Makefile")
            && in_scope(".github/actions/x/action.yml")
    );
    assert!(
        !in_scope("tests/offline/a.rs") && !in_scope(REGISTRY) && !in_scope("docker-compose.yaml")
    );
    assert!(
        !in_scope("tests/fixtures/x.json")
            && !in_scope("docs/adr/0043.md")
            && !in_scope("src/main.rs")
    );
}

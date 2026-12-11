//! Shrink-only census of the stand knowledge written by hand outside tests/offline (ADR-0043 H0).

use regex::Regex;
use serde::Deserialize;
use serde_yaml_ng::Value;
use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

/// The two compose files; the registry names the project each one runs under.
const COMPOSE: [&str; 2] = ["docker-compose.yaml", "dev/stand/docker-compose.yaml"];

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

// 0 -> 989 (2026-12-11): the census at da28da9c (ADR-0043 H0), comments counted; each migration to the stand registry lowers it.
const PORT_LITERAL_PIN: usize = 989; // ratchet-pin: stand-port-literals (review 2027-02-01)

// 0 -> 229 (2026-12-11): the census at da28da9c (ADR-0043 H0); names are read from the two compose files.
const CONTAINER_LITERAL_PIN: usize = 229; // ratchet-pin: stand-container-literals (review 2027-02-01)

// 0 -> 448 (2026-12-11): the census at da28da9c (ADR-0043 H0), any scheme; each DSN a cell takes from its need lowers it.
const DSN_LITERAL_PIN: usize = 448; // ratchet-pin: stand-dsn-literals (review 2027-02-01)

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

/// The repo root the census reads from.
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
        && !COMPOSE.contains(&path)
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

/// The compose project one file runs under: the registry's `project` for that file, else the prefix its `sources` containers carry.
fn project_of(file: &str, services: &BTreeSet<String>, registry: &Value) -> String {
    let named: BTreeSet<&str> = registry
        .get("gate_profiles")
        .and_then(Value::as_mapping)
        .into_iter()
        .flat_map(|m| m.values())
        .filter(|e| e.get("file").and_then(Value::as_str) == Some(file))
        .filter_map(|e| e.get("project").and_then(Value::as_str))
        .collect();
    let carried: BTreeSet<String> = registry
        .get("sources")
        .and_then(Value::as_mapping)
        .into_iter()
        .flat_map(|m| m.values())
        .filter_map(|e| e.get("container").and_then(Value::as_str))
        .filter_map(|c| {
            services
                .iter()
                .find_map(|s| c.strip_suffix(&format!("-{s}-1")))
        })
        .map(str::to_string)
        .collect();
    let all: BTreeSet<String> = named
        .into_iter()
        .map(str::to_string)
        .chain(carried)
        .collect();
    assert_eq!(
        all.len(),
        1,
        "{file}: the registry names exactly one compose project, got {all:?}"
    );
    all.into_iter().next().expect("one project")
}

/// The two compose files read as one stand description.
fn read_compose() -> Compose {
    let registry: Value = serde_yaml_ng::from_str(&super::nonvacuity::subject_text(REGISTRY))
        .expect("the registry parses");
    let mut into = Compose {
        services: BTreeSet::new(),
        containers: BTreeSet::new(),
        ports: BTreeSet::new(),
    };
    for file in COMPOSE {
        let text = super::nonvacuity::subject_text(file);
        let mut own = Compose {
            services: BTreeSet::new(),
            containers: BTreeSet::new(),
            ports: BTreeSet::new(),
        };
        read_compose_text(&text, "", &mut own);
        let project = project_of(file, &own.services, &registry);
        read_compose_text(&text, &project, &mut into);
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

/// Whether the digit run `run` of `line` is a whole port token: no letter, digit, `_`, `-` or decimal point around it.
fn whole_token(line: &str, run: &regex::Match<'_>) -> bool {
    let bytes = line.as_bytes();
    let before = run.start().checked_sub(1).map(|i| bytes[i]);
    let after = bytes.get(run.end()).copied();
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'-';
    let decimal_after =
        after == Some(b'.') && bytes.get(run.end() + 1).is_some_and(u8::is_ascii_digit);
    !before.is_some_and(|b| word(b) || b == b'.') && !after.is_some_and(word) && !decimal_after
}

/// The census over the files it is given as `(path, text)` pairs plus the nextest config text.
fn measure(files: &[(String, String)], nextest: &str, compose: &Compose) -> Counts {
    let digit_run = Regex::new(r"\d{4,5}").expect("digit regex compiles");
    let port_context = Regex::new(
        r"(?i)port|url|addr|127\.0\.0\.1|localhost|://|host|:\d{4}|\bu16\b|\bu32\b|\bon\s+\d",
    )
    .expect("port context regex compiles");
    let bare_port_line = Regex::new(r"^\s*[(\[{]?\s*\d{4,5}\s*[,)\]}]*;?\s*(?://.*)?$")
        .expect("bare port line regex compiles");
    let dsn_re = Regex::new(
        r#"\b[a-z][a-z0-9+.-]*://[^\s"'`]*?(?:@|127\.0\.0\.1|localhost|0\.0\.0\.0|host\.docker\.internal)"#,
    )
    .expect("dsn regex compiles");
    let container_re = names_regex(&compose.containers, r"\b", r"\b");
    let service_re = names_regex(
        &compose.services,
        r"(?:^|[^A-Za-z0-9_-])",
        r"(?:$|[^A-Za-z0-9_-])",
    );
    let ignore_re =
        Regex::new(r##"#\[ignore\s*=\s*r?#*"([^"]*)""##).expect("ignore regex compiles");
    let alive_re = Regex::new(r"(?:^|[^A-Za-z0-9_])require_alive(?:\(|\s+as\b)")
        .expect("alive regex compiles");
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
        let mut code = String::new();
        for line in text.lines() {
            c.containers += container_re.find_iter(line).count();
            c.dsns += dsn_re.find_iter(line).count();
            if port_context.is_match(line) || bare_port_line.is_match(line) {
                c.ports += digit_run
                    .find_iter(line)
                    .filter(|run| whole_token(line, run) && compose.ports.contains(run.as_str()))
                    .count();
            }
            if !line.trim_start().starts_with("//") {
                code.push_str(line);
                code.push('\n');
            }
        }
        if path.ends_with(".rs") {
            c.require_alive += alive_re
                .find_iter(&code)
                .filter(|m| {
                    !code[..m.end()]
                        .trim_end_matches("require_alive(")
                        .ends_with("fn ")
                })
                .count();
            c.ignore_reasons += ignore_re
                .captures_iter(&code)
                .filter(|m| service_re.is_match(&m[1]))
                .count();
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

/// The six counts equal their pins; growth fails and a shrink lowers its pin.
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

/// A small compose stand: services `pg` and `duck`, ports 5440, 8123 and 3307.
fn fixture_compose() -> Compose {
    let mut compose = Compose {
        services: BTreeSet::new(),
        containers: BTreeSet::new(),
        ports: BTreeSet::new(),
    };
    let text = "services:\n  pg:\n    ports: [\"127.0.0.1:${PG_PORT:-5440}:5432\", \"3307:3306\"]\n  duck:\n    container_name: rivet-duck\n    ports:\n      - target: 80\n        published: 8123\n";
    read_compose_text(text, "rivet", &mut compose);
    compose
}

/// A small compose text and a harness file the census must read exactly.
#[test]
fn the_census_counts_what_the_compose_files_declare() {
    let compose = fixture_compose();
    assert_eq!(
        compose.containers.iter().cloned().collect::<Vec<_>>(),
        ["rivet-duck", "rivet-pg-1"]
    );
    assert_eq!(
        compose.ports.iter().cloned().collect::<Vec<_>>(),
        ["3307", "5440", "8123"]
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
            dsns: 2,
            require_alive: 1,
            ignore_reasons: 1,
            nextest_names: 1
        }
    );
}

/// A file's compose project comes from the registry, never from a hand pair.
#[test]
fn the_compose_project_of_a_file_comes_from_the_registry() {
    let registry: Value = serde_yaml_ng::from_str(
        "sources:\n  pg: {container: rivet-pg-1}\ngate_profiles:\n  x: {file: dev/stand/docker-compose.yaml, project: stand}\n",
    )
    .expect("registry fixture parses");
    let services = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<BTreeSet<_>>();
    assert_eq!(
        project_of("docker-compose.yaml", &services(&["pg"]), &registry),
        "rivet"
    );
    assert_eq!(
        project_of(
            "dev/stand/docker-compose.yaml",
            &services(&["other"]),
            &registry
        ),
        "stand"
    );
}

/// One fixture file per literal shape; each is counted exactly as the table says.
#[test]
fn the_census_counts_every_shape_a_stand_literal_takes() {
    let compose = fixture_compose();
    let shapes: [(&str, &str, &str, [usize; 4]); 17] = [
        (
            "multi-line tuple",
            "tests/common/env.rs",
            "fn addr() -> (&'static str, u16) {\n    (\n        \"127.0.0.1\",\n        3307,\n    )\n}\n",
            [1, 0, 0, 0],
        ),
        (
            "typed const",
            "tests/common/env.rs",
            "pub const P: u16 = 3307;\n",
            [1, 0, 0, 0],
        ),
        (
            "port at end of line",
            "tests/live/a.rs",
            "let addr = (\"127.0.0.1\", 3307",
            [1, 0, 0, 0],
        ),
        ("python PORT", "dev/x.py", "PORT = 3307\n", [1, 0, 0, 0]),
        (
            "yaml port key",
            "dev/x.yaml",
            "source:\n  port: 3307\n",
            [1, 0, 0, 0],
        ),
        (
            "port in a comment",
            "tests/live/a.rs",
            "// the stand listens on 3307\n",
            [1, 0, 0, 0],
        ),
        (
            "longer number",
            "tests/live/a.rs",
            "let port = 13307;\n",
            [0, 0, 0, 0],
        ),
        (
            "decimal",
            "tests/live/a.rs",
            "let port = 1.3307;\n",
            [0, 0, 0, 0],
        ),
        (
            "http dsn",
            "dev/x.py",
            "url = 'http://localhost:8123/ping'\n",
            [1, 1, 0, 0],
        ),
        (
            "any scheme dsn",
            "dev/x.py",
            "url = 'sqlite+x://u:p@host/db'\n",
            [0, 1, 0, 0],
        ),
        (
            "raw ignore reason",
            "tests/live/a.rs",
            "#[ignore = r\"needs the compose pg\"]\n",
            [0, 0, 1, 0],
        ),
        (
            "hashed raw ignore reason",
            "tests/live/a.rs",
            "#[ignore = r#\"needs the compose pg\"#]\n",
            [0, 0, 1, 0],
        ),
        (
            "ignore reason over two lines",
            "tests/live/a.rs",
            "#[ignore =\n    \"needs the compose pg\"]\n",
            [0, 0, 1, 0],
        ),
        (
            "commented ignore reason",
            "tests/live/a.rs",
            "// #[ignore = \"needs the compose pg\"]\n",
            [0, 0, 0, 0],
        ),
        (
            "aliased require_alive",
            "tests/live/a.rs",
            "use common::env::require_alive as alive;\n",
            [0, 0, 0, 1],
        ),
        (
            "require_alive call",
            "tests/live/a.rs",
            "    require_alive(LiveService::Pg);\n",
            [0, 0, 0, 1],
        ),
        (
            "function definition",
            "tests/common/env.rs",
            "pub fn require_alive(s: S) {}\n",
            [0, 0, 0, 0],
        ),
    ];
    let mut wrong = Vec::new();
    for (shape, path, text, want) in shapes {
        let files = [(path.to_string(), text.to_string())];
        let got = measure(&files, "", &compose);
        let got = [got.ports, got.dsns, got.ignore_reasons, got.require_alive];
        if got != want {
            wrong.push(format!("{shape}: counted {got:?}, wanted {want:?}"));
        }
    }
    assert_eq!(
        wrong,
        Vec::<String>::new(),
        "[ports, DSNs, ignore reasons, require_alive calls] per shape"
    );
}

/// The census reads the harness tree and nothing under the offline fixtures.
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

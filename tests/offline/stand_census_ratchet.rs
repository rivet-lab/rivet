//! Shrink-only census of the stand knowledge written by hand outside tests/offline (ADR-0043 H0).

use crate::stand::{ComposeService, is_compose_name, read_services, tracked_paths};
use regex::Regex;
use std::collections::BTreeSet;
use std::path::Path;

/// The registry the compose files feed; read by the census, never counted by it.
const REGISTRY: &str = "dev/stand/registry.yaml";

/// Path prefixes of the harness tree the census reads.
const HARNESS_DIRS: [&str; 6] = [
    "tests/",
    "dev/",
    ".github/",
    ".githooks/",
    "scripts/",
    "seeds/",
];

/// Extensions of the harness files the census reads.
const HARNESS_EXT: [&str; 12] = [
    ".rs", ".py", ".yml", ".yaml", ".sh", ".toml", ".json", ".sql", "Makefile", ".js", ".cnf",
    ".xml",
];

/// Harness paths that are fixtures, research notes or the generated stand view, not stand knowledge.
const NOT_STAND: [&str; 5] = [
    "dev/stand/stand.json",
    "tests/offline/",
    "tests/fixtures/",
    "dev/research/",
    "dev/spikes/",
];

/// The hand nextest names live in this file.
const NEXTEST: &str = ".config/nextest.toml";

// 812 -> 785 (2026-12-12): ADR-0043 H1 PR 1, the CDC URL consts, LiveService::addr and the registry.rs lookups read the stand registry; each further migration lowers it.
// 785 -> 782 (2026-12-15): ADR-0043 H7 PR 1, dev/mongo/seed.js and the dev/stand Mongo seed fold into seeds/mongo_seed.py, which takes its URL from the stand.
// 782 -> 780 (2026-12-18): three hand Mongo cells of live_mode_transition.rs wrote `MongoTest::url(27017, ..)`; the one `LiveSource::Mongo` arm of tests/common/sql_engine.rs writes it for all of them.
// 782 -> 778 (2026-12-17): ADR-0043 H14 step 2, the deleted MySQL seed files and the init/e2e SQL named ports.
// 778 -> 746 (2026-12-18): ADR-0043 H14 step 2, the hand port lists of dev/pytools/legacy_stand.py derived from the x-stand entries.
// 673 -> 650 (2026-12-22): ADR-0043 H4, the gate's skip-on-down probes and the `services=` port lists are gone.
// 650 -> 647 (2026-12-23): the hand MongoDB copies of the cross-config cells are deleted.
// 647 -> 646 (2026-12-26): the least-privilege Oracle account moved into the shared `OracleUser`.
// 646 -> 645 (2026-12-26): the CDC sweep script is deleted; the cdc-axis cells run in the live suite.
// 643 -> 642 (2026-12-26): the engine matrix reads S3 parts through DuckDB, no `mc` client.
// 642 -> 640 (2026-12-31): ADR-0043 H14 step 4, the cells with fixed object names take a minted table, login or database from its guard.
// 640 -> 628 (2026-12-31): ADR-0043 H9, the dev tools read each engine's service, URL, container and table statement from dev/stand/registry.yaml.
// 628 -> 624 (2026-12-31): ADR-0043 H9, the MySQL, SQL Server and MongoDB copies of the resume, reconcile, crash recovery, network fault and type round-trip files are one body per scenario.
// 624 -> 606 (2027-01-01): ADR-0043 H9, the release gate reads URLs and ports from dev/stand/registry.yaml.
// 606 -> 605 (2027-01-01): dev/cdc-oracle asks a class per engine.
// 605 -> 595 (2027-01-01): ADR-0043 H9, the gate's lane self-test reads the URLs from the registry.
// 595 -> 594 (2027-01-01): dev/pytools/ab_regression.py takes each engine's server and statements from the walk's stand.
const PORT_LITERAL_PIN: usize = 594; // ratchet-pin: stand-port-literals (review 2027-02-01)

// 0 -> 229 (2026-12-11): the census at da28da9c (ADR-0043 H0); names are read from the two compose files.
// 229 -> 228 (2026-12-15): ADR-0043 H7 PR 1, the deleted dev/stand/seeds/mongo_seed.py named a container in its usage text.
// 228 -> 226 (2026-12-17): ADR-0043 H14 step 2, the deleted dev/postgres/init.sql and the array_matrix remedy in live_keyset.rs named rivet-postgres-1.
// 226 -> 225 (2026-12-17): ADR-0043 H14 step 2, the deleted mssql seeding of dev/pytools/legacy_stand.py named a stand container.
// 225 -> 219 (2026-12-18): ADR-0043 H14 step 2, the deleted Mongo seeding of dev/pytools/legacy_stand.py and the Makefile seed-mongo recipe named stand containers.
// 219 -> 217 (2026-12-18): dev/mssql-ag/setup.sh names its containers by the project it is given, not by two literals.
// 228 -> 226 (2026-12-18): the hand CDC sabotage cells that named their container in the ignore reason are generated from docs/sabotage-matrix.yaml.
// 226 -> 215 (2026-12-19): merge of main into the H14 step 2 branch; the merged tree measures 215.
// 210 -> 209 (2026-12-25): as above.
// 207 -> 199 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
// 199 -> 196 (2026-12-31): ADR-0043 H9, the dev tools read each engine's service, URL, container and table statement from dev/stand/registry.yaml.
// 196 -> 195 (2027-01-01): dev/pytools/ab_regression.py takes each engine's server and statements from the walk's stand.
const CONTAINER_LITERAL_PIN: usize = 195; // ratchet-pin: stand-container-literals (review 2027-02-01)

// 450 -> 445 (2026-12-12): ADR-0043 H1 PR 1, the CDC DSN consts come from the stand registry dsn; each DSN a cell takes from its need lowers it.
// 445 -> 442 (2026-12-15): ADR-0043 H7 PR 1, the Mongo seed URLs of dev/mongo/seed.js and the Makefile go with the fold into one seed.
// 442 -> 441 (2026-12-18): ADR-0043 H14 step 2, the Makefile seed-mongo recipe no longer spells a DSN.
// 424 -> 423 (2026-12-26): the least-privilege Oracle account moved into the shared `OracleUser`.
// 423 -> 422 (2026-12-26): the CDC sweep script is deleted, as above.
// 420 -> 419 (2026-12-26): the `mc` client is gone, as above.
// 419 -> 417 (2026-12-31): ADR-0043 H14 step 4, the cells with fixed object names take a minted table, login or database from its guard.
// 417 -> 409 (2026-12-31): ADR-0043 H9, the dev tools read each engine's service, URL, container and table statement from dev/stand/registry.yaml.
// 409 -> 398 (2027-01-01): ADR-0043 H9, as above.
// 398 -> 388 (2027-01-01): ADR-0043 H9, as above.
const DSN_LITERAL_PIN: usize = 388; // ratchet-pin: stand-dsn-literals (review 2027-02-01)

// 3696 -> 3657 (2026-12-11): shrink after merging main 80506153 into #1468; H3 derives the reason from the need.
// 3657 -> 3436 (2026-12-15): the generated operator-contract cells carry one reason, the stand, not the service (ADR-0043 H9 item 9).
// 3436 -> 3364 (2026-12-17): the generated cycle cells' reasons name need markers, not compose services (ADR-0043 H11 PR 2).
// 2895 -> 2874 (2026-12-22): the generated chunking cells carry one derived reason each.
// 2340 -> 2338 (2026-12-22): the generated time-window cells carry one derived reason each.
// 1766 -> 1763 (2026-12-23): the stale-estimate cells carry the generated reason (-4); the MongoDB log-gone cell of the CDC row has its own (+1).
// 1763 -> 1541 (2026-12-23): the generated mode-transition cells carry the generated reason, the stand, not the service.
// 1541 -> 992 (2026-12-23): the generated sabotage cells carry the generated reason, the stand, not the service.
// 992 -> 974 (2026-12-23): the generated cross-config cells carry the generated reason, the stand, not the service.
// 973 -> 969 (2026-12-25): the source conformance cells are generated, one body for the bounded scalar read.
// 969 -> 968 (2026-12-25): the MySQL NULL-literal cell is an ordinary live cell now that `check` refuses like the run.
// 968 -> 967 (2026-12-25): the `rivet cdc` flag cells are generated over one body per command.
// 966 -> 890 (2026-12-31): 19 rows of the scenario registry call one body through generated cells, whose ignore reason names no service.
// 890 -> 874 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
// 874 -> 870 (2026-12-31): four lease cells of `rivet load` run on ClickHouse and take the stand by their need.
// 870 -> 869 (2027-01-01): ADR-0043 H15, the old chain tests that repeated an operator journey are gone.
// 869 -> 868 (2027-01-01): the CDC position lives in the state, so the cell of a checkpoint file nobody can write is gone.
const IGNORE_REASON_PIN: usize = 868; // ratchet-pin: stand-ignore-container-reasons (review 2027-02-01)

// 0 -> 297 (2026-12-11): the census at da28da9c (ADR-0043 H0); H5 generates the groups from the needs.
// 297 -> 3 (2026-12-23): the groups are generated from the declarations; two time budgets and one cell that runs alone are left.
const NEXTEST_NAME_PIN: usize = 3; // ratchet-pin: stand-hand-nextest-names (review 2027-02-01)

/// What the stand's compose files declare: service names, container names and published host ports.
struct Compose {
    services: BTreeSet<String>,
    containers: BTreeSet<String>,
    ports: BTreeSet<u16>,
}

/// The five measured counts.
#[derive(Debug, PartialEq)]
struct Counts {
    ports: usize,
    containers: usize,
    dsns: usize,
    ignore_reasons: usize,
    nextest_names: usize,
}

/// The repo root the census reads from.
fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

/// Whether the census reads this tracked path.
fn in_scope(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    let harness = HARNESS_DIRS.iter().any(|d| path.starts_with(d)) || path == "Makefile";
    harness
        && HARNESS_EXT.iter().any(|e| path.ends_with(e))
        && path != REGISTRY
        && !is_compose_name(name)
        && !NOT_STAND.iter().any(|d| path.starts_with(d))
}

/// Add the services of one stand file, under its compose project, to the stand description.
fn add_services(services: &[ComposeService], project: &str, into: &mut Compose) {
    for svc in services {
        into.services.insert(svc.name.clone());
        into.containers.insert(
            svc.container_name
                .clone()
                .unwrap_or_else(|| format!("{project}-{}-1", svc.name)),
        );
        into.ports.extend(
            svc.publishes
                .iter()
                .filter_map(|p| p.host_port)
                .filter(|p| *p >= 1000),
        );
    }
}

/// The stand's compose files, read once: the tracked compose files that declare `x-stand`, and what they declare.
fn read_compose(tracked: &[String]) -> (Vec<String>, Compose) {
    let mut stand = Vec::new();
    let mut into = Compose {
        services: BTreeSet::new(),
        containers: BTreeSet::new(),
        ports: BTreeSet::new(),
    };
    for file in tracked
        .iter()
        .filter(|f| is_compose_name(f.rsplit('/').next().unwrap_or(f)))
    {
        let services = read_services(&crate::nonvacuity::subject_text(file), file);
        let Some(project) = services.iter().find_map(|s| s.project.clone()) else {
            continue;
        };
        add_services(&services, &project, &mut into);
        stand.push(file.clone());
    }
    (stand, into)
}

/// An alternation regex over `names`, longest first, between the `lead` and `trail` edges.
fn names_regex(names: &BTreeSet<String>, lead: &str, trail: &str) -> Regex {
    let mut sorted: Vec<&String> = names.iter().collect();
    sorted.sort_by_key(|n| std::cmp::Reverse(n.len()));
    let alt: Vec<String> = sorted.iter().map(|n| regex::escape(n)).collect();
    Regex::new(&format!("{lead}(?:{}){trail}", alt.join("|"))).expect("names regex compiles")
}

/// Whether the digit run `run` of `line` is a whole port token: no letter, digit, `_`, `-`, `#` or decimal point around it.
fn whole_token(line: &str, run: &regex::Match<'_>) -> bool {
    let bytes = line.as_bytes();
    let before = run.start().checked_sub(1).map(|i| bytes[i]);
    let after = bytes.get(run.end()).copied();
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'-';
    let decimal_after =
        after == Some(b'.') && bytes.get(run.end() + 1).is_some_and(u8::is_ascii_digit);
    !before.is_some_and(|b| word(b) || b == b'.' || b == b'#')
        && !after.is_some_and(word)
        && !decimal_after
}

/// The regexes that decide whether a published port on a line is a stand literal.
struct PortRules {
    digit_run: Regex,
    cue: Regex,
    bare: Regex,
    assign: Regex,
    host_before: Regex,
}

/// The port rules for a stand: cues are whole words, round numbers need a host before them.
fn port_rules(compose: &Compose) -> PortRules {
    let names: BTreeSet<String> = compose
        .services
        .iter()
        .chain(&compose.containers)
        .cloned()
        .collect();
    let service_colon = names_regex(&names, "", r":\d{4}").to_string();
    let cue = format!(
        r"(?i)\bports?\b|_port\b|\bport_|\burl\b|_url\b|\burl_|addr|127\.0\.0\.1|localhost|0\.0\.0\.0|host\.docker\.internal|://|\bhost|_host\b|\b[ui](?:16|32)\b|\bon\s+\d|\d:\d{{4}}|\}}:\d{{4}}|(?:^|[^a-z0-9_-]){service_colon}"
    );
    let host = names_regex(
        &names,
        r"(?:(?:^|[^A-Za-z0-9_-])",
        r"|127\.0\.0\.1|localhost|0\.0\.0\.0|host\.docker\.internal)[\x22']?(?::|\s*,\s*)$",
    );
    PortRules {
        digit_run: Regex::new(r"\d{4,5}").expect("digit regex compiles"),
        cue: Regex::new(&cue).expect("port cue regex compiles"),
        bare: Regex::new(r"^\s*[(\[{]?\s*\d{4,5}\s*[,)\]}]*;?\s*(?://.*|#.*)?$")
            .expect("bare port line regex compiles"),
        assign: Regex::new(
            r"^\s*(?:pub\s+)?(?:(?:const|static)\s+)?[A-Za-z_]\w*\s*(?::\s*[A-Za-z0-9_<>\[\]&', ]+)?=\s*\d{4,5}\s*[,;]?\s*(?:#.*|//.*)?$",
        )
        .expect("port assignment regex compiles"),
        host_before: host,
    }
}

/// The stand-port literals of `line`; `prev` is the last non-blank line before it.
fn port_hits(line: &str, prev: &str, rules: &PortRules, ports: &BTreeSet<u16>) -> usize {
    if !line
        .as_bytes()
        .windows(4)
        .any(|w| w.iter().all(u8::is_ascii_digit))
    {
        return 0;
    }
    let line_cued = rules.cue.is_match(line);
    let alone = rules.bare.is_match(line);
    let assigned = rules.assign.is_match(line);
    rules
        .digit_run
        .find_iter(line)
        .filter(|run| whole_token(line, run))
        .filter_map(|run| Some((run, run.as_str().parse::<u16>().ok()?)))
        .filter(|(_, port)| ports.contains(port))
        .filter(|(run, port)| {
            if port % 1000 == 0 {
                rules.host_before.is_match(&line[..run.start()])
                    || (alone && rules.host_before.is_match(prev.trim_end()))
            } else {
                line_cued || alone || assigned
            }
        })
        .count()
}

/// `config` without the groups dev/pytools/nextest_groups.py generates.
fn hand_written(config: &str) -> String {
    let (head, rest) = config
        .split_once("# @generated begin: python3 -m dev.pytools.nextest_groups --write\n")
        .expect("the generated groups open");
    let (_, tail) = rest
        .split_once("# @generated end\n")
        .expect("the generated groups close");
    format!("{head}{tail}")
}

/// The census over the files it is given as `(path, text)` pairs plus the nextest config text.
fn measure(files: &[(String, String)], nextest: &str, compose: &Compose) -> Counts {
    let rules = port_rules(compose);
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
    let nextest_re = Regex::new(r"test\(=[^)]+\)").expect("nextest regex compiles");

    let mut c = Counts {
        ports: 0,
        containers: 0,
        dsns: 0,
        ignore_reasons: 0,
        nextest_names: nextest_re.find_iter(nextest).count(),
    };
    for (path, text) in files {
        let mut code = String::new();
        let mut prev = "";
        for line in text.lines() {
            c.containers += container_re.find_iter(line).count();
            c.dsns += dsn_re.find_iter(line).count();
            c.ports += port_hits(line, prev, &rules, &compose.ports);
            if !line.trim().is_empty() {
                prev = line;
            }
            if !line.trim_start().starts_with("//") {
                code.push_str(line);
                code.push('\n');
            }
        }
        if path.ends_with(".rs") {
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
    tracked_paths(root())
        .into_iter()
        .filter(|p| in_scope(p))
        .filter_map(|p| {
            let bytes = std::fs::read(root().join(&p)).ok()?;
            Some((p, String::from_utf8_lossy(&bytes).into_owned()))
        })
        .collect()
}

/// The five counts equal their pins; growth fails and a shrink lowers its pin.
#[test]
fn the_stand_census_never_grows() {
    let files = read_scope();
    crate::nonvacuity::require_enumerated(
        files.len(),
        500,
        "harness files read by the stand census",
        "the scope predicate lost the harness tree",
    );
    let (_, compose) = read_compose(&tracked_paths(root()));
    crate::nonvacuity::require_enumerated(
        compose.services.len(),
        60,
        "compose services",
        "read both files",
    );
    crate::nonvacuity::require_enumerated(
        compose.ports.len(),
        60,
        "published host ports",
        "read both files",
    );
    let nextest = crate::nonvacuity::subject_text(NEXTEST);
    let got = measure(&files, &hand_written(&nextest), &compose);
    let rows = [
        ("port literals", got.ports, PORT_LITERAL_PIN),
        (
            "container-name literals",
            got.containers,
            CONTAINER_LITERAL_PIN,
        ),
        ("DSN literals", got.dsns, DSN_LITERAL_PIN),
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
    let text = "services:\n  pg:\n    ports: [\"127.0.0.1:${PG_PORT:-5440}:5432\", \"3307:3306\"]\n  blob:\n    ports: [\"10000:10000\", \"3000:80\"]\n  duck:\n    container_name: rivet-duck\n    ports:\n      - target: 80\n        published: 8123\n";
    add_services(&read_services(text, "fixture"), "rivet", &mut compose);
    compose
}

/// A small compose text and a harness file the census must read exactly.
#[test]
fn the_census_counts_what_the_compose_files_declare() {
    let compose = fixture_compose();
    assert_eq!(
        compose.containers.iter().cloned().collect::<Vec<_>>(),
        ["rivet-blob-1", "rivet-duck", "rivet-pg-1"]
    );
    assert_eq!(
        compose.ports.iter().copied().collect::<Vec<_>>(),
        [3000, 3307, 5440, 8123, 10000]
    );
    let file = |p: &str, t: &str| (p.to_string(), t.to_string());
    let files = [
        file(
            "tests/live/a.rs",
            "let u = \"postgresql://u:p@127.0.0.1:5440/db\"; // rivet-pg-1\n#[ignore = \"needs the compose pg\"]\n#[ignore = \"needs pgx\"]\n",
        ),
        file(
            "dev/x.py",
            "url = 'http://localhost:6000'\nname = 'rivet-duck'\n",
        ),
    ];
    let config = hand_written(
        "filter = 'test(=a::b) or test(/c/)'\n# @generated begin: python3 -m dev.pytools.nextest_groups --write\ntest(=d::e)\n# @generated end\n",
    );
    let got = measure(&files, &config, &compose);
    assert_eq!(
        got,
        Counts {
            ports: 1,
            containers: 2,
            dsns: 2,
            ignore_reasons: 1,
            nextest_names: 1
        }
    );
}

/// A file's compose project is its `x-stand` project, and a file without one is not a stand file.
#[test]
fn the_compose_project_of_a_file_is_its_x_stand_project() {
    let project = |text: &str| {
        read_services(text, "fixture")
            .iter()
            .find_map(|s| s.project.clone())
    };
    assert_eq!(
        project("x-stand:\n  project: rivet\nservices:\n  pg:\n    image: x\n"),
        Some("rivet".to_string())
    );
    assert_eq!(project("services:\n  pg:\n    image: x\n"), None);
}

/// The stand files found in the tree are the root file and the stand file, never the airflow recipe.
#[test]
fn the_stand_compose_files_are_found_in_the_tracked_tree() {
    let (stand, compose) = read_compose(&tracked_paths(root()));
    assert_eq!(
        stand,
        ["dev/stand/docker-compose.yaml", "docker-compose.yaml"]
    );
    assert_eq!(
        compose.ports.get(&27018),
        Some(&27018),
        "the default of ${{MONGO_RS_HOST_PORT:-27018}} is a published port"
    );
}

/// One fixture file per literal shape; each is counted exactly as the table says.
#[test]
fn the_census_counts_every_shape_a_stand_literal_takes() {
    let compose = fixture_compose();
    let shapes: [(&str, &str, &str, [usize; 3]); 27] = [
        (
            "multi-line tuple",
            "tests/common/env.rs",
            "fn addr() -> (&'static str, u16) {\n    (\n        \"127.0.0.1\",\n        3307,\n    )\n}\n",
            [1, 0, 0],
        ),
        (
            "typed const",
            "tests/common/env.rs",
            "pub const P: u16 = 3307;\n",
            [1, 0, 0],
        ),
        (
            "port at end of line",
            "tests/live/a.rs",
            "let addr = (\"127.0.0.1\", 3307",
            [1, 0, 0],
        ),
        ("python PORT", "dev/x.py", "PORT = 3307\n", [1, 0, 0]),
        (
            "yaml port key",
            "dev/x.yaml",
            "source:\n  port: 3307\n",
            [1, 0, 0],
        ),
        (
            "port in a comment",
            "tests/live/a.rs",
            "// the stand listens on 3307\n",
            [1, 0, 0],
        ),
        (
            "longer number",
            "tests/live/a.rs",
            "let port = 13307;\n",
            [0, 0, 0],
        ),
        (
            "decimal",
            "tests/live/a.rs",
            "let port = 1.3307;\n",
            [0, 0, 0],
        ),
        (
            "port inside a longer word",
            "tests/live/a.rs",
            "// the report of 5440 rows\n",
            [0, 0, 0],
        ),
        (
            "issue number on an export line",
            "tests/live/a.rs",
            "// export fix, see #3307\n",
            [0, 0, 0],
        ),
        (
            "issue number beside a port word",
            "tests/live/a.rs",
            "// the port moved in #3307\n",
            [0, 0, 0],
        ),
        (
            "issue number in a doc comment",
            "tests/live/a.rs",
            "/// Reports #5440\n",
            [0, 0, 0],
        ),
        (
            "chunk size on an export line",
            "tests/live/a.rs",
            ".export_line(\"chunk_size: 10000\")\n",
            [0, 0, 0],
        ),
        (
            "row array of round numbers",
            "tests/live/a.rs",
            "let rows = [\n    1000,\n    3000,\n];\n",
            [0, 0, 0],
        ),
        (
            "timeout on a url line",
            "dev/x.py",
            "url = url + \"?serverSelectionTimeoutMS=3000\"\n",
            [0, 0, 0],
        ),
        (
            "row count beside a port word",
            "tests/live/a.rs",
            "MongoTest::connect(PORT, &db).seed_int_id(\"bench\", 3000);\n",
            [0, 0, 0],
        ),
        (
            "round port in a url",
            "dev/x.yaml",
            "endpoint: http://127.0.0.1:10000/blob\n",
            [1, 1, 0],
        ),
        (
            "round port in a multi-line tuple",
            "tests/common/env.rs",
            "(\n    \"127.0.0.1\",\n    10000,\n)\n",
            [1, 0, 0],
        ),
        (
            "i32 const",
            "tests/live/a.rs",
            "const PG: i32 = 5440;\n",
            [1, 0, 0],
        ),
        (
            "python name assignment",
            "dev/x.py",
            "pg = 5440\n",
            [1, 0, 0],
        ),
        (
            "size const",
            "tests/live/a.rs",
            "const N: usize = 3000;\n",
            [0, 0, 0],
        ),
        (
            "http dsn",
            "dev/x.py",
            "url = 'http://localhost:8123/ping'\n",
            [1, 1, 0],
        ),
        (
            "any scheme dsn",
            "dev/x.py",
            "url = 'sqlite+x://u:p@host/db'\n",
            [0, 1, 0],
        ),
        (
            "raw ignore reason",
            "tests/live/a.rs",
            "#[ignore = r\"needs the compose pg\"]\n",
            [0, 0, 1],
        ),
        (
            "hashed raw ignore reason",
            "tests/live/a.rs",
            "#[ignore = r#\"needs the compose pg\"#]\n",
            [0, 0, 1],
        ),
        (
            "ignore reason over two lines",
            "tests/live/a.rs",
            "#[ignore =\n    \"needs the compose pg\"]\n",
            [0, 0, 1],
        ),
        (
            "commented ignore reason",
            "tests/live/a.rs",
            "// #[ignore = \"needs the compose pg\"]\n",
            [0, 0, 0],
        ),
    ];
    let mut wrong = Vec::new();
    for (shape, path, text, want) in shapes {
        let files = [(path.to_string(), text.to_string())];
        let got = measure(&files, "", &compose);
        let got = [got.ports, got.dsns, got.ignore_reasons];
        if got != want {
            wrong.push(format!("{shape}: counted {got:?}, wanted {want:?}"));
        }
    }
    assert_eq!(
        wrong,
        Vec::<String>::new(),
        "[ports, DSNs, ignore reasons] per shape"
    );
}

/// The census reads the harness tree and nothing under the offline fixtures.
#[test]
fn the_census_reads_only_the_harness_outside_the_offline_fixtures() {
    assert!(
        in_scope("tests/live/a.rs")
            && in_scope("Makefile")
            && in_scope(".github/actions/x/action.yml")
            && in_scope("seeds/mongo.js")
            && in_scope("dev/proxysql/proxysql.cnf")
            && in_scope("dev/clickhouse/https.xml")
    );
    assert!(
        !in_scope("tests/offline/a.rs")
            && !in_scope(REGISTRY)
            && !in_scope("docker-compose.yaml")
            && !in_scope("docs/recipes/airflow/docker-compose.2.10.yaml")
    );
    assert!(
        !in_scope("tests/fixtures/x.json")
            && !in_scope("docs/adr/0043.md")
            && !in_scope("src/main.rs")
    );
}

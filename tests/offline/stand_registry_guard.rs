//! The stand registry is read from the compose labels; a hard-coded copy of a stand name must agree with it or not exist.

#[path = "../common/env.rs"]
pub(crate) mod env;
#[path = "../common/registry.rs"]
mod registry;
use super::stand;

use std::path::Path;

/// Every file under `dir` with one of `exts`, recursively, skipping build and scratch trees.
fn files(dir: &Path, exts: &[&str], out: &mut Vec<std::path::PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        let name = e.file_name().to_string_lossy().into_owned();
        if p.is_dir() {
            if !matches!(
                name.as_str(),
                "target" | ".live-tmp" | "__pycache__" | "node_modules"
            ) {
                files(&p, exts, out);
            }
        } else if exts.iter().any(|x| name.ends_with(x)) {
            out.push(p);
        }
    }
}

fn compose_url(service: &str) -> String {
    stand::stand()
        .entry(service)
        .ok()
        .and_then(|e| e.default_url())
        .unwrap_or_else(|| panic!("`{service}` has no compose dsn"))
}

#[test]
fn env_rs_endpoints_are_the_compose_endpoints() {
    let pairs = [
        ("postgres", env::POSTGRES_URL),
        ("postgres-cdc", env::postgres_cdc_url()),
        ("mysql", env::MYSQL_URL),
        ("mysql-cdc", env::mysql_cdc_url()),
        ("mssql", env::MSSQL_URL),
        ("mssql-cdc", env::mssql_cdc_url()),
        ("oracle", env::ORACLE_URL),
        ("mongo", env::MONGO_URL),
        ("mongo-rs", env::MONGO_RS_URL),
        ("clickhouse-tz", env::CLICKHOUSE_TZ_HTTP_URL),
    ];
    for (service, hard_coded) in pairs {
        assert_eq!(
            compose_url(service),
            hard_coded,
            "tests/common/env.rs disagrees with the compose labels for `{service}`"
        );
    }
    let tz = stand::stand().entry("clickhouse-tz").expect("tz entry");
    assert_eq!(
        tz.primary.as_ref().map(|p| p.host_port),
        Some(env::CLICKHOUSE_TZ_PORT),
        "CLICKHOUSE_TZ_PORT disagrees with the compose labels"
    );
}

#[test]
fn every_live_service_is_labelled_once_and_every_live_label_names_a_service() {
    let names: Vec<String> = env::LiveService::ALL
        .iter()
        .map(|v| format!("{v:?}"))
        .collect();
    let labelled: Vec<&str> = stand::stand()
        .entries()
        .iter()
        .flat_map(|e| e.live.iter().map(|(v, _)| v.as_str()))
        .collect();
    for name in &names {
        let count = labelled.iter().filter(|l| **l == name).count();
        assert_eq!(
            count, 1,
            "LiveService::{name} must carry exactly one `live.{name}` label, has {count}"
        );
    }
    for label in &labelled {
        assert!(
            names.iter().any(|n| n == label),
            "the compose label `live.{label}` names no LiveService variant"
        );
    }
}

#[test]
fn the_stand_answers_for_every_engine_destination_and_warehouse() {
    use stand::{Coverage, Role, Subject};
    let entries = stand::stand().entries();
    let has = |subject: Subject, role: Role| {
        entries
            .iter()
            .any(|e| e.subject == subject && e.role == role)
    };
    for engine in rivet::config::SourceType::ALL {
        let covered = stand::engine_coverage(engine);
        assert_eq!(
            has(Subject::Engine(engine), Role::Batch),
            matches!(covered, Coverage::Stand),
            "{engine:?}: coverage {covered:?} disagrees with the compose labels"
        );
    }
    for destination in stand::DESTINATIONS {
        let covered = stand::destination_coverage(destination);
        assert_eq!(
            has(Subject::Destination(destination), Role::Store),
            matches!(covered, Coverage::Stand),
            "{destination:?}: coverage {covered:?} disagrees with the compose labels"
        );
    }
    for warehouse in stand::WarehouseKind::ALL.iter().copied() {
        let covered = stand::warehouse_coverage(warehouse);
        assert_eq!(
            has(Subject::Warehouse(warehouse), Role::Warehouse),
            matches!(covered, Coverage::Stand),
            "{warehouse:?}: coverage {covered:?} disagrees with the compose labels"
        );
    }
}

#[test]
fn every_load_target_maps_to_its_warehouse_kind() {
    use rivet::config::load::LoadTarget;
    use stand::WarehouseKind;
    let targets = [
        (
            LoadTarget::Bigquery {
                project: "p".into(),
                dataset: "d".into(),
            },
            WarehouseKind::Bigquery,
        ),
        (
            LoadTarget::Snowflake {
                account: "a".into(),
                user: "u".into(),
                private_key_path: "k".into(),
                role: None,
                warehouse: "w".into(),
                database: "d".into(),
                schema: "s".into(),
                storage_integration: "i".into(),
            },
            WarehouseKind::Snowflake,
        ),
        (
            LoadTarget::Clickhouse {
                url: rivet::secret::Secret::new("http://h"),
                database: "d".into(),
                user: "u".into(),
                password_env: "P".into(),
                named_collection: None,
                ca_file: None,
                allow_plaintext: true,
            },
            WarehouseKind::Clickhouse,
        ),
    ];
    for (target, kind) in targets {
        assert_eq!(WarehouseKind::of(&target), kind);
    }
}

#[test]
fn a_moved_compose_port_moves_every_url_derived_from_it() {
    let text = include_str!("../../docker-compose.yaml");
    assert!(
        text.contains("127.0.0.1:3307:3306"),
        "mysql-cdc moved in compose: update this guard"
    );
    let moved = text.replace("127.0.0.1:3307:3306", "127.0.0.1:3399:3306");
    let stand =
        stand::Stand::parse(&[("docker-compose.yaml", &moved)]).expect("moved stand parses");
    let entry = stand.entry("mysql-cdc").expect("mysql-cdc entry");
    assert_eq!(
        entry.default_url().as_deref(),
        Some("mysql://rivet:rivet@127.0.0.1:3399/rivet")
    );
    assert_ne!(entry.default_url().as_deref(), Some(env::mysql_cdc_url()));
}

fn labelled_compose(project: bool, labels: &str) -> String {
    let head = if project {
        "x-stand:\n  project: rivet\n"
    } else {
        ""
    };
    format!(
        "{head}services:\n  pg:\n    image: x\n    ports: [\"127.0.0.1:5432:5432\"]\n    labels:\n{labels}"
    )
}

const GOOD_LABELS: &str = "      io.rivet.stand.role: \"batch\"\n      io.rivet.stand.engine: \"postgres\"\n      io.rivet.stand.dsn: \"postgresql://rivet@{addr}/rivet\"\n";

fn parse_one(text: &str) -> Result<stand::Stand, stand::StandError> {
    stand::Stand::parse(&[("fixture.yaml", text)])
}

#[test]
fn a_label_that_parses_is_read_and_one_that_does_not_is_refused() {
    use stand::StandError as E;
    let ok = parse_one(&labelled_compose(true, GOOD_LABELS)).expect("the good fixture parses");
    assert_eq!(
        ok.entry("pg").expect("entry").default_url().as_deref(),
        Some("postgresql://rivet@127.0.0.1:5432/rivet")
    );
    let extra = |line: &str| format!("{GOOD_LABELS}      {line}\n");
    let cases: Vec<(&str, Result<stand::Stand, E>)> = vec![
        (
            "unknown key",
            parse_one(&labelled_compose(
                true,
                &extra("io.rivet.stand.colour: \"red\""),
            )),
        ),
        (
            "bad role",
            parse_one(&labelled_compose(
                true,
                &GOOD_LABELS.replace("\"batch\"", "\"bogus\""),
            )),
        ),
        (
            "bad engine",
            parse_one(&labelled_compose(
                true,
                &GOOD_LABELS.replace("\"postgres\"", "\"db2\""),
            )),
        ),
        (
            "scheme mismatch",
            parse_one(&labelled_compose(
                true,
                &GOOD_LABELS.replace("postgresql://", "mysql://"),
            )),
        ),
        (
            "missing project",
            parse_one(&labelled_compose(false, GOOD_LABELS)),
        ),
        (
            "bad port",
            parse_one(&labelled_compose(
                true,
                &extra("io.rivet.stand.port: \"http\""),
            )),
        ),
        (
            "missing role",
            parse_one(&labelled_compose(
                true,
                &GOOD_LABELS.replace("      io.rivet.stand.role: \"batch\"\n", ""),
            )),
        ),
        (
            "two subjects",
            parse_one(&labelled_compose(
                true,
                &extra("io.rivet.stand.warehouse: \"clickhouse\""),
            )),
        ),
    ];
    for (name, got) in cases {
        assert!(
            got.is_err(),
            "{name}: a label that does not parse was accepted"
        );
    }
    let twice = stand::Stand::parse(&[
        ("a.yaml", &labelled_compose(true, GOOD_LABELS)),
        ("b.yaml", &labelled_compose(true, GOOD_LABELS)),
    ]);
    assert!(matches!(twice, Err(E::Duplicate { .. })), "{twice:?}");
}

#[test]
fn the_json_view_is_the_committed_stand_json() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("dev/stand/stand.json");
    let mut want = serde_json::to_string_pretty(&stand::stand().view()).expect("view serialises");
    want.push('\n');
    if std::env::var_os("RIVET_BLESS_STAND_JSON").is_some() {
        std::fs::write(&path, &want).expect("write dev/stand/stand.json");
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        have, want,
        "dev/stand/stand.json drifted from the compose labels; regenerate with RIVET_BLESS_STAND_JSON=1"
    );
}

#[test]
fn the_registry_yaml_rows_equal_the_compose_labels() {
    let service_of = |key: &str| match key {
        "mongo_shard" => "mongos".to_string(),
        k => k.replace('_', "-"),
    };
    let yaml = registry::stand();
    let sources = yaml["sources"].as_mapping().expect("sources map");
    for (key, row) in sources {
        let key = key.as_str().expect("source key");
        let entry = stand::stand()
            .entry(&service_of(key))
            .expect("source entry");
        assert_eq!(
            row["container"].as_str(),
            Some(entry.container.as_str()),
            "{key}: container"
        );
        assert_eq!(
            row["url"].as_str(),
            entry.default_url().as_deref(),
            "{key}: url"
        );
    }
    let profiles = yaml["gate_profiles"]
        .as_mapping()
        .expect("gate_profiles map");
    let gates: std::collections::BTreeSet<&str> = stand::stand()
        .entries()
        .iter()
        .filter_map(|e| e.gate.as_deref())
        .collect();
    let rows: std::collections::BTreeSet<&str> =
        profiles.keys().filter_map(|k| k.as_str()).collect();
    assert_eq!(
        gates, rows,
        "gate labels and gate_profiles rows name different services"
    );
    for (key, row) in profiles {
        let key = key.as_str().expect("profile key");
        let entry = stand::stand()
            .entries()
            .iter()
            .find(|e| e.gate.as_deref() == Some(key))
            .expect("gate entry");
        assert_eq!(
            row["url"].as_str(),
            entry.default_url().as_deref(),
            "{key}: url"
        );
        assert_eq!(
            row["services"][0].as_str(),
            Some(entry.service.as_str()),
            "{key}: service"
        );
        if let Some(profile) = row["profile"].as_str() {
            assert_eq!(profile, entry.profile, "{key}: profile");
        }
    }
}

#[test]
fn the_compose_port_parser_reads_every_spelling() {
    let cases = [
        ("5432:5432", None, Some(5432)),
        ("127.0.0.1:5432:5432", Some("127.0.0.1"), Some(5432)),
        ("0.0.0.0:80:80/tcp", Some("0.0.0.0"), Some(80)),
        ("[::1]:80:80", Some("[::1]"), Some(80)),
        ("${HOST_PORT:-27018}:27017", None, Some(27018)),
        (
            "127.0.0.1:${HOST_PORT:-27018}:27017",
            Some("127.0.0.1"),
            Some(27018),
        ),
        ("127.0.0.1:${HOST_PORT}:27017", Some("127.0.0.1"), None),
        ("8080", None, None),
    ];
    for (spec, ip, port) in cases {
        let p = stand::parse_short("svc", spec);
        assert_eq!((p.host_ip.as_deref(), p.host_port), (ip, port), "{spec}");
    }
    let long: serde_yaml_ng::Value =
        serde_yaml_ng::from_str("{target: 80, published: 8080, host_ip: 127.0.0.1}").expect("yaml");
    let p = stand::parse_entry("svc", &long).expect("long form parses");
    assert_eq!(
        (p.host_ip.as_deref(), p.host_port, p.container_port),
        (Some("127.0.0.1"), Some(8080), Some(80))
    );
    let defaulted: serde_yaml_ng::Value =
        serde_yaml_ng::from_str("{target: 80, published: '${P:-8081}'}").expect("yaml");
    let p = stand::parse_entry("svc", &defaulted).expect("defaulted form parses");
    assert_eq!(p.host_port, Some(8081));
}

#[test]
fn compose_files_are_found_by_name() {
    assert!(
        stand::is_compose_name("docker-compose.yaml")
            && stand::is_compose_name("docker-compose.2.10.yaml")
    );
    assert!(stand::is_compose_name("compose.yml") && !stand::is_compose_name("compose.rs"));
    assert!(
        !stand::is_compose_name("registry.yaml") && !stand::is_compose_name("docker-compose.json")
    );
}

#[test]
fn no_bigquery_dataset_name_is_spelled_outside_the_registry() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut all = Vec::new();
    for dir in ["tests", "dev"] {
        files(&root.join(dir), &[".rs", ".py", ".sh"], &mut all);
    }
    all.push(root.join("Makefile"));
    let spelled = regex::Regex::new(
        r#"["'=]\s*(rivet_(e2e|matrix|blessed[a-z_]*|same_[a-z_]+|partner_[a-z_]+|tmp_[a-z_]*))\b"#,
    )
    .unwrap();
    let mut offenders = Vec::new();
    for f in all
        .into_iter()
        .filter(|f| !f.ends_with("dev/pytools/registry.py"))
    {
        let text = std::fs::read_to_string(&f).unwrap_or_default();
        for (n, line) in text.lines().enumerate() {
            for c in spelled.captures_iter(line) {
                offenders.push(format!(
                    "{}:{}: {}",
                    f.strip_prefix(root).unwrap().display(),
                    n + 1,
                    &c[1]
                ));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "BigQuery dataset names belong in dev/stand/registry.yaml (read them via tests/common/registry.rs or \
         dev/pytools/registry.py):\n{}",
        offenders.join("\n")
    );
}

#[test]
fn no_warehouse_project_or_bucket_is_spelled_outside_the_registry() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut all = Vec::new();
    for dir in ["tests", "dev", ".github"] {
        files(&root.join(dir), &[".rs", ".py", ".sh", ".yml"], &mut all);
    }
    all.push(root.join("Makefile"));
    let names = [
        registry::stand()["bigquery"]["project"].as_str().unwrap(),
        registry::stand()["gcs"]["bucket"].as_str().unwrap(),
    ];
    let offenders: Vec<String> = all
        .iter()
        .filter(|f| !f.ends_with("dev/pytools/registry.py"))
        .flat_map(|f| {
            let text = std::fs::read_to_string(f).unwrap_or_default();
            text.lines()
                .enumerate()
                .filter(|(_, l)| {
                    names.iter().any(|n| {
                        ['"', '\'', '=']
                            .iter()
                            .any(|q| l.contains(&format!("{q}{n}")))
                    })
                })
                .map(|(n, _)| format!("{}:{}", f.strip_prefix(root).unwrap().display(), n + 1))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "the warehouse project and bucket belong in dev/stand/registry.yaml (read them via \
         tests/common/registry.rs `warehouse` or dev/pytools/registry.py `warehouse`):\n{}",
        offenders.join("\n")
    );
}

#[test]
fn the_harness_names_no_endpoint_of_its_own() {
    let text =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/harness/mod.rs"))
            .unwrap();
    assert!(
        !text.contains("127.0.0.1:") && !text.contains("\"rivet_bench\""),
        "tests/harness/mod.rs must read hosts, ports and databases from dev/stand/registry.yaml"
    );
}

#[test]
fn the_python_harness_runs_the_pinned_duckdb_never_a_binary_on_path() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut all = Vec::new();
    files(&root.join("dev"), &[".py"], &mut all);
    let bare = regex::Regex::new(r#"[\[(,]\s*"duckdb"\s*,|which\(\s*"duckdb"\s*\)"#).unwrap();
    let offenders: Vec<String> = all
        .iter()
        .filter(|f| !f.ends_with("dev/pytools/duckcli.py"))
        .flat_map(|f| {
            let text = std::fs::read_to_string(f).unwrap_or_default();
            text.lines()
                .enumerate()
                .filter(|(_, l)| bare.is_match(l))
                .map(|(n, _)| format!("{}:{}", f.strip_prefix(root).unwrap().display(), n + 1))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "run DuckDB through dev/pytools/duckcli.py (`*DUCKDB`, the uv-pinned package), not the `duckdb` on PATH:\n{}",
        offenders.join("\n")
    );
}

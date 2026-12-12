//! The one reader of the stand's compose files: discovery by name, services and published host ports (ADR-0043 S1).

use regex::Regex;
use serde::Deserialize;
use serde_yaml_ng::Value;
use std::path::{Path, PathBuf};

/// One compose port mapping: the service, the host IP it binds, the host port and the original spelling.
pub struct Publish {
    pub service: String,
    pub host_ip: Option<String>,
    pub host_port: Option<u16>,
    pub spec: String,
}

/// One compose service: its name, its explicit container name and the ports it publishes.
pub struct ComposeService {
    pub name: String,
    pub container_name: Option<String>,
    pub publishes: Vec<Publish>,
}

/// A spec with every `${VAR:-default}` read as its default and every other `${VAR}` as an opaque token.
fn resolve_defaults(spec: &str) -> String {
    let with_default = Regex::new(r"\$\{[^}:]*:-([^}]*)\}").expect("default regex compiles");
    let opaque = Regex::new(r"\$\{[^}]*\}").expect("variable regex compiles");
    let resolved = with_default.replace_all(spec, "$1");
    opaque.replace_all(&resolved, "X").into_owned()
}

/// Parse a short-syntax mapping `[ip:]host:container[/proto]`; the host port of `${VAR:-x}` is `x`.
pub fn parse_short(service: &str, spec: &str) -> Publish {
    let flat = resolve_defaults(spec);
    let body = flat.split('/').next().unwrap_or("");
    let parts: Vec<&str> = body.split(':').collect();
    let host_ip = (parts.len() >= 3).then(|| parts[..parts.len() - 2].join(":"));
    let host_port = (parts.len() >= 2)
        .then(|| parts[parts.len() - 2].parse::<u16>().ok())
        .flatten();
    Publish {
        service: service.to_string(),
        host_ip,
        host_port,
        spec: spec.to_string(),
    }
}

/// Read one entry of a service's `ports:` list, short string or long map form.
pub fn parse_entry(service: &str, entry: &Value) -> Publish {
    match entry {
        Value::String(s) => parse_short(service, s),
        Value::Number(n) => parse_short(service, &n.to_string()),
        Value::Mapping(m) => {
            let get = |k: &str| m.get(Value::String(k.to_string()));
            let text = |v: Option<&Value>| match v {
                Some(Value::String(s)) => Some(s.clone()),
                Some(Value::Number(n)) => Some(n.to_string()),
                _ => None,
            };
            Publish {
                service: service.to_string(),
                host_ip: text(get("host_ip")),
                host_port: text(get("published")).and_then(|p| resolve_defaults(&p).parse().ok()),
                spec: format!("{entry:?}"),
            }
        }
        other @ (Value::Null | Value::Bool(_) | Value::Sequence(_) | Value::Tagged(_)) => {
            panic!("{service}: unreadable ports entry {other:?}")
        }
    }
}

/// Every service of one compose text (all documents, merge keys applied); `label` names the file in a panic.
pub fn read_services(text: &str, label: &str) -> Vec<ComposeService> {
    let mut out = Vec::new();
    for document in serde_yaml_ng::Deserializer::from_str(text) {
        let mut doc = Value::deserialize(document).unwrap_or_else(|e| panic!("parse {label}: {e}"));
        doc.apply_merge()
            .unwrap_or_else(|e| panic!("merge keys in {label}: {e}"));
        let Some(Value::Mapping(services)) = doc.get("services") else {
            continue;
        };
        for (name, svc) in services {
            let name = name.as_str().unwrap_or("?");
            let publishes = match svc.get("ports") {
                Some(Value::Sequence(ports)) => {
                    ports.iter().map(|e| parse_entry(name, e)).collect()
                }
                _ => Vec::new(),
            };
            out.push(ComposeService {
                name: name.to_string(),
                container_name: svc
                    .get("container_name")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                publishes,
            });
        }
    }
    out
}

/// Whether a file name is a compose file.
pub fn is_compose_name(name: &str) -> bool {
    (name.starts_with("docker-compose") || name.starts_with("compose."))
        && (name.ends_with(".yaml") || name.ends_with(".yml"))
}

/// Every repo file passing `keep`, skipping dot-directories (except `.github`), `target*`, symlinks and vendored trees.
pub fn repo_files(dir: &Path, keep: &dyn Fn(&Path) -> bool, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().to_string();
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_symlink() {
            continue;
        }
        if kind.is_dir() {
            let skip = (name.starts_with('.') && name != ".github")
                || name.starts_with("target")
                || matches!(name.as_str(), "node_modules" | "__pycache__" | "venv");
            if !skip {
                repo_files(&path, keep, out);
            }
        } else if keep(&path) {
            out.push(path);
        }
    }
}

/// The compose files under `root`, found by name so a new one is graded without a list.
pub fn compose_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    repo_files(
        root,
        &|p| is_compose_name(p.file_name().and_then(|n| n.to_str()).unwrap_or("")),
        &mut out,
    );
    out.sort();
    out
}

/// The spellings of one host port every reader of a compose file must agree on.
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
        let p = parse_short("svc", spec);
        assert_eq!((p.host_ip.as_deref(), p.host_port), (ip, port), "{spec}");
    }
    let long: Value =
        serde_yaml_ng::from_str("{target: 80, published: 8080, host_ip: 127.0.0.1}").unwrap();
    let p = parse_entry("svc", &long);
    assert_eq!(
        (p.host_ip.as_deref(), p.host_port),
        (Some("127.0.0.1"), Some(8080))
    );
    let defaulted: Value =
        serde_yaml_ng::from_str("{target: 80, published: '${P:-8081}'}").unwrap();
    assert_eq!(parse_entry("svc", &defaulted).host_port, Some(8081));
}

/// Compose discovery is by name: a recipe file counts, a dot-directory file does not.
#[test]
fn compose_files_are_found_by_name() {
    assert!(is_compose_name("docker-compose.yaml") && is_compose_name("docker-compose.2.10.yaml"));
    assert!(is_compose_name("compose.yml") && !is_compose_name("compose.rs"));
    assert!(!is_compose_name("registry.yaml") && !is_compose_name("docker-compose.json"));
}

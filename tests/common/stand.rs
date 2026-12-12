//! The stand registry (ADR-0043 S1): one reader of the compose files, typed `io.rivet.stand.*` labels joined to the product enums.

use rivet::config::load::LoadTarget;
use rivet::config::{DestinationType, SourceType};
use serde::Deserialize;
use serde_yaml_ng::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

pub const LABEL_PREFIX: &str = "io.rivet.stand.";
const LIVE_PREFIX: &str = "live.";
const LOOPBACK: &str = "127.0.0.1";

macro_rules! labelled_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name {
            $($variant),+
        }

        impl $name {
            pub const ALL: &'static [$name] = &[$($name::$variant),+];

            pub const fn label(self) -> &'static str {
                match self {
                    $($name::$variant => $label),+
                }
            }

            pub fn parse(text: &str) -> Option<$name> {
                Self::ALL.iter().copied().find(|v| v.label() == text)
            }
        }
    };
}

labelled_enum! {
    /// What a stand service is for.
    Role {
        Batch => "batch",
        Cdc => "cdc",
        Router => "shard-router",
        Proxy => "proxy",
        Pooler => "pooler",
        Store => "store",
        Warehouse => "warehouse",
        Validator => "validator",
    }
}

labelled_enum! {
    /// A CI stack a gate profile is started in.
    Stack {
        Core => "core",
        Lean => "lean",
        Full => "full",
        Mongo => "mongo",
    }
}

labelled_enum! {
    /// A load warehouse kind, the unit of `LoadTarget`.
    WarehouseKind {
        Bigquery => "bigquery",
        Snowflake => "snowflake",
        Clickhouse => "clickhouse",
    }
}

impl WarehouseKind {
    /// The warehouse kind of a load target, one arm per variant.
    pub fn of(target: &LoadTarget) -> WarehouseKind {
        match target {
            LoadTarget::Bigquery { .. } => WarehouseKind::Bigquery,
            LoadTarget::Snowflake { .. } => WarehouseKind::Snowflake,
            LoadTarget::Clickhouse { .. } => WarehouseKind::Clickhouse,
        }
    }
}

/// Every destination type; a variant added without a slot here fails to compile.
pub const DESTINATIONS: [DestinationType; 5] = {
    const fn slot(d: DestinationType) -> usize {
        match d {
            DestinationType::Local => 0,
            DestinationType::S3 => 1,
            DestinationType::Gcs => 2,
            DestinationType::Azure => 3,
            DestinationType::Stdout => 4,
        }
    }
    let all = [
        DestinationType::Local,
        DestinationType::S3,
        DestinationType::Gcs,
        DestinationType::Azure,
        DestinationType::Stdout,
    ];
    let mut i = 0;
    while i < all.len() {
        assert!(slot(all[i]) == i);
        i += 1;
    }
    all
};

/// Whether the stand answers for a product variant, or why it carries none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    Stand,
    Absent(&'static str),
}

/// The stand's answer for a source engine; a new variant fails to compile until it is answered.
pub fn engine_coverage(engine: SourceType) -> Coverage {
    match engine {
        SourceType::Postgres
        | SourceType::Mysql
        | SourceType::Mssql
        | SourceType::Oracle
        | SourceType::Mongo => Coverage::Stand,
    }
}

/// The stand's answer for a destination type; a new variant fails to compile until it is answered.
pub fn destination_coverage(destination: DestinationType) -> Coverage {
    match destination {
        DestinationType::S3 | DestinationType::Gcs | DestinationType::Azure => Coverage::Stand,
        DestinationType::Local => Coverage::Absent("a directory on the test host, no service"),
        DestinationType::Stdout => Coverage::Absent("the process's own stdout, no service"),
    }
}

/// The stand's answer for a warehouse kind; a new variant fails to compile until it is answered.
pub fn warehouse_coverage(warehouse: WarehouseKind) -> Coverage {
    match warehouse {
        WarehouseKind::Clickhouse => Coverage::Stand,
        WarehouseKind::Bigquery => {
            Coverage::Absent("cloud only; graded offline through bq_rest::stand")
        }
        WarehouseKind::Snowflake => Coverage::Absent("cloud only; no emulator exists"),
    }
}

/// What a stand entry is the stand for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subject {
    Engine(SourceType),
    Destination(DestinationType),
    Warehouse(WarehouseKind),
    Infra,
}

/// A typed refusal of a compose file or a label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StandError {
    Yaml {
        file: String,
        message: String,
    },
    NoProject {
        file: String,
    },
    UnknownLabel {
        service: String,
        key: String,
    },
    BadLabel {
        service: String,
        key: String,
        value: String,
    },
    MissingLabel {
        service: String,
        key: String,
    },
    Port {
        service: String,
        why: String,
    },
    Duplicate {
        service: String,
    },
    SchemeMismatch {
        service: String,
        url: String,
    },
    NotInStand {
        name: String,
    },
}

impl fmt::Display for StandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StandError::Yaml { file, message } => {
                write!(f, "{file}: unreadable compose file: {message}")
            }
            StandError::NoProject { file } => {
                write!(
                    f,
                    "{file}: labelled services but no `x-stand: {{project: ...}}`"
                )
            }
            StandError::UnknownLabel { service, key } => {
                write!(f, "{service}: unknown stand label `{LABEL_PREFIX}{key}`")
            }
            StandError::BadLabel {
                service,
                key,
                value,
            } => {
                write!(
                    f,
                    "{service}: label `{LABEL_PREFIX}{key}` does not parse: `{value}`"
                )
            }
            StandError::MissingLabel { service, key } => {
                write!(f, "{service}: label `{LABEL_PREFIX}{key}` is required here")
            }
            StandError::Port { service, why } => write!(f, "{service}: {why}"),
            StandError::Duplicate { service } => {
                write!(f, "{service}: two compose services carry this name")
            }
            StandError::SchemeMismatch { service, url } => {
                write!(f, "{service}: dsn `{url}` is not the engine's URL scheme")
            }
            StandError::NotInStand { name } => write!(f, "`{name}` is not a stand entry"),
        }
    }
}

impl std::error::Error for StandError {}

/// One compose port mapping: the service, the host IP it binds, the host and container ports and the original spelling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    pub service: String,
    pub host_ip: Option<String>,
    pub host_port: Option<u16>,
    pub container_port: Option<u16>,
    pub spec: String,
}

/// One compose service: its name, container name, profiles, stand labels and the ports it publishes.
#[derive(Debug, Clone)]
pub struct ComposeService {
    pub name: String,
    pub container_name: Option<String>,
    pub profiles: Vec<String>,
    pub labels: BTreeMap<String, String>,
    pub publishes: Vec<Publish>,
    pub project: Option<String>,
    pub file: String,
}

/// A spec with every `${VAR:-default}` read as its default and every other `${VAR}` as an opaque token.
fn resolve_defaults(spec: &str) -> String {
    let mut out = String::new();
    let mut rest = spec;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[start..]);
            rest = "";
            break;
        };
        match after[..end].split_once(":-") {
            Some((_, default)) => out.push_str(default),
            None => out.push('X'),
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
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
    let container_port = parts.last().and_then(|p| p.parse::<u16>().ok());
    Publish {
        service: service.to_string(),
        host_ip,
        host_port,
        container_port,
        spec: spec.to_string(),
    }
}

fn scalar(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_string)
        .or_else(|| value.as_u64().map(|n| n.to_string()))
        .or_else(|| value.as_bool().map(|b| b.to_string()))
}

/// Read one entry of a service's `ports:` list, short string or long map form.
pub fn parse_entry(service: &str, entry: &Value) -> Result<Publish, StandError> {
    if let Some(map) = entry.as_mapping() {
        let get = |k: &str| map.get(Value::String(k.to_string())).and_then(scalar);
        return Ok(Publish {
            service: service.to_string(),
            host_ip: get("host_ip"),
            host_port: get("published").and_then(|p| resolve_defaults(&p).parse().ok()),
            container_port: get("target").and_then(|p| p.parse().ok()),
            spec: format!("{entry:?}"),
        });
    }
    match scalar(entry) {
        Some(text) => Ok(parse_short(service, &text)),
        None => Err(StandError::Port {
            service: service.to_string(),
            why: format!("unreadable ports entry {entry:?}"),
        }),
    }
}

fn labels_of(service: &str, svc: &Value) -> Result<BTreeMap<String, String>, StandError> {
    let mut out = BTreeMap::new();
    let Some(raw) = svc.get("labels") else {
        return Ok(out);
    };
    let Some(map) = raw.as_mapping() else {
        return Err(StandError::BadLabel {
            service: service.to_string(),
            key: "labels".to_string(),
            value: "not a mapping".to_string(),
        });
    };
    for (key, value) in map {
        let (Some(key), Some(value)) = (key.as_str(), scalar(value)) else {
            continue;
        };
        if let Some(short) = key.strip_prefix(LABEL_PREFIX) {
            out.insert(short.to_string(), value);
        }
    }
    Ok(out)
}

/// Every service of one compose text (all documents, merge keys applied); `file` names it in a refusal.
pub fn read_compose(text: &str, file: &str) -> Result<Vec<ComposeService>, StandError> {
    let yaml = |e: serde_yaml_ng::Error| StandError::Yaml {
        file: file.to_string(),
        message: e.to_string(),
    };
    let mut out = Vec::new();
    for document in serde_yaml_ng::Deserializer::from_str(text) {
        let mut doc = Value::deserialize(document).map_err(yaml)?;
        doc.apply_merge().map_err(yaml)?;
        let project = doc
            .get("x-stand")
            .and_then(|s| s.get("project"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let Some(services) = doc.get("services").and_then(Value::as_mapping) else {
            continue;
        };
        for (name, svc) in services {
            let name = name.as_str().unwrap_or("?");
            let publishes = match svc.get("ports").and_then(Value::as_sequence) {
                Some(ports) => ports
                    .iter()
                    .map(|e| parse_entry(name, e))
                    .collect::<Result<Vec<_>, _>>()?,
                None => Vec::new(),
            };
            out.push(ComposeService {
                name: name.to_string(),
                container_name: svc
                    .get("container_name")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                profiles: svc
                    .get("profiles")
                    .and_then(Value::as_sequence)
                    .map(|p| p.iter().filter_map(scalar).collect())
                    .unwrap_or_default(),
                labels: labels_of(name, svc)?,
                publishes,
                project: project.clone(),
                file: file.to_string(),
            });
        }
    }
    Ok(out)
}

/// Every service of one compose text; a file that does not parse stops the test that asked.
pub fn read_services(text: &str, label: &str) -> Vec<ComposeService> {
    match read_compose(text, label) {
        Ok(services) => services,
        Err(e) => panic!("{e}"),
    }
}

/// A published endpoint: the host address, the host port and the container port behind it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub host_ip: String,
    pub host_port: u16,
    pub container_port: u16,
}

/// How a live cell probes a service: a TCP connect to a published port, or the container's health.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Probe {
    Tcp(Endpoint),
    Health,
}

/// One labelled compose service: where it runs, what it is for and how it is reached.
#[derive(Debug, Clone)]
pub struct Entry {
    pub service: String,
    pub project: String,
    pub file: String,
    pub container: String,
    pub profile: String,
    pub role: Role,
    pub subject: Subject,
    pub primary: Option<Endpoint>,
    pub port_env: Option<String>,
    pub dsn: Option<String>,
    pub gate: Option<String>,
    pub stacks: Vec<Stack>,
    pub half: Option<String>,
    pub seed_sql: Option<String>,
    pub live: Vec<(String, Probe)>,
}

impl Entry {
    /// The host port of the primary endpoint with the entry's env override applied.
    pub fn host_port(&self) -> Option<u16> {
        let default = self.primary.as_ref()?.host_port;
        let over = self.port_env.as_deref().and_then(|v| std::env::var(v).ok());
        Some(over.and_then(|p| p.parse().ok()).unwrap_or(default))
    }

    fn render(&self, port: Option<u16>) -> Option<String> {
        let primary = self.primary.as_ref()?;
        let addr = format!("{}:{}", primary.host_ip, port?);
        Some(self.dsn.as_ref()?.replace("{addr}", &addr))
    }

    /// The DSN with the env override applied.
    pub fn url(&self) -> Option<String> {
        self.render(self.host_port())
    }

    /// The DSN at the compose default port, the form the JSON view and the drift guards read.
    pub fn default_url(&self) -> Option<String> {
        self.render(self.primary.as_ref().map(|p| p.host_port))
    }

    /// The command that starts this service, for a refusal text.
    pub fn start_hint(&self) -> String {
        let profile = if self.profile.is_empty() {
            String::new()
        } else {
            format!(" --profile {}", self.profile)
        };
        format!(
            "service `{}` in {}: docker compose -p {} -f {}{profile} up -d {}",
            self.service, self.file, self.project, self.file, self.service
        )
    }
}

fn bad(service: &str, key: &str, value: &str) -> StandError {
    StandError::BadLabel {
        service: service.to_string(),
        key: key.to_string(),
        value: value.to_string(),
    }
}

fn subject_of(service: &str, labels: &BTreeMap<String, String>) -> Result<Subject, StandError> {
    let engine = labels.get("engine");
    let destination = labels.get("destination");
    let warehouse = labels.get("warehouse");
    match (engine, destination, warehouse) {
        (Some(e), None, None) => SourceType::ALL
            .into_iter()
            .find(|s| s.label() == e)
            .map(Subject::Engine)
            .ok_or_else(|| bad(service, "engine", e)),
        (None, Some(d), None) => DESTINATIONS
            .into_iter()
            .find(|t| t.label() == d)
            .map(Subject::Destination)
            .ok_or_else(|| bad(service, "destination", d)),
        (None, None, Some(w)) => WarehouseKind::parse(w)
            .map(Subject::Warehouse)
            .ok_or_else(|| bad(service, "warehouse", w)),
        (None, None, None) => Ok(Subject::Infra),
        _ => Err(bad(
            service,
            "engine",
            "more than one of engine, destination, warehouse",
        )),
    }
}

const KEYS: [&str; 11] = [
    "role",
    "engine",
    "destination",
    "warehouse",
    "dsn",
    "port",
    "port_env",
    "gate",
    "stacks",
    "half",
    "seed_sql",
];

fn endpoint_of(service: &ComposeService, container_port: u16) -> Result<Endpoint, StandError> {
    let port_err = |why: String| StandError::Port {
        service: service.name.clone(),
        why,
    };
    let publish = service
        .publishes
        .iter()
        .find(|p| p.container_port == Some(container_port))
        .ok_or_else(|| port_err(format!("publishes no container port {container_port}")))?;
    let host_port = publish.host_port.ok_or_else(|| {
        port_err(format!(
            "`{}` has no host port a default can be read from",
            publish.spec
        ))
    })?;
    Ok(Endpoint {
        host_ip: publish
            .host_ip
            .clone()
            .unwrap_or_else(|| LOOPBACK.to_string()),
        host_port,
        container_port,
    })
}

fn port_label(service: &str, key: &str, value: &str) -> Result<u16, StandError> {
    value.parse().map_err(|_| bad(service, key, value))
}

fn check_dsn(name: &str, subject: Subject, dsn: &str, has_port: bool) -> Result<(), StandError> {
    if !has_port {
        return Err(StandError::Port {
            service: name.to_string(),
            why: "has a dsn and publishes no port".to_string(),
        });
    }
    if let Subject::Engine(engine) = subject
        && SourceType::from_url_scheme(dsn) != Some(engine)
    {
        return Err(StandError::SchemeMismatch {
            service: name.to_string(),
            url: dsn.to_string(),
        });
    }
    let stripped = dsn.replace("{addr}", "");
    if stripped.contains('{') || stripped.contains('}') {
        return Err(bad(name, "dsn", dsn));
    }
    Ok(())
}

fn primary_port(service: &ComposeService) -> Result<Option<u16>, StandError> {
    let name = service.name.as_str();
    if let Some(p) = service.labels.get("port") {
        return port_label(name, "port", p).map(Some);
    }
    match service.publishes.as_slice() {
        [only] => Ok(only.container_port),
        [] => Ok(None),
        _ => Err(StandError::Port {
            service: name.to_string(),
            why: "publishes several ports; the `port` label names the primary".to_string(),
        }),
    }
}

fn entry_of(service: &ComposeService) -> Result<Option<Entry>, StandError> {
    let labels = &service.labels;
    if labels.is_empty() {
        return Ok(None);
    }
    let name = service.name.as_str();
    for key in labels.keys() {
        if !KEYS.contains(&key.as_str()) && !key.starts_with(LIVE_PREFIX) {
            return Err(StandError::UnknownLabel {
                service: name.to_string(),
                key: key.clone(),
            });
        }
    }
    let role_text = labels.get("role").ok_or_else(|| StandError::MissingLabel {
        service: name.to_string(),
        key: "role".to_string(),
    })?;
    let role = Role::parse(role_text).ok_or_else(|| bad(name, "role", role_text))?;
    let subject = subject_of(name, labels)?;
    let project = service
        .project
        .clone()
        .ok_or_else(|| StandError::NoProject {
            file: service.file.clone(),
        })?;
    let primary = primary_port(service)?
        .map(|p| endpoint_of(service, p))
        .transpose()?;
    let dsn = labels.get("dsn").cloned();
    if let Some(dsn) = &dsn {
        check_dsn(name, subject, dsn, primary.is_some())?;
    }
    let stacks = match labels.get("stacks") {
        Some(list) => list
            .split(',')
            .map(|s| Stack::parse(s.trim()).ok_or_else(|| bad(name, "stacks", s)))
            .collect::<Result<Vec<_>, _>>()?,
        None => Vec::new(),
    };
    let mut live = Vec::new();
    for (key, value) in labels {
        let Some(variant) = key.strip_prefix(LIVE_PREFIX) else {
            continue;
        };
        let probe = if value == "health" {
            Probe::Health
        } else {
            Probe::Tcp(endpoint_of(service, port_label(name, key, value)?)?)
        };
        live.push((variant.to_string(), probe));
    }
    Ok(Some(Entry {
        service: name.to_string(),
        project: project.clone(),
        file: service.file.clone(),
        container: service
            .container_name
            .clone()
            .unwrap_or_else(|| format!("{project}-{name}-1")),
        profile: service.profiles.first().cloned().unwrap_or_default(),
        role,
        subject,
        primary,
        port_env: labels.get("port_env").cloned(),
        dsn,
        gate: labels.get("gate").cloned(),
        stacks,
        half: labels.get("half").cloned(),
        seed_sql: labels.get("seed_sql").cloned(),
        live,
    }))
}

/// The stand: every labelled compose service of the given files, keyed by compose service name.
#[derive(Debug, Clone)]
pub struct Stand {
    entries: Vec<Entry>,
}

impl Stand {
    /// Parse `(repo-relative path, text)` compose files; any label that does not parse refuses the whole stand.
    pub fn parse(files: &[(&str, &str)]) -> Result<Stand, StandError> {
        let mut entries: Vec<Entry> = Vec::new();
        for (file, text) in files {
            for service in read_compose(text, file)? {
                if let Some(entry) = entry_of(&service)? {
                    if entries.iter().any(|e| e.service == entry.service) {
                        return Err(StandError::Duplicate {
                            service: entry.service,
                        });
                    }
                    entries.push(entry);
                }
            }
        }
        Ok(Stand { entries })
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// The entry of a compose service.
    pub fn entry(&self, service: &str) -> Result<&Entry, StandError> {
        self.entries
            .iter()
            .find(|e| e.service == service)
            .ok_or_else(|| StandError::NotInStand {
                name: service.to_string(),
            })
    }

    /// The entry and the probe a `LiveService` variant names, by the variant's name.
    pub fn live(&self, variant: &str) -> Result<(&Entry, &Probe), StandError> {
        self.entries
            .iter()
            .flat_map(|e| e.live.iter().map(move |(v, p)| (e, v, p)))
            .find(|(_, v, _)| v.as_str() == variant)
            .map(|(e, _, p)| (e, p))
            .ok_or_else(|| StandError::NotInStand {
                name: variant.to_string(),
            })
    }

    /// The host and port a live cell connects to, with the entry's env override on its primary port; `None` for a health probe.
    pub fn live_addr(&self, variant: &str) -> Result<Option<(String, u16)>, StandError> {
        let (entry, probe) = self.live(variant)?;
        Ok(match probe {
            Probe::Health => None,
            Probe::Tcp(ep) => {
                let on_primary = entry
                    .primary
                    .as_ref()
                    .is_some_and(|p| p.container_port == ep.container_port);
                let port = if on_primary {
                    entry.host_port().unwrap_or(ep.host_port)
                } else {
                    ep.host_port
                };
                Some((ep.host_ip.clone(), port))
            }
        })
    }

    /// The JSON view Python reads: every entry at its compose defaults.
    pub fn view(&self) -> serde_json::Value {
        let entries: serde_json::Map<String, serde_json::Value> = self
            .entries
            .iter()
            .map(|e| {
                let (kind, name) = match e.subject {
                    Subject::Engine(s) => ("engine", s.label()),
                    Subject::Destination(d) => ("destination", d.label()),
                    Subject::Warehouse(w) => ("warehouse", w.label()),
                    Subject::Infra => ("infra", ""),
                };
                (
                    e.service.clone(),
                    serde_json::json!({
                        "project": e.project,
                        "file": e.file,
                        "container": e.container,
                        "profile": e.profile,
                        "role": e.role.label(),
                        "subject": {kind: name},
                        "host_port": e.primary.as_ref().map(|p| p.host_port),
                        "url": e.default_url(),
                        "gate": e.gate,
                        "stacks": e.stacks.iter().map(|s| s.label()).collect::<Vec<_>>(),
                        "half": e.half,
                        "seed_sql": e.seed_sql,
                    }),
                )
            })
            .collect();
        serde_json::json!({ "entries": entries })
    }
}

/// The repo's stand: both compose files, read once.
pub fn stand() -> &'static Stand {
    static STAND: OnceLock<Stand> = OnceLock::new();
    STAND.get_or_init(|| {
        let parsed = Stand::parse(&[
            (
                "docker-compose.yaml",
                include_str!("../../docker-compose.yaml"),
            ),
            (
                "dev/stand/docker-compose.yaml",
                include_str!("../../dev/stand/docker-compose.yaml"),
            ),
        ]);
        match parsed {
            Ok(stand) => stand,
            Err(e) => panic!("the stand's compose labels are refused: {e}"),
        }
    })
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

//! The stand registry (ADR-0043 S1): one reader of the compose files; addresses come from compose variables, meaning from the `x-stand` mapping, joined to the product enums.

use regex::Regex;
use rivet::config::capability::EngineCapabilities as _;
use rivet::config::load::LoadTarget;
use rivet::config::{DestinationType, SourceType};
use serde::Deserialize;
use serde_yaml_ng::Value;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, OnceLock};

#[path = "readiness.rs"]
pub mod readiness;

const LIVE_HEALTH: &str = "health";
const LOOPBACK: &str = "127.0.0.1";

/// An exhaustive enum whose variants carry an `x-stand` word: `ALL`, `label` and `parse`.
macro_rules! labelled_enum {
    ($name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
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
    Role {
        Batch => "batch",
        Cdc => "cdc",
        Router => "shard-router",
        Proxy => "proxy",
        Pooler => "pooler",
        Store => "store",
        Warehouse => "warehouse",
        Validator => "validator",
        State => "state",
        Scratch => "scratch",
        InfraPooler => "infra-pooler",
    }
}

labelled_enum! {
    ReadBack {
        Rows => "rows",
    }
}

labelled_enum! {
    Loader {
        Init => "init",
        Replication => "replication",
        SetupScript => "setup_script",
    }
}

impl Role {
    /// Whether an engine entry of this role holds rows a cell reads, so it names how they arrive.
    pub const fn holds_rows(self) -> bool {
        match self {
            Role::Batch | Role::Cdc | Role::Router => true,
            Role::Proxy
            | Role::Pooler
            | Role::Store
            | Role::Warehouse
            | Role::Validator
            | Role::State
            | Role::Scratch
            | Role::InfraPooler => false,
        }
    }
}

/// How the rows a cell reads arrive on an entry: seed files graded by reading back what the server holds, or none (an entry that holds no rows); `loaded_by` names the loader that is not the container's own first boot, and `script` the repo script a `setup_script` loader runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seed {
    Files {
        files: Vec<String>,
        read_back: ReadBack,
        loaded_by: Loader,
        script: Option<String>,
    },
    NoRows,
}

labelled_enum! {
    Stack {
        Core => "core",
        Lean => "lean",
        Full => "full",
        Replicas => "replicas",
        ReplicaSeeds => "replica-seeds",
        Engines => "engines",
        Offline => "offline",
        Mongo => "mongo",
        CdcScout => "cdc-scout",
        Reader => "reader",
        CdcSoak => "cdc-soak",
        Compat => "compat",
        MysqlStmt => "mysql-stmt",
        SmokePostgres => "smoke-postgres",
        SmokeMysql => "smoke-mysql",
        SmokeMssql => "smoke-mssql",
        SmokeOracle => "smoke-oracle",
        SmokeMongo => "smoke-mongo",
        ObjectStores => "object-stores",
    }
}

labelled_enum! {
    Profile {
        Batch => "batch",
        Cdc => "cdc",
        CdcStandby => "cdc-standby",
        Governor => "governor",
        Legacy => "legacy",
        MysqlStmt => "mysql-stmt",
        Observability => "observability",
        Pool => "pool",
        Replica => "replica",
        Shard => "shard",
        Tz => "tz",
    }
}

labelled_enum! {
    WarehouseKind {
        Bigquery => "bigquery",
        Snowflake => "snowflake",
        Clickhouse => "clickhouse",
        Iceberg => "iceberg",
    }
}

impl WarehouseKind {
    /// The warehouse kind of a load target, one arm per variant.
    pub fn of(target: &LoadTarget) -> WarehouseKind {
        match target {
            LoadTarget::Bigquery { .. } => WarehouseKind::Bigquery,
            LoadTarget::Snowflake { .. } => WarehouseKind::Snowflake,
            LoadTarget::Clickhouse { .. } => WarehouseKind::Clickhouse,
            LoadTarget::Iceberg => WarehouseKind::Iceberg,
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
        WarehouseKind::Iceberg => Coverage::Absent("files at the destination, no service"),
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

/// The kind of subject a role serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectKind {
    Engine,
    Destination,
    Warehouse,
    Infra,
}

impl SubjectKind {
    pub const fn label(self) -> &'static str {
        match self {
            SubjectKind::Engine => "engine",
            SubjectKind::Destination => "destination",
            SubjectKind::Warehouse => "warehouse",
            SubjectKind::Infra => "infra",
        }
    }
}

impl Role {
    /// The one kind of subject this role may serve.
    pub const fn subject_kind(self) -> SubjectKind {
        match self {
            Role::Batch | Role::Cdc | Role::Router | Role::Pooler | Role::State | Role::Scratch => {
                SubjectKind::Engine
            }
            Role::Store => SubjectKind::Destination,
            Role::Warehouse => SubjectKind::Warehouse,
            Role::Proxy | Role::Validator | Role::InfraPooler => SubjectKind::Infra,
        }
    }
}

impl Subject {
    pub const fn kind(self) -> SubjectKind {
        match self {
            Subject::Engine(_) => SubjectKind::Engine,
            Subject::Destination(_) => SubjectKind::Destination,
            Subject::Warehouse(_) => SubjectKind::Warehouse,
            Subject::Infra => SubjectKind::Infra,
        }
    }
}

/// Why a compose string was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplateFault {
    Unterminated,
    BareDollar,
    BadName(String),
    BadOperator(String),
    Nested(String),
    Unset(String),
}

impl fmt::Display for TemplateFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TemplateFault::Unterminated => write!(f, "`${{` without its `}}`"),
            TemplateFault::BareDollar => write!(f, "a `$` that does not open `${{NAME}}`"),
            TemplateFault::BadName(n) => write!(f, "`{n}` is not a variable name"),
            TemplateFault::BadOperator(o) => {
                write!(f, "`{o}` is not `:-` or `-`, the only forms read here")
            }
            TemplateFault::Nested(d) => write!(f, "`{d}` holds a nested variable"),
            TemplateFault::Unset(n) => write!(f, "`{n}` is unset and has no default"),
        }
    }
}

/// A typed refusal of a compose file or an `x-stand` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StandError {
    Yaml {
        file: String,
        message: String,
    },
    NoProject {
        file: String,
    },
    UnknownKey {
        service: String,
        key: String,
    },
    BadValue {
        service: String,
        key: String,
        value: String,
    },
    MissingKey {
        service: String,
        key: String,
    },
    UnknownService {
        file: String,
        service: String,
    },
    RoleSubject {
        service: String,
        role: String,
        subject: String,
    },
    Port {
        service: String,
        why: String,
    },
    Addr {
        service: String,
        count: usize,
    },
    Duplicate {
        service: String,
    },
    DuplicateLive {
        variant: String,
    },
    DuplicateGate {
        gate: String,
        services: (String, String),
    },
    SchemeMismatch {
        service: String,
        url: String,
    },
    Primary {
        service: String,
        why: String,
    },
    Stream {
        service: String,
        why: String,
    },
    Source {
        service: String,
    },
    Seed {
        service: String,
        why: String,
    },
    Template {
        site: String,
        spec: String,
        fault: TemplateFault,
    },
    DotEnv {
        file: String,
        line: usize,
    },
    NotInStand {
        name: String,
    },
    Extends {
        service: String,
    },
    Include {
        file: String,
    },
    NoHealthcheck {
        service: String,
        file: String,
    },
    NoRestart {
        service: String,
        file: String,
    },
}

impl fmt::Display for StandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StandError::Yaml { file, message } => {
                write!(f, "{file}: unreadable compose file: {message}")
            }
            StandError::NoProject { file } => {
                write!(f, "{file}: `x-stand` names no `project`")
            }
            StandError::UnknownKey { service, key } => {
                write!(f, "{service}: unknown `x-stand` key {key}")
            }
            StandError::BadValue {
                service,
                key,
                value,
            } => write!(
                f,
                "{service}: `x-stand` key `{key}` does not parse: {value}"
            ),
            StandError::MissingKey { service, key } => {
                write!(f, "{service}: `x-stand` key `{key}` is required here")
            }
            StandError::UnknownService { file, service } => {
                write!(f, "{file}: `x-stand` names `{service}`, no service here")
            }
            StandError::RoleSubject {
                service,
                role,
                subject,
            } => write!(f, "{service}: role `{role}` does not serve a {subject}"),
            StandError::Port { service, why } => write!(f, "{service}: {why}"),
            StandError::Addr { service, count } => {
                write!(
                    f,
                    "{service}: dsn holds {count} `{{addr}}`, exactly one is required"
                )
            }
            StandError::Duplicate { service } => {
                write!(f, "{service}: two stand entries carry this name")
            }
            StandError::DuplicateLive { variant } => {
                write!(f, "live variant `{variant}` is named by two entries")
            }
            StandError::DuplicateGate { gate, services } => write!(
                f,
                "gate label `{gate}` is carried by {} and {}",
                services.0, services.1
            ),
            StandError::SchemeMismatch { service, url } => {
                write!(f, "{service}: dsn `{url}` is not the subject's URL scheme")
            }
            StandError::Primary { service, why } | StandError::Stream { service, why } => {
                write!(f, "{service}: {why}")
            }
            StandError::Source { service } => {
                write!(f, "{service}: only an engine entry can be a source")
            }
            StandError::Seed { service, why } => write!(f, "{service}: seed: {why}"),
            StandError::NoHealthcheck { service, file } => {
                write!(f, "{file}: service `{service}` has no healthcheck")
            }
            StandError::NoRestart { service, file } => {
                write!(f, "{file}: service `{service}` has no restart policy")
            }
            StandError::Template { site, spec, fault } => {
                write!(f, "{site}: `{spec}`: {fault}")
            }
            StandError::DotEnv { file, line } => {
                write!(f, "{file}: line {line} is not `NAME=value`")
            }
            StandError::NotInStand { name } => write!(f, "`{name}` is not a stand entry"),
            StandError::Extends { service } => write!(
                f,
                "{service}: `extends` is not read by the stand reader, so the service's own keys would miss what it inherits"
            ),
            StandError::Include { file } => write!(
                f,
                "{file}: a top-level `include` is not read by the stand reader, so the services it brings in would be missing"
            ),
        }
    }
}

impl std::error::Error for StandError {}

/// Where a compose variable's value comes from before the default written in the file is used.
pub type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Fallback {
    text: String,
    empty_is_unset: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Piece {
    Text(String),
    Var {
        name: String,
        fallback: Option<Fallback>,
    },
}

/// A compose string read as text and `${NAME}`, `${NAME:-default}` and `${NAME-default}`; every other `$` is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Template {
    pieces: Vec<Piece>,
}

fn is_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn piece_of(body: &str) -> Result<Piece, TemplateFault> {
    let end = body.find(|c: char| !is_name_char(c)).unwrap_or(body.len());
    let (name, op) = body.split_at(end);
    if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
        return Err(TemplateFault::BadName(body.to_string()));
    }
    let fallback = if op.is_empty() {
        None
    } else if let Some(text) = op.strip_prefix(":-") {
        Some(Fallback {
            text: text.to_string(),
            empty_is_unset: true,
        })
    } else if let Some(text) = op.strip_prefix('-') {
        Some(Fallback {
            text: text.to_string(),
            empty_is_unset: false,
        })
    } else {
        return Err(TemplateFault::BadOperator(op.to_string()));
    };
    if let Some(f) = &fallback
        && f.text.contains('$')
    {
        return Err(TemplateFault::Nested(body.to_string()));
    }
    Ok(Piece::Var {
        name: name.to_string(),
        fallback,
    })
}

impl Template {
    /// Read a compose string; a `$` that does not open a plain `${NAME...}` refuses it.
    pub fn parse(spec: &str) -> Result<Template, TemplateFault> {
        let mut pieces = Vec::new();
        let mut rest = spec;
        while let Some(at) = rest.find('$') {
            let (text, from_dollar) = rest.split_at(at);
            if !text.is_empty() {
                pieces.push(Piece::Text(text.to_string()));
            }
            let opened = from_dollar
                .strip_prefix("${")
                .ok_or(TemplateFault::BareDollar)?;
            let (body, tail) = opened.split_once('}').ok_or(TemplateFault::Unterminated)?;
            pieces.push(piece_of(body)?);
            rest = tail;
        }
        if !rest.is_empty() {
            pieces.push(Piece::Text(rest.to_string()));
        }
        Ok(Template { pieces })
    }

    /// The text with each variable taken from `lookup`, then from its default; an unset one with no default refuses.
    pub fn resolve(&self, lookup: Lookup<'_>) -> Result<String, TemplateFault> {
        let mut out = String::new();
        for piece in &self.pieces {
            match piece {
                Piece::Text(t) => out.push_str(t),
                Piece::Var { name, fallback } => {
                    let found = lookup(name);
                    match (found, fallback) {
                        (Some(v), Some(f)) if f.empty_is_unset && v.is_empty() => {
                            out.push_str(&f.text)
                        }
                        (Some(v), _) => out.push_str(&v),
                        (None, Some(f)) => out.push_str(&f.text),
                        (None, None) => return Err(TemplateFault::Unset(name.clone())),
                    }
                }
            }
        }
        Ok(out)
    }

    /// The variable name when the template holds exactly one variable.
    pub fn sole_var(&self) -> Option<&str> {
        let mut vars = self.pieces.iter().filter_map(|p| match p {
            Piece::Var { name, .. } => Some(name.as_str()),
            Piece::Text(_) => None,
        });
        match (vars.next(), vars.next()) {
            (Some(name), None) => Some(name),
            _ => None,
        }
    }
}

/// Read `spec` as a template and resolve it; `site` names the place in a refusal.
fn expand(site: &str, spec: &str, lookup: Lookup<'_>) -> Result<String, StandError> {
    let fault = |fault| StandError::Template {
        site: site.to_string(),
        spec: spec.to_string(),
        fault,
    };
    Template::parse(spec)
        .and_then(|t| t.resolve(lookup))
        .map_err(fault)
}

/// The `NAME=value` lines of a compose `.env` file; `file` names it in a refusal.
pub fn parse_dotenv(file: &str, text: &str) -> Result<BTreeMap<String, String>, StandError> {
    let mut out = BTreeMap::new();
    for (index, raw) in text.lines().enumerate() {
        let line = raw.trim();
        let line = line.strip_prefix("export ").unwrap_or(line).trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name, value)) = line.split_once('=') else {
            continue;
        };
        let name = name.trim();
        if name.is_empty() || !name.chars().all(is_name_char) {
            return Err(StandError::DotEnv {
                file: file.to_string(),
                line: index + 1,
            });
        }
        out.insert(name.to_string(), dotenv_value(value.trim()));
    }
    Ok(out)
}

fn dotenv_value(value: &str) -> String {
    for quote in ['"', '\''] {
        if let Some(inner) = value
            .strip_prefix(quote)
            .and_then(|v| v.strip_suffix(quote))
        {
            return inner.to_string();
        }
    }
    value.split(" #").next().unwrap_or(value).trim().to_string()
}

/// One compose port mapping: the service, the host IP it binds, the host and container ports, the host port's variable and the original spelling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    pub service: String,
    pub host_ip: Option<String>,
    pub host_port: Option<u16>,
    pub host_port_var: Option<String>,
    pub container_port: Option<u16>,
    pub spec: String,
}

/// One compose service: its name, container name, profiles, project and the ports it publishes.
#[derive(Debug, Clone)]
pub struct ComposeService {
    pub name: String,
    pub container_name: Option<String>,
    pub profiles: Vec<String>,
    pub publishes: Vec<Publish>,
    pub project: Option<String>,
    pub file: String,
    /// Every volume the service mounts, in compose order.
    pub mounts: Vec<Mount>,
    /// The healthcheck's test as one text, `None` when the service has none or disables it.
    pub healthcheck: Option<String>,
    /// The whole healthcheck mapping with every alias and merge applied, `None` when the service has none.
    pub healthcheck_spec: Option<Value>,
    /// The service's entrypoint as one text, `None` when it keeps its image's.
    pub entrypoint: Option<String>,
    /// The service's command as one text, `None` when it keeps its image's.
    pub command: Option<String>,
    /// The service's environment as one `NAME=value` text per variable, in compose order.
    pub environment: Vec<String>,
    /// The services it waits for until they report healthy, in compose order.
    pub healthy_after: Vec<String>,
    /// The image repository without its tag or digest, `None` for a service that builds its image.
    pub image: Option<String>,
    /// The `image:` value as written, `None` for a service that builds its image.
    pub image_spec: Option<String>,
    /// The runtime settings the reader records beside the fields above (`restart`, `user`, `mem_limit` and the like), by key.
    pub settings: BTreeMap<String, String>,
    /// The compose keys of the service that no reader line looked at, so nothing here understands them.
    pub unread: Vec<String>,
}

/// A volume: the host path as written and the container path.
#[derive(Debug, Clone, PartialEq)]
pub struct Mount {
    pub source: String,
    pub target: String,
}

impl Mount {
    /// Whether the container path lies at or under an image's init hook (`*-entrypoint-initdb.d`).
    pub fn is_init(&self) -> bool {
        self.target.contains("-entrypoint-initdb.d")
    }
}

impl ComposeService {
    /// The volumes the service mounts at or under its image's init hook, in compose order.
    pub fn init_mounts(&self) -> impl Iterator<Item = &Mount> {
        self.mounts.iter().filter(|m| m.is_init())
    }

    /// The host paths, as written, that the service mounts into its image's init hook.
    pub fn init_seeds(&self) -> Vec<&str> {
        self.init_mounts().map(|m| m.source.as_str()).collect()
    }

    /// The mount the image's init hook runs last: of the files directly under the hook, the one whose name sorts last, or the hook directory itself when it is mounted whole.
    pub fn last_init_mount(&self) -> Option<&Mount> {
        let hook = |path: &str| path.ends_with("-entrypoint-initdb.d");
        self.init_mounts()
            .filter(|m| {
                hook(&m.target)
                    || Path::new(&m.target)
                        .parent()
                        .and_then(Path::to_str)
                        .is_some_and(hook)
            })
            .max_by(|a, b| a.target.cmp(&b.target))
    }
}

/// A compose image string split into repository (registry host and port kept), tag and sha256 digest.
#[derive(Debug, PartialEq)]
pub struct ImageRef {
    pub repo: String,
    pub tag: Option<String>,
    pub digest: Option<String>,
}

/// The image string with every `${VAR:-default}` taken at its default; a variable without a default is an error.
pub fn expand_image_defaults(image: &str) -> Result<String, String> {
    static VAR: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\$\{[A-Za-z_][A-Za-z0-9_]*:-([^}]*)\}").expect("image variable regex")
    });
    let out = VAR.replace_all(image, "$1").into_owned();
    if out.contains('$') {
        return Err(format!(
            "`{image}` has a variable without a default, so no pin can be read from it"
        ));
    }
    Ok(out)
}

/// Parses `repo[:tag][@sha256:<digest>]`; a colon in the registry part of the repository is a port, not a tag.
pub fn parse_image_ref(image: &str) -> Result<ImageRef, String> {
    let (name, digest) = match image.split_once('@') {
        None => (image, None),
        Some((name, d)) => match d.strip_prefix("sha256:") {
            Some(d) => (name, Some(d.to_string())),
            None => return Err(format!("`{image}` has no `@sha256:` digest")),
        },
    };
    let last = name.rsplit('/').next().unwrap_or(name);
    let (repo, tag) = match last.split_once(':') {
        Some((_, t)) => (
            name[..name.len() - t.len() - 1].to_string(),
            Some(t.to_string()),
        ),
        None => (name.to_string(), None),
    };
    if repo.is_empty() {
        return Err(format!("`{image}` names no repository"));
    }
    Ok(ImageRef { repo, tag, digest })
}

fn scalar(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_string)
        .or_else(|| value.as_u64().map(|n| n.to_string()))
        .or_else(|| value.as_bool().map(|b| b.to_string()))
}

/// The parts of a short port spec split on the colons outside `${...}`.
fn split_outside_braces(spec: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (at, c) in spec.char_indices() {
        match c {
            '{' => depth += 1,
            '}' => depth -= usize::from(depth > 0),
            ':' if depth == 0 => {
                parts.push(spec.get(start..at).unwrap_or(""));
                start = at + 1;
            }
            _ => {}
        }
    }
    parts.push(spec.get(start..).unwrap_or(""));
    parts
}

/// Parse a short-syntax mapping `[ip:]host:container[/proto]` with its variables resolved.
pub fn parse_short(service: &str, spec: &str, lookup: Lookup<'_>) -> Result<Publish, StandError> {
    let body = spec.split('/').next().unwrap_or(spec);
    let raw = split_outside_braces(body);
    let mut parts = Vec::with_capacity(raw.len());
    for part in &raw {
        parts.push(expand(service, part, lookup)?);
    }
    let host_at = parts.len().checked_sub(2);
    let host_raw = host_at.and_then(|i| raw.get(i)).copied();
    let host_ip = host_at
        .and_then(|k| parts.get(..k))
        .filter(|ip| !ip.is_empty())
        .map(|ip| ip.join(":"));
    Ok(Publish {
        service: service.to_string(),
        host_ip,
        host_port: host_at
            .and_then(|i| parts.get(i))
            .and_then(|p| p.parse().ok()),
        host_port_var: host_raw
            .and_then(|r| Template::parse(r).ok())
            .and_then(|t| t.sole_var().map(str::to_string)),
        container_port: parts.last().and_then(|p| p.parse().ok()),
        spec: spec.to_string(),
    })
}

/// Read one entry of a service's `ports:` list, short string or long map form.
pub fn parse_entry(
    service: &str,
    entry: &Value,
    lookup: Lookup<'_>,
) -> Result<Publish, StandError> {
    let Some(map) = entry.as_mapping() else {
        return match scalar(entry) {
            Some(text) => parse_short(service, &text, lookup),
            None => Err(StandError::Port {
                service: service.to_string(),
                why: format!("unreadable ports entry {entry:?}"),
            }),
        };
    };
    let get = |k: &str| map.get(Value::String(k.to_string())).and_then(scalar);
    let published = get("published");
    let host_port = match &published {
        Some(spec) => expand(service, spec, lookup)?.parse().ok(),
        None => None,
    };
    Ok(Publish {
        service: service.to_string(),
        host_ip: get("host_ip"),
        host_port,
        host_port_var: published
            .as_deref()
            .and_then(|s| Template::parse(s).ok())
            .and_then(|t| t.sole_var().map(str::to_string)),
        container_port: get("target").and_then(|p| p.parse().ok()),
        spec: format!("{entry:?}"),
    })
}

/// The compose keys that change nothing a seed or a replication reads, recorded as text and never interpreted.
const SETTING_KEYS: [&str; 6] = [
    "hostname",
    "mem_limit",
    "platform",
    "restart",
    "tmpfs",
    "user",
];

/// A service mapping that remembers every key a reader asked for.
struct Svc<'a> {
    value: &'a Value,
    asked: RefCell<BTreeSet<String>>,
}

impl<'a> Svc<'a> {
    fn new(value: &'a Value) -> Svc<'a> {
        Svc {
            value,
            asked: RefCell::new(BTreeSet::new()),
        }
    }

    /// The value of `key`, noting that a reader looked at it.
    fn get(&self, key: &str) -> Option<&'a Value> {
        self.asked.borrow_mut().insert(key.to_string());
        self.value.get(key)
    }

    /// The keys of the mapping no `get` asked for.
    fn unread(&self) -> Vec<String> {
        let asked = self.asked.borrow();
        self.value
            .as_mapping()
            .into_iter()
            .flatten()
            .filter_map(|(k, _)| k.as_str())
            .filter(|k| !asked.contains(*k))
            .map(str::to_string)
            .collect()
    }
}

/// The repository of the service's `image:`, `None` when it builds its image.
fn image_repo(service: &str, svc: &Svc<'_>) -> Result<Option<String>, StandError> {
    let Some(image) = svc.get("image").and_then(scalar) else {
        return Ok(None);
    };
    let bad = |_| StandError::BadValue {
        service: service.to_string(),
        key: "image".to_string(),
        value: image.clone(),
    };
    let parsed = expand_image_defaults(&image)
        .and_then(|e| parse_image_ref(&e))
        .map_err(bad)?;
    Ok(Some(parsed.repo))
}

fn read_service(
    key: &Value,
    svc: &Value,
    file: &str,
    project: Option<String>,
    lookup: Lookup<'_>,
) -> Result<ComposeService, StandError> {
    let name = key.as_str().unwrap_or("?");
    let svc = &Svc::new(svc);
    if svc.get("extends").is_some() {
        return Err(StandError::Extends {
            service: name.to_string(),
        });
    }
    let publishes = match svc.get("ports").and_then(Value::as_sequence) {
        Some(ports) => ports
            .iter()
            .map(|e| parse_entry(name, e, lookup))
            .collect::<Result<Vec<_>, _>>()?,
        None => Vec::new(),
    };
    let mut service = ComposeService {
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
        publishes,
        project,
        file: file.to_string(),
        mounts: mounts(svc),
        entrypoint: svc.get("entrypoint").map(text_of),
        command: svc.get("command").map(text_of),
        environment: environment(svc),
        healthy_after: healthy_after(svc),
        image: image_repo(name, svc)?,
        image_spec: svc.get("image").and_then(scalar),
        healthcheck: health_test(svc.get("healthcheck")),
        healthcheck_spec: svc.get("healthcheck").cloned(),
        settings: SETTING_KEYS
            .iter()
            .filter_map(|k| Some((k.to_string(), text_of(svc.get(k)?))))
            .collect(),
        unread: Vec::new(),
    };
    service.unread = svc.unread();
    Ok(service)
}

/// A service's environment as `NAME=value` texts, from either the mapping or the list form.
fn environment(svc: &Svc<'_>) -> Vec<String> {
    match svc.get("environment") {
        Some(Value::Mapping(vars)) => vars
            .iter()
            .filter_map(|(k, v)| Some(format!("{}={}", k.as_str()?, scalar(v).unwrap_or_default())))
            .collect(),
        Some(Value::Sequence(vars)) => vars.iter().filter_map(scalar).collect(),
        _ => Vec::new(),
    }
}

/// The services a service's `depends_on` waits on with `condition: service_healthy`.
fn healthy_after(svc: &Svc<'_>) -> Vec<String> {
    svc.get("depends_on")
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten()
        .filter(|(_, spec)| {
            spec.get("condition").and_then(Value::as_str) == Some("service_healthy")
        })
        .filter_map(|(name, _)| name.as_str().map(str::to_string))
        .collect()
}

/// A compose command value as one text: a scalar as it is, a list joined by spaces.
fn text_of(value: &Value) -> String {
    value.as_sequence().map_or_else(
        || scalar(value).unwrap_or_default(),
        |parts| {
            parts
                .iter()
                .filter_map(scalar)
                .collect::<Vec<_>>()
                .join(" ")
        },
    )
}

/// The test text of a compose `healthcheck:` block; `disable: true` or a `NONE` test defines none.
fn health_test(block: Option<&Value>) -> Option<String> {
    let block = block?;
    if block.get("disable").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    let text = text_of(block.get("test")?);
    (text != "NONE").then_some(text)
}

/// A service's volumes.
fn mounts(svc: &Svc<'_>) -> Vec<Mount> {
    let Some(volumes) = svc.get("volumes").and_then(Value::as_sequence) else {
        return Vec::new();
    };
    volumes
        .iter()
        .filter_map(|v| match v.as_mapping() {
            Some(map) => {
                let get = |k: &str| map.get(Value::String(k.to_string())).and_then(scalar);
                Some((get("source")?, get("target")?))
            }
            None => {
                let spec = scalar(v)?;
                let mut parts = spec.split(':');
                Some((parts.next()?.to_string(), parts.next()?.to_string()))
            }
        })
        .map(|(source, target)| Mount { source, target })
        .collect()
}

/// A compose file read: its services and its `x-stand` block, if it has one.
pub struct ComposeFile {
    pub services: Vec<ComposeService>,
    stand: Option<Value>,
}

/// Every service of one compose text (all documents, merge keys applied) with its variables resolved through `lookup`.
pub fn read_file(text: &str, file: &str, lookup: Lookup<'_>) -> Result<ComposeFile, StandError> {
    let yaml = |e: serde_yaml_ng::Error| StandError::Yaml {
        file: file.to_string(),
        message: e.to_string(),
    };
    let mut services = Vec::new();
    let mut stand: Option<Value> = None;
    for document in serde_yaml_ng::Deserializer::from_str(text) {
        let mut doc = Value::deserialize(document).map_err(yaml)?;
        doc.apply_merge().map_err(yaml)?;
        if doc.get("include").is_some() {
            return Err(StandError::Include {
                file: file.to_string(),
            });
        }
        let block = doc.get("x-stand").cloned();
        let project = block
            .as_ref()
            .and_then(|b| b.get("project"))
            .and_then(Value::as_str)
            .map(str::to_string);
        if let Some(block) = block
            && stand.replace(block).is_some()
        {
            return Err(StandError::Duplicate {
                service: "x-stand".to_string(),
            });
        }
        let Some(map) = doc.get("services").and_then(Value::as_mapping) else {
            continue;
        };
        for (key, svc) in map {
            services.push(read_service(key, svc, file, project.clone(), lookup)?);
        }
    }
    Ok(ComposeFile { services, stand })
}

/// Every service of one compose text with each variable at its default; a refused file is an error.
pub fn read_compose(text: &str, file: &str) -> Result<Vec<ComposeService>, StandError> {
    read_file(text, file, &|_| None).map(|f| f.services)
}

/// Every service of one compose text; a file that does not parse stops the test that asked.
pub fn read_services(text: &str, label: &str) -> Vec<ComposeService> {
    match read_compose(text, label) {
        Ok(services) => services,
        Err(e) => panic!("{e}"),
    }
}

/// A published endpoint: the host address, the host port, the variable that sets it and the container port behind it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub host_ip: String,
    pub host_port: u16,
    pub host_port_var: Option<String>,
    pub container_port: u16,
}

/// How a live cell probes a service: a TCP connect to a published port, or the container's health.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Probe {
    Tcp(Endpoint),
    Health,
}

/// One stand service: where it runs, what it is for and how it is reached.
#[derive(Debug, Clone)]
pub struct Entry {
    pub service: String,
    pub project: String,
    pub file: String,
    pub container: String,
    pub profile: String,
    pub role: Role,
    pub subject: Subject,
    pub primary_source: bool,
    /// The cdc source of its engine a stream cell reads.
    pub stream_source: bool,
    /// The server the harness creates test objects on (the sweep and the live cells read it).
    pub source: bool,
    pub primary: Option<Endpoint>,
    pub port_env: Option<String>,
    /// The variable that names a server run beside the stand in place of this entry.
    pub url_env: Option<String>,
    pub dsn: Option<String>,
    pub gate: Option<String>,
    pub stacks: Vec<Stack>,
    pub half: Option<String>,
    pub seed_sql: Option<String>,
    pub seed: Seed,
    pub live: Vec<(String, Probe)>,
    /// The services this proxy stands in front of, each with the endpoint its traffic enters by.
    pub fronts: Vec<(String, Endpoint)>,
    pub image: Option<String>,
}

impl Entry {
    /// The host port of the primary endpoint with a set `port_env` from `process` applied; one that is not a port is refused.
    pub fn port_at(&self, process: Lookup<'_>) -> Result<Option<u16>, StandError> {
        let Some(primary) = self.primary.as_ref() else {
            return Ok(None);
        };
        let Some((var, text)) = self
            .port_env
            .as_deref()
            .and_then(|v| process(v).filter(|t| !t.is_empty()).map(|t| (v, t)))
        else {
            return Ok(Some(primary.host_port));
        };
        text.parse()
            .map(Some)
            .map_err(|_not_a_port| bad(&self.service, var, &text))
    }

    /// The host port of the primary endpoint with the process's `port_env` override applied; a refused override stops the test.
    pub fn host_port(&self) -> Option<u16> {
        match self.port_at(&|v| std::env::var(v).ok()) {
            Ok(port) => port,
            Err(e) => panic!("{e}"),
        }
    }

    fn render(&self, port: Option<u16>) -> Option<String> {
        let primary = self.primary.as_ref()?;
        let addr = format!("{}:{}", primary.host_ip, port?);
        Some(self.dsn.as_ref()?.replace("{addr}", &addr))
    }

    /// The DSN a set `url_env` from `process` names.
    fn url_over(&self, process: Lookup<'_>) -> Option<String> {
        process(self.url_env.as_deref()?).filter(|url| !url.is_empty())
    }

    /// The host and port a cell reaches the primary endpoint at with a set `url_env`, else `port_env`, from `process` applied; an override that names no host and port is refused.
    pub fn published_with(&self, process: Lookup<'_>) -> Result<Option<(String, u16)>, StandError> {
        let Some(url) = self.url_over(process) else {
            let port = self.port_at(process)?;
            return Ok(self
                .primary
                .as_ref()
                .and_then(|p| Some((p.host_ip.clone(), port?))));
        };
        let rest = url.split_once("://").map_or(url.as_str(), |(_, r)| r);
        let addr = rest.split(['/', '?']).next().unwrap_or(rest);
        addr.rsplit_once(':')
            .and_then(|(host, port)| Some((host.to_string(), port.parse().ok()?)))
            .map(Some)
            .ok_or_else(|| bad(&self.service, self.url_env.as_deref().unwrap_or(""), &url))
    }

    /// The DSN with a set `url_env`, else `port_env`, from `process` applied.
    pub fn url_with(&self, process: Lookup<'_>) -> Result<Option<String>, StandError> {
        match self.url_over(process) {
            Some(url) => Ok(Some(url)),
            None => Ok(self.render(self.port_at(process)?)),
        }
    }

    /// The DSN with the process's `url_env` or `port_env` override applied; a refused override stops the test.
    pub fn url(&self) -> Option<String> {
        match self.url_with(&|v| std::env::var(v).ok()) {
            Ok(url) => url,
            Err(e) => panic!("{e}"),
        }
    }

    /// The DSN at the port compose resolves, the form the JSON view and the drift guards read.
    pub fn compose_url(&self) -> Option<String> {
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

const ENTRY_KEYS: [&str; 18] = [
    "role",
    "primary",
    "stream",
    "source",
    "engine",
    "destination",
    "warehouse",
    "dsn",
    "port",
    "port_env",
    "url_env",
    "gate",
    "stacks",
    "half",
    "seed_sql",
    "seed",
    "live",
    "fronts",
];
const SEED_SUFFIXES: [&str; 3] = [".sql", ".js", "/"];

fn bad(service: &str, key: &str, value: &dyn fmt::Debug) -> StandError {
    StandError::BadValue {
        service: service.to_string(),
        key: key.to_string(),
        value: format!("{value:?}"),
    }
}

fn missing(service: &str, key: &str) -> StandError {
    StandError::MissingKey {
        service: service.to_string(),
        key: key.to_string(),
    }
}

fn is_token(text: &str) -> bool {
    !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

fn is_env_name(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_uppercase() || c == '_')
        && text
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

fn is_variant(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_uppercase())
        && text.chars().all(|c| c.is_ascii_alphanumeric())
}

fn port_of(service: &str, key: &str, value: &Value) -> Result<u16, StandError> {
    value
        .as_u64()
        .and_then(|n| u16::try_from(n).ok())
        .filter(|p| *p != 0)
        .ok_or_else(|| bad(service, key, value))
}

/// The keys of one `x-stand` entry, every key checked against the known set.
struct Fields<'a> {
    service: &'a str,
    map: BTreeMap<&'a str, &'a Value>,
}

impl<'a> Fields<'a> {
    fn new(service: &'a str, value: &'a Value) -> Result<Fields<'a>, StandError> {
        let Some(map) = value.as_mapping() else {
            return Err(bad(service, "(entry)", value));
        };
        let mut out = BTreeMap::new();
        for (key, val) in map {
            match key.as_str() {
                Some(k) if ENTRY_KEYS.contains(&k) => {
                    out.insert(k, val);
                }
                _ => {
                    return Err(StandError::UnknownKey {
                        service: service.to_string(),
                        key: format!("{key:?}"),
                    });
                }
            }
        }
        Ok(Fields { service, map: out })
    }

    fn get(&self, key: &str) -> Option<&'a Value> {
        self.map.get(key).copied()
    }

    fn text(&self, key: &str) -> Result<Option<&'a str>, StandError> {
        match self.get(key) {
            None => Ok(None),
            Some(v) => v
                .as_str()
                .filter(|s| !s.is_empty())
                .map(Some)
                .ok_or_else(|| bad(self.service, key, v)),
        }
    }

    fn word(&self, key: &str, valid: fn(&str) -> bool) -> Result<Option<&'a str>, StandError> {
        match self.text(key)? {
            Some(s) if !valid(s) => Err(bad(self.service, key, &s)),
            other => Ok(other),
        }
    }

    fn port(&self, key: &str) -> Result<Option<u16>, StandError> {
        self.get(key)
            .map(|v| port_of(self.service, key, v))
            .transpose()
    }

    fn flag(&self, key: &str) -> Result<bool, StandError> {
        match self.get(key) {
            None => Ok(false),
            Some(Value::Bool(true)) => Ok(true),
            Some(v) => Err(bad(self.service, key, v)),
        }
    }
}

fn subject_of(f: &Fields<'_>) -> Result<Subject, StandError> {
    let name = f.service;
    match (
        f.text("engine")?,
        f.text("destination")?,
        f.text("warehouse")?,
    ) {
        (Some(e), None, None) => SourceType::ALL
            .into_iter()
            .find(|s| s.label() == e)
            .map(Subject::Engine)
            .ok_or_else(|| bad(name, "engine", &e)),
        (None, Some(d), None) => DESTINATIONS
            .into_iter()
            .find(|t| t.label() == d)
            .map(Subject::Destination)
            .ok_or_else(|| bad(name, "destination", &d)),
        (None, None, Some(w)) => WarehouseKind::parse(w)
            .map(Subject::Warehouse)
            .ok_or_else(|| bad(name, "warehouse", &w)),
        (None, None, None) => Ok(Subject::Infra),
        _ => Err(bad(
            name,
            "engine",
            &"more than one of engine, destination, warehouse",
        )),
    }
}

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
        host_port_var: publish.host_port_var.clone(),
        container_port,
    })
}

fn primary_endpoint(
    service: &ComposeService,
    f: &Fields<'_>,
) -> Result<Option<Endpoint>, StandError> {
    let container = match (f.port("port")?, service.publishes.as_slice()) {
        (Some(p), _) => Some(p),
        (None, [only]) => only.container_port,
        (None, []) => None,
        (None, _) => {
            return Err(StandError::Port {
                service: service.name.clone(),
                why: "publishes several ports; the `port` key names the primary".to_string(),
            });
        }
    };
    container.map(|p| endpoint_of(service, p)).transpose()
}

fn dsn_of(
    f: &Fields<'_>,
    subject: Subject,
    has_port: bool,
    lookup: Lookup<'_>,
) -> Result<Option<String>, StandError> {
    let name = f.service;
    let Some(template) = f.text("dsn")? else {
        return Ok(None);
    };
    let dsn = expand(name, template, lookup)?;
    if !has_port {
        return Err(StandError::Port {
            service: name.to_string(),
            why: "has a dsn and publishes no port".to_string(),
        });
    }
    let count = dsn.matches("{addr}").count();
    if count != 1 {
        return Err(StandError::Addr {
            service: name.to_string(),
            count,
        });
    }
    let scheme_ok = match subject {
        Subject::Engine(engine) => SourceType::from_url_scheme(&dsn) == Some(engine),
        Subject::Destination(_) | Subject::Warehouse(_) => dsn.starts_with("http://"),
        Subject::Infra => false,
    };
    if !scheme_ok {
        return Err(StandError::SchemeMismatch {
            service: name.to_string(),
            url: dsn,
        });
    }
    if dsn.replace("{addr}", "").contains(['{', '}']) {
        return Err(bad(name, "dsn", &dsn));
    }
    Ok(Some(dsn))
}

fn stacks_of(f: &Fields<'_>) -> Result<Vec<Stack>, StandError> {
    let Some(value) = f.get("stacks") else {
        return Ok(Vec::new());
    };
    let items = value
        .as_sequence()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| bad(f.service, "stacks", value))?;
    let mut out: Vec<Stack> = Vec::new();
    for item in items {
        let stack = item
            .as_str()
            .and_then(Stack::parse)
            .filter(|s| !out.contains(s))
            .ok_or_else(|| bad(f.service, "stacks", item))?;
        out.push(stack);
    }
    Ok(out)
}

fn seed_err(service: &str, why: &str) -> StandError {
    StandError::Seed {
        service: service.to_string(),
        why: why.to_string(),
    }
}

fn is_seed_path(path: &str) -> bool {
    !path.starts_with('/')
        && !path.split('/').any(|p| p == ".." || p == ".")
        && SEED_SUFFIXES.iter().any(|s| path.ends_with(s))
}

fn is_script_path(path: &str) -> bool {
    !path.starts_with('/')
        && !path.split('/').any(|p| p == ".." || p == ".")
        && path.ends_with(".sh")
}

fn seed_files(service: &str, value: &Value) -> Result<Vec<String>, StandError> {
    let items = value
        .as_sequence()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| seed_err(service, "`files` is a non-empty list of seed paths"))?;
    let mut out: Vec<String> = Vec::new();
    for item in items {
        let path = item
            .as_str()
            .filter(|p| is_seed_path(p) && !out.iter().any(|o| o == p))
            .ok_or_else(|| bad(service, "seed.files", item))?;
        out.push(path.to_string());
    }
    Ok(out)
}

fn seed_of(f: &Fields<'_>, role: Role, subject: Subject) -> Result<Seed, StandError> {
    let name = f.service;
    let holds_rows = role.holds_rows() && matches!(subject, Subject::Engine(_));
    let Some(value) = f.get("seed") else {
        return if holds_rows {
            Err(seed_err(
                name,
                "an engine entry that holds rows names its seed files and read-back",
            ))
        } else {
            Ok(Seed::NoRows)
        };
    };
    if !holds_rows {
        return Err(seed_err(name, "an entry that holds no rows names no seed"));
    }
    let map = value.as_mapping().ok_or_else(|| bad(name, "seed", value))?;
    for key in map.keys() {
        if !matches!(
            key.as_str(),
            Some("files" | "read_back" | "loaded_by" | "script")
        ) {
            return Err(StandError::UnknownKey {
                service: name.to_string(),
                key: format!("seed.{key:?}"),
            });
        }
    }
    let files = map
        .get("files")
        .ok_or_else(|| seed_err(name, "names no seed `files`"))
        .and_then(|v| seed_files(name, v))?;
    let read_back = map.get("read_back").ok_or_else(|| {
        seed_err(
            name,
            "names no `read_back`, so the loader's exit would be its only grade",
        )
    })?;
    let read_back = read_back
        .as_str()
        .and_then(ReadBack::parse)
        .ok_or_else(|| bad(name, "seed.read_back", read_back))?;
    let loaded_by = match map.get("loaded_by") {
        None => Loader::Init,
        Some(v) => v
            .as_str()
            .and_then(Loader::parse)
            .ok_or_else(|| bad(name, "seed.loaded_by", v))?,
    };
    let script = map
        .get("script")
        .map(|v| {
            v.as_str()
                .filter(|p| is_script_path(p))
                .map(str::to_string)
                .ok_or_else(|| bad(name, "seed.script", v))
        })
        .transpose()?;
    match (loaded_by, &script) {
        (Loader::SetupScript, None) => {
            return Err(seed_err(
                name,
                "`loaded_by: setup_script` names its `script`",
            ));
        }
        (Loader::Init | Loader::Replication, Some(_)) => {
            return Err(seed_err(
                name,
                "only `loaded_by: setup_script` names a `script`",
            ));
        }
        _ => {}
    }
    Ok(Seed::Files {
        files,
        read_back,
        loaded_by,
        script,
    })
}

fn live_of(service: &ComposeService, f: &Fields<'_>) -> Result<Vec<(String, Probe)>, StandError> {
    let name = service.name.as_str();
    let Some(value) = f.get("live") else {
        return Ok(Vec::new());
    };
    let map = value.as_mapping().ok_or_else(|| bad(name, "live", value))?;
    let mut out = Vec::new();
    for (key, probe) in map {
        let variant = key
            .as_str()
            .filter(|v| is_variant(v))
            .ok_or_else(|| bad(name, "live", key))?;
        let probe = if probe.as_str() == Some(LIVE_HEALTH) {
            Probe::Health
        } else {
            Probe::Tcp(endpoint_of(service, port_of(name, variant, probe)?)?)
        };
        out.push((variant.to_string(), probe));
    }
    Ok(out)
}

/// The `fronts` map of a proxy: each service it forwards to and the container port it listens on for it.
fn fronts_of(
    service: &ComposeService,
    f: &Fields<'_>,
    role: Role,
) -> Result<Vec<(String, Endpoint)>, StandError> {
    let name = service.name.as_str();
    let Some(value) = f.get("fronts") else {
        return Ok(Vec::new());
    };
    let map = value
        .as_mapping()
        .filter(|_| role == Role::Proxy)
        .ok_or_else(|| bad(name, "fronts", value))?;
    map.iter()
        .map(|(key, port)| {
            let behind = key
                .as_str()
                .filter(|k| is_token(k))
                .ok_or_else(|| bad(name, "fronts", key))?;
            let endpoint = endpoint_of(service, port_of(name, "fronts", port)?)?;
            Ok((behind.to_string(), endpoint))
        })
        .collect()
}

fn entry_of(
    service: &ComposeService,
    project: &str,
    value: &Value,
    lookup: Lookup<'_>,
) -> Result<Entry, StandError> {
    let name = service.name.as_str();
    let f = Fields::new(name, value)?;
    let role_text = f.text("role")?.ok_or_else(|| missing(name, "role"))?;
    let role = Role::parse(role_text).ok_or_else(|| bad(name, "role", &role_text))?;
    let subject = subject_of(&f)?;
    if role.subject_kind() != subject.kind() {
        return Err(StandError::RoleSubject {
            service: name.to_string(),
            role: role.label().to_string(),
            subject: subject.kind().label().to_string(),
        });
    }
    let primary_source = f.flag("primary")?;
    if primary_source && (role != Role::Batch || !matches!(subject, Subject::Engine(_))) {
        return Err(StandError::Primary {
            service: name.to_string(),
            why: "only a batch engine entry can be the primary source".to_string(),
        });
    }
    let stream_source = f.flag("stream")?;
    if stream_source
        && (role != Role::Cdc || !matches!(subject, Subject::Engine(_)) || !f.flag("source")?)
    {
        return Err(StandError::Stream {
            service: name.to_string(),
            why: "only a cdc engine entry marked `source: true` can be the stream source"
                .to_string(),
        });
    }
    let source = f.flag("source")?;
    if source && !matches!(subject, Subject::Engine(_)) {
        return Err(StandError::Source {
            service: name.to_string(),
        });
    }
    if let Some(unknown) = service
        .profiles
        .iter()
        .find(|p| Profile::parse(p).is_none())
    {
        return Err(bad(name, "profiles", unknown));
    }
    let primary = primary_endpoint(service, &f)?;
    let dsn = dsn_of(&f, subject, primary.is_some(), lookup)?;
    Ok(Entry {
        service: name.to_string(),
        project: project.to_string(),
        file: service.file.clone(),
        container: service
            .container_name
            .clone()
            .unwrap_or_else(|| format!("{project}-{name}-1")),
        profile: service.profiles.first().cloned().unwrap_or_default(),
        role,
        subject,
        primary_source,
        stream_source,
        source,
        primary,
        port_env: f.word("port_env", is_env_name)?.map(str::to_string),
        url_env: match (f.word("url_env", is_env_name)?, &dsn) {
            (Some(var), None) => return Err(bad(name, "url_env", &var)),
            (var, _) => var.map(str::to_string),
        },
        dsn,
        gate: f.word("gate", is_token)?.map(str::to_string),
        stacks: stacks_of(&f)?,
        half: f.word("half", is_token)?.map(str::to_string),
        seed_sql: f.text("seed_sql")?.map(str::to_string),
        seed: seed_of(&f, role, subject)?,
        live: live_of(service, &f)?,
        fronts: fronts_of(service, &f, role)?,
        image: service
            .image_spec
            .as_deref()
            .map(|spec| expand(&format!("{name}.image"), spec, lookup))
            .transpose()?,
    })
}

/// The entries of one compose file's `x-stand` block; every key names a service of the file.
fn entries_of(
    file: &str,
    compose: &ComposeFile,
    lookup: Lookup<'_>,
) -> Result<Vec<Entry>, StandError> {
    let Some(block) = &compose.stand else {
        return Ok(Vec::new());
    };
    let top = |key: &str| StandError::UnknownKey {
        service: "x-stand".to_string(),
        key: key.to_string(),
    };
    let Some(map) = block.as_mapping() else {
        return Err(bad("x-stand", "(block)", block));
    };
    for key in map.keys() {
        match key.as_str() {
            Some("project" | "services") => {}
            other => return Err(top(other.unwrap_or("(non-string)"))),
        }
    }
    let project = block
        .get("project")
        .and_then(Value::as_str)
        .filter(|p| is_token(p))
        .ok_or_else(|| StandError::NoProject {
            file: file.to_string(),
        })?;
    let services = block
        .get("services")
        .ok_or_else(|| missing("x-stand", "services"))?
        .as_mapping()
        .ok_or_else(|| bad("x-stand", "services", block))?;
    let mut out = Vec::new();
    for (key, value) in services {
        let name = key
            .as_str()
            .ok_or_else(|| bad("x-stand", "services", key))?;
        let service = compose
            .services
            .iter()
            .find(|s| s.name == name)
            .ok_or_else(|| StandError::UnknownService {
                file: file.to_string(),
                service: name.to_string(),
            })?;
        out.push(entry_of(service, project, value, lookup)?);
    }
    Ok(out)
}

/// One compose file of the stand: its repo path, its text and the text of the `.env` beside it.
#[derive(Debug, Clone, Copy)]
pub struct Source<'a> {
    pub file: &'a str,
    pub text: &'a str,
    pub dotenv: &'a str,
}

/// Refuses a service of a stand file that has no healthcheck or no restart policy.
fn check_containers(file: &str, compose: &ComposeFile) -> Result<(), StandError> {
    for service in &compose.services {
        let refuse =
            |make: fn(String, String) -> StandError| make(service.name.clone(), file.to_string());
        if service.healthcheck.is_none() {
            return Err(refuse(|service, file| StandError::NoHealthcheck {
                service,
                file,
            }));
        }
        if matches!(
            service.settings.get("restart").map(String::as_str),
            None | Some("no" | "false")
        ) {
            return Err(refuse(|service, file| StandError::NoRestart {
                service,
                file,
            }));
        }
    }
    Ok(())
}

fn check_entries(entries: &[Entry]) -> Result<(), StandError> {
    for (at, entry) in entries.iter().enumerate() {
        let before = entries.get(..at).unwrap_or(&[]);
        if before.iter().any(|e| e.service == entry.service) {
            return Err(StandError::Duplicate {
                service: entry.service.clone(),
            });
        }
        for (variant, _) in &entry.live {
            if before
                .iter()
                .any(|e| e.live.iter().any(|(v, _)| v == variant))
            {
                return Err(StandError::DuplicateLive {
                    variant: variant.clone(),
                });
            }
        }
        for (behind, _) in &entry.fronts {
            if !entries
                .iter()
                .any(|e| &e.service == behind && e.primary.is_some())
            {
                return Err(StandError::UnknownService {
                    file: entry.file.clone(),
                    service: behind.clone(),
                });
            }
        }
        if let Some(gate) = &entry.gate
            && let Some(first) = before.iter().find(|e| e.gate.as_ref() == Some(gate))
        {
            return Err(StandError::DuplicateGate {
                gate: gate.clone(),
                services: (first.service.clone(), entry.service.clone()),
            });
        }
        if entry.primary_source
            && before
                .iter()
                .any(|e| e.primary_source && e.subject == entry.subject)
        {
            return Err(StandError::Primary {
                service: entry.service.clone(),
                why: "a second primary source for the same engine".to_string(),
            });
        }
        if entry.stream_source
            && before
                .iter()
                .any(|e| e.stream_source && e.subject == entry.subject)
        {
            return Err(StandError::Stream {
                service: entry.service.clone(),
                why: "a second stream source for the same engine".to_string(),
            });
        }
    }
    Ok(())
}

/// The stand: every `x-stand` service of the given files, keyed by compose service name.
#[derive(Debug, Clone)]
pub struct Stand {
    entries: Vec<Entry>,
}

impl Stand {
    /// Parse `(repo-relative path, text)` compose files with every variable at its default.
    pub fn parse(files: &[(&str, &str)]) -> Result<Stand, StandError> {
        let sources: Vec<Source<'_>> = files
            .iter()
            .map(|(file, text)| Source {
                file,
                text,
                dotenv: "",
            })
            .collect();
        Stand::parse_with(&sources, &|_| None)
    }

    /// Parse compose files with each variable taken from `process`, then the file's `.env`, then its default; anything refused refuses the whole stand.
    pub fn parse_with(sources: &[Source<'_>], process: Lookup<'_>) -> Result<Stand, StandError> {
        let mut entries: Vec<Entry> = Vec::new();
        for source in sources {
            let dotenv = parse_dotenv(source.file, source.dotenv)?;
            let lookup = |name: &str| process(name).or_else(|| dotenv.get(name).cloned());
            let compose = read_file(source.text, source.file, &lookup)?;
            if compose.stand.is_some() {
                check_containers(source.file, &compose)?;
            }
            entries.extend(entries_of(source.file, &compose, &lookup)?);
        }
        check_entries(&entries)?;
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

    /// The entry marked as the primary batch source of an engine.
    pub fn primary_source(&self, engine: SourceType) -> Result<&Entry, StandError> {
        self.entries
            .iter()
            .find(|e| e.primary_source && e.subject == Subject::Engine(engine))
            .ok_or_else(|| StandError::NotInStand {
                name: format!("primary source of {}", engine.label()),
            })
    }

    /// The entry a stream cell of an engine reads: its cdc source, the marked one where it holds several, its primary source where it holds none.
    pub fn stream_source(&self, engine: SourceType) -> Result<&Entry, StandError> {
        let cdc: Vec<&Entry> = self
            .entries
            .iter()
            .filter(|e| e.source && e.role == Role::Cdc && e.subject == Subject::Engine(engine))
            .collect();
        match cdc.as_slice() {
            [] => self.primary_source(engine),
            [only] => Ok(only),
            several => several
                .iter()
                .copied()
                .find(|e| e.stream_source)
                .ok_or_else(|| StandError::NotInStand {
                    name: format!("stream source of {}", engine.label()),
                }),
        }
    }

    /// Every proxied service as (the host port of its front, its own host port).
    pub fn fronted_ports(&self) -> Vec<(u16, u16)> {
        self.entries
            .iter()
            .flat_map(|e| &e.fronts)
            .filter_map(|(behind, front)| {
                let own = self.entry(behind).ok()?.host_port()?;
                Some((front.host_port, own))
            })
            .collect()
    }

    /// The JSON view Python reads: every entry at the ports and credentials this stand resolved.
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
                let endpoint = e.primary.as_ref();
                let seed = match &e.seed {
                    Seed::Files {
                        files,
                        read_back,
                        loaded_by,
                        script,
                    } => {
                        serde_json::json!({"files": files, "read_back": read_back.label(), "loaded_by": loaded_by.label(), "script": script})
                    }
                    Seed::NoRows => serde_json::Value::Null,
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
                        "primary_source": e.primary_source,
                        "stream_source": e.stream_source,
                        "source": e.source,
                        "host_port": endpoint.map(|p| p.host_port),
                        "host_port_var": endpoint.and_then(|p| p.host_port_var.clone()),
                        "port_env": e.port_env,
                        "url": e.compose_url(),
                        "gate": e.gate,
                        "stacks": e.stacks.iter().map(|s| s.label()).collect::<Vec<_>>(),
                        "half": e.half,
                        "seed_sql": e.seed_sql,
                        "seed": seed,
                        "live": e.live.iter().map(|(v, _)| v.clone()).collect::<Vec<_>>(),
                        "version": e.version().map(|v| v.to_string()),
                    }),
                )
            })
            .collect();
        serde_json::json!({ "entries": entries })
    }
}

/// The text of the `.env` beside a compose file, empty when there is none.
fn dotenv_beside(file: &str) -> String {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(file)
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_default();
    std::fs::read_to_string(dir.join(".env")).unwrap_or_default()
}

/// The repo's stand: both compose files read once, variables from the process environment, the `.env` beside each file, then the file's defaults.
pub fn stand() -> &'static Stand {
    static STAND: OnceLock<Stand> = OnceLock::new();
    STAND.get_or_init(|| {
        let root = dotenv_beside("docker-compose.yaml");
        let dev = dotenv_beside("dev/stand/docker-compose.yaml");
        let sources = [
            Source {
                file: "docker-compose.yaml",
                text: include_str!("../../docker-compose.yaml"),
                dotenv: &root,
            },
            Source {
                file: "dev/stand/docker-compose.yaml",
                text: include_str!("../../dev/stand/docker-compose.yaml"),
                dotenv: &dev,
            },
        ];
        match Stand::parse_with(&sources, &|name| std::env::var(name).ok()) {
            Ok(stand) => stand,
            Err(e) => panic!("the stand registry is refused: {e}"),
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

/// Every path `git ls-files` lists under `root`: the one file census the offline guards read.
pub fn tracked_paths(root: &Path) -> Vec<String> {
    let out = std::process::Command::new("git")
        .args(["ls-files", "-z"])
        .current_dir(root)
        .output()
        .expect("git is a prerequisite of this repo's offline guards");
    assert!(out.status.success(), "git ls-files failed");
    String::from_utf8_lossy(&out.stdout)
        .split('\0')
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
        .collect()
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

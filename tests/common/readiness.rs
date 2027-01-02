//! One readiness answer per stand entry (ADR-0043 S1): the container is healthy or the port accepts, and the server on the port is the entry's own.

use super::{Entry, Role, Subject};
use rivet::config::SourceType;
use std::fmt;
use std::io::Read;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

const CONNECT: Duration = Duration::from_millis(500);
const ANSWER: Duration = Duration::from_secs(3);
const MYSQL_HANDSHAKE_V10: u8 = 10;
const MYSQL_ERR: u8 = 0xff;
const SHOWN: usize = 80;
const LISTING: &str = "{{.Names}}\t{{.Ports}}\t{{.Label \"com.docker.compose.service\"}}";

/// A server version as dotted numbers: `16.14`, `8.0.46`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version(Vec<u64>);

impl Version {
    /// The dotted version at the start of `text`; one number alone names a release train, not a version.
    pub fn leading(text: &str) -> Option<Version> {
        let run: String = text
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == '.')
            .collect();
        let parts: Option<Vec<u64>> = run
            .trim_end_matches('.')
            .split('.')
            .map(|p| p.parse().ok())
            .collect();
        parts.filter(|p| p.len() > 1).map(Version)
    }

    /// The version an image reference's tag carries: `postgres:16.14@sha256:..` is `16.14`.
    pub fn of_image(image: &str) -> Option<Version> {
        let reference = image.split('@').next().unwrap_or_default();
        let (_, tag) = reference.rsplit_once(':')?;
        if tag.contains('/') {
            return None;
        }
        Version::leading(tag)
    }

    /// Whether `text` names this version or a release under it: `16.14` is named by `PostgreSQL 16.14 (Debian ..)`.
    pub fn named_in(&self, text: &str) -> bool {
        let mut rest = text;
        while let Some(at) = rest.find(|c: char| c.is_ascii_digit()) {
            let before = text.len() - rest.len() + at;
            let glued = text[..before]
                .chars()
                .next_back()
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == '.');
            let tail = &rest[at..];
            let run = tail
                .find(|c: char| !(c.is_ascii_digit() || c == '.'))
                .unwrap_or(tail.len());
            if !glued
                && let Some(found) = Version::leading(&tail[..run])
                && found.0.starts_with(&self.0)
            {
                return true;
            }
            rest = &tail[run..];
        }
        false
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let parts: Vec<String> = self.0.iter().map(u64::to_string).collect();
        f.write_str(&parts.join("."))
    }
}

/// Why an entry is not ready, naming the entry and what answered in its place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Down {
    Closed {
        service: String,
        addr: String,
    },
    Unanswered {
        service: String,
        addr: String,
        error: String,
    },
    Stranger {
        service: String,
        addr: String,
        want: String,
        answered: String,
    },
    Unhealthy {
        service: String,
        container: String,
        status: String,
    },
    /// The address answers, but no container of this machine publishes it.
    Elsewhere {
        service: String,
        addr: String,
        why: String,
    },
}

impl fmt::Display for Down {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Down::Closed { service, addr } => {
                write!(
                    f,
                    "stand entry `{service}` is DOWN: nothing accepts on {addr}"
                )
            }
            Down::Unanswered {
                service,
                addr,
                error,
            } => write!(
                f,
                "stand entry `{service}` is DOWN: {addr} accepts but does not answer as the entry: {error}"
            ),
            Down::Stranger {
                service,
                addr,
                want,
                answered,
            } => write!(
                f,
                "stand entry `{service}` is DOWN: {addr} answers as {answered}, the entry is {want}: another server holds the port (a tunnel or a stale container)"
            ),
            Down::Unhealthy {
                service,
                container,
                status,
            } => write!(
                f,
                "stand entry `{service}` is DOWN: container {container} is {status}"
            ),
            Down::Elsewhere { service, addr, why } => write!(
                f,
                "stand entry `{service}` is DOWN: {addr} answers, but its stand lock would not reach the server: {why}; run live cells on the machine that runs the stand, not through a tunnel"
            ),
        }
    }
}

/// The one readiness answer of a stand entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Readiness {
    Up,
    Down(Down),
}

impl Readiness {
    /// Whether an opt-in entry is up: nothing on its port means it was not brought up; any other DOWN panics naming it.
    pub fn of_opt_in(self) -> bool {
        match self {
            Readiness::Up => true,
            Readiness::Down(Down::Closed { .. }) => false,
            Readiness::Down(
                down @ (Down::Unanswered { .. }
                | Down::Stranger { .. }
                | Down::Unhealthy { .. }
                | Down::Elsewhere { .. }),
            ) => panic!("{down}"),
        }
    }
}

impl Role {
    /// Whether a server in this role answers with its own version, not the version of the server behind it.
    pub const fn answers_as_itself(self) -> bool {
        match self {
            Role::Batch
            | Role::Cdc
            | Role::Router
            | Role::Store
            | Role::Warehouse
            | Role::Validator
            | Role::State
            | Role::Scratch => true,
            Role::Proxy | Role::Pooler | Role::InfraPooler => false,
        }
    }
}

impl Entry {
    /// The server version this entry runs: its compose image's tag, when the entry answers as itself.
    pub fn version(&self) -> Option<Version> {
        if !self.role.answers_as_itself() {
            return None;
        }
        Version::of_image(self.image.as_deref()?)
    }

    /// The kind of server this entry is, as a refusal names it.
    fn server(&self) -> &str {
        match self.subject {
            Subject::Engine(engine) => engine.label(),
            Subject::Destination(destination) => destination.label(),
            Subject::Warehouse(warehouse) => warehouse.label(),
            Subject::Infra => self.service.as_str(),
        }
    }

    /// The identity this entry answers with, as a refusal names it.
    pub fn identity(&self) -> String {
        let server = self.server();
        match self.version() {
            Some(version) => format!("{server} {version}"),
            None => format!("{server} (any version)"),
        }
    }

    /// The wire this entry's server speaks: its engine; `None` for a server read by its port alone.
    pub fn wire(&self) -> Option<SourceType> {
        match self.subject {
            Subject::Engine(engine) => Some(engine),
            Subject::Destination(_) | Subject::Warehouse(_) | Subject::Infra => None,
        }
    }

    /// The DSN pointed at `host:port`.
    pub fn url_at(&self, host: &str, port: u16) -> Option<String> {
        Some(
            self.dsn
                .as_ref()?
                .replace("{addr}", &format!("{host}:{port}")),
        )
    }

    /// The DSN at `host:port` a login reader needs; an entry without one cannot be asked who it is.
    fn dsn_at(&self, host: &str, port: u16) -> Result<String, String> {
        self.url_at(host, port).ok_or_else(|| {
            "the entry carries no dsn, so its server cannot be asked who it is".to_string()
        })
    }

    /// Ready at the published primary port (with its `url_env` or `port_env` override), or by container health when it publishes none.
    pub fn readiness(&self) -> Readiness {
        match self.published_at() {
            Some((host, port)) => self.readiness_at(&host, port),
            None => self.health(),
        }
    }

    /// The host and the port (with its `url_env` or `port_env` override) the primary endpoint is reached at; `None` when it publishes none.
    pub fn published_at(&self) -> Option<(String, u16)> {
        match self.published_with(&|v| std::env::var(v).ok()) {
            Ok(at) => at,
            Err(e) => panic!("{e}"),
        }
    }

    /// The container of this machine the entry is reached in, the one its stand lock is named after; a closed port is left to the probe.
    pub fn publisher(&self) -> Result<String, Down> {
        match self.published_at() {
            Some((host, port)) => self.publisher_at(&host, port, docker_listing()),
            None => Ok(self.container.clone()),
        }
    }

    /// The container `listing` says publishes `host:port`; one of another compose service is a stranger, and an open address without one is refused, for a file lock does not reach another machine.
    pub fn publisher_at(
        &self,
        host: &str,
        port: u16,
        listing: Result<String, String>,
    ) -> Result<String, Down> {
        let why = match listing {
            Ok(text) => match publisher_of(&text, port).filter(|_| is_loopback(host)) {
                Some((_, other)) if !other.is_empty() && other != self.service => {
                    return Err(Down::Stranger {
                        service: self.service.clone(),
                        addr: format!("{host}:{port}"),
                        want: self.identity(),
                        answered: format!("the compose service `{other}`"),
                    });
                }
                Some((container, _)) => return Ok(container.to_string()),
                None => "no container of this machine publishes it".to_string(),
            },
            Err(e) => e,
        };
        let addr = format!("{host}:{port}");
        if !tcp_open(&addr) {
            return Ok(self.container.clone());
        }
        Err(Down::Elsewhere {
            service: self.service.clone(),
            addr,
            why,
        })
    }

    /// Ready at `host:port`: the port accepts and the server on it answers as this entry.
    pub fn readiness_at(&self, host: &str, port: u16) -> Readiness {
        let addr = format!("{host}:{port}");
        let Some(socket) = accepting(&addr) else {
            return Readiness::Down(Down::Closed {
                service: self.service.clone(),
                addr,
            });
        };
        let answer = match self.wire() {
            Some(wire) => identity_on(wire, socket, self.dsn_at(host, port)),
            None => Ok(None),
        };
        self.judge(addr, answer)
    }

    /// The decision over what the port answered: no read, a failed read, or a version that is or is not this entry's.
    pub fn judge(&self, addr: String, answer: Result<Option<String>, String>) -> Readiness {
        let service = self.service.clone();
        match answer {
            Ok(None) => Readiness::Up,
            Err(error) => Readiness::Down(Down::Unanswered {
                service,
                addr,
                error,
            }),
            Ok(Some(answered)) => match self.version() {
                Some(want) if !want.named_in(&answered) => Readiness::Down(Down::Stranger {
                    service,
                    addr,
                    want: self.identity(),
                    answered: format!("{} {}", self.server(), shown(&answered)),
                }),
                Some(_) | None => Readiness::Up,
            },
        }
    }

    /// Ready when docker calls the container healthy, the compose healthcheck being the definition.
    pub fn health(&self) -> Readiness {
        let status = container_health(&self.container);
        if status == "healthy" {
            return Readiness::Up;
        }
        Readiness::Down(Down::Unhealthy {
            service: self.service.clone(),
            container: self.container.clone(),
            status,
        })
    }
}

/// Whether `addr` (`host:port`) accepts a connection within the connect deadline.
pub fn tcp_open(addr: &str) -> bool {
    accepting(addr).is_some()
}

/// Stops the cell, naming `what`, unless loopback `port` accepts a connection.
pub fn require_open(port: u16, what: &str) {
    assert!(
        tcp_open(&format!("127.0.0.1:{port}")),
        "fixture: {what} is not up on :{port}"
    );
}

/// What the server on `socket` says it is, read the way `wire` answers: the one place that names each engine's reader.
fn identity_on(
    wire: SourceType,
    socket: TcpStream,
    dsn: Result<String, String>,
) -> Result<Option<String>, String> {
    match wire {
        SourceType::Mysql => mysql_greeting(socket).map(Some),
        SourceType::Postgres => dsn
            .and_then(|url| within(move || postgres_version(&url)))
            .map(Some),
        SourceType::Mongo => dsn
            .and_then(|url| within(move || mongo_version(&url)))
            .map(Some),
        SourceType::Mssql | SourceType::Oracle => Ok(None),
    }
}

/// What `read` answered within twice `ANSWER`; a server that accepts and never answers is not waited for.
fn within(
    read: impl FnOnce() -> Result<String, String> + Send + 'static,
) -> Result<String, String> {
    let (answered, answer) = std::sync::mpsc::channel();
    std::thread::spawn(move || answered.send(read()).ok());
    answer
        .recv_timeout(ANSWER * 2)
        .unwrap_or_else(|_| Err(format!("no answer within {:?}", ANSWER * 2)))
}

/// The first `SHOWN` printable characters of what a server sent.
fn shown(text: &str) -> String {
    let clean: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(SHOWN)
        .collect();
    clean.trim().to_string()
}

/// A connection to `addr` when it accepts within `CONNECT`.
fn accepting(addr: &str) -> Option<TcpStream> {
    let socket: SocketAddr = addr.to_socket_addrs().ok()?.next()?;
    TcpStream::connect_timeout(&socket, CONNECT).ok()
}

/// The server version a MySQL-protocol server announces in its greeting, before any credentials.
fn mysql_greeting(mut socket: TcpStream) -> Result<String, String> {
    socket
        .set_read_timeout(Some(ANSWER))
        .map_err(|e| e.to_string())?;
    let mut header = [0u8; 4];
    socket
        .read_exact(&mut header)
        .map_err(|e| format!("no greeting: {e}"))?;
    let [a, b, c, _] = header;
    let len = usize::from(a) | usize::from(b) << 8 | usize::from(c) << 16;
    let mut payload = vec![0u8; len.min(1024)];
    let got = socket.read(&mut payload).map_err(|e| e.to_string())?;
    let payload = payload.get(..got).unwrap_or_default();
    match payload.split_first() {
        Some((&MYSQL_HANDSHAKE_V10, rest)) => {
            let end = rest.iter().position(|b| *b == 0).unwrap_or(rest.len());
            Ok(String::from_utf8_lossy(rest.get(..end).unwrap_or_default()).into_owned())
        }
        Some((&MYSQL_ERR, rest)) => Err(format!(
            "the server refused the connection: `{}`",
            shown(&String::from_utf8_lossy(rest.get(2..).unwrap_or_default()))
        )),
        _ => Err(format!(
            "not the MySQL protocol: `{}`",
            shown(&String::from_utf8_lossy(&[&header[..], payload].concat()))
        )),
    }
}

/// The `server_version` a PostgreSQL-protocol server reports to the entry's own login.
fn postgres_version(url: &str) -> Result<String, String> {
    let mut config: postgres::Config = url.parse().map_err(|e| format!("{e}"))?;
    config.connect_timeout(ANSWER);
    let mut client = config
        .connect(postgres::NoTls)
        .map_err(|e| format!("login refused: {e}"))?;
    let answer = client
        .simple_query("SHOW server_version")
        .map_err(|e| e.to_string())?;
    answer
        .iter()
        .find_map(|message| {
            if let postgres::SimpleQueryMessage::Row(row) = message {
                row.get(0).map(str::to_string)
            } else {
                None
            }
        })
        .ok_or_else(|| "SHOW server_version returned no row".to_string())
}

/// The version a MongoDB server reports to `buildInfo`, asked of the server on this port alone and before any login.
fn mongo_version(url: &str) -> Result<String, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    runtime.block_on(async {
        let mut options = mongodb::options::ClientOptions::parse(url)
            .await
            .map_err(|e| e.to_string())?;
        options.direct_connection = Some(true);
        options.credential = None;
        options.server_selection_timeout = Some(ANSWER);
        options.connect_timeout = Some(ANSWER);
        let client = mongodb::Client::with_options(options).map_err(|e| e.to_string())?;
        let build = client
            .database("admin")
            .run_command(mongodb::bson::doc! { "buildInfo": 1 })
            .await
            .map_err(|e| e.to_string())?;
        build
            .get_str("version")
            .map(str::to_string)
            .map_err(|e| e.to_string())
    })
}

/// Whether `host` names this machine.
fn is_loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// The name and published ports of every running container, one tab-separated line each.
fn docker_listing() -> Result<String, String> {
    let out = std::process::Command::new("docker")
        .args(["ps", "--format", LISTING])
        .output()
        .map_err(|e| format!("docker is not runnable: {e}"))?;
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).trim().to_string());
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// The container that publishes host port `port` in a `docker_listing` text, and the compose service it runs (empty for a container no compose file started).
pub fn publisher_of(listing: &str, port: u16) -> Option<(&str, &str)> {
    let covers = |published: &str| {
        let Some((host_side, _)) = published.split_once("->") else {
            return false;
        };
        let ports = host_side.rsplit(':').next().unwrap_or(host_side);
        let (first, last) = ports.split_once('-').unwrap_or((ports, ports));
        matches!((first.parse::<u16>(), last.parse::<u16>()), (Ok(a), Ok(b)) if (a..=b).contains(&port))
    };
    listing
        .lines()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            Some((fields.next()?, fields.next()?, fields.next().unwrap_or("")))
        })
        .find(|(_, ports, _)| ports.split(", ").any(covers))
        .map(|(name, _, service)| (name, service))
}

/// The docker health of `container`, or why docker could not say.
fn container_health(container: &str) -> String {
    let output = std::process::Command::new("docker")
        .args(["inspect", "-f", "{{.State.Health.Status}}", container])
        .output();
    match output {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim().to_string(),
        Ok(o) => format!(
            "not inspectable: {}",
            String::from_utf8_lossy(&o.stderr).trim()
        ),
        Err(e) => format!("not inspectable: docker is not available: {e}"),
    }
}

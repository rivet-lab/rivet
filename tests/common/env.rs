//! Live-service endpoints and reachability gate.
//!
//! Every constant in this file mirrors `docker-compose.yaml`.  Tests that need
//! a live service call `require_alive(LiveService::Foo)` at the top; if the
//! stack is down they fail fast with an actionable message rather than waiting
//! for a driver timeout.

#![allow(dead_code)]

use std::net::TcpStream;
use std::time::Duration;

// ─── Live service endpoints (match docker-compose.yaml) ────────────────────

pub const POSTGRES_HOST: &str = "127.0.0.1";
pub const POSTGRES_PORT: u16 = 5432;
pub const POSTGRES_USER: &str = "rivet";
pub const POSTGRES_PASSWORD: &str = "rivet";
pub const POSTGRES_DB: &str = "rivet";
pub const POSTGRES_URL: &str = "postgresql://rivet:rivet@127.0.0.1:5432/rivet";

/// A spelling of 127.0.0.1 that rivet reads as a remote host and every resolver maps back to it.
pub const REMOTE_SPELLING_OF_LOOPBACK: &str = "127.1";

/// `url` with its 127.0.0.1 host spelled [`REMOTE_SPELLING_OF_LOOPBACK`]: the stand server as a remote host.
pub fn remote_spelling_of_loopback(url: &str) -> String {
    let respelled = url.replacen("127.0.0.1", REMOTE_SPELLING_OF_LOOPBACK, 1);
    assert_ne!(respelled, url, "the URL names 127.0.0.1: {url}");
    respelled
}

/// The PG **18** batch stand (`dev/stand`, :5518) — a MODERN catalog where
/// `pg_stat_bgwriter.checkpoints_req` no longer exists and the counter lives on
/// `pg_stat_checkpointer.num_requested`. The main stack is postgres:16, so this
/// is the only place a test can exercise the governor sampler's PG17+ arm.
/// Optional: tests using it SKIP when the stand is down (see `pg_modern_alive`).
pub const POSTGRES_MODERN_URL: &str = "postgresql://rivet:rivet@127.0.0.1:5518/rivet";

/// Is the optional PG 17+ stand reachable? Unlike [`require_alive`], a missing
/// stand is not a failure — `dev/stand` is opt-in (`make stand-up`), so a test
/// that needs a modern catalog reports SKIPPED instead of failing a developer
/// who only brought up the main stack.
pub fn pg_modern_alive() -> bool {
    tcp_alive("127.0.0.1", 5518, Duration::from_millis(500))
}

/// Same Postgres as `POSTGRES_URL` but routed through Toxiproxy on :15432.
/// Use this for retry / chaos tests that need to inject latency, timeouts or
/// RST mid-connection.
pub const POSTGRES_TOXI_URL: &str = "postgresql://rivet:rivet@127.0.0.1:15432/rivet";

/// The Postgres STATE ledger (`postgres-state`, :5433) through Toxiproxy on
/// :15433. `rivet load --pool N` never touches the source — every worker opens
/// its own connection to the LEDGER — so the ledger is the only link a pooled
/// load can be throttled or dropped on.
pub const POSTGRES_STATE_TOXI_URL: &str = "postgresql://rivet:rivet@127.0.0.1:15433/rivet_state";

/// [`POSTGRES_STATE_TOXI_URL`], or `RIVET_TEST_STATE_TOXI_URL` when the release gate points
/// the ledger at its own per-run database.
pub fn postgres_state_toxi_url() -> String {
    std::env::var("RIVET_TEST_STATE_TOXI_URL")
        .unwrap_or_else(|_| POSTGRES_STATE_TOXI_URL.to_string())
}

/// pgBouncer in transaction mode with pool_size=1, port :6432.
/// Opt in: docker compose --profile pool up -d pgbouncer
pub const PGBOUNCER_URL: &str = "postgresql://rivet:rivet@127.0.0.1:6432/rivet";

pub const MYSQL_URL: &str = "mysql://rivet:rivet@127.0.0.1:3306/rivet";
pub const MYSQL_TOXI_URL: &str = "mysql://rivet:rivet@127.0.0.1:13306/rivet";

/// SQL Server (`service: mssql`, port :1433). The `sa` login + dev password
/// match `docker-compose.yaml`; the `rivet` database is seeded by
/// `dev/mssql/init.sql` (piped through sqlcmd by the live-test setup).
pub const MSSQL_URL: &str = "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1433/rivet";

/// CDC-configured engines (`cdc` profile) — separate instances with logical WAL
/// (PostgreSQL), a REPLICATION grant (MySQL) and the SQL Server Agent, so the CDC
/// server-side config never touches the shared source services. Ports are the
/// shared port + 1. Brought up with `docker compose --profile cdc up -d`.
pub const POSTGRES_CDC_URL: &str = "postgresql://rivet:rivet@127.0.0.1:5434/rivet";
pub const MYSQL_CDC_URL: &str = "mysql://rivet:rivet@127.0.0.1:3307/rivet";
pub const MSSQL_CDC_URL: &str = "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1434/rivet";

/// The `cdc-standby` profile (`python3 -m dev.pytools.cdc_stand standby`): a PostgreSQL 16
/// primary and its streaming replica, which [`crate::common::Rig::pg_cdc_standby`] captures from.
pub const PG_STANDBY_PRIMARY_URL: &str = "postgresql://rivet:rivet@127.0.0.1:5437/rivet";
pub const PG_STANDBY_URL: &str = "postgresql://rivet:rivet@127.0.0.1:5436/rivet";

/// SQL Server for the CONCURRENCY GOVERNOR canaries (`service: mssql-governor`,
/// port :1435, `governor` profile).
///
/// Dedicated because the governor's SQL Server signal is `Log Flush Waits/sec`
/// read with the `_Total` instance — INSTANCE-WIDE, across every database on the
/// server. On the shared `mssql` service the two canaries failed in OPPOSITE
/// directions and both were wrong about the product: the idle one blamed the
/// governor for a shed a sibling's commits had genuinely earned, and the
/// pressure one could not get its own writer enough of the machine to move the
/// counter at all. 72 of the 74 SQL Server live tests do not take the
/// quiet-window lock, so "idle" was never a property of the fixture — only of
/// the schedule (audit 2026-08-16).
pub const MSSQL_GOVERNOR_URL: &str = "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1435/rivet";

/// ProxySQL in transaction-persistent mode, port :6033.
/// Opt in: docker compose --profile pool up -d proxysql
/// Backend forwards to the same `mysql` service used by `MYSQL_URL`.
pub const PROXYSQL_URL: &str = "mysql://rivet:rivet@127.0.0.1:6033/rivet";

/// MySQL whose server time zone is `+03:00` (`mysql-tz`, :3397). Opt in: `docker compose --profile tz up -d proxysql-tz`.
pub const MYSQL_TZ_URL: &str = "mysql://rivet:rivet@127.0.0.1:3397/rivet";

/// MySQL CDC server only the `RESET MASTER` cells use (`mysql-reset`, :3317), gtid OFF.
pub const MYSQL_RESET_URL: &str = "mysql://rivet:rivet@127.0.0.1:3317/rivet";

/// Root on [`MYSQL_RESET_URL`]'s server, for `RESET MASTER` and `FLUSH BINARY LOGS`.
pub const MYSQL_RESET_ROOT_URL: &str = "mysql://root:rivet@127.0.0.1:3317/rivet";

/// ProxySQL in front of `mysql-tz` that answers every `SET time_zone` with OK and never forwards it (`proxysql-tz`, :6097).
pub const PROXYSQL_TZ_URL: &str = "mysql://rivet:rivet@127.0.0.1:6097/rivet";

/// Standalone Mongo (`mongo` service :27017) routed through Toxiproxy on :27019 —
/// for retry / fault-injection tests. Seed via the direct :27017 driver
/// (`MongoTest::connect(27017, …)`); point rivet at this URL so its reads cross
/// the proxy and can be cut / delayed mid-scan. Proxy is created on demand with
/// `ensure_toxi_proxy("mongo", 27019, "mongo:27017")`.
pub fn mongo_toxi_url(db: &str) -> String {
    // serverSelectionTimeoutMS bounds how long a connect waits on a dead upstream
    // (the `..._fails_cleanly..` test) — 5s is well above the ~600ms mid-scan
    // outage window the recovery test needs to survive.
    format!("mongodb://127.0.0.1:27019/{db}?directConnection=true&serverSelectionTimeoutMS=5000")
}

/// Base URLs for the Rig's Mongo constructors. Batch tests override the db via
/// `.source_url(&MongoTest::url(PORT, &db))` (each uses a unique db); the replica
/// set needs `directConnection=true` (port-mapped single node).
/// Oracle Database 23ai Free, app user `rivet` in the FREEPDB1 service.
pub const ORACLE_URL: &str = "oracle://rivet:rivet@127.0.0.1:1521/FREEPDB1";
/// The `rivet` user in LATIN1PDB, the stand's WE8ISO8859P1 database in the `oracle-latin1` service;
/// `RIVET_TEST_ORACLE_LATIN1_URL` points it elsewhere.
pub fn oracle_latin1_url() -> String {
    std::env::var("RIVET_TEST_ORACLE_LATIN1_URL")
        .unwrap_or_else(|_| "oracle://rivet:rivet@127.0.0.1:1531/LATIN1PDB".to_string())
}
/// The common LogMiner user (`dev/oracle/init/02-logminer.sh`), connected to the PDB it captures.
pub const ORACLE_CDC_URL: &str = "oracle://c%23%23rivetcdc:rivet@127.0.0.1:1521/FREEPDB1";
pub const MONGO_URL: &str = "mongodb://127.0.0.1:27017";
pub const MONGO_RS_URL: &str = "mongodb://127.0.0.1:27018/?directConnection=true";
/// The `mongo-rs` stand's URL on the port the stand chose.
pub fn mongo_rs_url() -> String {
    format!(
        "mongodb://127.0.0.1:{}/?directConnection=true",
        mongo_rs_port()
    )
}
/// Host port of the `mongo-auth-rs` stand, whose root account is `root:rootpass`.
pub const MONGO_AUTH_RS_PORT: u16 = 27021;
/// The `mongo-auth-rs` stand's URL for `user` on `db`.
pub fn mongo_auth_rs_url(user: &str, password: &str, db: &str) -> String {
    format!(
        "mongodb://{user}:{password}@127.0.0.1:{MONGO_AUTH_RS_PORT}/{db}?authSource=admin&directConnection=true"
    )
}
pub const MONGO_SHARD_PORT: u16 = 27991;
pub const MONGO_SHARD_URL: &str = "mongodb://127.0.0.1:27991/?directConnection=true";
/// Host port of the `mongos` stand; `RIVET_TEST_MONGO_SHARD_PORT` names the one a non-default `MONGO_VERSION` cluster is published on.
pub fn mongo_shard_port() -> u16 {
    std::env::var("RIVET_TEST_MONGO_SHARD_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(MONGO_SHARD_PORT)
}
/// Host port of the `mongo-rs` stand; `RIVET_TEST_MONGO_RS_PORT` names the one a non-default `MONGO_VERSION` stand is published on.
pub fn mongo_rs_port() -> u16 {
    std::env::var("RIVET_TEST_MONGO_RS_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(27018)
}

/// The least-privilege read-only login on the auth-enabled `mongo-auth` service
/// (:27020, created by dev/mongo/init-auth.js). `read` on `harmdb` only — no
/// `clusterMonitor`, so `serverStatus` (the source-harm probe) is denied. For the
/// harm-permission test: the export must succeed, the harm counters just absent.
pub fn mongo_auth_reader_url() -> String {
    "mongodb://reader:readpass@127.0.0.1:27020/harmdb?authSource=harmdb&directConnection=true"
        .to_string()
}

pub const MINIO_ENDPOINT: &str = "http://127.0.0.1:9000";
pub const MINIO_ACCESS_KEY: &str = "minioadmin";
pub const MINIO_SECRET_KEY: &str = "minioadmin";

pub const FAKE_GCS_ENDPOINT: &str = "http://127.0.0.1:4443";

/// Azurite (Azure Blob emulator) well-known dev account, key, and blob
/// endpoint. The key is the fixed Azurite default — not a secret.
pub const AZURITE_ENDPOINT: &str = "http://127.0.0.1:10000/devstoreaccount1";
pub const AZURITE_ACCOUNT: &str = "devstoreaccount1";
pub const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
/// Connection string for the `az` CLI (container provisioning, read-back).
pub const AZURITE_CONN_STRING: &str = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;";

pub const TOXIPROXY_API: &str = "http://127.0.0.1:8474";

// ─── ClickHouse + DuckDB (Parquet validators — ADR-0014 §4) ────────────────

/// A stand setting read once from `var`; the shared stand's value when it is unset.
pub struct StandSetting {
    var: &'static str,
    default: &'static str,
    cell: std::sync::OnceLock<String>,
}
impl StandSetting {
    pub const fn new(var: &'static str, default: &'static str) -> Self {
        Self {
            var,
            default,
            cell: std::sync::OnceLock::new(),
        }
    }
    /// The setting's value.
    pub fn get(&self) -> &str {
        self.cell.get_or_init(|| {
            std::env::var(self.var)
                .ok()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| self.default.to_string())
        })
    }
}
impl std::fmt::Display for StandSetting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.get())
    }
}
/// The ClickHouse HTTP endpoint; `RIVET_TEST_CLICKHOUSE_URL` names a server run beside the shared stand.
pub static CLICKHOUSE_HTTP_URL: StandSetting =
    StandSetting::new("RIVET_TEST_CLICKHOUSE_URL", "http://127.0.0.1:8123");
pub static CLICKHOUSE_USER: StandSetting = StandSetting::new("RIVET_TEST_CLICKHOUSE_USER", "rivet");
pub static CLICKHOUSE_PASSWORD: StandSetting =
    StandSetting::new("RIVET_TEST_CLICKHOUSE_PASSWORD", "rivet");
/// The `host:port` of the ClickHouse HTTP endpoint.
pub fn clickhouse_http_addr() -> &'static str {
    let url: &'static str = CLICKHOUSE_HTTP_URL.get();
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    rest.split(['/', '?']).next().unwrap_or(rest)
}
/// The ClickHouse HTTP address as the DuckDB container reaches it: the compose service for the shared stand, the host for another server.
pub fn clickhouse_http_addr_from_duckdb() -> String {
    let addr = clickhouse_http_addr();
    match addr.rsplit_once(':') {
        Some(("127.0.0.1" | "localhost", "8123")) => "clickhouse:8123".to_string(),
        Some(("127.0.0.1" | "localhost", port)) => format!("host.docker.internal:{port}"),
        _ => addr.to_string(),
    }
}
pub const CLICKHOUSE_DB: &str = "rivet";
/// ClickHouse whose server time zone is Asia/Tokyo (`clickhouse-tz`).
pub const CLICKHOUSE_TZ_HTTP_URL: &str = "http://127.0.0.1:8125";
pub const CLICKHOUSE_TZ_PORT: u16 = 8125;

/// The stand ClickHouse over HTTPS, its certificate signed by the test CA in `dev/clickhouse/tls/ca.pem`.
pub const CLICKHOUSE_HTTPS_URL: &str = "https://localhost:8443";

/// Container name of the long-running `python:3.12-slim + duckdb` validator.
/// Tests reach it via `docker exec`, not TCP, so there is no port constant.
pub const DUCKDB_CONTAINER: &str = "rivet-duckdb";
pub const CLICKHOUSE_CONTAINER: &str = "rivet-clickhouse";

/// Where the validator containers mount the shared handoff directory.
const SHARED_MOUNT_DEST: &str = "/work";

/// What `docker container inspect` says about one container's `/work` mount: `None` when the container does not exist.
pub type WorkMount = Result<Option<String>, String>;

/// The host source of `container`'s `/work` mount, asked of docker.
fn work_mount_source(container: &str) -> WorkMount {
    let format = format!(
        "{{{{range .Mounts}}}}{{{{if eq .Destination \"{SHARED_MOUNT_DEST}\"}}}}{{{{.Source}}}}{{{{end}}}}{{{{end}}}}"
    );
    let out = std::process::Command::new("docker")
        .args(["container", "inspect", "-f", &format, container])
        .output()
        .map_err(|e| format!("docker is not runnable: {e}"))?;
    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
    if !out.status.success() {
        return if stderr.contains("No such") {
            Ok(None)
        } else {
            Err(stderr)
        };
    }
    match String::from_utf8_lossy(&out.stdout).trim() {
        "" => Err(format!(
            "{container} exists but mounts nothing at {SHARED_MOUNT_DEST}"
        )),
        src => Ok(Some(src.to_string())),
    }
}

/// The one host directory every running validator container mounts at `/work`, or the refusal naming it and the checkout's own `tests/.live-tmp`.
pub fn resolve_shared_tmp(
    seen: &[(&str, WorkMount)],
    checkout: &std::path::Path,
) -> Result<std::path::PathBuf, String> {
    let mut sources: Vec<(&str, &str)> = vec![];
    for (name, mount) in seen {
        match mount {
            Ok(Some(src)) => sources.push((name, src)),
            Ok(None) => {}
            Err(e) => {
                return Err(format!(
                    "cannot learn where {name} mounts {SHARED_MOUNT_DEST}: {e} (this checkout's own tests/.live-tmp is {})",
                    checkout.display()
                ));
            }
        }
    }
    let Some(&(first, dir)) = sources.first() else {
        return Err(format!(
            "no validator container is running ({}): start the stand, the tests stage into the directory it mounts at {SHARED_MOUNT_DEST} (this checkout's own tests/.live-tmp is {})",
            seen.iter().map(|(n, _)| *n).collect::<Vec<_>>().join(", "),
            checkout.display()
        ));
    };
    if let Some(&(other, other_dir)) = sources.iter().find(|(_, d)| *d != dir) {
        return Err(format!(
            "{first} mounts {dir} at {SHARED_MOUNT_DEST} but {other} mounts {other_dir}: the stand was started from two checkouts"
        ));
    }
    let dir = std::path::PathBuf::from(dir);
    let probe = dir.join(format!(".rivet-write-probe-{}", std::process::id()));
    if !dir.is_dir()
        || std::fs::write(&probe, b"")
            .and_then(|()| std::fs::remove_file(&probe))
            .is_err()
    {
        return Err(format!(
            "{first} mounts {} at {SHARED_MOUNT_DEST} but this process cannot write there (this checkout's own tests/.live-tmp is {})",
            dir.display(),
            checkout.display()
        ));
    }
    Ok(dir)
}

/// Host directory the running validator containers mount at `/work`: the one place tests stage files the containers read.
pub fn live_shared_tmp_host() -> std::path::PathBuf {
    static HOST: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
    HOST.get_or_init(|| {
        let checkout = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join(".live-tmp");
        let seen = [DUCKDB_CONTAINER, CLICKHOUSE_CONTAINER].map(|c| (c, work_mount_source(c)));
        resolve_shared_tmp(&seen, &checkout).unwrap_or_else(|e| panic!("{e}"))
    })
    .clone()
}

/// In-container view of [`live_shared_tmp_host`]. Used to build paths that
/// `docker exec` invocations should read.
pub const LIVE_SHARED_TMP_CONTAINER: &str = "/work";

/// Translate a host path under `tests/.live-tmp/...` to its in-container
/// view under `/work/...`. Used by both the DuckDB and ClickHouse helpers
/// (the two validator containers share the same bind mount). Panics if
/// `host` is not inside [`live_shared_tmp_host`] — catches path mistakes
/// early rather than handing the container a missing file.
pub fn live_container_path(host: &std::path::Path) -> String {
    let root = live_shared_tmp_host();
    let rel = host.strip_prefix(&root).unwrap_or_else(|_| {
        panic!(
            "validator containers can only see files under {}; got {}",
            root.display(),
            host.display()
        )
    });
    format!("{}/{}", LIVE_SHARED_TMP_CONTAINER, rel.display())
}

/// A fresh empty generation directory under the stable `label` directory, as `(host_path, container_path)`.
pub fn live_shared_workdir(label: &str) -> (std::path::PathBuf, String) {
    static GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let parent = live_shared_tmp_host().join(label);
    std::fs::create_dir_all(&parent).expect("create live-tmp workdir");
    for e in std::fs::read_dir(&parent).into_iter().flatten().flatten() {
        let p = e.path();
        let _ = if p.is_dir() {
            std::fs::remove_dir_all(&p)
        } else {
            std::fs::remove_file(&p)
        };
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let n = GENERATION.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let host = parent.join(format!("g{nanos}_{}_{n}", std::process::id()));
    std::fs::create_dir(&host).expect("create live-tmp generation");
    let container = live_container_path(&host);
    (host, container)
}

/// Make everything the test wrote under the shared bind mount readable by any
/// uid, so reader containers running as a *different* user can open it.
///
/// rivet writes output files as `0600` (inherited from the tempfile it copies
/// from), owned by the test process. The ClickHouse container reads as the
/// `clickhouse` user (uid 101), so on Linux `file()` hits `EACCES` opening the
/// Parquet. macOS Docker Desktop virtualises bind-mount ownership and hides
/// this. Call this from the reader helpers before the container touches
/// `/work`. Best-effort and recursive: the chmod of the mount root itself may
/// fail (ClickHouse chowns it to uid 101 on startup) but `-R` still relaxes the
/// test-owned subdirs and files underneath, which is what the readers open.
pub fn make_shared_world_readable() {
    let root = live_shared_tmp_host();
    let _ = std::process::Command::new("chmod")
        .arg("-R")
        .arg("a+rX")
        .arg(&root)
        .status();
}

// ─── Live-gate: fast reachability probe ────────────────────────────────────

/// Attempt a TCP connect with a short timeout.  Returns `true` if reachable.
fn tcp_alive(host: &str, port: u16, timeout: Duration) -> bool {
    format!("{host}:{port}")
        .parse::<std::net::SocketAddr>()
        .ok()
        .is_some_and(|addr| TcpStream::connect_timeout(&addr, timeout).is_ok())
}

/// Fail fast with an actionable message if the docker-compose stack is not
/// reachable.  Called at the top of every live test so the failure mode is
/// "cannot connect to postgres on :5432 — did you run `docker compose up -d`?"
/// rather than a driver timeout screen-full of noise.
pub fn require_alive(service: LiveService) {
    // The `duckdb` validator publishes no TCP port — it is reached via
    // `docker exec`. Probe its container health instead.
    if let LiveService::DuckDb = service {
        require_docker_healthy(DUCKDB_CONTAINER, "duckdb");
        return;
    }
    let (host, port, hint) = service.addr();
    if !tcp_alive(host, port, Duration::from_millis(500)) {
        panic!(
            "live test requires {service:?} reachable on {host}:{port}.\n\
             hint: {hint}\n\
             run `docker compose up -d` in the project root first."
        );
    }
}

/// Fail naming the compose `service` when nothing listens where `url` points.
pub fn require_url_reachable(url: &str, service: &str) {
    let target = url.rsplit_once('@').map_or(url, |(_, t)| t);
    let hostport = target.split(['/', '?']).next().unwrap_or_default();
    let alive = std::net::ToSocketAddrs::to_socket_addrs(hostport)
        .ok()
        .and_then(|mut a| a.next())
        .is_some_and(|a| TcpStream::connect_timeout(&a, Duration::from_millis(500)).is_ok());
    if !alive {
        panic!(
            "live test requires the `{service}` compose service reachable at {hostport} ({url}).\n\
             hint: `docker compose up -d {service}`; the CI stacks do not start it, so the test is `live+gate-only`."
        );
    }
}

fn require_docker_healthy(container: &str, compose_service: &str) {
    let output = std::process::Command::new("docker")
        .args(["inspect", "-f", "{{.State.Health.Status}}", container])
        .output();
    let status = match output {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim().to_string(),
        Ok(o) => format!(
            "docker inspect failed: {}",
            String::from_utf8_lossy(&o.stderr)
        ),
        Err(e) => format!("docker not available: {e}"),
    };
    if status != "healthy" {
        panic!(
            "live test requires `{container}` healthy (got {status:?}).\n\
             hint: run `docker compose up -d {compose_service}` and wait for healthcheck."
        );
    }
}

#[derive(Debug, Copy, Clone)]
pub enum LiveService {
    Postgres,
    PostgresToxi,
    /// The Postgres state ledger through Toxiproxy. TCP :15433.
    PostgresStateToxi,
    Mysql,
    MysqlToxi,
    /// SQL Server source engine. TCP :1433.
    Mssql,
    /// SQL Server dedicated to the concurrency-governor canaries. TCP :1435.
    /// See [`MSSQL_GOVERNOR_URL`] for why it is not the shared instance.
    MssqlGovernor,
    /// Oracle Database 23ai Free source engine. TCP :1521.
    Oracle,
    /// MongoDB standalone source engine (batch JSON-blob). TCP :27017.
    Mongo,
    /// MongoDB single-node replica set (change-stream CDC). TCP :27018.
    MongoRs,
    /// Two-shard MongoDB cluster behind mongos (profile `shard`). TCP :27991.
    MongoShard,
    /// Auth-enabled MongoDB with a least-privilege read-only user. TCP :27020.
    MongoAuth,
    /// Auth-enabled MongoDB replica set (change streams) with a view-only role. TCP :27021.
    MongoAuthRs,
    Minio,
    FakeGcs,
    /// Azure Blob emulator (Azurite). Blob endpoint :10000.
    Azurite,
    Toxiproxy,
    PgBouncer,
    ProxySql,
    /// MySQL at server time zone `+03:00`. TCP :3397.
    MysqlTz,
    /// MySQL CDC server reserved for `RESET MASTER` cells. TCP :3317.
    MysqlReset,
    /// ProxySQL dropping `SET time_zone` in front of `mysql-tz`. TCP :6097.
    ProxySqlTz,
    /// ADR-0014 Parquet validator: `python:3.12-slim + duckdb`. No TCP port —
    /// probed via `docker inspect` health.
    DuckDb,
    /// ADR-0014 Parquet validator: `clickhouse/clickhouse-server`. HTTP :8123.
    ClickHouse,
    /// ClickHouse at server time zone Asia/Tokyo. HTTP :8125.
    ClickHouseTz,
}

impl LiveService {
    fn addr(self) -> (&'static str, u16, &'static str) {
        match self {
            LiveService::Postgres => (
                "127.0.0.1",
                5432,
                "service `postgres` in docker-compose.yaml",
            ),
            LiveService::PgBouncer => (
                "127.0.0.1",
                6432,
                "service `pgbouncer` — run: docker compose --profile pool up -d pgbouncer",
            ),
            LiveService::PostgresToxi => (
                "127.0.0.1",
                15432,
                "service `toxiproxy` — proxied Postgres on :15432",
            ),
            LiveService::PostgresStateToxi => (
                "127.0.0.1",
                15433,
                "service `toxiproxy` — proxied postgres-state on :15433",
            ),
            LiveService::Mysql => ("127.0.0.1", 3306, "service `mysql` in docker-compose.yaml"),
            LiveService::Mssql => ("127.0.0.1", 1433, "service `mssql` in docker-compose.yaml"),
            LiveService::MssqlGovernor => (
                "127.0.0.1",
                1435,
                "service `mssql-governor` — run: docker compose --profile governor up -d mssql-governor",
            ),
            LiveService::Oracle => ("127.0.0.1", 1521, "service `oracle` in docker-compose.yaml"),
            LiveService::Mongo => ("127.0.0.1", 27017, "service `mongo` in docker-compose.yaml"),
            LiveService::MongoRs => (
                "127.0.0.1",
                mongo_rs_port(),
                "service `mongo-rs` (single-node replica set) in docker-compose.yaml",
            ),
            LiveService::MongoShard => (
                "127.0.0.1",
                mongo_shard_port(),
                "profile `shard` — run: docker compose --profile shard up -d --wait mongos",
            ),
            LiveService::MongoAuth => (
                "127.0.0.1",
                27020,
                "service `mongo-auth` (auth-enabled) in docker-compose.yaml",
            ),
            LiveService::MongoAuthRs => (
                "127.0.0.1",
                MONGO_AUTH_RS_PORT,
                "service `mongo-auth-rs` (auth-enabled replica set) in docker-compose.yaml",
            ),
            LiveService::MysqlToxi => (
                "127.0.0.1",
                13306,
                "service `toxiproxy` — proxied MySQL on :13306",
            ),
            LiveService::Minio => ("127.0.0.1", 9000, "service `minio` in docker-compose.yaml"),
            LiveService::FakeGcs => (
                "127.0.0.1",
                4443,
                "service `fake-gcs` in docker-compose.yaml",
            ),
            LiveService::Azurite => (
                "127.0.0.1",
                10000,
                "service `azurite` in docker-compose.yaml (blob :10000)",
            ),
            LiveService::Toxiproxy => (
                "127.0.0.1",
                8474,
                "service `toxiproxy` HTTP API in docker-compose.yaml",
            ),
            LiveService::ProxySql => (
                "127.0.0.1",
                6033,
                "service `proxysql` — run: docker compose --profile pool up -d proxysql",
            ),
            LiveService::MysqlTz => (
                "127.0.0.1",
                3397,
                "service `mysql-tz` — run: docker compose --profile tz up -d mysql-tz",
            ),
            LiveService::MysqlReset => (
                "127.0.0.1",
                3317,
                "service `mysql-reset` — run: docker compose --profile cdc up -d mysql-reset",
            ),
            LiveService::ProxySqlTz => (
                "127.0.0.1",
                6097,
                "service `proxysql-tz` — run: docker compose --profile tz up -d proxysql-tz",
            ),
            LiveService::ClickHouse => {
                let (host, port) = clickhouse_http_addr()
                    .rsplit_once(':')
                    .and_then(|(h, p)| Some((h, p.parse().ok()?)))
                    .expect("RIVET_TEST_CLICKHOUSE_URL names host:port");
                (
                    host,
                    port,
                    "service `clickhouse` in docker-compose.yaml (RIVET_TEST_CLICKHOUSE_URL names another server)",
                )
            }
            LiveService::ClickHouseTz => (
                "127.0.0.1",
                CLICKHOUSE_TZ_PORT,
                "service `clickhouse-tz` — run: docker compose --profile tz up -d clickhouse-tz",
            ),
            // Not used (DuckDb is handled before addr() in require_alive),
            // but kept exhaustive so future TCP-style probes do not panic.
            LiveService::DuckDb => (
                "127.0.0.1",
                0,
                "service `duckdb` — probed via docker inspect, not TCP",
            ),
        }
    }
}

/// Binlog server id for a test — STABLE within a process (so a resume
/// reopening the checkpoint keeps the same replica id), DISTINCT across
/// processes (so the canonical nextest one-process-per-test parallel runner
/// cannot land two live mysql_cdc tests on one id and have MySQL reject the
/// second `COM_REGISTER_SLAVE`). Derived from the PID xor the table-name
/// hash: an FNV hash of the name ALONE reduced into a 50k window can collide
/// by pigeonhole across ~35 concurrent tests (~1% per run, cumulative), and
/// the old doc's "collision-free" was aspirational (r5 bughunt). The PID term
/// makes a cross-test collision require BOTH a name and a PID clash — never in
/// practice. Same process-keyed shape as the `stage_p{pid}` staging fix.
#[expect(clippy::as_conversions)]
pub fn server_id_for(tbl: &str) -> u32 {
    let h = tbl.bytes().fold(2_166_136_261u32, |a, b| {
        #[expect(clippy::as_conversions)]
        (a ^ b as u32).wrapping_mul(16_777_619)
    });
    // PID xor THREAD-id: nextest gives each test its own PROCESS (distinct pid),
    // but `cargo test --test-threads N` runs them as THREADS in one process
    // (shared pid) — so fold the thread id too, covering both runners. Both are
    // stable for the life of one test (a resume reopens on the same thread), so
    // the checkpoint's replica id stays put; across tests either the pid or the
    // tid differs, so two concurrent mysql_cdc tests never share an id.
    #[expect(clippy::as_conversions)]
    let pid = std::process::id() as u64;
    let tid = {
        let s = format!("{:?}", std::thread::current().id());
        s.bytes().filter(u8::is_ascii_digit).fold(0u64, |a, b| {
            #[expect(clippy::as_conversions)]
            a.wrapping_mul(10).wrapping_add((b - b'0') as u64)
        })
    };
    #[expect(clippy::as_conversions)]
    let mix = (h as u64) ^ pid.wrapping_mul(2_654_435_761) ^ tid.wrapping_mul(40_503);
    10_000 + (mix % 50_000) as u32
}

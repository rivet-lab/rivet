//! Cell needs (ADR-0043 S2): a live cell names the stand entries it needs once, and the handle it gets back is its only way to their DSNs.

use super::stand::{Entry, stand};
use std::io::Write;
use std::marker::PhantomData;
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

/// The variable that turns a declaration into a listing: the cell prints its needs and ends before it touches the stand.
pub const LIST_VAR: &str = "RIVET_STAND_NEEDS";

/// The value of [`LIST_VAR`] that lists.
pub const LIST_VALUE: &str = "list";

/// Set to `1` by nextest in every test process: the one runner where ending the process after a listing cannot end other tests.
pub const NEXTEST_VAR: &str = "NEXTEST";

/// The first word of a listed line: `RIVET-STAND-NEEDS <cell> <service>[,<service>...]`.
pub const LIST_MARK: &str = "RIVET-STAND-NEEDS";

const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

/// A stand entry a cell can need: one marker type per compose service, so a handle reaches only the entries its cell declared.
pub trait StandEntry {
    /// The compose service the entry is.
    const SERVICE: &'static str;
    /// The word the down text names the entry by.
    const NAME: &'static str;
}

/// What a cell declares: one entry or a tuple of entries, each probed and handed back as a [`Held`].
pub trait Needs {
    /// The handles the declaration returns.
    type Held;
    /// The (name, service) of every declared entry, in declaration order.
    fn entries() -> Vec<(&'static str, &'static str)>;
    /// Probe every declared entry, stopping with its down text when one is not there, and return the handles.
    fn hold() -> Self::Held;
}

/// The handle of one declared stand entry: the only way a migrated cell reaches the entry's DSN.
#[derive(Debug)]
pub struct Held<E: StandEntry> {
    entry: &'static Entry,
    marker: PhantomData<E>,
}

impl<E: StandEntry> Held<E> {
    /// Probe the entry and hand back its handle.
    fn probe() -> Held<E> {
        let entry = match stand().entry(E::SERVICE) {
            Ok(entry) => entry,
            Err(e) => panic!("{}: {e}", E::NAME),
        };
        require_entry(E::NAME, entry);
        if E::SERVICE == "postgres"
            && let Some(url) = entry.url()
        {
            require_no_shadowing_schema(&url);
        }
        Held {
            entry,
            marker: PhantomData,
        }
    }

    /// The entry's DSN, with the process's port override applied.
    pub fn url(&self) -> String {
        match self.entry.url() {
            Some(url) => url,
            None => panic!("{}: the stand entry carries no dsn", E::SERVICE),
        }
    }
}

/// Every marker: its `StandEntry` and `Needs`, and the list of all of them the drift guard compares with the stand.
macro_rules! stand_entries {
    ($($marker:ident => $service:literal),+ $(,)?) => {
        $(
            #[derive(Debug)]
            pub struct $marker;

            impl StandEntry for $marker {
                const SERVICE: &'static str = $service;
                const NAME: &'static str = stringify!($marker);
            }

            impl Needs for $marker {
                type Held = Held<$marker>;

                fn entries() -> Vec<(&'static str, &'static str)> {
                    vec![(Self::NAME, Self::SERVICE)]
                }

                fn hold() -> Held<$marker> {
                    Held::probe()
                }
            }
        )+

        /// Every entry a cell can name, as (name, service).
        pub const ENTRIES: &[(&str, &str)] = &[$((stringify!($marker), $service)),+];
    };
}

stand_entries! {
    Postgres => "postgres",
    Mysql => "mysql",
    Mssql => "mssql",
    Oracle => "oracle",
    PostgresCdc => "postgres-cdc",
    Postgres12 => "postgres-12",
    Postgres13 => "postgres-13",
    Postgres14 => "postgres-14",
    Postgres15 => "postgres-15",
    PgCdcPrimary => "pg-cdc-primary",
    PgCdcStandby => "pg-cdc-standby",
    MysqlCdc => "mysql-cdc",
    MysqlReset => "mysql-reset",
    MssqlCdc => "mssql-cdc",
    MssqlGovernor => "mssql-governor",
    Minio => "minio",
    FakeGcs => "fake-gcs",
    Azurite => "azurite",
    PgBouncer => "pgbouncer",
    ProxySql => "proxysql",
    MysqlTz => "mysql-tz",
    ProxySqlTz => "proxysql-tz",
    Toxiproxy => "toxiproxy",
    DuckDb => "duckdb",
    ClickHouse => "clickhouse",
    ClickHouseTz => "clickhouse-tz",
    Mongo => "mongo",
    MongoRs => "mongo-rs",
    MongoAuth => "mongo-auth",
    MongoAuthRs => "mongo-auth-rs",
    MongoShard => "mongos",
    MongoRs2A => "mongo-rs2-a",
    MongoRs2B => "mongo-rs2-b",
    MongoShardCfg => "mongo-shard-cfg",
    MongoShardA => "mongo-shard-a",
    MongoShardB => "mongo-shard-b",
    Mongo44Batch => "mongo44-batch",
    Mongo50Batch => "mongo50-batch",
    Mongo80Batch => "mongo80-batch",
    Mongo44Cdc => "mongo44-cdc",
    Mongo50Cdc => "mongo50-cdc",
    Mongo80Cdc => "mongo80-cdc",
    MysqlStmt84Lctn1 => "mysql-stmt-84-lctn1",
    Pg18Batch => "pg18-batch",
    Pg14Batch => "pg14-batch",
    Pg14Cdc => "pg14-cdc",
    Pg18Cdc => "pg18-cdc",
    PostgresState => "postgres-state",
    PgBouncerState => "pgbouncer-state",
    Mysql57 => "mysql-57",
    MysqlPrimary => "mysql-primary",
    MysqlReplica => "mysql-replica",
    MysqlReplicaNolog => "mysql-replica-nolog",
    MysqlStmt80 => "mysql-stmt-80",
    MysqlStmt84 => "mysql-stmt-84",
    Mysql57Batch => "mysql57-batch",
    Mysql80Batch => "mysql80-batch",
    Mysql57Cdc => "mysql57-cdc",
    Mysql80Cdc => "mysql80-cdc",
    MssqlAgPrimary => "mssql-ag-primary",
    MssqlAgSecondary => "mssql-ag-secondary",
    Mssql2019Batch => "mssql2019-batch",
    Mssql2019Cdc => "mssql2019-cdc",
    Mssql2022Batch => "mssql2022-batch",
    Mssql2022Cdc => "mssql2022-cdc",
    OracleLatin1 => "oracle-latin1",
}

impl<A: Needs, B: Needs> Needs for (A, B) {
    type Held = (A::Held, B::Held);

    fn entries() -> Vec<(&'static str, &'static str)> {
        [A::entries(), B::entries()].concat()
    }

    fn hold() -> Self::Held {
        (A::hold(), B::hold())
    }
}

impl<A: Needs, B: Needs, C: Needs> Needs for (A, B, C) {
    type Held = (A::Held, B::Held, C::Held);

    fn entries() -> Vec<(&'static str, &'static str)> {
        [A::entries(), B::entries(), C::entries()].concat()
    }

    fn hold() -> Self::Held {
        (A::hold(), B::hold(), C::hold())
    }
}

/// Declare the stand entries a cell needs: in list mode print them and end the cell, else stop with the down text of the first one not there and return the handles.
pub fn needs<N: Needs>() -> N::Held {
    if std::env::var(LIST_VAR).is_ok_and(|v| v == LIST_VALUE) {
        if !under_nextest(std::env::var(NEXTEST_VAR).ok().as_deref()) {
            panic!("{}", list_refusal());
        }
        let cell = std::thread::current()
            .name()
            .unwrap_or("<unnamed test>")
            .to_string();
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "{}", list_line(&cell, &N::entries()));
        let _ = out.flush();
        std::process::exit(0);
    }
    N::hold()
}

/// Whether the `NEXTEST` value says one test per process.
pub fn under_nextest(value: Option<&str>) -> bool {
    value == Some("1")
}

/// The refusal of list mode outside nextest: a libtest binary shares one process, so a listing must fail the cell, never end the run.
pub fn list_refusal() -> String {
    format!(
        "{LIST_VAR}={LIST_VALUE} needs `cargo nextest run` (one test per process); this run is not under nextest"
    )
}

/// The listed line of one cell's needs.
pub fn list_line(cell: &str, entries: &[(&str, &str)]) -> String {
    let services: Vec<&str> = entries.iter().map(|(_, service)| *service).collect();
    format!("{LIST_MARK} {cell} {}", services.join(","))
}

/// Stop with the down text unless the entry answers: a TCP connect to its published port, or its container's health when it publishes none.
fn require_entry(name: &str, entry: &Entry) {
    let hint = entry.start_hint();
    if let (Some(primary), Some(port)) = (&entry.primary, entry.host_port()) {
        require_reachable(name, &primary.host_ip, port, &hint);
    } else {
        require_healthy(&entry.container, &hint);
    }
}

/// Whether a TCP connect to `host:port` succeeds within the probe timeout.
pub fn tcp_alive(host: &str, port: u16) -> bool {
    format!("{host}:{port}")
        .parse::<SocketAddr>()
        .ok()
        .is_some_and(|addr| TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).is_ok())
}

/// Stop with the down text unless something listens on `host:port`.
pub fn require_reachable(name: &str, host: &str, port: u16, hint: &str) {
    if !tcp_alive(host, port) {
        panic!("{}", unreachable_text(name, host, port, hint));
    }
}

/// Stop with the down text unless docker reports `container` healthy.
pub fn require_healthy(container: &str, hint: &str) {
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
        panic!("{}", unhealthy_text(container, &status, hint));
    }
}

/// The down text of an entry nothing answers for on `host:port`; the gate's `PANIC` regex grades it STAND-DOWN.
pub fn unreachable_text(name: &str, host: &str, port: u16, hint: &str) -> String {
    format!(
        "live test requires {name} reachable on {host}:{port}.\n\
         hint: {hint}\n\
         run `docker compose up -d` in the project root first."
    )
}

/// The down text of an entry whose container is not healthy; the gate's `PANIC` regex grades it STAND-DOWN.
pub fn unhealthy_text(container: &str, status: &str, hint: &str) -> String {
    format!(
        "live test requires `{container}` healthy (got {status:?}).\n\
         hint: {hint}; wait for the healthcheck."
    )
}

/// The schema in `schemas` named like the login `role`, which the default `"$user", public` search_path puts ahead of `public`.
pub fn shadowing_schema<'a>(role: &str, schemas: &'a [String]) -> Option<&'a str> {
    schemas.iter().map(String::as_str).find(|s| *s == role)
}

/// The refusal text for a schema `schema` that shadows `public` for `role`, naming the DROP to run.
pub fn shadowing_schema_text(role: &str, schema: &str, url: &str) -> String {
    format!(
        "the live postgres DB holds schema `{schema}` named like the login role `{role}`: unqualified DDL lands there, not in public.\n\
         fix: psql {url} -c 'DROP SCHEMA {schema} CASCADE'"
    )
}

/// Stop once per process when the live postgres DB holds a schema named like the login role.
pub fn require_no_shadowing_schema(url: &str) {
    static CHECKED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    CHECKED.get_or_init(|| {
        let mut c = postgres::Client::connect(url, postgres::NoTls).expect("connect to postgres");
        let role = "rivet";
        let schemas: Vec<String> = c
            .query("SELECT nspname::text FROM pg_namespace", &[])
            .expect("list schemas")
            .iter()
            .map(|r| r.get(0))
            .collect();
        if let Some(s) = shadowing_schema(role, &schemas) {
            panic!("{}", shadowing_schema_text(role, s, url));
        }
    });
}

#[cfg(test)]
mod shadowing_schema_tests {
    use super::*;

    /// A schema named like the role is found; others and a near name are not.
    #[test]
    fn only_a_schema_named_like_the_role_shadows() {
        let has = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            shadowing_schema("rivet", &has(&["public", "rivet"])),
            Some("rivet")
        );
        assert_eq!(
            shadowing_schema("rivet", &has(&["public", "rivet_x", "pg_catalog"])),
            None
        );
        assert!(shadowing_schema_text("rivet", "rivet", "u").contains("DROP SCHEMA rivet CASCADE"));
    }
}

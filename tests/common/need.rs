//! Cell needs (ADR-0043 S2): a live cell names the stand entries it needs once, and the handle it gets back is its only way to their DSNs.

use super::stand::readiness::{Down, Readiness};
use super::stand::{Entry, Stand, StandError, stand};
pub use super::stand_lock::Scope;
use super::stand_lock::process_locks;
use rivet::config::SourceType;
use std::io::Write;
use std::marker::PhantomData;

/// The variable that turns a declaration into an answer: the cell prints its needs or the named services' state and ends before it connects as a cell.
pub const LIST_VAR: &str = "RIVET_STAND_NEEDS";

/// The value of [`LIST_VAR`] that lists.
pub const LIST_VALUE: &str = "list";

/// The prefix of the [`LIST_VAR`] value that checks the services it names: `check:<service>[,<service>...]`.
pub const CHECK_PREFIX: &str = "check:";

/// Set to `1` by nextest in every test process: the one runner where ending the process after a listing cannot end other tests.
pub const NEXTEST_VAR: &str = "NEXTEST";

/// The first word of a listed line: `RIVET-STAND-NEEDS <cell> <service>[,<service>...]`.
pub const LIST_MARK: &str = "RIVET-STAND-NEEDS";

/// The first word of a checked service that is ready: `RIVET-STAND-UP <service>`.
pub const UP_MARK: &str = "RIVET-STAND-UP";

/// The typed mark every down text starts with, `RIVET-STAND-DOWN <service>: ...`: what the gate reads.
pub const DOWN_MARK: &str = "RIVET-STAND-DOWN";

/// What the value of [`LIST_VAR`] asks of a declaration.
#[derive(Debug, PartialEq, Eq)]
pub enum Asked<'a> {
    Run,
    List,
    Check(Vec<&'a str>),
}

/// The [`Asked`] of the variable's value; any other value runs the cell.
pub fn asked(value: Option<&str>) -> Asked<'_> {
    match value {
        Some(LIST_VALUE) => Asked::List,
        Some(v) => v.strip_prefix(CHECK_PREFIX).map_or(Asked::Run, |named| {
            Asked::Check(named.split(',').filter(|s| !s.is_empty()).collect())
        }),
        None => Asked::Run,
    }
}

/// The first word of the second listed line of a cell that queues: `RIVET-STAND-QUEUES <cell> <service>[,<service>...]`, what dev/pytools/nextest_groups.py reads.
pub const QUEUE_MARK: &str = "RIVET-STAND-QUEUES";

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
    /// The service of every declared entry with the scope its lock is taken in.
    fn scopes() -> Vec<(&'static str, Scope)>;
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
        Held {
            entry: probe_entry(E::NAME, E::SERVICE),
            marker: PhantomData,
        }
    }

    /// The registry entry this handle was probed on.
    pub fn entry(&self) -> &'static Entry {
        self.entry
    }

    /// The `host:port` the entry is reached at, with the process's port override applied.
    pub fn addr(&self) -> String {
        match self.entry.published_at() {
            Some((host, port)) => format!("{host}:{port}"),
            None => panic!("{}: the stand entry publishes no port", E::SERVICE),
        }
    }

    /// The entry's DSN, with the process's port or URL override applied.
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

                fn scopes() -> Vec<(&'static str, Scope)> {
                    vec![(Self::SERVICE, Scope::ObjectsOnly)]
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
    Trino => "trino",
    Spark => "spark",
    ClickHouse => "clickhouse",
    ClickHouseTz => "clickhouse-tz",
    ClickHouseReplica => "clickhouse-replica",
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

impl Needs for () {
    type Held = ();

    fn entries() -> Vec<(&'static str, &'static str)> {
        Vec::new()
    }

    fn scopes() -> Vec<(&'static str, Scope)> {
        Vec::new()
    }

    fn hold() -> Self::Held {}
}

/// The declaration of a cell that changes the server `E`: no other cell uses the entry until this one ends.
#[derive(Debug)]
pub struct Alone<E: StandEntry>(PhantomData<E>);

/// The handle of an entry held alone: what a helper that changes the server asks for.
#[derive(Debug)]
pub struct Sole<E: StandEntry>(Held<E>);

impl<E: StandEntry> std::ops::Deref for Sole<E> {
    type Target = Held<E>;

    fn deref(&self) -> &Held<E> {
        &self.0
    }
}

impl<E: StandEntry> Needs for Alone<E> {
    type Held = Sole<E>;

    fn entries() -> Vec<(&'static str, &'static str)> {
        vec![(E::NAME, E::SERVICE)]
    }

    fn scopes() -> Vec<(&'static str, Scope)> {
        vec![(E::SERVICE, Scope::ServerGlobal)]
    }

    fn hold() -> Sole<E> {
        Sole(Held::probe())
    }
}

/// The declaration of a cell that takes the entry `E` in turn: one such cell at a time, beside the cells that declare plain `E`.
#[derive(Debug)]
pub struct InTurn<E: StandEntry>(PhantomData<E>);

impl<E: StandEntry> Needs for InTurn<E> {
    type Held = Held<E>;

    fn entries() -> Vec<(&'static str, &'static str)> {
        vec![(E::NAME, E::SERVICE)]
    }

    fn scopes() -> Vec<(&'static str, Scope)> {
        vec![(E::SERVICE, Scope::InTurn)]
    }

    fn hold() -> Held<E> {
        Held::probe()
    }
}

impl<A: Needs, B: Needs> Needs for (A, B) {
    type Held = (A::Held, B::Held);

    fn entries() -> Vec<(&'static str, &'static str)> {
        [A::entries(), B::entries()].concat()
    }

    fn scopes() -> Vec<(&'static str, Scope)> {
        [A::scopes(), B::scopes()].concat()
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

    fn scopes() -> Vec<(&'static str, Scope)> {
        [A::scopes(), B::scopes(), C::scopes()].concat()
    }

    fn hold() -> Self::Held {
        (A::hold(), B::hold(), C::hold())
    }
}

/// Probe the entry `service` under the name `name`, stopping with its down text when it is not there.
fn probe_entry(name: &str, service: &str) -> &'static Entry {
    let entry = match stand().entry(service) {
        Ok(entry) => entry,
        Err(e) => panic!("{name}: {e}"),
    };
    let at = entry.published_at();
    require_entry(
        name,
        entry,
        at.as_ref().map(|(host, port)| (host.as_str(), *port)),
    );
    if service == "postgres"
        && let Some(url) = entry.url()
    {
        require_no_shadowing_schema(&url);
    }
    entry
}

/// The (name, service) of the entry a batch cell of `engine` reads: its primary source.
pub fn source_entry(engine: SourceType) -> (&'static str, &'static str) {
    named(stand().primary_source(engine))
}

/// The (name, service) of the entry a stream cell of `engine` reads: its cdc source, or its primary source where it has none.
pub fn stream_entry(engine: SourceType) -> (&'static str, &'static str) {
    named(stand().stream_source(engine))
}

/// The URL of the entry [`stream_entry`] names.
pub fn stream_url(engine: SourceType) -> String {
    let url = stand().stream_source(engine).map(Entry::url);
    url.ok().flatten().expect("a stream source has a dsn")
}

/// The marker name and the service of `entry`.
fn named(entry: Result<&Entry, StandError>) -> (&'static str, &'static str) {
    match entry {
        Ok(entry) => service_entry(&entry.service),
        Err(e) => panic!("{e}"),
    }
}

/// The (name, service) of the entry `service`.
pub fn service_entry(service: &str) -> (&'static str, &'static str) {
    match ENTRIES.iter().find(|(_, s)| *s == service) {
        Some(found) => *found,
        None => panic!("{service}: no marker names the stand entry"),
    }
}

/// [`needs`] of a body that takes its engine as a value: the engine's primary source, then `N`, in one declaration.
pub fn needs_source<N: Needs>(engine: SourceType) -> N::Held {
    needs_beside::<N>(&[source_entry(engine)])
}

/// The scope a stream cell of `engine` takes its stream source in: SQL Server and Oracle run one capture at a time (ADR-0043 H5).
pub fn stream_scope(engine: SourceType) -> Scope {
    if matches!(engine, SourceType::Mssql | SourceType::Oracle) {
        Scope::InTurn
    } else {
        Scope::ObjectsOnly
    }
}

/// [`needs`] of a stream body that takes its engine as a value: the engine's stream source, then `N`, in one declaration.
pub fn needs_stream<N: Needs>(engine: SourceType) -> N::Held {
    needs_streams::<N>(&[engine])
}

/// [`needs`] of a body that reads both the primary source and the stream source of `engine`, then `N`, in one declaration.
pub fn needs_source_and_stream<N: Needs>(engine: SourceType) -> N::Held {
    needs_scoped::<N>(&[
        (stream_entry(engine), stream_scope(engine)),
        (source_entry(engine), Scope::ObjectsOnly),
    ])
}

/// [`needs`] of a body over the streams of several engines: the stream source of each of `kinds`, then `N`, in one declaration.
pub fn needs_streams<N: Needs>(kinds: &[SourceType]) -> N::Held {
    let sources: Vec<_> = kinds
        .iter()
        .map(|e| (stream_entry(*e), stream_scope(*e)))
        .collect();
    needs_scoped::<N>(&sources)
}

/// Declare the entries `sources`, each `(name, service)`, and `N` as one declaration.
pub fn needs_beside<N: Needs>(sources: &[(&'static str, &'static str)]) -> N::Held {
    let shared: Vec<_> = sources.iter().map(|s| (*s, Scope::ObjectsOnly)).collect();
    needs_scoped::<N>(&shared)
}

/// Declare `sources`, each an entry and the scope its lock is taken in, and `N` as one declaration.
pub fn needs_scoped<N: Needs>(sources: &[((&'static str, &'static str), Scope)]) -> N::Held {
    let (named, scoped): (Vec<_>, Vec<_>) = sources
        .iter()
        .map(|(entry, scope)| (*entry, (entry.1, *scope)))
        .unzip();
    let scopes = [scoped, N::scopes()].concat();
    list_and_end(&[named.clone(), N::entries()].concat(), &scopes);
    lock(&scopes);
    for (name, service) in named {
        probe_entry(name, service);
    }
    N::hold()
}

/// Declare the stand entries a cell needs: in list mode print them and end the cell, else stop with the down text of the first one not there and return the handles.
pub fn needs<N: Needs>() -> N::Held {
    list_and_end(&N::entries(), &N::scopes());
    lock(&N::scopes());
    N::hold()
}

/// Whether [`LIST_VAR`] asks for an answer: the cell ends at its declaration, so what it opens before that must change nothing outside.
pub fn answering() -> bool {
    asked(std::env::var(LIST_VAR).ok().as_deref()) != Asked::Run
}

/// Between two steps of a cell that runs for minutes: let the cells that wait for its servers go first. No step may rely on a server the step before it saw.
pub fn between_steps() {
    process_locks(one_cell()).let_waiters_pass();
}

/// Whether this process runs one cell, as nextest starts it.
fn one_cell() -> bool {
    under_nextest(std::env::var(NEXTEST_VAR).ok().as_deref())
}

/// Hold the stand lock of every service of `wanted` until the process ends, stopping when the order could wait for ever.
fn lock(wanted: &[(&str, Scope)]) {
    let containers: Vec<String> = wanted.iter().map(|(s, _)| container_of(s)).collect();
    let named: Vec<(&str, Scope)> = containers
        .iter()
        .zip(wanted)
        .map(|(container, (_, scope))| (container.as_str(), *scope))
        .collect();
    if let Err(refused) = process_locks(one_cell()).take(&named) {
        panic!("{refused}");
    }
}

/// The local container the entry `service` is reached in, stopping with the down text when it runs on another machine.
pub fn container_of(service: &str) -> String {
    let entry = match stand().entry(service) {
        Ok(entry) => entry,
        Err(e) => panic!("{service}: {e}"),
    };
    let name = ENTRIES
        .iter()
        .find(|(_, s)| *s == service)
        .map_or(service, |(name, _)| name);
    entry.publisher().unwrap_or_else(|down| {
        let at = entry.published_at();
        require_entry(name, entry, at.as_ref().map(|(h, p)| (h.as_str(), *p)));
        panic!("{}", down_text(name, &down, &entry.start_hint()))
    })
}

/// Answer and end the cell when [`LIST_VAR`] asks for it, else do nothing.
fn list_and_end(entries: &[(&str, &str)], scopes: &[(&str, Scope)]) {
    let value = std::env::var(LIST_VAR).ok();
    let asked = asked(value.as_deref());
    if asked != Asked::Run {
        answer_and_end(&asked, entries, scopes);
    }
}

/// Print `entries` as the needs of the running cell and those of `scopes` it queues for, or the state of each service a check names, and end the process.
fn answer_and_end(asked: &Asked<'_>, entries: &[(&str, &str)], scopes: &[(&str, Scope)]) -> ! {
    assert!(
        under_nextest(std::env::var(NEXTEST_VAR).ok().as_deref()),
        "{}",
        list_refusal()
    );
    let lines: Vec<String> = match asked {
        Asked::Check(services) => services.iter().map(|s| check_line(stand(), s)).collect(),
        Asked::Run | Asked::List => {
            let thread = std::thread::current();
            let cell = thread.name().unwrap_or("<unnamed test>");
            std::iter::once(list_line(cell, entries))
                .chain(queue_line(cell, scopes))
                .collect()
        }
    };
    let mut out = std::io::stdout().lock();
    for line in lines {
        let _ = writeln!(out, "{line}");
    }
    let _ = out.flush();
    std::process::exit(0);
}

/// The answer line of one checked service of `stand`: UP, or its down text on one line; a name the stand does not hold is DOWN with the registry's refusal.
pub fn check_line(stand: &Stand, service: &str) -> String {
    let down = match stand.entry(service) {
        Ok(entry) => {
            let name = ENTRIES
                .iter()
                .find(|(_, s)| *s == service)
                .map_or(service, |(name, _)| name);
            let at = entry.published_at();
            entry_down(name, entry, at.as_ref().map(|(h, p)| (h.as_str(), *p))).or_else(|| {
                let elsewhere = entry.publisher().err()?;
                Some(down_text(name, &elsewhere, &entry.start_hint()))
            })
        }
        Err(e) => Some(marked(service, &e.to_string())),
    };
    answer_line(service, down.as_deref())
}

/// `RIVET-STAND-UP <service>`, or the down text on one line.
pub fn answer_line(service: &str, down: Option<&str>) -> String {
    down.map_or_else(
        || format!("{UP_MARK} {service}"),
        |text| text.replace('\n', " "),
    )
}

/// Whether the `NEXTEST` value says one test per process.
pub fn under_nextest(value: Option<&str>) -> bool {
    value == Some("1")
}

/// The refusal of list mode outside nextest: a libtest binary shares one process, so a listing must fail the cell, never end the run.
pub fn list_refusal() -> String {
    format!(
        "{LIST_VAR}={LIST_VALUE} and {LIST_VAR}={CHECK_PREFIX}... need `cargo nextest run` (one test per process); this run is not under nextest"
    )
}

/// The listed line of one cell's needs.
pub fn list_line(cell: &str, entries: &[(&str, &str)]) -> String {
    let services: Vec<&str> = entries.iter().map(|(_, service)| *service).collect();
    format!("{LIST_MARK} {cell} {}", services.join(","))
}

/// The listed line of the services one cell holds alone or in turn, or `None` when it queues for none.
pub fn queue_line(cell: &str, scopes: &[(&str, Scope)]) -> Option<String> {
    let queued: std::collections::BTreeSet<&str> = scopes
        .iter()
        .filter(|(_, scope)| *scope != Scope::ObjectsOnly)
        .map(|(service, _)| *service)
        .collect();
    let services = Vec::from_iter(queued).join(",");
    (!services.is_empty()).then(|| format!("{QUEUE_MARK} {cell} {services}"))
}

/// The down text of `name` unless `entry` is ready at `at`, or by container health when `at` is `None`: the one readiness answer of a declaration.
pub fn entry_down(name: &str, entry: &Entry, at: Option<(&str, u16)>) -> Option<String> {
    let readiness = match at {
        Some((host, port)) => entry.readiness_at(host, port),
        None => entry.health(),
    };
    match readiness {
        Readiness::Up => None,
        Readiness::Down(down) => Some(down_text(name, &down, &entry.start_hint())),
    }
}

/// Stop with [`entry_down`]'s text: the one refusal every live path goes through.
pub fn require_entry(name: &str, entry: &Entry, at: Option<(&str, u16)>) {
    if let Some(text) = entry_down(name, entry, at) {
        panic!("{text}");
    }
}

/// Whether the opt-in entry `service` of `stand` is up: a closed port is false, any other DOWN or an unknown entry panics naming it.
pub fn opt_in_alive(stand: &Stand, service: &str) -> bool {
    match stand.entry(service) {
        Ok(entry) => match entry.readiness() {
            Readiness::Down(
                down @ (Down::Unanswered { .. }
                | Down::Stranger { .. }
                | Down::Unhealthy { .. }
                | Down::Elsewhere { .. }),
            ) => panic!("{}", marked(service, &down.to_string())),
            readiness @ (Readiness::Up | Readiness::Down(Down::Closed { .. })) => {
                readiness.of_opt_in()
            }
        },
        Err(e) => panic!("{service}: {e}"),
    }
}

/// The down text of `name` for each cause, behind the mark the gate grades STAND-DOWN.
pub fn down_text(name: &str, down: &Down, hint: &str) -> String {
    match down {
        Down::Closed { service, addr }
        | Down::Unanswered { service, addr, .. }
        | Down::Stranger { service, addr, .. }
        | Down::Elsewhere { service, addr, .. } => {
            marked(service, &unreachable_text(name, addr, down, hint))
        }
        Down::Unhealthy {
            service,
            container,
            status,
        } => marked(service, &unhealthy_text(container, status, hint)),
    }
}

/// `text` behind the down mark of `service`: the one spelling of a down line.
pub fn marked(service: &str, text: &str) -> String {
    format!("{DOWN_MARK} {service}: {text}")
}

/// The words of an entry that does not answer as itself on `addr`.
fn unreachable_text(name: &str, addr: &str, down: &Down, hint: &str) -> String {
    format!(
        "live test requires {name} reachable on {addr}: {down}.\n\
         hint: {hint}\n\
         run `docker compose up -d` in the project root first."
    )
}

/// The words of an entry whose container is not healthy.
fn unhealthy_text(container: &str, status: &str, hint: &str) -> String {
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
    use super::{shadowing_schema, shadowing_schema_text};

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

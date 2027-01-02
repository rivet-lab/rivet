//! **Layer: Execution** — MSSQL / SQL Server source engine.

mod added_columns;
mod arrow_convert;
mod capture_lag;
pub(crate) mod cdc;
pub(crate) mod column_grants;
mod computed_columns;
mod dial;
mod doctor;
mod engine_types;
mod errors;
mod init;
mod instance_catalog;
mod interface;
mod partition_switch;
mod preflight;
mod server_stats;
use crate::mssql::errors::{MSSQL, Ms as _, rows_failed};
use crate::scalar::count_u64;
pub use interface::MssqlEngine;
mod proxy;
mod wire;

pub(crate) use dial::dial;
pub use proxy::MssqlProxyKind;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use chrono::Timelike as _;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
use tokio::runtime::Runtime;
use tokio_util::compat::Compat;

use proxy::{detect_mssql_proxy_kind, warn_proxy_kind};

use crate::answer::Answer;
use crate::config::TlsConfig;
use crate::error::Result;
use crate::source::batch_controller::{AdaptiveBatchController, CapRule, FirstBatch, Held};
use crate::source::catalog::{Catalog, Declared, HoldsNull, declared_nullability, nullability};
use crate::source::cdc::ReadableColumns;
use crate::source::engine_interface::SourceLink;
use crate::source::keyset_key::{UuidKey, uuid_keys};
use crate::source::query::{BuiltQuery, build_export_query};
use crate::source::{BatchSink, ExportRequest, Source, TableIntrospection};
use crate::sql::TableName;
use crate::sql::dialect::SqlEngine;
use crate::types::{ColumnOverrides, TypeMapping};

pub(crate) type MssqlClient = Client<Compat<wire::Wire>>;

/// The server's settings a run records, joined by the unit separator.
const SERVER_CONTEXT_SQL: &str = "SELECT CONCAT(CAST(SERVERPROPERTY('ProductVersion') AS NVARCHAR(128)), CHAR(31), \
     CAST(SERVERPROPERTY('Edition') AS NVARCHAR(128)), CHAR(31), @@LOCK_TIMEOUT, CHAR(31), @@MAX_CONNECTIONS, CHAR(31), \
     CAST(SERVERPROPERTY('Collation') AS NVARCHAR(128)))";

/// SQL Server source.
const SERVER_COUNTERS_GRANTED: &str = "SELECT CAST(CASE WHEN HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER PERFORMANCE STATE') = 1 \
     OR HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE') = 1 THEN 1 ELSE 0 END AS NVARCHAR(1))";

pub struct MssqlSource {
    rt: Runtime,
    /// The open connection; `None` after a cancelled read, whose leftover answer would reach the next one.
    client: Option<MssqlClient>,
    /// What `client` was opened with, to open it again.
    config: Config,
    /// Pooler/gateway classification, sampled once at connect time.
    proxy_kind: MssqlProxyKind,
    /// Whether the export issued `SET LOCK_TIMEOUT` on this connection, so the `Drop` teardown knows to reset it (Epic 18 B2.
    lock_timeout_applied: bool,
    /// The limits [`Source::limit_statements`] put on the statements outside an export.
    limits: crate::tuning::StatementLimits,
    /// Whether an incremental read switched this session to `SNAPSHOT`, so `Drop` resets it.
    snapshot_applied: bool,
    /// Whether the locking-read warning was already emitted on this connection.
    locking_read_warned: bool,
    /// Whether this login may read the server's DMVs, asked once; see [`MssqlSource::server_counters_readable`].
    server_counters: Option<bool>,
    /// What the server said about the columns of this export.
    told_once: ToldOnce,
}

/// What the server said about the columns of an export, asked once over its pages.
#[derive(Default)]
struct ToldOnce {
    /// Catalog hints by relation, kept only when every lookup succeeded.
    catalog_hints: HashMap<String, Arc<arrow_convert::CatalogHints>>,
    /// The answers about uuid text keys, by question.
    uuid_answers: HashMap<String, Option<String>>,
}

/// How an incremental read can see one transaction-consistent state on this database.
#[derive(Debug, PartialEq, Eq)]
enum IncrementalReadIsolation {
    /// `READ_COMMITTED_SNAPSHOT` is on: every statement already reads one snapshot.
    StatementSnapshot,
    /// `ALLOW_SNAPSHOT_ISOLATION` is on: rivet switches the read to `SNAPSHOT`.
    Snapshot,
    /// Neither: locking READ COMMITTED, which can read a concurrent transaction half-applied.
    Locking,
}

/// Classify `sys.databases.snapshot_isolation_state` (1 = ON) and `is_read_committed_snapshot_on`.
fn incremental_read_isolation(snapshot_state: u8, rcsi: bool) -> IncrementalReadIsolation {
    if rcsi {
        IncrementalReadIsolation::StatementSnapshot
    } else if snapshot_state == 1 {
        IncrementalReadIsolation::Snapshot
    } else {
        IncrementalReadIsolation::Locking
    }
}

/// Run a session `SET` as a plain batch: under `sp_executesql` (tiberius `execute`) it reverts on return.
async fn session_set(client: &mut MssqlClient, set: &str) -> tiberius::Result<()> {
    client
        .simple_query(set)
        .await?
        .into_results()
        .await
        .map(drop)
}

/// Whether the catalog of the one table `query` reads, `found` or not, types every column it returns: the table is read whole.
fn catalog_types_every_column(found: bool, query: &str) -> bool {
    let whole = found && crate::sql::strip_select_star_from(query).is_some();
    seeded!("mssql-expression-type-unread-by-the-probe", true, whole)
}

/// The warning an incremental read on a locking-READ-COMMITTED database emits.
fn locking_incremental_read_warning(db: &str) -> String {
    let ident = db.replace(']', "]]");
    format!(
        "mssql: database '{db}' has neither READ_COMMITTED_SNAPSHOT nor ALLOW_SNAPSHOT_ISOLATION on, \
         so this incremental read runs under locking READ COMMITTED: a transaction that commits \
         while the scan runs can be read half-applied, and the rows the scan had already passed \
         can fall behind the new cursor and be skipped by every later run. Fix: \
         `ALTER DATABASE [{ident}] SET ALLOW_SNAPSHOT_ISOLATION ON` (rivet then reads each \
         incremental window from one snapshot), or add a `settle:` window longer than your \
         longest write transaction"
    )
}

impl Drop for MssqlSource {
    /// Pooler-safe session teardown (Epic 18 B2).
    fn drop(&mut self) {
        if let Some(reset) = self.undo() {
            self.told(reset);
        }
    }
}

impl MssqlSource {
    /// The statement that takes back what this source set on its session, `None` when it set nothing.
    fn undo(&self) -> Option<&'static str> {
        match (self.lock_timeout_applied, self.snapshot_applied) {
            (false, false) => None,
            (true, false) => Some("SET LOCK_TIMEOUT -1"),
            (false, true) => Some("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"),
            (true, true) => {
                Some("SET LOCK_TIMEOUT -1; SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            }
        }
    }

    /// Whether the open session took `reset` within two seconds and is as it was opened; a failure is logged.
    fn told(&mut self, reset: &str) -> bool {
        let Self { rt, client, .. } = self;
        let Some(client) = client else { return false };
        let done = rt.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                client.simple_query(reset).await?.into_results().await
            })
            .await
        });
        let taken = matches!(done, Ok(Ok(_)));
        match done {
            Ok(answer) => crate::error::best_effort("mssql: resetting the session", answer),
            Err(late) => crate::error::best_effort::<()>("mssql: resetting the session", Err(late)),
        }
        if taken {
            self.lock_timeout_applied = false;
            self.snapshot_applied = false;
        }
        taken
    }
}

/// Parsed `sqlserver://user[:password]@host[:port]/db` connection parts.
pub(crate) struct MssqlUrl {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: crate::secret::Secret,
    pub database: String,
}

/// The tiberius `Config` for a login, with the shared TLS policy mapped onto its cert-trust knobs.
pub(crate) fn tiberius_config(
    host: &str,
    port: u16,
    database: &str,
    user: &str,
    password: &crate::secret::Secret,
    tls: Option<&TlsConfig>,
) -> Result<Config> {
    let mut config = Config::new();
    config.host(host);
    config.port(port);
    config.database(database);
    config.authentication(AuthMethod::sql_server(user, password.expose()));
    config.command_timeout(None);

    config.encryption(EncryptionLevel::Required);
    match tls {
        Some(cfg) if mssql_trusts_cert_without_verify(cfg) => config.trust_cert(),
        Some(cfg) => {
            crate::source::require_readable_ca(Some(cfg))?;
            if let Some(ca) = cfg.ca_file.as_deref() {
                config.trust_cert_ca(ca);
            }
        }
        None => {
            static WARNED: std::sync::Once = std::sync::Once::new();
            WARNED.call_once(|| {
                log::warn!(target: "rivet::source::mssql",
                    "mssql: connecting with TLS certificate validation disabled \
                     (no `source.tls:` block) — the connection is encrypted but the \
                     server certificate is not verified (MITM not detected). Add \
                     `source.tls: {{ mode: verify-full, ca_file: <ca.pem> }}` to enable \
                     strict validation (or `mode: verify-ca` to skip only hostname checks)."
                );
            });
            config.trust_cert();
        }
    }
    Ok(config)
}

/// Does this TLS posture mean "encrypt, but do NOT verify the certificate"?
pub(crate) fn mssql_trusts_cert_without_verify(cfg: &TlsConfig) -> bool {
    !cfg.checks_certificate()
}

pub(crate) fn parse_mssql_url(url: &str) -> Result<MssqlUrl> {
    let authority = url
        .strip_prefix("sqlserver://")
        .or_else(|| url.strip_prefix("mssql://"))
        .and_then(|_| crate::url_text::authority(url))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::CONFIG_SOURCE_URL_INVALID,
                format!("mssql url must start with sqlserver:// — got {url}"),
            )
        })?;
    let userinfo = authority.userinfo.ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            format!(
                "mssql url missing user@host: {url}. A `/`, `?` or `#` in the user or the \
                 password is written %2F, %3F or %23"
            ),
        )
    })?;
    let (user, password) = match userinfo.split_once(':') {
        Some((u, p)) => (
            crate::url_text::pct_decode(u),
            crate::url_text::pct_decode(p),
        ),
        None => (crate::url_text::pct_decode(userinfo), String::new()),
    };
    let hostport = authority.hosts;
    let database = {
        let raw = authority.rest.strip_prefix('/').unwrap_or_default();
        seeded!(
            "url-part-read-raw",
            raw.to_string(),
            crate::url_text::pct_decode(raw)
        )
    };
    let (host, port) = crate::url_text::split_host_port(hostport, 1433).map_err(|p| {
        crate::error::coded(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            format!("mssql url port not a number: {p}"),
        )
    })?;
    if database.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_URL_INVALID,
            "mssql url must include a database: sqlserver://user:pass@host:port/<db>"
        );
    }
    Ok(MssqlUrl {
        host: host.to_string(),
        port,
        user,
        password: password.into(),
        database,
    })
}

/// Refuse the parameters of `url`, which would be sent to the server as part of the database's name.
fn refuse_url_parameters(url: &str) -> Result<()> {
    let rest = crate::url_text::authority(url).map_or("", |a| a.rest);
    let Some((_, parameters)) = rest.split_once('?') else {
        return Ok(());
    };
    let first = parameters.split(['=', '&']).next().unwrap_or_default();
    crate::rivet_bail!(
        crate::error::codes::CONFIG_SOURCE_URL_INVALID,
        "mssql: a sqlserver:// url takes no parameters, and this one has `?{first}`. Remove the \
         `?` and everything after it: TLS is set by `tls:` of the source (`mode`, `ca_file`, \
         `accept_invalid_certs`). A `?` in the database's own name is written `%3F`"
    )
}

impl MssqlSource {
    /// Connect to SQL Server, honouring the shared `TlsConfig`.
    pub fn connect_with_tls(url: &str, tls: Option<&TlsConfig>) -> Result<Self> {
        crate::source::require_tls_or_loopback(url, tls)?;
        let parts = parse_mssql_url(url)?;
        refuse_url_parameters(url)?;
        let config = tiberius_config(
            &parts.host,
            parts.port,
            &parts.database,
            &parts.user,
            &parts.password,
            tls,
        )?;

        let rt = crate::source::driver_runtime(
            "mssql",
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build(),
        )?;

        let client = rt.block_on(dial(config.clone(), url))?;

        let mut src = Self {
            rt,
            client: Some(client),
            config,
            proxy_kind: MssqlProxyKind::Direct,
            lock_timeout_applied: false,
            limits: Default::default(),
            snapshot_applied: false,
            locking_read_warned: false,
            server_counters: None,
            told_once: ToldOnce::default(),
        };
        src.scalar_read("SELECT 1")?;
        let (rt, client) = src.session()?;
        let kind = detect_mssql_proxy_kind(rt, client);
        warn_proxy_kind(kind);
        src.proxy_kind = kind;
        Ok(src)
    }

    /// The connection the run keeps to `source`, or a new one.
    pub(crate) fn lent(source: SourceLink<'_>) -> Result<Self> {
        let kept = seeded!(
            "cdc-question-on-a-connection-of-its-own",
            None,
            source.kept_as()
        );
        match kept {
            Some(src) => Ok(src),
            None => Self::connect_with_tls(source.url, source.tls),
        }
    }

    /// Leave this connection, which answered all it was asked, to the run that reads `source`.
    pub(crate) fn leave(self, source: SourceLink<'_>) {
        source.kept.give(Box::new(self));
    }

    /// The runtime and the open connection, opened again when a cancelled read closed it.
    pub(crate) fn session(&mut self) -> Result<(&Runtime, &mut MssqlClient)> {
        let client = match self.client.take() {
            Some(open) => open,
            None => {
                let at = format!("mssql://{}", self.config.get_addr());
                self.rt.block_on(dial(self.config.clone(), &at))?
            }
        };
        Ok((&self.rt, self.client.insert(client)))
    }

    /// What `read` answers on the open connection within `statement_timeout_s` seconds (0 = no limit); a read stopped at the limit is cancelled on the server and its connection closed.
    fn answer_within<T>(
        &mut self,
        statement_timeout_s: u64,
        read: impl AsyncFnOnce(&mut MssqlClient) -> Result<T>,
    ) -> Result<T> {
        let (rt, client) = self.session()?;
        let answer = rt.block_on(within(time_limit(statement_timeout_s), read(client)));
        self.finished(statement_timeout_s, answer)
    }

    /// What a read under a limit of `statement_timeout_s` seconds answered; one stopped at the limit (`None`) is cancelled on the server and its connection closed.
    fn finished<T>(&mut self, statement_timeout_s: u64, answer: Option<Result<T>>) -> Result<T> {
        if let Some(answer) = answer {
            return answer;
        }
        let (rt, client) = self.session()?;
        crate::error::best_effort(
            "mssql: cancelling a query past its limit",
            rt.block_on(async { tokio::time::timeout(CANCEL_WAIT, client.cancel_query()).await }),
        );
        self.hang_up();
        Err(crate::source::StatementDurationTimeout::mssql(statement_timeout_s).into())
    }

    /// Close the connection with whatever answer is still on its way, which the server then stops sending.
    fn hang_up(&mut self) {
        self.client = None;
        self.lock_timeout_applied = false;
        self.snapshot_applied = false;
    }

    /// Give this session `SET LOCK_TIMEOUT` of `seconds`; 0 takes back the one it was given.
    fn apply_lock_timeout(&mut self, seconds: u64) -> Result<()> {
        let set = match (seconds, self.lock_timeout_applied) {
            (0, false) => return Ok(()),
            (0, true) => "SET LOCK_TIMEOUT -1".to_string(),
            _ => format!("SET LOCK_TIMEOUT {}", seconds * 1000),
        };
        let (rt, client) = self.session()?;
        rt.block_on(session_set(client, &set)).map_err(|e| {
            crate::error::coded_driver(
                crate::error::codes::SOURCE_QUERY_FAILED,
                &MSSQL,
                "mssql: SET LOCK_TIMEOUT failed",
                e,
            )
        })?;
        self.lock_timeout_applied = seconds > 0;
        Ok(())
    }

    /// Expose the proxy classification for diagnostics (preflight, integration tests).
    pub fn proxy_kind(&self) -> MssqlProxyKind {
        self.proxy_kind
    }

    /// Decide whether this incremental read runs under `SNAPSHOT`; warn once when it cannot and the request reads rows to deliver.
    fn prepare_incremental_isolation(&mut self, delivers: bool) -> Result<bool> {
        let (rt, client) = self.session()?;
        let (db, snapshot_state, rcsi) = rt.block_on(async {
            let row = client
                .query(
                    "SELECT DB_NAME(), snapshot_isolation_state, is_read_committed_snapshot_on \
                     FROM sys.databases WHERE database_id = DB_ID()",
                    &[],
                )
                .await
                .map_err(|e| {
                    crate::error::coded_driver(
                        crate::error::codes::SOURCE_QUERY_FAILED,
                        &MSSQL,
                        "mssql: reading the database isolation options failed",
                        e,
                    )
                })?
                .into_row()
                .await
                .map_err(|e| {
                    crate::error::coded_driver(
                        crate::error::codes::SOURCE_QUERY_FAILED,
                        &MSSQL,
                        "mssql: reading the database isolation options failed",
                        e,
                    )
                })?
                .ok_or_else(|| {
                    crate::error::coded(
                        crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                        "mssql: sys.databases has no row for the current database".to_string(),
                    )
                })?;
            Ok::<_, anyhow::Error>((
                row.get::<&str, _>(0).unwrap_or_default().to_string(),
                row.get::<u8, _>(1).unwrap_or(0),
                row.get::<bool, _>(2).unwrap_or(false),
            ))
        })?;
        match incremental_read_isolation(snapshot_state, rcsi) {
            IncrementalReadIsolation::Snapshot => {
                self.snapshot_applied = true;
                Ok(true)
            }
            IncrementalReadIsolation::StatementSnapshot => Ok(false),
            IncrementalReadIsolation::Locking => {
                if delivers && !self.locking_read_warned {
                    self.locking_read_warned = true;
                    log::warn!(target: "rivet::source::mssql", "{}", locking_incremental_read_warning(&db));
                }
                Ok(false)
            }
        }
    }

    /// The server's answer to `sql`, a question about a uuid text key, asked once in an export.
    fn uuid_answer(&mut self, sql: &str) -> Result<Option<String>> {
        if let Some(known) = self.told_once.uuid_answers.get(sql) {
            return Ok(known.clone());
        }
        let answer = self.scalar_read(sql)?;
        self.told_once
            .uuid_answers
            .insert(sql.to_string(), answer.clone());
        Ok(answer)
    }

    /// The first value `sql` answers with, as text, within the limit of a question.
    fn scalar_read(&mut self, sql: &str) -> Result<Option<String>> {
        self.scalar_within(sql, self.limits.question_timeout_s)
    }

    /// The first value `sql` answers with, as text, within `statement_timeout_s` (0 = no limit).
    fn scalar_within(&mut self, sql: &str, statement_timeout_s: u64) -> Result<Option<String>> {
        self.answer_within(statement_timeout_s, async |client| {
            scalar_on(client, sql).await
        })
        .map_err(crate::source::StatementDurationTimeout::of_a_question)
    }

    /// The declared facts of the columns `query` returns: the catalog's for a table read whole, and the server's description of any other statement over them.
    fn mssql_catalog_hints_opt(&mut self, query: &str) -> Option<Arc<arrow_convert::CatalogHints>> {
        let table = self.table_catalog_hints(query);
        if catalog_types_every_column(table.is_some(), query) {
            return table;
        }
        if let Some(hints) = self.told_once.catalog_hints.get(query) {
            return Some(Arc::clone(hints));
        }
        let described = match self.described_result_columns(query) {
            Ok(columns) if columns.is_empty() => return table,
            Ok(columns) => columns,
            Err(e) => {
                log::debug!(target: "rivet::source::mssql", "mssql: the query was not described: {e:#}");
                return table;
            }
        };
        let decimals = table.map(|t| t.decimals.clone()).unwrap_or_default();
        let hints = Arc::new(arrow_convert::CatalogHints::described(decimals, &described));
        self.told_once
            .catalog_hints
            .insert(query.to_string(), Arc::clone(&hints));
        Some(hints)
    }

    /// The name, system type and scale of each column the server says `query` returns; empty when it cannot describe it.
    fn described_result_columns(&mut self, query: &str) -> Result<Vec<(String, i32, u8)>> {
        let sql = format!(
            "SELECT name, system_type_id, scale \
             FROM sys.dm_exec_describe_first_result_set(N'{}', NULL, 0) \
             WHERE name IS NOT NULL AND system_type_id IS NOT NULL",
            query.replace('\'', "''")
        );
        let failed = |e| {
            crate::error::coded_driver(
                crate::error::codes::SOURCE_QUERY_FAILED,
                &MSSQL,
                "mssql: describing the query's columns failed",
                e,
            )
        };
        let (rt, client) = self.session()?;
        let rows = rt.block_on(async {
            let answer = client.query(sql.as_str(), &[]).await.map_err(failed)?;
            answer.into_first_result().await.map_err(failed)
        })?;
        Ok(rows
            .iter()
            .filter_map(|row| {
                Some((
                    row.try_get::<&str, _>(0).ok()??.to_string(),
                    row.try_get(1).ok()??,
                    row.try_get(2).ok()??,
                ))
            })
            .collect())
    }

    /// The catalog facts of a simple single-table `SELECT … FROM [schema.]table`: declared decimal `(precision, scale)` and the `datetime2` / `datetimeoffset` columns finer than a microsecond.
    fn table_catalog_hints(&mut self, query: &str) -> Option<Arc<arrow_convert::CatalogHints>> {
        let table = parse_mssql_simple_from_table(query)?;
        let cached = seeded!(
            "mssql-catalog-hints-per-chunk",
            None,
            self.told_once.catalog_hints.get(&table)
        );
        if let Some(hints) = cached {
            return Some(Arc::clone(hints));
        }
        if let Some(hints) = self.table_hints_at_once(&table) {
            let hints = Arc::new(hints);
            self.told_once
                .catalog_hints
                .insert(table, Arc::clone(&hints));
            return Some(hints);
        }
        let mut complete = true;
        let (numbers, decimals) = match self.fetch_column_facts(&table) {
            Ok(facts) => facts,
            Err(e) => {
                complete = false;
                log::warn!(target: "rivet::source::mssql",
                    "mssql decimal catalog lookup failed for {table} — decimal scale \
                     will fall back to first-batch inference (declare it with a `columns:` \
                     override if an all-NULL first batch truncates it): {e}"
                );
                Default::default()
            }
        };
        let fine_timestamps = match finer_than_microsecond_columns(self, TableName::written(&table))
        {
            Ok(v) => v.into_iter().map(|(name, _)| name).collect(),
            Err(e) => {
                complete = false;
                log::warn!(target: "rivet::source::mssql",
                    "mssql timestamp-scale catalog lookup failed for {table} — a \
                     datetime2(7) column is read from its first batch instead: {e}"
                );
                std::collections::HashSet::new()
            }
        };
        let fine_times = match self.scalar_read(&finer_time_sql(TableName::written(&table))) {
            Ok(v) => v
                .map(|s| split_char31(&s))
                .unwrap_or_default()
                .into_iter()
                .collect(),
            Err(e) => {
                complete = false;
                log::warn!(target: "rivet::source::mssql",
                    "mssql time-scale catalog lookup failed for {table} — a time(7) \
                     column is read from its first batch instead: {e}"
                );
                std::collections::HashSet::new()
            }
        };
        let hints = Arc::new(arrow_convert::CatalogHints {
            decimals,
            scales: HashMap::new(),
            fine_timestamps,
            fine_times,
            numbers,
            from_statement: false,
            complete,
        });
        if seeded!("mssql-catalog-hints-failed-lookup-cached", true, complete) {
            self.told_once
                .catalog_hints
                .insert(table, Arc::clone(&hints));
        }
        Some(hints)
    }

    /// The three catalog facts of `table` asked in one exchange; `None` when the server refuses any of them, so each is asked by itself.
    fn table_hints_at_once(&mut self, table: &str) -> Option<arrow_convert::CatalogHints> {
        let name = TableName::written(table);
        let asked = format!(
            "{}; {}; {}",
            column_facts_sql(name),
            finer_than_microsecond_sql(name),
            finer_time_sql(name)
        );
        let (rt, client) = self.session().ok()?;
        let told = rt.block_on(async {
            client
                .simple_query(asked.as_str())
                .await
                .ok()?
                .into_results()
                .await
                .ok()
        })?;
        let [facts, timestamps, times] = told.as_slice() else {
            return None;
        };
        let (numbers, decimals) = column_facts_of(facts).ok()?;
        Some(arrow_convert::CatalogHints {
            numbers,
            decimals,
            scales: HashMap::new(),
            fine_timestamps: joined_columns(timestamps).ok()?,
            fine_times: joined_columns(times).ok()?,
            from_statement: false,
            complete: true,
        })
    }

    /// Probe `sys.columns` for what [`column_facts_sql`] tells of each column.
    fn fetch_column_facts(&mut self, table: &str) -> Result<ColumnFacts> {
        let sql = column_facts_sql(TableName::written(table));
        let (rt, client) = self.session()?;
        let rows = rt.block_on(async {
            client
                .query(sql.as_str(), &[])
                .await
                .map_err(|e| {
                    crate::error::coded_driver(
                        crate::error::codes::SOURCE_QUERY_FAILED,
                        &MSSQL,
                        "mssql: sys.columns probe failed",
                        e,
                    )
                })?
                .into_first_result()
                .await
                .map_err(|e| {
                    crate::error::coded_driver(
                        crate::error::codes::SOURCE_QUERY_FAILED,
                        &MSSQL,
                        "mssql: reading sys.columns rows failed",
                        e,
                    )
                })
        })?;

        column_facts_of(&rows).ms()
    }
}

/// Convert `sys.columns` `(precision, scale)` into Rivet `decimal(p, s)` parameters, rejecting anything outside the bounds the YAML overrides accept.
fn catalog_decimal_to_params(precision: u8, scale: u8) -> Option<(u8, i8)> {
    if precision == 0 || precision > 38 {
        return None;
    }
    if scale > precision {
        return None;
    }
    Some((precision, i8::try_from(scale).ok()?))
}

/// The bracketed `[schema].[table]`, or `[table]` when no schema is written, of a simple single-table T-SQL `SELECT … FROM [schema.]table` (no joins, no comma list, no subquery in `FROM`).
fn parse_mssql_simple_from_table(query: &str) -> Option<String> {
    let parts = crate::sql::single_relation(query, false)?;
    let written = parts.rchunks(2).next()?;
    (parts.len() <= 3).then(|| bracketed(written.iter().map(|part| part.name.as_str())))
}

/// The catalog read of what the relation `query` reads declares of the column that `column` is a bare reference to, in the form of [`Declared::read`]; `None` for an expression, or a query of more.
fn declared_sql(query: &str, column: &str) -> Option<String> {
    let table = parse_mssql_simple_from_table(query)?;
    let base = seeded!(
        "cursor-nullability-not-traced-to-its-source-column",
        Some(column.to_string()),
        crate::sql::bare_column_source(query, column).map(|part| part.name)
    )?;
    Some(format!(
        "SELECT CASE c.is_nullable WHEN 1 THEN 'Y' ELSE 'N' END + CASE o.type WHEN 'U' THEN 'T' ELSE '' END \
         FROM sys.columns c JOIN sys.objects o ON o.object_id = c.object_id \
         WHERE c.object_id = {} AND c.name = N'{}'",
        object_id(TableName::written(&table)),
        base.replace('\'', "''")
    ))
}

/// Whether each row of `query` is a row of the relation it names, in a catalog the session can read.
fn rows_of_the_relation(query: &str) -> bool {
    let named = crate::sql::single_relation(query, false).map_or(3, |name| name.len());
    crate::sql::rows_of_one_relation(query) && named <= 2
}

/// `parts` bracketed and joined by dots.
fn bracketed<'a>(parts: impl IntoIterator<Item = &'a str>) -> String {
    let quoted: Vec<String> = parts
        .into_iter()
        .map(|part| crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Mssql, part))
        .collect();
    quoted.join(".")
}

/// The catalog number of `table` as the login's own `SELECT` resolves the name: a bare one in the login's default schema first, then in `dbo`.
fn object_id(table: TableName<'_>) -> String {
    let table = table.as_written();
    let table = seeded!(
        "bare-table-name-read-in-a-fixed-schema",
        match table.contains('.') {
            true => table.to_string(),
            false => format!("dbo.{table}"),
        },
        table.replace('\'', "''")
    );
    format!("OBJECT_ID(N'{table}')")
}

/// How long a cancelled read may take to stop on the server before its connection is closed.
const CANCEL_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// The first cell of `sql`'s first row on `client`.
async fn scalar_on(client: &mut MssqlClient, sql: &str) -> Result<Option<String>> {
    let row = client
        .query(sql, &[])
        .await
        .map_err(|e| {
            crate::error::coded_driver(
                crate::error::codes::SOURCE_QUERY_FAILED,
                &MSSQL,
                "mssql: scalar query failed",
                e,
            )
        })?
        .into_row()
        .await
        .map_err(|e| rows_failed("mssql: reading scalar row failed", e))?;
    Ok(row.and_then(|r| scalar_to_string(&r)))
}

/// The read of the schema each name of `relations` is found in, a synonym followed to the object it stands for, joined by `CHAR(31)` in their order (empty for a name that finds nothing); `None` when nothing is asked.
fn schemas_of_sql(relations: &[Vec<crate::sql::NamePart>]) -> Option<String> {
    let reads: Vec<String> = relations
        .iter()
        .map(|name| {
            format!(
                "COALESCE((SELECT CAST(COALESCE(NULLIF(PARSENAME(s.base_object_name, 3), DB_NAME()) + N'.', N'') \
                 + COALESCE(PARSENAME(s.base_object_name, 2), SCHEMA_NAME(o.schema_id)) + NCHAR(30) \
                 + COALESCE(CAST(CASE o.type WHEN 'U' THEN o.object_id \
                 WHEN 'SN' THEN OBJECT_ID(s.base_object_name, N'U') END AS nvarchar(11)), N'') + NCHAR(30) + DB_NAME() AS nvarchar(max)) \
                 FROM sys.objects o LEFT JOIN sys.synonyms s ON s.object_id = o.object_id \
                 WHERE o.object_id = {} AND o.type IN ('U', 'V', 'SN')), N'')",
                object_id(TableName::written(&bracketed(name.iter().map(|p| p.name.as_str()))))
            )
        })
        .collect();
    (!reads.is_empty()).then(|| format!("SELECT {}", reads.join(" + CHAR(31) + ")))
}

impl Catalog for MssqlSource {
    fn type_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<TypeMapping>> {
        let wrapped = format!("SELECT * FROM ({query}) AS _rivet_q WHERE 1 = 0");
        mappings_of_empty(self, &wrapped, query, column_overrides)
    }

    fn statement_mappings(
        &mut self,
        query: &crate::sql::Statement,
        column_overrides: &ColumnOverrides,
    ) -> Result<Vec<crate::types::TypeMapping>> {
        if seeded!("mssql-check-describes-a-derived-table", true, false) {
            return self.type_mappings(query, column_overrides);
        }
        let (columns, rows) = answer_of(self, &derived_or_told_sql(query))?;
        if columns.first().is_none_or(|c| c.name() != TOLD) {
            return mappings_of(self, (columns, rows), query, column_overrides);
        }
        match StatementTold::of(&rows.map_err(query_failed)?)? {
            StatementTold::Columns(columns) => {
                mappings_of_empty(self, &typed_empty_sql(&columns), query, column_overrides)
            }
            StatementTold::NoResultSet => Err(no_result_set()),
            StatementTold::UnknownUntilItRuns(why) => {
                Err(crate::source::StatementNotDescribed::new(format!("SQL Server: {why}")).into())
            }
            StatementTold::Refused => Err(StatementTold::refusal(self, query)),
        }
    }

    fn primary_key(&mut self, table: TableName<'_>) -> Result<Option<Vec<String>>> {
        let sql = format!(
            "SELECT STRING_AGG(c.name, CHAR(31)) WITHIN GROUP (ORDER BY ic.key_ordinal) \
             FROM sys.indexes i \
             JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id \
             JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id \
             WHERE i.is_primary_key = 1 AND {} AND i.object_id = {}",
            seeded!("unheld-key-told-as-a-key", "1 = 1", "i.is_disabled = 0"),
            object_id(table)
        );
        Ok(crate::source::split_key_list(self.scalar_read(&sql)?))
    }

    fn readable_columns(&mut self, table: TableName<'_>) -> Result<Option<ReadableColumns>> {
        column_grants::readable_relation(self, table.as_written())
            .map(|(_, _, r)| r)
            .map(Some)
    }

    fn column_nullable(
        &mut self,
        query: &crate::sql::Statement,
        column: &str,
    ) -> Result<Answer<(), HoldsNull>> {
        if seeded!(
            "cursor-nullability-claimed-without-the-table-catalog",
            true,
            false
        ) {
            return Ok(nullability(self.described_nullable(query, column)?));
        }
        let declared = match declared_sql(query, column) {
            Some(sql) => self.query_scalar(&crate::sql::Statement::spelled_by_owner(sql))?,
            None => None,
        };
        let declared = Declared::read(declared.as_deref());
        declared_nullability(declared, rows_of_the_relation(query), || {
            self.described_nullable(query, column)
        })
    }

    fn finer_than_microsecond_columns(&mut self, table: TableName<'_>) -> Result<Vec<String>> {
        Ok(finer_than_microsecond_columns(self, table)?
            .into_iter()
            .map(|(column, _)| column)
            .collect())
    }

    fn finer_than_microsecond_in_query(
        &mut self,
        query: &crate::sql::Statement,
    ) -> Result<Vec<String>> {
        describe_refusal(self.scalar_read(&describe_error_sql(query))?)?;
        Ok(self
            .scalar_read(&finer_than_microsecond_in_query_sql(query))?
            .map(|s| split_char31(&s))
            .unwrap_or_default())
    }

    fn refuse_read(
        &mut self,
        _query: &crate::sql::Statement,
        _cursor: Option<&crate::source::cursor_plan::IncrementalCursorPlan>,
    ) -> Result<()> {
        Ok(())
    }

    fn native_column_types(&mut self, _table: TableName<'_>) -> Result<Vec<(String, String)>> {
        Ok(Vec::new())
    }

    fn filled_without_a_change(
        &mut self,
        _table: TableName<'_>,
        _added: &[String],
        _under_grants: bool,
    ) -> Result<Vec<crate::source::catalog::Filled>> {
        Ok(Vec::new())
    }

    fn held_by_older_rows(
        &mut self,
        table: TableName<'_>,
        added: &[String],
    ) -> Result<Vec<crate::source::catalog::Filled>> {
        added_columns::held_by_older_rows(self, table, added)
    }

    fn column_marks(
        &mut self,
        _table: TableName<'_>,
    ) -> Result<Vec<crate::source::catalog::ColumnMark>> {
        Ok(Vec::new())
    }

    fn captured_relations(
        &mut self,
        _captured: &[String],
    ) -> Result<Vec<Option<Vec<crate::sql::NamePart>>>> {
        Ok(Vec::new())
    }

    fn schemas_of(
        &mut self,
        relations: &[Vec<crate::sql::NamePart>],
    ) -> Result<Vec<Option<crate::sql::FoundRelation>>> {
        let Some(sql) = schemas_of_sql(relations) else {
            return Ok(Vec::new());
        };
        let found = self.scalar_read(&sql)?.unwrap_or_default();
        Ok(crate::sql::answers_of(&found))
    }

    fn captured_facts(
        &mut self,
        _tables: &[crate::source::catalog::CapturedTable],
    ) -> Result<Vec<Option<crate::source::catalog::CapturedFacts>>> {
        Ok(Vec::new())
    }
}

impl MssqlSource {
    /// Whether `column` of `query` may hold NULL as the server describes the statement; `None` when it does not say.
    fn described_nullable(&mut self, query: &str, column: &str) -> Result<Option<bool>> {
        let describe = format!(
            "EXEC sp_describe_first_result_set @tsql = N'{}', @params = NULL, @browse_information_mode = 0",
            query.replace('\'', "''")
        );
        let (rt, client) = self.session()?;
        rt.block_on(async {
            let rows = client
                .query(describe.as_str(), &[])
                .await
                .map_err(|e| {
                    crate::error::coded_driver(
                        crate::error::codes::SOURCE_QUERY_FAILED,
                        &MSSQL,
                        "mssql: result-set description failed",
                        e,
                    )
                })?
                .into_first_result()
                .await
                .map_err(|e| {
                    crate::error::coded_driver(
                        crate::error::codes::SOURCE_QUERY_FAILED,
                        &MSSQL,
                        "mssql: reading the result-set description failed",
                        e,
                    )
                })?;
            Ok(rows
                .iter()
                .find(|r| r.get::<&str, _>("name") == Some(column))
                .and_then(|r| r.get::<bool, _>("is_nullable")))
        })
    }
}

impl Source for MssqlSource {
    fn pin_incarnation(&mut self, _collection: &str, _incarnation: &str) {}

    fn key_sampler(&mut self) -> Option<&mut dyn crate::source::KeySampler> {
        None
    }

    fn renew(&mut self, ask: bool) -> bool {
        self.limits = Default::default();
        self.told_once = ToldOnce::default();
        self.locking_read_warned = false;
        match self.undo().or(ask.then_some("SELECT 1")) {
            Some(question) => self.told(question),
            None => self.client.is_some(),
        }
    }

    fn replication_slot_exists(&mut self, _slot: &str) -> Result<bool> {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
            "replication slots are not supported for this source"
        )
    }

    fn refuse_unstreamable(&mut self, _table: TableName<'_>) -> Result<()> {
        Ok(())
    }

    fn types(&self) -> &'static dyn crate::types::EngineTypes {
        &MssqlEngine
    }

    fn catalog(&mut self) -> &mut dyn Catalog {
        self
    }

    fn introspect_for_chunking(
        &mut self,
        qualified_table: TableName<'_>,
    ) -> Result<TableIntrospection> {
        introspect_mssql_on(self, qualified_table)
    }

    fn export(&mut self, request: &ExportRequest<'_>, sink: &mut dyn BatchSink) -> Result<()> {
        let built: BuiltQuery = build_export_query(request, crate::sql::dialect::SqlEngine::Mssql)?;
        let sql = built.sql.clone();
        let statement_timeout_s = request.tuning.statement_timeout_s;
        self.apply_lock_timeout(request.tuning.lock_timeout_s)?;

        let hint_query = request.catalog_hint_query.unwrap_or(request.query);
        let catalog_hints = self.mssql_catalog_hints_opt(hint_query);
        let uuid_keys = uuid_keys(SqlEngine::Mssql, request, |sql| self.uuid_answer(sql))?;

        let snapshot_read = request.incremental.is_some()
            && self.prepare_incremental_isolation(request.edge.is_none())?;

        let (rt, client) = self.session()?;
        if snapshot_read {
            rt.block_on(session_set(
                client,
                "SET TRANSACTION ISOLATION LEVEL SNAPSHOT",
            ))
            .map_err(|e| {
                crate::error::coded_driver(
                    crate::error::codes::SOURCE_QUERY_FAILED,
                    &MSSQL,
                    "mssql: SET TRANSACTION ISOLATION LEVEL SNAPSHOT failed",
                    e,
                )
            })?;
        }

        let read = BatchRead::of((request, uuid_keys), catalog_hints, sink);
        let (rt, client) = self.session()?;
        match rows_into(rt, client, &sql, time_limit(statement_timeout_s), read) {
            RowsEnd::Answered(answer) => self.finished(statement_timeout_s, answer)?,
            RowsEnd::Refused(refusal) => {
                self.hang_up();
                return Err(refusal);
            }
        }
        if snapshot_read {
            let (rt, client) = self.session()?;
            rt.block_on(session_set(
                client,
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            ))
            .map_err(|e| {
                crate::error::coded_driver(
                    crate::error::codes::SOURCE_QUERY_FAILED,
                    &MSSQL,
                    "mssql: resetting the isolation level failed",
                    e,
                )
            })?;
        }
        self.snapshot_applied = false;
        Ok(())
    }

    fn query_scalar(&mut self, sql: &crate::sql::Statement) -> Result<Option<String>> {
        self.scalar_read(sql)
    }

    fn query_scalar_within(
        &mut self,
        sql: &crate::sql::Statement,
        statement_timeout_s: u64,
    ) -> Result<Option<String>> {
        self.scalar_within(sql, statement_timeout_s)
    }

    fn limit_statements(&mut self, limits: crate::tuning::StatementLimits) -> Result<()> {
        self.limits = limits;
        self.apply_lock_timeout(limits.lock_timeout_s)
    }

    fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        MssqlSource::harm_counters(self)
    }

    fn sample_governor_pressure(&mut self) -> Option<u64> {
        if !self.server_counters_readable() {
            return None;
        }
        let (rt, client) = self.session().ok()?;
        let sql = "SELECT cntr_value FROM sys.dm_os_performance_counters \
                   WHERE counter_name LIKE 'Log Flush Waits%' AND instance_name = '_Total'";
        rt.block_on(async {
            let row = client.query(sql, &[]).await.ok()?.into_row().await.ok()??;
            row.get::<i64, _>(0).map(count_u64)
        })
    }

    fn server_context(&mut self) -> Option<String> {
        let told = self.scalar_read(SERVER_CONTEXT_SQL).unwrap_or_default();
        Some(settings_told(told.as_deref().unwrap_or_default()).to_string())
    }
}

impl MssqlSource {
    /// Snapshot lock-wait counters from `sys.dm_os_wait_stats` (LCK_* waits).
    pub fn harm_counters(&mut self) -> Option<Vec<(String, i64)>> {
        if !self.server_counters_readable() {
            return None;
        }
        let (rt, client) = self.session().ok()?;
        let sql = "SELECT (SELECT SUM(waiting_tasks_count) FROM sys.dm_os_wait_stats \
                           WHERE wait_type LIKE 'LCK%'), \
                          (SELECT SUM(wait_time_ms) FROM sys.dm_os_wait_stats \
                           WHERE wait_type LIKE 'LCK%'), \
                          (SELECT SUM(total_logical_reads) FROM sys.dm_exec_query_stats), \
                          SUM(CASE WHEN RTRIM(counter_name) = 'Page lookups/sec' \
                               AND object_name LIKE '%Buffer Manager%' THEN cntr_value END), \
                          SUM(CASE WHEN RTRIM(counter_name) = 'Page reads/sec' \
                               AND object_name LIKE '%Buffer Manager%' THEN cntr_value END), \
                          SUM(CASE WHEN RTRIM(counter_name) = 'Worktables Created/sec' \
                               AND object_name LIKE '%Access Methods%' THEN cntr_value END), \
                          SUM(CASE WHEN RTRIM(counter_name) = 'Workfiles Created/sec' \
                               AND object_name LIKE '%Access Methods%' THEN cntr_value END) \
                   FROM sys.dm_os_performance_counters";
        rt.block_on(async {
            let row = client.query(sql, &[]).await.ok()?.into_row().await.ok()??;
            let names = [
                "mssql_lock_waits",
                "mssql_lock_wait_ms",
                "mssql_logical_reads",
                "mssql_page_lookups",
                "mssql_page_reads",
                "mssql_worktables_created",
                "mssql_workfiles_created",
            ];
            Some(
                names
                    .iter()
                    .enumerate()
                    .filter_map(|(i, n)| row.get::<i64, _>(i).map(|v| ((*n).to_string(), v)))
                    .collect(),
            )
        })
    }

    /// Whether this login may read `sys.dm_os_performance_counters` and the other server DMVs, asked once per connection.
    fn server_counters_readable(&mut self) -> bool {
        if let Some(known) = self.server_counters {
            return known;
        }
        let readable = self
            .scalar_read(SERVER_COUNTERS_GRANTED)
            .ok()
            .flatten()
            .is_some_and(|v| {
                seeded!(
                    "mssql-denied-counters-queried",
                    v.trim() != "x",
                    v.trim() == "1"
                )
            });
        self.server_counters = Some(readable);
        readable
    }

    /// Does the current login hold `VIEW SERVER STATE` — the permission [`harm_counters`] needs?
    pub(crate) fn has_view_server_state(&mut self) -> Option<bool> {
        let (rt, client) = self.session().ok()?;
        rt.block_on(async {
            let row = client
                .query(
                    "SELECT HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE')",
                    &[],
                )
                .await
                .ok()?
                .into_row()
                .await
                .ok()??;
            row.get::<i32, _>(0).map(|v| v == 1)
        })
    }

    /// One-shot CDC health probe for `rivet doctor` (see the `doctor` module).
    pub fn cdc_health(&mut self, capture_instance: Option<&str>) -> Result<MssqlCdcProbe> {
        let (rt, client) = self.session()?;
        rt.block_on(async {
            let instance = match capture_instance {
                None => InstanceState::Missing,
                Some(ci) => instance_state(client, ci).await?,
            };

            let row = client.query(DATABASE_CDC_SQL, &[]).await.ms()?;
            let row = row.into_row().await.ms()?;
            let flag = |i: usize| is_set((row.as_ref()).and_then(|r| r.get(i)));

            let agent: Option<bool> = async {
                let row = client
                    .query(
                        "SELECT status_desc FROM sys.dm_server_services \
                         WHERE servicename LIKE 'SQL Server Agent%'",
                        &[],
                    )
                    .await
                    .ok()?
                    .into_row()
                    .await
                    .ok()??;
                row.get::<&str, _>(0)
                    .map(|s| s.eq_ignore_ascii_case("Running"))
            }
            .await;

            Ok(MssqlCdcProbe {
                cdc_enabled: flag(seeded!(
                    "mssql-doctor-reads-an-unscanned-log-as-cdc-off",
                    1,
                    0
                )),
                log_scanned: flag(1),
                instance,
                agent_running: agent,
            })
        })
    }
}

/// Whether a 0 or 1 the server answered is a 1; no answer is no.
fn is_set(answer: Option<i32>) -> bool {
    answer == Some(1)
}

/// T-SQL: whether the catalog has CDC on for this database, and whether its capture job has recorded a scan.
const DATABASE_CDC_SQL: &str = "SELECT \
    (SELECT CONVERT(int, is_cdc_enabled) FROM sys.databases WHERE database_id = DB_ID()), \
    CASE WHEN sys.fn_cdc_get_max_lsn() IS NULL THEN 0 ELSE 1 END";

/// Result of [`MssqlSource::cdc_health`].
pub struct MssqlCdcProbe {
    /// Whether the catalog has change data capture on for the database.
    pub cdc_enabled: bool,
    /// Whether the capture job has recorded a scan of the log, so that the database has a max LSN.
    pub log_scanned: bool,
    /// What the catalog and the login's rights say of the capture instance.
    pub instance: InstanceState,
    /// `None` ⇒ could not verify (no `VIEW SERVER STATE`).
    pub agent_running: Option<bool>,
}

/// What the catalog and the login's rights say of a capture instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceState {
    /// `cdc.change_tables` holds no instance of this name.
    Missing,
    /// The instance exists, but this login is outside its gating role or may not SELECT every column it captures, so the server answers it NULL.
    Unreadable,
    /// The instance exists and the login may read it, but the capture job has not completed its first scan: no minimum LSN yet.
    Unscanned,
    /// The instance's retained minimum LSN (`0x…`).
    Floor(String),
}

/// The state of an instance from its minimum LSN, whether the catalog holds it, and whether this login may read it.
fn classify_instance(min: Option<String>, exists: bool, readable: bool) -> InstanceState {
    match min {
        Some(floor) => InstanceState::Floor(floor),
        None if !exists => InstanceState::Missing,
        None if !readable => InstanceState::Unreadable,
        None => InstanceState::Unscanned,
    }
}

/// The state one minimum-LSN ask reads: the floor text, the catalog row count and the login's readable flag.
fn instance_state_of_row(
    min_text: Option<&str>,
    catalog_rows: Option<i32>,
    readable: Option<i32>,
) -> InstanceState {
    let min = min_text
        .map(str::to_string)
        .filter(|s| s.trim_start_matches("0x").chars().any(|c| c != '0'));
    let exists = catalog_rows.is_some_and(|n| n > 0);
    let readable = seeded!(
        "mssql-doctor-reads-an-unreadable-instance-as-unscanned",
        true,
        readable == Some(1)
    );
    seeded!(
        "mssql-doctor-reads-an-unscanned-instance-as-missing",
        classify_instance(min.clone(), min.is_some(), readable),
        classify_instance(min, exists, readable)
    )
}

const MIN_LSN_ASKS: u32 = 20;
const MIN_LSN_ASK_GAP: std::time::Duration = std::time::Duration::from_millis(500);

/// T-SQL for the instance `@P1`: its minimum LSN, whether the catalog holds it, and whether the login may read it (sysadmin or db_owner, or inside the gating role and able to SELECT every captured column).
fn instance_state_sql() -> String {
    format!(
        "{} DECLARE @min varchar(24) = CONVERT(varchar(24), sys.fn_cdc_get_min_lsn(@P1), 1); \
         SELECT @min, CASE WHEN @changes IS NULL THEN 0 ELSE 1 END, CASE \
           WHEN @changes IS NULL THEN 0 \
           WHEN IS_SRVROLEMEMBER('sysadmin') = 1 OR IS_MEMBER('db_owner') = 1 THEN 1 \
           WHEN @role IS NOT NULL AND ISNULL(IS_MEMBER(@role), 0) = 0 THEN 0 \
           WHEN EXISTS (SELECT 1 FROM @captured WHERE ISNULL(HAS_PERMS_BY_NAME( \
                QUOTENAME(@schema) + N'.' + QUOTENAME(@table), \
                N'OBJECT', N'SELECT', name, N'COLUMN'), 0) = 0) THEN 0 \
           ELSE 1 END",
        instance_catalog::captured_names("@P1")
    )
}

/// The state of a capture instance; one that exists and is readable but has no minimum yet is asked again for a bounded time.
async fn instance_state(client: &mut MssqlClient, ci: &str) -> Result<InstanceState> {
    let sql = instance_state_sql();
    let mut state = InstanceState::Missing;
    for ask in 0..MIN_LSN_ASKS {
        let asked = instance_catalog::read_again(
            async || client.query(sql.as_str(), &[&ci]).await?.into_row().await,
            tiberius::error::Error::code,
        );
        let Some(row) = asked.await.ms()? else {
            break;
        };
        state = instance_state_of_row(
            row.get::<&str, _>(0),
            row.get::<i32, _>(1),
            row.get::<i32, _>(2),
        );
        if state != InstanceState::Unscanned || ask + 1 == MIN_LSN_ASKS {
            break;
        }
        tokio::time::sleep(MIN_LSN_ASK_GAP).await;
    }
    Ok(state)
}

/// Connect and check whether the login has `VIEW SERVER STATE`.
pub(crate) fn sample_view_server_state(url: &str, tls: Option<&TlsConfig>) -> Option<bool> {
    let mut src = MssqlSource::connect_with_tls(url, tls).ok()?;
    src.has_view_server_state()
}

/// The memory cap of the first batch SQL Server emitted; `None` when it emitted no rows or the cap kept the size.
fn cap_first_batch(
    ctl: &mut AdaptiveBatchController,
    first: Option<FirstBatch>,
    budget_mb: Option<usize>,
) -> Option<usize> {
    ctl.cap_from_first_batch(first?, &CapRule::for_engine(SqlEngine::Mssql, budget_mb))
}

/// The limit of `seconds`, `None` for 0.
fn time_limit(seconds: u64) -> Option<std::time::Duration> {
    let limited = seconds > 0 && !seeded!("mssql-silent-query-outlives-its-limit", true, false);
    limited.then_some(std::time::Duration::from_secs(seconds))
}

/// What `read` answers within `limit`; `None` when the limit stopped it.
async fn within<T>(
    limit: Option<std::time::Duration>,
    read: impl Future<Output = Result<T>>,
) -> Option<Result<T>> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, read).await.ok(),
        None => Some(read.await),
    }
}

/// How the read of an export's rows ended.
enum RowsEnd {
    /// The answer to the read, `None` when its limit stopped it.
    Answered(Option<Result<()>>),
    /// Whoever heard the columns refused them.
    Refused(anyhow::Error),
}

/// Read the rows of `sql` into `read` within `limit`. The columns are told between two waits, because whoever hears them may wait on a runtime of its own.
fn rows_into(
    rt: &Runtime,
    client: &mut MssqlClient,
    sql: &str,
    limit: Option<std::time::Duration>,
    mut read: BatchRead<'_, '_>,
) -> RowsEnd {
    use futures_util::stream::TryStreamExt;

    let started = std::time::Instant::now();
    let opened = rt.block_on(within(limit, async {
        let mut stream = client.query(sql, &[]).await.map_err(query_failed)?;
        let columns = stream.columns().await.map_err(query_failed)?;
        let columns = columns.map(<[_]>::to_vec);
        Ok((stream, columns))
    }));
    let (mut stream, columns) = match opened {
        Some(Ok(opened)) => opened,
        Some(Err(e)) => return RowsEnd::Answered(Some(Err(e))),
        None => return RowsEnd::Answered(None),
    };
    let Some(columns) = columns else {
        return RowsEnd::Answered(Some(Err(no_result_set())));
    };
    {
        let told = seeded!(
            "mssql-columns-judged-inside-the-runtime",
            rt.block_on(async { read.describe(columns) }),
            read.describe(columns)
        );
        if let Err(refusal) = told {
            return RowsEnd::Refused(refusal);
        }
    }
    let left = limit.map(|limit| limit.checked_sub(started.elapsed()).unwrap_or_default());
    RowsEnd::Answered(rt.block_on(within(left, async {
        while let Some(item) = stream
            .try_next()
            .await
            .map_err(|e| rows_failed("mssql: streaming rows failed", e))?
        {
            match item {
                tiberius::QueryItem::Row(row) => read.push(row)?,
                tiberius::QueryItem::Metadata(next) => read.results.next(next.columns()),
            }
        }
        read.finish()
    })))
}

/// The refusal of a statement that returns no result set.
fn no_result_set() -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_QUERY_FAILED,
        "mssql: the query returns no result set, so there are no columns to export",
    )
}

/// One column of a described statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StatementColumn {
    name: String,
    /// The type as SQL writes it, empty for a CLR type.
    held: String,
    nullable: bool,
}

/// What SQL Server says of a statement it was asked to describe.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StatementTold {
    /// The columns of its first result.
    Columns(Vec<StatementColumn>),
    /// It returns no result set.
    NoResultSet,
    /// It may run, and the server cannot tell its columns before; the server's reason.
    UnknownUntilItRuns(String),
    /// The server would refuse it.
    Refused,
}

/// The first column of an answer that describes a statement, which tells it from an empty read of it.
const TOLD: &str = "_rivet_told";

/// What the server says of the first result of the statement `query`, under the name `TOLD`.
fn told_sql(query: &str) -> String {
    format!(
        "SELECT name AS {TOLD}, system_type_name, is_nullable, error_number, error_message \
         FROM sys.dm_exec_describe_first_result_set(N'{}', NULL, 0) ORDER BY column_ordinal",
        query.replace('\'', "''")
    )
}

/// One request for an empty read of `query` as a derived table, and where the server takes none, for its description.
fn derived_or_told_sql(query: &str) -> String {
    let derived = format!("SELECT * FROM ({query}) AS _rivet_q WHERE 1 = 0").replace('\'', "''");
    format!(
        "BEGIN TRY EXEC (N'{derived}') END TRY BEGIN CATCH {} END CATCH",
        told_sql(query)
    )
}

/// The columns of a probe's first result, and its rows or what ended them.
type EmptyRead = (Vec<tiberius::Column>, tiberius::Result<Vec<tiberius::Row>>);

/// The columns and the rows of the first result of `probe`.
fn answer_of(conn: &mut MssqlSource, probe: &str) -> Result<EmptyRead> {
    conn.answer_within(conn.limits.statement_timeout_s, async |client| {
        let mut stream = client.query(probe, &[]).await.map_err(|e| {
            crate::error::coded_driver(
                crate::error::codes::SOURCE_QUERY_FAILED,
                &MSSQL,
                "mssql: type-probe query failed",
                e,
            )
        })?;
        let columns = stream
            .columns()
            .await
            .map_err(|e| {
                crate::error::coded_driver(
                    crate::error::codes::SOURCE_QUERY_FAILED,
                    &MSSQL,
                    "mssql: type-probe metadata failed",
                    e,
                )
            })?
            .map(<[_]>::to_vec)
            .unwrap_or_default();
        Ok((columns, stream.into_first_result().await))
    })
}

/// The mappings of `columns`, those of `query`, whose empty read ended as `read` says.
fn mappings_of(
    conn: &mut MssqlSource,
    (columns, read): EmptyRead,
    query: &str,
    column_overrides: &ColumnOverrides,
) -> Result<Vec<TypeMapping>> {
    crate::error::best_effort("mssql: reading a type probe to its end", read);
    let catalog_hints = conn.mssql_catalog_hints_opt(query);
    arrow_convert::mssql_type_mappings(&columns, column_overrides, catalog_hints.as_deref())
}

/// The mappings of the columns `probe` returns, a read of no rows with the columns of `query`.
fn mappings_of_empty(
    conn: &mut MssqlSource,
    probe: &str,
    query: &str,
    column_overrides: &ColumnOverrides,
) -> Result<Vec<TypeMapping>> {
    let read = answer_of(conn, probe)?;
    mappings_of(conn, read, query, column_overrides)
}

impl StatementTold {
    /// What the server says of the first result of the statement `query`; it analyses the statement and runs nothing.
    pub(crate) fn ask(conn: &mut MssqlSource, query: &str) -> Result<Self> {
        let sql = told_sql(query);
        conn.answer_within(conn.limits.statement_timeout_s, async |client| {
            let answer = client
                .query(sql.as_str(), &[])
                .await
                .map_err(query_failed)?;
            let rows = answer.into_first_result().await.map_err(query_failed)?;
            Self::of(&rows)
        })
    }

    /// The error the server meets over the statement `query` as it analyses it, which a run of it ends with.
    pub(crate) fn refusal(conn: &mut MssqlSource, query: &str) -> anyhow::Error {
        let describe = format!(
            "EXEC sp_describe_first_result_set @tsql = N'{}'",
            query.replace('\'', "''")
        );
        let asked = conn.answer_within(conn.limits.statement_timeout_s, async |client| {
            let answer = client
                .query(describe.as_str(), &[])
                .await
                .map_err(query_failed)?;
            answer.into_first_result().await.map_err(query_failed)
        });
        asked.err().unwrap_or_else(no_result_set)
    }

    /// The answer in the `rows` of a description: columns, or the errors that took their place.
    fn of(rows: &[tiberius::Row]) -> Result<Self> {
        let text = |row: &tiberius::Row, at: usize| {
            let held = row.try_get::<&str, _>(at).map_err(query_failed)?;
            Ok::<_, anyhow::Error>(held.unwrap_or_default().to_string())
        };
        let (mut errors, mut columns) = (Vec::new(), Vec::new());
        for row in rows {
            if let Some(code) = row.try_get(3).map_err(query_failed)? {
                errors.push((code, text(row, 4)?));
                continue;
            }
            columns.push(StatementColumn {
                name: text(row, 0)?,
                held: text(row, 1)?,
                nullable: row.try_get(2).map_err(query_failed)?.unwrap_or(true),
            });
        }
        Ok(match (errors.is_empty(), columns.is_empty()) {
            (false, _) => Self::of_errors(&errors),
            (true, true) => Self::NoResultSet,
            (true, false) => Self::Columns(columns),
        })
    }

    /// The answer in the `errors` of a description: one that is no more than a limit of the analysis leaves the statement to the run.
    fn of_errors(errors: &[(i32, String)]) -> Self {
        match errors {
            [(code, why)] if columns_unknown_until_it_runs(*code) => {
                Self::UnknownUntilItRuns(why.clone())
            }
            _ => Self::Refused,
        }
    }
}

/// Whether error `code` of a description means a statement the server runs and cannot analyse: conflicting results, dynamic SQL, CLR or extended code, recursion, a temporary table.
fn columns_unknown_until_it_runs(code: i32) -> bool {
    (11502..=11528).contains(&code)
}

/// The types whose column says on the wire whether it may hold NULL.
const TELLS_NULLABLE: [&str; 11] = [
    "bit",
    "tinyint",
    "smallint",
    "int",
    "bigint",
    "real",
    "float",
    "money",
    "smallmoney",
    "datetime",
    "smalldatetime",
];

/// A read of no rows whose columns have the names and types of `columns`; a CLR type, which has no system name, is told by any other one.
fn typed_empty_sql(columns: &[StatementColumn]) -> String {
    let cells: Vec<String> = columns
        .iter()
        .map(|column| {
            let held = match column.held.as_str() {
                "" => "sys.geometry",
                held => held,
            };
            let null = format!("CAST(NULL AS {held})");
            let cell = if !column.nullable && TELLS_NULLABLE.contains(&held) {
                format!("ISNULL({null}, 0)")
            } else {
                null
            };
            match column.name.as_str() {
                "" => cell,
                name => format!("{cell} AS {}", bracketed([name])),
            }
        })
        .collect();
    format!("SELECT {} WHERE 1 = 0", cells.join(", "))
}

/// The refusal of a query the server did not take.
fn query_failed(e: tiberius::error::Error) -> anyhow::Error {
    crate::error::coded_driver(
        crate::error::codes::SOURCE_QUERY_FAILED,
        &MSSQL,
        "mssql: query failed",
        e,
    )
}

/// The columns an export describes, which are those of its first result.
#[derive(Default)]
struct ResultColumns {
    first: Vec<tiberius::Column>,
    /// Why the rows of the result being read are no rows of the first one.
    other: Option<String>,
}

impl ResultColumns {
    /// Hold the columns of the next result against those of the first, whose rows alone the export describes.
    fn next(&mut self, columns: &[tiberius::Column]) {
        self.other = seeded!(
            "mssql-later-result-read-under-the-first-columns",
            None,
            arrow_convert::other_result(&self.first, columns)
        );
    }

    /// Refuse a row of a result whose columns are not those of the first.
    fn refuse_other(&self) -> Result<()> {
        let Some(why) = &self.other else {
            return Ok(());
        };
        crate::rivet_bail!(
            crate::error::codes::SOURCE_QUERY_FAILED,
            "mssql: the query returns a later result set whose columns are not those of the first: {why}. \
             One export delivers one set of columns: make the query return one result set, or results \
             with the same names and types in the same order"
        );
    }
}

/// The rows of one export on their way to its sink.
struct BatchRead<'r, 's> {
    request: &'r ExportRequest<'r>,
    uuid_keys: Vec<UuidKey>,
    hints: Option<Arc<arrow_convert::CatalogHints>>,
    sink: &'s mut dyn BatchSink,
    ctl: AdaptiveBatchController,
    results: ResultColumns,
    held: Held<tiberius::Row>,
    schema: Option<SchemaRef>,
    /// The first batch is held by its row count, because a column's type is read from its values.
    types_wait: bool,
    /// A batch of this read ended on a cursor value finer than its column delivers.
    cursor_is_cut: bool,
}

impl<'r, 's> BatchRead<'r, 's> {
    /// Nothing read yet.
    fn of(
        (request, uuid_keys): (&'r ExportRequest<'r>, Vec<UuidKey>),
        hints: Option<Arc<arrow_convert::CatalogHints>>,
        sink: &'s mut dyn BatchSink,
    ) -> Self {
        let ctl = AdaptiveBatchController::new(request.tuning, request.tuning.batch_size.max(1));
        Self {
            request,
            uuid_keys,
            hints,
            sink,
            results: ResultColumns::default(),
            held: Held::default(),
            ctl,
            schema: None,
            types_wait: false,
            cursor_is_cut: false,
        }
    }

    /// Take the columns of the first result, and the batch size their width allows.
    fn describe(&mut self, columns: Vec<tiberius::Column>) -> Result<()> {
        self.results.first = columns;
        let columns = self.results.first.as_slice();
        self.types_wait = arrow_convert::types_wait_for_values(
            columns,
            self.request.column_overrides,
            self.hints.as_deref(),
        );
        let hints = self.hints.as_deref();
        self.request.tell(
            &|declared| arrow_convert::mssql_type_mappings(columns, declared, hints),
            hints.and_then(arrow_convert::CatalogHints::finer),
        )?;
        if let Ok((provisional, _)) = arrow_convert::mssql_columns_to_schema(
            &self.results.first,
            self.request.column_overrides,
            &[],
            self.hints.as_deref(),
        ) {
            let schema = Arc::new(provisional);
            let rows = self.request.tuning.effective_batch_size(Some(&schema));
            self.ctl.raise_configured_ceiling(rows);
        }
        Ok(())
    }

    /// Hold one row, and hand a full batch to the sink.
    fn push(&mut self, row: tiberius::Row) -> Result<()> {
        self.results.refuse_other()?;
        let bytes = if self.types_wait {
            0
        } else {
            arrow_convert::row_bytes(&row)
        };
        if !self.held.takes(row, bytes, self.ctl.target()) {
            return Ok(());
        }
        let first = self.emit()?;
        let n = self.held.rows().len();
        self.held.clear();
        self.types_wait = false;
        let budget_mb = self.request.tuning.batch_size_memory_mb;
        cap_first_batch(&mut self.ctl, first, budget_mb);
        self.ctl.after_batch(|| None);
        self.ctl.throttle(n);
        Ok(())
    }

    /// Hand over what is left, or the bare schema when no row came.
    fn finish(mut self) -> Result<()> {
        if !self.held.rows().is_empty() || self.schema.is_none() {
            self.emit()?;
        }
        Ok(())
    }

    /// The held rows as one batch in the sink.
    fn emit(&mut self) -> Result<Option<FirstBatch>> {
        let first = emit_mssql_batch(
            (self.request, &self.uuid_keys),
            &self.results.first,
            self.hints.as_deref(),
            &mut self.schema,
            self.held.rows(),
            self.sink,
        )?;
        self.tell_cut_cursor()?;
        Ok(first)
    }

    /// Tell the sink the cursor with the digits its microsecond column cuts, for every batch from the first that cuts one.
    fn tell_cut_cursor(&mut self) -> Result<()> {
        let (Some(walks), Some(schema)) = (self.request.incremental, &self.schema) else {
            return Ok(());
        };
        if seeded!(
            "fine-cursor-cut-with-its-column",
            true,
            !self.request.key_rest.is_empty()
        ) {
            return Ok(());
        }
        let column = walks.column_for_storage_extract();
        let overrides = self.request.column_overrides;
        let last = arrow_convert::last_instant(schema, self.held.rows(), column, overrides)?;
        if let Some(dt) = last {
            self.cursor_is_cut |= dt.nanosecond() % 1_000 != 0;
            if self.cursor_is_cut {
                let text = crate::types::iso_timestamp_nanos(dt, false);
                self.sink.set_source_cursor(text);
            }
        }
        Ok(())
    }
}

/// Refuses uuid text in the `keys` of `rows` that the server does not sort as the uuid.
fn refuse_unsorted_uuids(
    schema: &SchemaRef,
    keys: &[UuidKey],
    rows: &[tiberius::Row],
) -> Result<()> {
    for (key, at) in keys.iter().filter_map(|k| Some((k, k.place(schema)?))) {
        for row in rows {
            if let Ok(Some(text)) = row.try_get::<&str, _>(at) {
                key.refuse_unsorted(text.trim_end_matches(' ').as_bytes())?;
            }
        }
    }
    Ok(())
}

/// Emit one Arrow batch from `rows`, building (and emitting) the schema on the first call and reusing it thereafter.
fn emit_mssql_batch(
    (request, uuid_keys): (&ExportRequest<'_>, &[UuidKey]),
    columns: &[tiberius::Column],
    hints: Option<&arrow_convert::CatalogHints>,
    schema: &mut Option<SchemaRef>,
    rows: &[tiberius::Row],
    sink: &mut dyn BatchSink,
) -> Result<Option<FirstBatch>> {
    let overrides = request.column_overrides;
    let schema_ref = match schema {
        Some(s) => s.clone(),
        None => {
            let (built, _decoders) =
                arrow_convert::mssql_columns_to_schema(columns, overrides, rows, hints)?;
            let s: SchemaRef = Arc::new(built);
            sink.on_schema(s.clone())?;
            *schema = Some(s.clone());
            s
        }
    };
    if !rows.is_empty() {
        refuse_unsorted_uuids(&schema_ref, uuid_keys, rows)?;
        let batch = arrow_convert::mssql_rows_to_record_batch(
            &schema_ref,
            rows,
            request.tuning.max_value_bytes(),
            overrides,
        )?;
        let first = FirstBatch::of(&batch);
        sink.on_batch(&batch)?;
        return Ok(Some(first));
    }
    Ok(None)
}

/// Render a T-SQL `NUMERIC` as exact decimal text.
fn numeric_to_display(raw: i128, scale: usize) -> String {
    if scale == 0 {
        raw.to_string()
    } else {
        let neg = raw < 0;
        let digits = raw.unsigned_abs().to_string();
        let digits = format!("{digits:0>width$}", width = scale + 1);
        let (int, frac) = digits.split_at(digits.len() - scale);
        format!("{}{int}.{frac}", if neg { "-" } else { "" })
    }
}

/// Render a row's first column as a display string for `query_scalar` (min/max bounds, COUNT(*), SELECT 1).
fn scalar_to_string(row: &tiberius::Row) -> Option<String> {
    scalar_text(row.cells().next().map(|(_, d)| d)?)
}

/// A scalar cell as text SQL Server casts back to its own type: the shared ISO renderer for every type with no arm of its own.
fn scalar_text(cell: &tiberius::ColumnData<'static>) -> Option<String> {
    use tiberius::{ColumnData, FromSql};
    #[expect(clippy::wildcard_enum_match_arm)]
    match cell {
        ColumnData::U8(v) => v.map(|x| x.to_string()),
        ColumnData::I16(v) => v.map(|x| x.to_string()),
        ColumnData::I32(v) => v.map(|x| x.to_string()),
        ColumnData::I64(v) => v.map(|x| x.to_string()),
        ColumnData::F32(v) => v.map(|x| x.to_string()),
        ColumnData::F64(v) => v.map(|x| x.to_string()),
        ColumnData::Bit(v) => v.map(|x| x.to_string()),
        ColumnData::String(v) => v.as_ref().map(|s| s.to_string()),
        ColumnData::Numeric(v) => v.map(|n| numeric_to_display(n.value(), usize::from(n.scale()))),
        ColumnData::Guid(v) => v.map(|g| g.to_string()),
        ColumnData::Date(_) => chrono::NaiveDate::from_sql(cell)
            .ok()
            .flatten()
            .map(|d| d.format("%Y-%m-%d").to_string()),
        ColumnData::DateTime(_) | ColumnData::DateTime2(_) | ColumnData::SmallDateTime(_) => {
            chrono::NaiveDateTime::from_sql(cell)
                .ok()
                .flatten()
                .map(|dt| crate::types::iso_timestamp_nanos(dt, false))
        }
        ColumnData::DateTimeOffset(Some(v))
            if seeded!("mssql-bound-in-its-own-offset", false, true) =>
        {
            let utc = tiberius::time::DateTimeOffset::new(v.datetime2(), 0);
            arrow_convert::cell_text(&ColumnData::DateTimeOffset(Some(utc)))
        }
        other => seeded!(
            "mssql-scalar-text-debug-dump",
            Some(format!("{other:?}")),
            arrow_convert::cell_text(other)
        ),
    }
}

/// SQL for the CHAR(31)-joined single-column, NOT NULL UNIQUE keys of `table`, PK first.
pub(crate) fn keyset_keys_sql(table: TableName<'_>) -> String {
    format!(
        "SELECT STRING_AGG(CONVERT(nvarchar(max), col), CHAR(31)) WITHIN GROUP (ORDER BY is_pk DESC, col) FROM ( \
           SELECT col, MAX(is_pk) AS is_pk FROM ( \
             SELECT MIN(c.name) AS col, MAX(CONVERT(int, i.is_primary_key)) AS is_pk \
             FROM sys.indexes i \
             JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0 \
             JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id \
             WHERE i.is_unique = 1 AND i.has_filter = 0 AND i.is_disabled = 0 \
               AND i.object_id = {} \
             GROUP BY i.object_id, i.index_id \
             HAVING COUNT(*) = 1 AND MAX(CONVERT(int, c.is_nullable)) = 0 \
           ) per_index GROUP BY col \
         ) deduped",
        object_id(table)
    )
}

/// SQL for the CHAR(31)-joined `datetime2` / `datetimeoffset` columns of `table` declared finer than a microsecond, through an alias type too.
pub(crate) fn finer_than_microsecond_sql(table: TableName<'_>) -> String {
    let (types_join, type_name) = seeded!(
        "keyset-key-alias-type-by-name",
        (
            "JOIN sys.types t ON t.user_type_id = c.user_type_id ",
            "t.name"
        ),
        ("", "TYPE_NAME(c.system_type_id)")
    );
    format!(
        "SELECT STRING_AGG(CONVERT(nvarchar(max), c.name), CHAR(31)) FROM sys.columns c \
         {types_join}WHERE c.object_id = {} \
           AND {type_name} IN ('datetime2', 'datetimeoffset') AND c.scale > {}",
        object_id(table),
        crate::source::keyset_key::MICROSECOND_DIGITS
    )
}

/// SQL for the CHAR(31)-joined `time` columns of `table` declared finer than a microsecond (the bare `time` is scale 7), through an alias type too.
pub(crate) fn finer_time_sql(table: TableName<'_>) -> String {
    format!(
        "SELECT STRING_AGG(CONVERT(nvarchar(max), c.name), CHAR(31)) FROM sys.columns c \
         WHERE c.object_id = {} \
           AND TYPE_NAME(c.system_type_id) = 'time' AND c.scale > {}",
        object_id(table),
        crate::source::keyset_key::MICROSECOND_DIGITS
    )
}

/// SQL for the CHAR(31)-joined `time` / `datetime2` / `datetimeoffset` columns a query's first result set types finer than a microsecond, through an alias type too.
pub(crate) fn finer_than_microsecond_in_query_sql(query: &str) -> String {
    format!(
        "SELECT STRING_AGG(CONVERT(nvarchar(max), name), CHAR(31)) \
         FROM sys.dm_exec_describe_first_result_set(N'{}', NULL, 0) \
         WHERE system_type_id IN (41, 42, 43) AND scale > {}",
        query.replace('\'', "''"),
        crate::source::keyset_key::MICROSECOND_DIGITS
    )
}

/// A describe error row becomes the coded refusal; no row is no refusal.
pub(crate) fn describe_refusal(refused: Option<String>) -> Result<()> {
    match refused {
        Some(refused) => crate::rivet_bail!(
            crate::error::codes::SOURCE_QUERY_FAILED,
            "SQL Server cannot describe the query's result columns: {refused}"
        ),
        None => Ok(()),
    }
}

/// SQL for the message SQL Server gives when it cannot describe a query's first result set; no row when it can.
pub(crate) fn describe_error_sql(query: &str) -> String {
    format!(
        "SELECT TOP 1 CONVERT(nvarchar(max), error_message) \
         FROM sys.dm_exec_describe_first_result_set(N'{}', NULL, 0) WHERE error_number IS NOT NULL",
        query.replace('\'', "''")
    )
}

/// The `datetime2` / `datetimeoffset` columns of `table` declared finer than a microsecond, as the catalog fact the keyset seam reads.
pub fn finer_than_microsecond_columns(
    src: &mut MssqlSource,
    table: TableName<'_>,
) -> Result<Vec<(String, crate::source::keyset_key::Wider)>> {
    Ok(src
        .scalar_read(&finer_than_microsecond_sql(table))?
        .map(|s| split_char31(&s))
        .unwrap_or_default()
        .into_iter()
        .map(|c| (c, crate::source::keyset_key::Wider::FinerTimestamp))
        .collect())
}

/// The record of the settings in the answer of [`SERVER_CONTEXT_SQL`], one the server did not tell as null.
fn settings_told(told: &str) -> serde_json::Value {
    let mut cells = told.split('\u{1f}');
    let mut next = || cells.next().filter(|cell| !cell.is_empty());
    let (version, edition, lock_timeout, max_conns, collation) =
        (next(), next(), next(), next(), next());
    serde_json::json!({
        "engine": "mssql",
        "version": version,
        "edition": edition,
        "lock_timeout_ms": lock_timeout,
        "max_connections": max_conns,
        "collation": collation,
    })
}

/// The `column_id` of each column of a table, and the declared digits of its `decimal` / `numeric` ones.
type ColumnFacts = (HashMap<String, i64>, HashMap<String, (u8, i8)>);

/// SQL for the number of each column of `table`, and the declared digits of a `decimal` / `numeric` one.
fn column_facts_sql(table: TableName<'_>) -> String {
    format!(
        "SELECT c.name, c.column_id, CASE WHEN t.name IN ('decimal', 'numeric') THEN c.precision END, c.scale \
         FROM sys.columns c \
         JOIN sys.types t ON t.user_type_id = c.user_type_id \
         WHERE c.object_id = {}",
        object_id(table)
    )
}

/// The facts in the rows of [`column_facts_sql`].
fn column_facts_of(rows: &[tiberius::Row]) -> tiberius::Result<ColumnFacts> {
    let mut told = ColumnFacts::default();
    for row in rows {
        let Some(name) = row.try_get::<&str, _>(0)? else {
            continue;
        };
        if let Some(number) = row.try_get::<i32, _>(1)? {
            told.0.insert(name.to_string(), i64::from(number));
        }
        let digits = (row.try_get::<u8, _>(2)?, row.try_get::<u8, _>(3)?);
        if let (Some(precision), Some(scale)) = digits
            && let Some(digits) = catalog_decimal_to_params(precision, scale)
        {
            told.1.insert(name.to_string(), digits);
        }
    }
    Ok(told)
}

/// The columns named in the one CHAR(31)-joined cell of `rows`.
fn joined_columns<C: FromIterator<String>>(rows: &[tiberius::Row]) -> tiberius::Result<C> {
    let cell = rows
        .first()
        .map(|row| row.try_get::<&str, _>(0))
        .transpose()?;
    Ok(cell
        .flatten()
        .map(split_char31)
        .unwrap_or_default()
        .into_iter()
        .collect())
}

/// Splits a CHAR(31)-joined catalog list into its non-empty members.
fn split_char31(joined: &str) -> Vec<String> {
    joined
        .split('\u{1f}')
        .filter(|c| !c.is_empty())
        .map(str::to_string)
        .collect()
}

/// SQL for the column of `table`'s primary key when that key is exactly one integer-family column.
pub fn single_int_pk_sql(table: TableName<'_>) -> String {
    format!(
        "SELECT MIN(c.name) FROM sys.indexes i \
         JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0 \
         JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id \
         JOIN sys.types t ON t.user_type_id = c.user_type_id \
         WHERE i.is_primary_key = 1 AND i.object_id = {} \
         GROUP BY i.object_id, i.index_id \
         HAVING COUNT(*) = 1 AND MIN(t.name) IN ('tinyint', 'smallint', 'int', 'bigint')",
        object_id(table)
    )
}

/// SQL for the rows `sys.partitions` counts in `table`.
fn row_count_sql(table: TableName<'_>) -> String {
    format!(
        "SELECT SUM(p.rows) FROM sys.partitions p WHERE p.object_id = {} AND p.index_id IN (0,1)",
        object_id(table)
    )
}

/// Probe `sys.*` for the stats chunked-mode planning needs (ADR-0015 seam).
fn introspect_mssql_on(src: &mut MssqlSource, table: TableName<'_>) -> Result<TableIntrospection> {
    let row_estimate = src
        .scalar_read(&row_count_sql(table))?
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);

    let keyset_keys: Vec<String> = src
        .scalar_read(&keyset_keys_sql(table))?
        .map(|s| split_char31(&s))
        .unwrap_or_default();

    let finer_than_microsecond = finer_than_microsecond_columns(src, table)?;

    let single_int_pk = src.scalar_read(&single_int_pk_sql(table))?;

    let int_sql = format!(
        "SELECT STRING_AGG(CONVERT(nvarchar(max), c.name), CHAR(31)) FROM sys.columns c \
         JOIN sys.types t ON t.user_type_id = c.user_type_id \
         WHERE c.object_id = {} \
           AND t.name IN ('tinyint', 'smallint', 'int', 'bigint')",
        object_id(table)
    );
    let int_columns: Vec<String> = src
        .scalar_read(&int_sql)?
        .map(|s| {
            s.split('\u{1f}')
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();

    let mut introspection = TableIntrospection {
        single_int_pk,
        keyset_keys,
        row_estimate,
        avg_row_bytes: None,
        int_columns,
        ..Default::default()
    };
    introspection.declared_wider = finer_than_microsecond;
    Ok(introspection)
}

#[cfg(test)]
mod tls_posture_tests {
    use crate::config::{TlsConfig, TlsMode};
    use crate::mssql::mssql_trusts_cert_without_verify;

    fn cfg(mode: TlsMode, accept: bool) -> TlsConfig {
        TlsConfig {
            mode,
            ca_file: None,
            accept_invalid_certs: accept,
            ..Default::default()
        }
    }

    #[test]
    fn incremental_read_isolation_prefers_rcsi_then_snapshot_then_locking() {
        use crate::mssql::IncrementalReadIsolation::*;
        use crate::mssql::incremental_read_isolation;
        assert_eq!(incremental_read_isolation(0, true), StatementSnapshot);
        assert_eq!(incremental_read_isolation(1, true), StatementSnapshot);
        assert_eq!(incremental_read_isolation(1, false), Snapshot);
        assert_eq!(incremental_read_isolation(0, false), Locking);
        assert_eq!(
            incremental_read_isolation(2, false),
            Locking,
            "IN_TRANSITION_TO_OFF"
        );
        assert_eq!(
            incremental_read_isolation(3, false),
            Locking,
            "IN_TRANSITION_TO_ON"
        );
    }

    /// Only a table found in the catalog and read whole needs no description from the server.
    #[test]
    fn the_catalog_types_every_column_of_a_table_read_whole_alone() {
        for (found, query, whole) in [
            (true, "SELECT * FROM dbo.t", true),
            (false, "SELECT * FROM dbo.t", false),
            (true, "SELECT id, amount * 2 AS twice FROM dbo.t", false),
        ] {
            assert_eq!(
                crate::mssql::catalog_types_every_column(found, query),
                whole,
                "{query}"
            );
        }
    }

    #[test]
    fn locking_read_warning_quotes_the_database_identifier() {
        let w = crate::mssql::locking_incremental_read_warning("a]b");
        assert!(
            w.contains("`ALTER DATABASE [a]]b] SET ALLOW_SNAPSHOT_ISOLATION ON`"),
            "{w}"
        );
        assert!(w.contains("database 'a]b'"), "{w}");
    }

    /// Require must trust-without-verify, matching its documented contract and the three sibling engines.
    #[test]
    fn require_trusts_like_its_siblings_verify_modes_do_not() {
        assert!(
            mssql_trusts_cert_without_verify(&cfg(TlsMode::Require, false)),
            "Require = encrypt+accept-any, same as PG/MySQL/Mongo"
        );
        assert!(mssql_trusts_cert_without_verify(&cfg(
            TlsMode::Disable,
            false
        )));
        assert!(
            mssql_trusts_cert_without_verify(&cfg(TlsMode::VerifyFull, true)),
            "accept_invalid_certs forces trust regardless of mode"
        );
        assert!(!mssql_trusts_cert_without_verify(&cfg(
            TlsMode::VerifyCa,
            false
        )));
        assert!(!mssql_trusts_cert_without_verify(&cfg(
            TlsMode::VerifyFull,
            false
        )));
    }
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::mssql::{declared_sql, is_set, rows_of_the_relation, time_limit, within};

    /// Keeps the cursors a read tells its sink.
    #[derive(Default)]
    struct ToldCursors(Vec<String>);

    impl crate::source::BatchSink for ToldCursors {
        fn on_schema(&mut self, _: arrow::datatypes::SchemaRef) -> Result<()> {
            Ok(())
        }
        fn on_batch(&mut self, _: &arrow::record_batch::RecordBatch) -> Result<()> {
            Ok(())
        }
        fn set_source_cursor(&mut self, token: String) {
            self.0.push(token);
        }
        fn note_nulled(&mut self, _: &str, _: u64) {}
    }

    /// The cursors an incremental read over `ticks` (100 ns steps past midnight, one batch each) of a `datetime2` tells, its column declared `declared`.
    fn cursors_told(
        ticks: &[Option<u64>],
        declared: Option<crate::types::TimeUnit>,
        key_rest: &[String],
    ) -> Vec<String> {
        use tiberius::time::{Date, DateTime2, Time};
        use tiberius::{Column, ColumnData, ColumnType, Row};
        let walks = crate::source::cursor_plan::IncrementalCursorPlan {
            primary_column: "at".into(),
            fallback_column: None,
            mode: Default::default(),
            settle: None,
        };
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let overrides = declared
            .map(|unit| {
                let timezone = None;
                (
                    "at".to_string(),
                    crate::types::RivetType::Timestamp { unit, timezone },
                )
            })
            .into_iter()
            .collect();
        let query = crate::sql::Statement::in_test("SELECT at FROM t");
        let mut request = crate::source::ExportRequest::unwrapped(&query, &tuning, &overrides)
            .with_incremental(Some(&walks));
        request.key_rest = key_rest;
        let mut told = ToldCursors::default();
        let mut read = crate::mssql::BatchRead::of((&request, Vec::new()), None, &mut told);
        read.describe(vec![Column::new("at".into(), ColumnType::Datetime2)])
            .unwrap();
        for t in ticks {
            let at = t.map(|t| DateTime2::new(Date::new(730_119), Time::new(t, 7)));
            let row = Row::builder()
                .column("at", ColumnType::Datetime2, ColumnData::DateTime2(at))
                .build();
            read.push(row).unwrap();
            read.emit().unwrap();
            read.held.clear();
        }
        told.0
    }

    /// A cursor cut by its microsecond column is told with every digit, from the batch that cuts one to the last.
    #[test]
    fn a_cut_cursor_is_told_with_the_digits_of_the_server() {
        use crate::types::TimeUnit::{Microsecond, Nanosecond};
        let at = |fraction: &str| format!("2000-01-01T00:00:00.{fraction}");
        let ticks = [Some(10), Some(21), Some(30), None];
        let cut = [at("000002100"), at("000003000")];
        assert_eq!(cursors_told(&ticks, None, &[]), cut);
        assert_eq!(cursors_told(&ticks, Some(Microsecond), &[]), cut);
        assert!(cursors_told(&ticks, Some(Nanosecond), &[]).is_empty());
        assert!(cursors_told(&ticks, None, &["id".to_string()]).is_empty());
        assert!(cursors_told(&[Some(10), Some(20)], None, &[]).is_empty());
    }

    /// A row whose uuid cursor the server sorts apart from the uuid is refused; the spaces a CHAR is filled with are not part of its text.
    #[test]
    fn a_uuid_cursor_in_upper_case_stops_a_case_sensitive_read() {
        use arrow::datatypes::{DataType, Field, Schema};
        use tiberius::{ColumnData, ColumnType, Row};
        let plan = crate::source::cursor_plan::IncrementalCursorPlan {
            primary_column: "k".into(),
            fallback_column: None,
            mode: crate::config::IncrementalCursorMode::SingleColumn,
            settle: None,
        };
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let declared = [("k".to_string(), crate::types::RivetType::Uuid)].into();
        let asked = crate::sql::Statement::in_test("q");
        let request = crate::source::ExportRequest {
            incremental: Some(&plan),
            ..crate::source::ExportRequest::unwrapped(&asked, &tuning, &declared)
        };
        let no = |_: &str| Ok(Some("no".to_string()));
        let keys = crate::source::keyset_key::uuid_keys(
            crate::sql::dialect::SqlEngine::Mssql,
            &request,
            no,
        );
        let field = Field::new("k", DataType::FixedSizeBinary(16), true);
        let schema = std::sync::Arc::new(Schema::new(vec![field]));
        let read = |text: String| {
            let text = ColumnData::String(Some(text.into()));
            let rows = [Row::builder()
                .column("k", ColumnType::NVarchar, text)
                .build()];
            crate::mssql::refuse_unsorted_uuids(&schema, keys.as_ref().unwrap(), &rows)
        };
        let id = "550e8400-e29b-41d4-a716-446655440000";
        assert!(read(format!("{id}    ")).is_ok());
        let err = read(id.to_uppercase()).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    }

    #[test]
    fn a_flag_is_set_only_by_a_one() {
        assert_eq!([Some(1), Some(0), None].map(is_set), [true, false, false]);
    }

    /// A limit of 0 seconds is no limit, and a read past its limit has no answer.
    #[test]
    fn a_read_is_stopped_at_its_limit_and_only_there() {
        assert_eq!(time_limit(0), None);
        assert_eq!(time_limit(1), Some(std::time::Duration::from_secs(1)));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let short = Some(std::time::Duration::from_millis(5));
        assert!(
            rt.block_on(within(short, std::future::pending::<Result<()>>()))
                .is_none()
        );
        let answer = rt.block_on(within(None, async { Ok(7) }));
        assert_eq!(answer.unwrap().unwrap(), 7);
        let answer = rt.block_on(within(time_limit(60), async { Ok(8) }));
        assert_eq!(answer.unwrap().unwrap(), 8);
    }

    /// The catalog is asked about the column behind a bare reference, of the relation the query names, and about no other; only a query of one relation in a readable catalog returns its rows.
    #[test]
    fn the_declaration_read_is_of_the_column_behind_a_bare_reference() {
        let sql = declared_sql("SELECT a AS c FROM s.t'x", "c");
        assert_eq!(sql, None);
        let sql = declared_sql("SELECT a AS c FROM s.t", "c").expect("a bare reference");
        assert!(sql.contains("OBJECT_ID(N'[s].[t]')"), "{sql}");
        assert!(sql.ends_with("c.name = N'a'"), "{sql}");
        for (query, asked, same_rows) in [
            ("SELECT a + 1 AS c FROM t", false, true),
            ("SELECT a AS c FROM t JOIN u ON 1 = 1", false, false),
            ("SELECT a AS c FROM s.t WHERE a > 1", true, true),
            ("SELECT a AS c FROM d.s.t", true, false),
            ("SELECT a AS c FROM t GROUP BY ROLLUP(a)", true, false),
        ] {
            assert_eq!(declared_sql(query, "c").is_some(), asked, "{query}");
            assert_eq!(rows_of_the_relation(query), same_rows, "{query}");
        }
    }

    /// A password holding every URL delimiter survives fields -> URL -> `parse_mssql_url`.
    #[test]
    fn mssql_url_from_fields_roundtrips_through_parse_mssql_url() {
        let src: crate::config::SourceConfig = serde_yaml_ng::from_str(
            "type: mssql\nhost: db.internal\nuser: 'dom\\svc'\npassword: 'p:a/s@s?w#d!%x'\ndatabase: rivet\n",
        )
        .unwrap();
        let url = src
            .resolve_url()
            .expect("mssql url built from fields")
            .expose()
            .to_string();
        let parsed = crate::mssql::parse_mssql_url(&url).expect("built mssql url must parse back");
        assert_eq!(parsed.user, r"dom\svc", "user round-trips");
        assert_eq!(
            parsed.password, "p:a/s@s?w#d!%x",
            "every URL-delimiter char must survive the encode→decode round-trip"
        );
        assert_eq!(parsed.database, "rivet");
    }

    /// No emitted rows leaves the cap open; the first batch caps once, at the SQL Server floor.
    #[test]
    fn the_first_batch_caps_once_and_an_empty_one_leaves_the_cap_open() {
        use crate::mssql::{AdaptiveBatchController, FirstBatch, cap_first_batch};
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let mut ctl = AdaptiveBatchController::new(&tuning, 100_000);
        assert_eq!(cap_first_batch(&mut ctl, None, Some(1)), None);
        let wide = FirstBatch::measured(10 << 20, 500);
        assert_eq!(cap_first_batch(&mut ctl, Some(wide), Some(1)), None);
        assert_eq!(ctl.target(), 500, "floor of 500 holds on a row of 20 KiB");
        let narrow = FirstBatch::measured(500 * 64, 500);
        assert_eq!(
            cap_first_batch(&mut ctl, Some(narrow), Some(1)),
            None,
            "one shot"
        );
    }

    #[test]
    fn a_narrow_first_batch_raises_the_probe_size_to_the_configured_one() {
        use crate::mssql::{AdaptiveBatchController, FirstBatch, cap_first_batch};
        let tuning = crate::tuning::SourceTuning::from_config(None);
        let mut ctl = AdaptiveBatchController::new(&tuning, 1_000);
        let narrow = FirstBatch::measured(500 * 64, 500);
        assert_eq!(
            cap_first_batch(&mut ctl, Some(narrow), Some(1)),
            Some(1_000)
        );
    }

    /// A missing minimum LSN is a missing instance, an unreadable one or an unscanned one, by the catalog and the login's rights alone.
    #[test]
    fn an_instance_without_a_floor_is_classified_by_catalog_and_permission() {
        use crate::mssql::{InstanceState, classify_instance};
        let floor = || Some("0x0000002800".to_string());
        assert_eq!(
            classify_instance(floor(), true, true),
            InstanceState::Floor("0x0000002800".into())
        );
        assert_eq!(classify_instance(None, false, true), InstanceState::Missing);
        assert_eq!(
            classify_instance(None, false, false),
            InstanceState::Missing
        );
        assert_eq!(
            classify_instance(None, true, false),
            InstanceState::Unreadable
        );
        assert_eq!(
            classify_instance(None, true, true),
            InstanceState::Unscanned
        );
    }

    /// One minimum-LSN ask reads a zero or NULL floor by the catalog row and the login's rights, never by the floor alone.
    #[test]
    fn an_ask_row_is_read_into_the_state_the_catalog_and_the_rights_say() {
        use crate::mssql::{InstanceState, instance_state_of_row as read};
        assert_eq!(
            read(Some("0x0000002800"), Some(1), Some(1)),
            InstanceState::Floor("0x0000002800".into())
        );
        assert_eq!(read(None, Some(0), Some(1)), InstanceState::Missing);
        assert_eq!(read(None, Some(1), Some(0)), InstanceState::Unreadable);
        assert_eq!(read(None, Some(1), None), InstanceState::Unreadable);
        assert_eq!(read(None, Some(1), Some(1)), InstanceState::Unscanned);
        assert_eq!(
            read(Some("0x0000000000"), Some(1), Some(1)),
            InstanceState::Unscanned
        );
    }

    use crate::mssql::{
        catalog_decimal_to_params, parse_mssql_simple_from_table, parse_mssql_url, scalar_text,
    };

    /// Every scalar a sampler reads back is text SQL Server casts, never a `ColumnData` debug dump.
    #[test]
    fn a_scalar_cell_reads_back_as_text_the_server_casts() {
        use tiberius::ColumnData;
        use tiberius::numeric::Numeric;
        use tiberius::time::{Date, DateTime2, DateTimeOffset, Time};
        let dt2 = |days, inc, scale| DateTime2::new(Date::new(days), Time::new(inc, scale));
        let cases: Vec<(ColumnData<'static>, &str)> = vec![
            (ColumnData::I32(Some(-7)), "-7"),
            (ColumnData::I64(Some(i64::MAX)), "9223372036854775807"),
            (ColumnData::F64(Some(0.1)), "0.1"),
            (ColumnData::Bit(Some(true)), "true"),
            (ColumnData::String(Some("a'b".into())), "a'b"),
            (
                ColumnData::Numeric(Some(Numeric::new_with_scale(-5, 3))),
                "-0.005",
            ),
            (
                ColumnData::Guid(Some(tiberius::Uuid::from_bytes([0xab; 16]))),
                "abababab-abab-abab-abab-abababababab",
            ),
            (ColumnData::Date(Some(Date::new(693_595))), "1900-01-01"),
            (
                ColumnData::DateTime2(Some(dt2(693_595, 452_961_234_567, 7))),
                "1900-01-01T12:34:56.123456700",
            ),
            (
                ColumnData::DateTimeOffset(Some(DateTimeOffset::new(
                    dt2(693_595, 36_000_000_000, 6),
                    330,
                ))),
                "1900-01-01 10:00:00.000000 +00:00",
            ),
            (
                ColumnData::DateTimeOffset(Some(DateTimeOffset::new(
                    dt2(693_595, 123_456, 6),
                    -480,
                ))),
                "1900-01-01 00:00:00.123456 +00:00",
            ),
            (ColumnData::Time(Some(Time::new(1_500, 3))), "00:00:01.500"),
            (ColumnData::Binary(Some(vec![0xDE, 0xAD].into())), "dead"),
        ];
        for (cell, want) in cases {
            assert_eq!(scalar_text(&cell).as_deref(), Some(want), "{cell:?}");
        }
        assert_eq!(scalar_text(&ColumnData::DateTimeOffset(None)), None);
        assert_eq!(scalar_text(&ColumnData::I32(None)), None);
    }

    #[test]
    fn mssql_url_percent_decodes_userinfo() {
        let parsed =
            parse_mssql_url("sqlserver://dom%5Csvc:P%40ss%2Fw0rd%21@db.internal:1433/rivet")
                .expect("well-formed encoded url must parse");
        assert_eq!(parsed.user, r"dom\svc", "user must be percent-decoded");
        assert_eq!(
            parsed.password.expose(),
            "P@ss/w0rd!",
            "password must be percent-decoded, not passed as literal %-bytes"
        );
        assert_eq!(parsed.host, "db.internal");
        assert_eq!(parsed.port, 1433);
        assert_eq!(parsed.database, "rivet");
    }

    /// A bracketed IPv6 host with no port defaults to 1433, and the database is percent-decoded like the userinfo.
    #[test]
    fn mssql_url_reads_a_portless_bracketed_host_and_decodes_the_database() {
        for (url, host, port, database) in [
            ("sqlserver://u:p@[::1]/db", "[::1]", 1433, "db"),
            (
                "sqlserver://u:p@[2001:db8::1]/db",
                "[2001:db8::1]",
                1433,
                "db",
            ),
            ("sqlserver://u:p@[::1]:1444/db", "[::1]", 1444, "db"),
            ("sqlserver://u:p@h/Sales%20DB", "h", 1433, "Sales DB"),
            (
                "sqlserver://u:p@[::1]/Sales%20DB",
                "[::1]",
                1433,
                "Sales DB",
            ),
            ("mssql://u:p@h:1444/caf%C3%A9", "h", 1444, "caf\u{e9}"),
        ] {
            let p = parse_mssql_url(url).unwrap_or_else(|e| panic!("{url}: {e}"));
            assert_eq!(
                (p.host.as_str(), p.port, p.database.as_str()),
                (host, port, database),
                "{url}"
            );
        }
    }

    /// A host form other than the portless bracket reads as the legacy parser read it.
    #[test]
    fn mssql_url_host_forms_the_split_does_not_change_read_as_before() {
        for host in [
            "h",
            "h:1444",
            "10.0.0.5",
            "10.0.0.5:1444",
            "[::1]:1444",
            "[::1",
            "h:",
            "h:zz",
            "[::1]:zz",
            "h1:1,h2:2",
            ":1444",
        ] {
            let url = format!("sqlserver://u:p@{host}/db");
            let old = legacy_parse(&url).map(|o| (o.0, o.1, o.4));
            let new = parse_mssql_url(&url)
                .ok()
                .map(|n| (n.host, n.port, n.database));
            assert_eq!(old, new, "{url}");
        }
    }

    #[test]
    fn an_at_sign_after_the_authority_stays_out_of_the_host() {
        for tail in ["/rivet?application_name=svc@corp", "/rivet#f@corp"] {
            let parsed = parse_mssql_url(&format!("sqlserver://sa:pw@h1:1433{tail}"))
                .expect("a query holding @ parses");
            assert_eq!((parsed.host.as_str(), parsed.port), ("h1", 1433), "{tail}");
            assert_eq!(
                (parsed.user.as_str(), parsed.password.expose()),
                ("sa", "pw")
            );
        }
        let err = parse_mssql_url("sqlserver://h1:1433/rivet?application_name=svc@corp")
            .err()
            .expect("no userinfo is refused, not read from the query");
        assert!(err.to_string().contains("missing user@host"), "{err}");
    }

    /// A parameter is refused by name before the server is dialled, and its value is not repeated.
    #[test]
    fn a_url_with_parameters_is_refused_before_it_is_dialled() {
        let dial = |tail: &str| {
            let url = format!("sqlserver://sa:pw@127.0.0.1:1/rivet{tail}");
            crate::mssql::MssqlSource::connect_with_tls(&url, None)
                .err()
                .unwrap()
        };
        let refused = dial("?trustServerCertificate=s3cret&x=1");
        assert_eq!(
            crate::error::code_of(&refused),
            Some(crate::error::codes::CONFIG_SOURCE_URL_INVALID)
        );
        let text = refused.to_string();
        assert!(text.contains("`?trustServerCertificate`"), "{text}");
        assert!(!text.contains("s3cret"), "{text}");
        for tail in ["", "%3Fx"] {
            assert_ne!(
                crate::error::code_of(&dial(tail)),
                Some(crate::error::codes::CONFIG_SOURCE_URL_INVALID),
                "{tail}"
            );
        }
    }

    struct Parts(String, u16, String, String, String);

    fn legacy_parse(url: &str) -> Option<Parts> {
        let rest = url
            .strip_prefix("sqlserver://")
            .or_else(|| url.strip_prefix("mssql://"))?;
        let (userinfo, hostpart) = rest.rsplit_once('@')?;
        let (user, password) = match userinfo.split_once(':') {
            Some((u, p)) => (
                crate::url_text::pct_decode(u),
                crate::url_text::pct_decode(p),
            ),
            None => (crate::url_text::pct_decode(userinfo), String::new()),
        };
        let (hostport, database) = hostpart
            .split_once('/')
            .map(|(h, d)| (h, d.to_string()))
            .unwrap_or((hostpart, String::new()));
        let (host, port) = match hostport.rsplit_once(':') {
            Some((h, p)) => (h.to_string(), p.parse::<u16>().ok()?),
            None => (hostport.to_string(), 1433),
        };
        (!database.is_empty()).then_some(Parts(host, port, user, password, database))
    }

    #[test]
    fn the_parser_reads_what_the_legacy_parser_read_unless_an_at_or_a_delimiter_moved_the_authority()
     {
        let (mut same, mut moved) = (0, 0);
        for url in crate::url_text::corpus::urls("sqlserver") {
            let (old, new) = (legacy_parse(&url), parse_mssql_url(&url).ok());
            match (old, new) {
                (Some(o), Some(n)) if !crate::url_text::corpus::at_after_authority(&url) => {
                    assert_eq!(
                        (o.0, o.1, o.2, o.3, o.4),
                        (
                            n.host,
                            n.port,
                            n.user,
                            n.password.expose().to_string(),
                            n.database
                        ),
                        "{url}"
                    );
                    same += 1;
                }
                (None, None) => same += 1,
                _ => {
                    assert!(
                        crate::url_text::corpus::at_after_authority(&url)
                            || url.contains("u:p/w@")
                            || url.contains("u:p?w@")
                            || url.contains("u:p#w@"),
                        "{url}"
                    );
                    moved += 1;
                }
            }
        }
        assert!(same > 300 && moved > 30, "{same} {moved}");
    }

    #[test]
    fn the_loopback_gate_and_the_parser_dial_the_same_host() {
        for url in [
            "sqlserver://127.0.0.1:1/x@evil.com/db",
            "sqlserver://sa:pw@127.0.0.1:1433/db?x=@evil.com",
            "sqlserver://sa:pw@127.0.0.1:1433/db#@evil.com",
        ] {
            let gate = crate::url_text::host_port_span(url);
            match parse_mssql_url(url) {
                Ok(p) => assert!(
                    gate == format!("{}:{}", p.host, p.port) || gate == p.host,
                    "{url}: gate {gate} parser {}",
                    p.host
                ),
                Err(e) => assert!(e.to_string().contains("missing user@host"), "{url}: {e}"),
            }
        }
        assert!(parse_mssql_url("sqlserver://127.0.0.1:1/x@evil.com/db").is_err());
    }

    /// The JDBC-property and ADO forms are refused as before, and the refusal.
    #[test]
    fn a_keyword_value_string_is_refused_and_its_error_redacts_the_password() {
        for (conn, said) in [
            (
                "sqlserver://127.0.0.1:1433;databaseName=app;user=sa;password=S3cr3tPw",
                "mssql url missing user@host: sqlserver://127.0.0.1:1433;databaseName=app;user=sa;password=***",
            ),
            (
                "Server=127.0.0.1,1433;Database=d;User Id=u;Password=S3cr3tPw;",
                "mssql url must start with sqlserver:// — got Server=127.0.0.1,1433;Database=d;User Id=u;Password=***;",
            ),
            (
                "Server=127.0.0.1,1433;Database=d;UID=u;PWD=S3cr3tPw;",
                "mssql url must start with sqlserver:// — got Server=127.0.0.1,1433;Database=d;UID=u;PWD=***;",
            ),
        ] {
            let Err(err) = parse_mssql_url(conn) else {
                panic!("not a sqlserver:// URL, must be refused: {conn}")
            };
            assert_eq!(crate::redact::redact_error(&err), said, "{conn}");
        }
    }

    fn parse(q: &str) -> Option<String> {
        parse_mssql_simple_from_table(q)
    }

    #[test]
    fn numeric_display_inserts_the_point_exactly() {
        use crate::mssql::numeric_to_display as n;
        assert_eq!(n(12345, 2), "123.45");
        assert_eq!(n(5, 3), "0.005", "zero-pad below 1");
        assert_eq!(n(-12345, 2), "-123.45");
        assert_eq!(n(-5, 3), "-0.005");
        assert_eq!(n(42, 0), "42", "scale 0 is the bare integer");
        assert_eq!(n(0, 2), "0.00");
        assert_eq!(n(10, 1), "1.0");
    }

    /// A name in any quoting, a database prefix, a trailing `;` and a comment that mentions FROM all read as the one table.
    #[test]
    fn the_table_is_read_past_quotes_comments_and_a_database_prefix() {
        let t = |name: &str| Some(name.to_string());
        for (q, want) in [
            (
                "SELECT a FROM [Sales].[Order Details] WITH (NOLOCK)",
                t("[Sales].[Order Details]"),
            ),
            ("SELECT a FROM \"s\".\"t\"", t("[s].[t]")),
            ("SELECT a FROM db.s.t;", t("[s].[t]")),
            ("SELECT a FROM srv.db.s.t", None),
            ("SELECT amount -- rows from the last week\nFROM t", t("[t]")),
            (
                "SELECT amount\n-- taken from legacy\nFROM s.t",
                t("[s].[t]"),
            ),
            (
                "SELECT amount /* from b */ FROM t /* from c */ WHERE a = 1",
                t("[t]"),
            ),
            ("SELECT a FROM t x JOIN u ON 1 = 1", None),
        ] {
            assert_eq!(parse(q), want, "{q:?}");
        }
    }

    #[test]
    fn parse_unqualified_table_names_no_schema() {
        assert_eq!(
            parse("SELECT id, amount FROM transactions ORDER BY id"),
            Some("[transactions]".into())
        );
    }

    #[test]
    fn parse_schema_qualified() {
        assert_eq!(
            parse("SELECT id FROM sales.orders WHERE id > 1"),
            Some("[sales].[orders]".into())
        );
    }

    #[test]
    fn parse_db_schema_table_takes_last_two() {
        assert_eq!(
            parse("SELECT * FROM mydb.sales.orders"),
            Some("[sales].[orders]".into())
        );
    }

    #[test]
    fn parse_bracketed_identifiers() {
        assert_eq!(
            parse("SELECT * FROM [my schema].[order items]"),
            Some("[my schema].[order items]".into())
        );
    }

    #[test]
    fn parse_table_with_alias() {
        assert_eq!(
            parse("SELECT t.id FROM transactions AS t WHERE t.x = 1"),
            Some("[transactions]".into())
        );
        assert_eq!(
            parse("SELECT t.id FROM transactions t ORDER BY t.id"),
            Some("[transactions]".into())
        );
    }

    #[test]
    fn parse_rejects_join() {
        assert_eq!(parse("SELECT * FROM a INNER JOIN b ON a.id = b.id"), None);
        assert_eq!(parse("SELECT * FROM a JOIN b ON a.id = b.id"), None);
    }

    #[test]
    fn parse_rejects_comma_list() {
        assert_eq!(parse("SELECT * FROM a, b WHERE a.id = b.id"), None);
    }

    #[test]
    fn parse_rejects_subquery_from() {
        assert_eq!(parse("SELECT * FROM (SELECT * FROM t) AS s"), None);
    }

    #[test]
    fn parse_ignores_from_inside_string_literal() {
        assert_eq!(
            parse("SELECT 'from x', amount FROM ledger WHERE note = 'paid from cash'"),
            Some("[ledger]".into())
        );
    }

    #[test]
    fn catalog_bounds_accept_well_formed_and_reject_degenerate() {
        assert_eq!(catalog_decimal_to_params(10, 2), Some((10, 2)));
        assert_eq!(catalog_decimal_to_params(38, 0), Some((38, 0)));
        assert_eq!(catalog_decimal_to_params(38, 38), Some((38, 38)));
        assert_eq!(catalog_decimal_to_params(0, 0), None);
        assert_eq!(catalog_decimal_to_params(39, 0), None);
        assert_eq!(catalog_decimal_to_params(10, 11), None);
    }
}

#[cfg(test)]
mod key_probe_sql_tests {
    use crate::mssql::{
        ResultColumns, StatementColumn, StatementTold, derived_or_told_sql, describe_error_sql,
        describe_refusal, finer_than_microsecond_in_query_sql, finer_than_microsecond_sql,
        finer_time_sql, keyset_keys_sql, object_id, row_count_sql, schemas_of_sql,
        single_int_pk_sql, split_char31, typed_empty_sql,
    };

    /// A catalog list splits on its separator and drops empty members.
    #[test]
    fn a_char31_list_splits_into_its_non_empty_members() {
        assert_eq!(split_char31("a\u{1f}b\u{1f}"), vec!["a", "b"]);
        assert!(split_char31("").is_empty());
    }

    /// Each name of a query is looked up by its quoted spelling through a synonym, one answer for each.
    #[test]
    fn the_schema_read_asks_for_each_name_of_the_query() {
        let names = crate::sql::relations_read("SELECT * FROM t, s.[o'x]");
        let sql = schemas_of_sql(&names).unwrap();
        assert!(sql.contains("OBJECT_ID(N'[t]')"), "{sql}");
        assert!(sql.contains("OBJECT_ID(N'[s].[o''x]')"), "{sql}");
        assert_eq!(sql.matches(" = OBJECT_ID(").count(), 2, "{sql}");
        assert_eq!(sql.matches("WHEN 'U' THEN o.object_id").count(), 2, "{sql}");
        assert_eq!(
            sql.matches("OBJECT_ID(s.base_object_name, N'U')").count(),
            2,
            "{sql}"
        );
        assert_eq!(sql.matches("+ NCHAR(30) + DB_NAME()").count(), 2, "{sql}");
        assert_eq!(sql.matches(" + CHAR(31) + ").count(), 1, "{sql}");
        assert_eq!(schemas_of_sql(&[]), None);
    }

    /// The text between the per-index WHERE and its GROUP BY — the rows a HAVING COUNT(*) sees.
    fn where_clause(sql: &str) -> &str {
        let w = sql.find("WHERE i.").expect("WHERE");
        let g = sql[w..].find("GROUP BY i.object_id").expect("GROUP BY") + w;
        &sql[w..g]
    }

    /// The query probe reads the system type under an alias, quotes the query, and compares the scale with the microsecond digits.
    #[test]
    fn the_query_sub_microsecond_probe_quotes_the_query_and_reads_the_system_type() {
        let sql = finer_than_microsecond_in_query_sql("SELECT 'a' AS x");
        assert!(sql.contains("N'SELECT ''a'' AS x'"), "{sql}");
        assert!(
            sql.contains("system_type_id IN (41, 42, 43) AND scale > 6"),
            "{sql}"
        );
    }

    /// The describe-error probe quotes the query and reads only the rows that carry an error.
    #[test]
    fn the_describe_error_probe_quotes_the_query_and_reads_the_error_rows() {
        let sql = describe_error_sql("SELECT 'a' AS x");
        assert!(sql.contains("N'SELECT ''a'' AS x'"), "{sql}");
        assert!(sql.contains("WHERE error_number IS NOT NULL"), "{sql}");
    }

    /// A description's error that is a limit of the analysis leaves the statement to the run; every other one is the server's refusal.
    #[test]
    fn a_description_error_is_a_refusal_unless_the_server_only_cannot_tell() {
        let told = |codes: &[i32]| {
            let errors: Vec<_> = codes.iter().map(|c| (*c, format!("why {c}"))).collect();
            StatementTold::of_errors(&errors)
        };
        for limit in [11502, 11509, 11513, 11526, 11528] {
            let unknown = StatementTold::UnknownUntilItRuns(format!("why {limit}"));
            assert_eq!(told(&[limit]), unknown);
        }
        for refused in [
            &[11501][..],
            &[11529],
            &[207],
            &[207, 11501],
            &[2812, 11529],
        ] {
            assert_eq!(told(refused), StatementTold::Refused, "{refused:?}");
        }
    }

    /// A row of a later result is refused while its columns are not those of the first.
    #[test]
    fn a_row_under_other_columns_than_the_first_is_refused() {
        let int = |name: &str| tiberius::Column::new(name.into(), tiberius::ColumnType::Int4);
        let mut results = ResultColumns {
            first: vec![int("a")],
            other: None,
        };
        results.refuse_other().unwrap();
        results.next(&[int("b")]);
        let err = results.refuse_other().unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 1);
        results.next(&[int("a")]);
        results.refuse_other().unwrap();
    }

    /// The empty read and the description go out as one request, each with its quotes doubled.
    #[test]
    fn a_derived_read_falls_back_to_the_description_in_one_request() {
        let sql = derived_or_told_sql("SELECT 'a'");
        assert!(
            sql.starts_with(
                "BEGIN TRY EXEC (N'SELECT * FROM (SELECT ''a'') AS _rivet_q WHERE 1 = 0') END TRY \
                 BEGIN CATCH SELECT name AS _rivet_told, "
            ),
            "{sql}"
        );
        assert!(
            sql.contains("dm_exec_describe_first_result_set(N'SELECT ''a''', NULL, 0)"),
            "{sql}"
        );
    }

    /// The stand-in read keeps each column's name, type and NOT NULL, and names a CLR column, which has no system type.
    #[test]
    fn a_described_statement_is_typed_by_a_read_of_no_rows() {
        let column = |name: &str, held: &str, nullable| StatementColumn {
            name: name.into(),
            held: held.into(),
            nullable,
        };
        let sql = typed_empty_sql(&[
            column("id", "int", false),
            column("a]b", "int", true),
            column("price", "decimal(10,2)", false),
            column("shape", "", true),
            column("", "nvarchar(max)", true),
        ]);
        assert_eq!(
            sql,
            "SELECT ISNULL(CAST(NULL AS int), 0) AS [id], CAST(NULL AS int) AS [a]]b], \
             CAST(NULL AS decimal(10,2)) AS [price], CAST(NULL AS sys.geometry) AS [shape], \
             CAST(NULL AS nvarchar(max)) WHERE 1 = 0"
        );
    }

    /// A describe error row is refused by code with the server's message; no row passes.
    #[test]
    fn a_describe_error_row_is_refused_by_code_and_no_row_passes() {
        let err = describe_refusal(Some("Incorrect syntax near 'x'".into()))
            .expect_err("an error row refuses");
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::SOURCE_QUERY_FAILED)
        );
        assert!(
            format!("{err:#}").contains("Incorrect syntax near 'x'"),
            "{err:#}"
        );
        assert!(describe_refusal(None).is_ok());
    }

    /// H24: a composite UNIQUE(a NOT NULL, b NULL) must not surface `a` as a keyset key, so the per-column filters live in HAVING where COUNT(*) still counts every key column.
    #[test]
    fn keyset_probe_counts_every_key_column_of_the_index() {
        let sql = keyset_keys_sql(crate::sql::TableName::written("orders"));
        let w = where_clause(&sql);
        assert!(!w.contains("is_nullable"), "nullable filter in WHERE: {w}");
        assert!(!w.contains("kt.name"), "type filter in WHERE: {w}");
        assert!(
            sql.contains("HAVING COUNT(*) = 1 AND MAX(CONVERT(int, c.is_nullable)) = 0"),
            "{sql}"
        );
    }

    /// Every catalog read hands the server the name as written, so a bare one is found as the login's own SELECT finds it.
    #[test]
    fn every_catalog_read_leaves_the_schema_of_a_bare_name_to_the_server() {
        for read in [
            keyset_keys_sql,
            finer_than_microsecond_sql,
            finer_time_sql,
            single_int_pk_sql,
            row_count_sql,
        ] {
            for name in ["orders", "sales.orders"] {
                let sql = read(crate::sql::TableName::written(name));
                assert!(
                    sql.contains(&format!("object_id = OBJECT_ID(N'{name}')")),
                    "{sql}"
                );
            }
        }
        assert_eq!(
            object_id(crate::sql::TableName::written("[o'x]")),
            "OBJECT_ID(N'[o''x]')"
        );
    }

    /// A column declared through an alias type over datetime2(7) is found by the system type under it, not by the alias name.
    #[test]
    fn the_sub_microsecond_probe_reads_the_system_type_under_an_alias() {
        let sql = finer_than_microsecond_sql(crate::sql::TableName::written("orders"));
        assert!(
            sql.contains("TYPE_NAME(c.system_type_id) IN ('datetime2', 'datetimeoffset')"),
            "{sql}"
        );
        assert!(!sql.contains("sys.types"), "{sql}");
    }

    /// H25: a composite PK is one index with COUNT(*) = 2.
    #[test]
    fn single_int_pk_probe_groups_per_index_not_per_column() {
        let sql = single_int_pk_sql(crate::sql::TableName::written("orders"));
        assert!(
            sql.contains(
                "GROUP BY i.object_id, i.index_id \
                 HAVING COUNT(*) = 1 AND MIN(t.name) IN ('tinyint', 'smallint', 'int', 'bigint')"
            ),
            "{sql}"
        );
        assert!(!sql.contains("GROUP BY c.name"), "{sql}");
        assert!(!sql.contains("TOP 1"), "{sql}");
    }
}

#[cfg(test)]
mod error_code_tests {
    /// Each setting is recorded under its own name, and one the server hides as null.
    #[test]
    fn the_server_settings_are_recorded_by_name_and_a_hidden_one_as_null() {
        assert_eq!(
            crate::mssql::settings_told("16.0\u{1f}\u{1f}-1\u{1f}32767\u{1f}Latin1"),
            serde_json::json!({
                "engine": "mssql",
                "version": "16.0",
                "edition": null,
                "lock_timeout_ms": "-1",
                "max_connections": "32767",
                "collation": "Latin1",
            })
        );
    }

    /// Every malformed SQL Server URL: one code, usage, exit 1.
    #[test]
    fn a_malformed_mssql_url_is_refused_by_code() {
        for url in [
            "foo://u:p@h/db",
            "sqlserver://h/db",
            "sqlserver://u:p@h:zz/db",
            "sqlserver://u:p@h",
        ] {
            let err = crate::mssql::parse_mssql_url(url).err().expect(url);
            crate::error::assert_coded(&err, "RIVET_CONFIG_SOURCE_URL_INVALID", 1);
        }
    }
}

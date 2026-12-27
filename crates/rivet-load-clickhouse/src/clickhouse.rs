//! ClickHouse loader (ADR-0035): rivet reads each staged Parquet part and sends it as `INSERT … FORMAT Parquet` over the HTTP interface.

use crate::scalar::to_i64;
use std::hash::{BuildHasher, RandomState};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

use crate::error::codes;
use anyhow::{Context, OrCode as _, Result};

use crate::load::cdc;
use crate::load::renamed::{HeldColumn, RenameControl};
use crate::load::target::Warehouse;
use crate::load::{GcsStore, ObjectKind, TargetLoader};
use crate::types::FillValue;
use crate::types::target::{ChType, FileColumn, TargetColumnSpec, TargetType};

/// HTTP timeout for one ClickHouse call (20 min); one part's INSERT is seconds on a LAN.
const HTTP_TIMEOUT: Duration = Duration::from_secs(1200);

/// Attempts per statement, the first included; retries back off 250 ms, 500 ms, 1 s, 2 s.
const MAX_ATTEMPTS: u32 = 5;
const RETRY_BASE_MS: u64 = 250;

/// Whether a statement may be sent again after a failure that leaves its outcome unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Repeat {
    /// A second run changes nothing: a read, `IF NOT EXISTS`/`OR REPLACE` DDL, an insert into a log that collapses copies.
    Safe,
    /// A second run changes the result (EXCHANGE, RENAME, a plain `MergeTree` insert).
    Undelivered,
}

/// How one HTTP attempt failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    /// No connection was made, so the server never saw the statement.
    Connect,
    /// The connection broke or timed out after the statement was sent.
    Transport,
    /// The server answered with this status and `X-ClickHouse-Exception-Code`.
    Status(u16, Option<u32>),
}

/// `UNKNOWN_DATABASE` in `X-ClickHouse-Exception-Code`.
const UNKNOWN_DATABASE: u32 = 81;
/// `ACCESS_DENIED` in `X-ClickHouse-Exception-Code`.
const ACCESS_DENIED: u32 = 497;

/// A statement the server answered with an error, as the loader's own calls would be coded.
struct ServerRefusal {
    status: u16,
    exception: Option<u32>,
    error: anyhow::Error,
}

/// What a ClickHouse server shows of the loader's database to its user; a refusal holds the code a load's statement gets for the same answer.
pub enum DatabaseState {
    Held,
    Missing(crate::error::Code),
    Denied(crate::error::Code),
}

/// Loads staged Parquet into ClickHouse over its HTTP interface.
pub struct ClickhouseLoader {
    server: Server,
    database: String,
    tables: TableLayout,
    parts: PartAccess,
    /// Where every statement the server answered is recorded under its query id.
    journal: crate::load::result::JobJournal,
}

/// How the server is reached and as whom.
struct Server {
    url: crate::secret::Secret,
    user: String,
    password_env: String,
    /// A PEM file of extra root certificates for an `https://` URL.
    ca_file: Option<String>,
    /// The operator allowed an `http://` `url` on a remote host.
    allow_plaintext: bool,
    client: OnceLock<reqwest::blocking::Client>,
}

/// How the tables a load creates are laid out.
#[derive(Default)]
struct TableLayout {
    /// `ORDER BY` of a full-load table; empty = `tuple()`.
    cluster_by: Vec<String>,
    /// A CDC load: the change log is a `ReplacingMergeTree(__ver)` keyed on the PK.
    cdc: bool,
    /// `PARTITION BY` of every table the load creates (ADR-0035 CH8).
    partition_by: Option<String>,
}

/// Where the staged parts are read from.
struct PartAccess {
    destination: crate::config::DestinationConfig,
    store: OnceLock<GcsStore>,
    /// Read parts server-side through this named collection instead of sending them.
    named_collection: Option<String>,
}

impl ClickhouseLoader {
    /// A loader for `database` at `url`; nothing is contacted until a method runs.
    pub(crate) fn new(
        url: &str,
        database: &str,
        user: &str,
        password_env: &str,
        destination: crate::config::DestinationConfig,
    ) -> Self {
        Self {
            server: Server {
                url: url.trim_end_matches('/').into(),
                user: user.to_string(),
                password_env: password_env.to_string(),
                ca_file: None,
                allow_plaintext: false,
                client: OnceLock::new(),
            },
            database: database.to_string(),
            tables: TableLayout::default(),
            parts: PartAccess {
                destination,
                store: OnceLock::new(),
                named_collection: None,
            },
            journal: Default::default(),
        }
    }

    /// Record every statement this loader runs in `journal`.
    pub fn journaled(mut self, journal: crate::load::result::JobJournal) -> Self {
        self.journal = journal;
        self
    }

    /// Trust the root certificates in `ca_file` beside the built-in ones.
    pub(crate) fn ca_file(mut self, ca_file: Option<String>) -> Self {
        self.server.ca_file = ca_file;
        self
    }

    /// Allow an `http://` URL on a remote host (the operator's opt-in).
    pub(crate) fn allow_plaintext(mut self, allow: bool) -> Self {
        self.server.allow_plaintext = allow;
        self
    }

    /// Have ClickHouse read each part itself through `collection` (ADR-0035 CH6).
    pub fn named_collection(mut self, collection: Option<String>) -> Self {
        self.parts.named_collection = collection;
        self
    }

    /// Set the full-load table's `ORDER BY` columns.
    pub fn cluster_by(mut self, cols: Vec<String>) -> Self {
        self.tables.cluster_by = cols;
        self
    }

    /// Partition every table the load creates by `expr`.
    pub fn partition_by(mut self, expr: Option<String>) -> Self {
        self.tables.partition_by = expr;
        self
    }

    /// The role a part plays in this load: `cdc_role` for a change-data-capture export, else a plain batch part.
    fn role(&self, cdc_role: PartRole) -> PartRole {
        if self.tables.cdc {
            cdc_role
        } else {
            PartRole::Batch
        }
    }

    /// Mark this loader as writing a CDC change log.
    pub fn cdc(mut self, cdc: bool) -> Self {
        self.tables.cdc = cdc;
        self
    }

    fn quoted(&self, table: &str) -> String {
        ClickHouse.quote_fqtn(&TargetLoader::fqtn(self, table))
    }

    fn store(&self) -> Result<&GcsStore> {
        if let Some(s) = self.parts.store.get() {
            return Ok(s);
        }
        let s = crate::load::open_store(&self.parts.destination)?;
        Ok(self.parts.store.get_or_init(|| s))
    }

    fn client(&self) -> Result<&reqwest::blocking::Client> {
        if let Some(c) = self.server.client.get() {
            return Ok(c);
        }
        crate::config::url::require_https_clickhouse_url(
            &self.server.url,
            self.server.allow_plaintext,
        )?;
        let c = http_client(self.server.ca_file.as_deref())?;
        Ok(self.server.client.get_or_init(|| c))
    }

    /// The password `password_env` names.
    fn password(&self) -> Result<crate::secret::Secret> {
        crate::host_env::operator_var(&self.server.password_env)
            .map(crate::secret::Secret::new)
            .or_code(&codes::CONFIG_SECRET_UNSET)
            .with_context(|| {
                format!(
                    "ClickHouse load: `password_env` names `{}`, which is not set",
                    self.server.password_env
                )
            })
    }

    /// POST `body` with `params`, waiting for the statement to finish and retrying what `repeat` allows.
    fn post(&self, params: &[(&str, &str)], body: bytes::Bytes, repeat: Repeat) -> Result<String> {
        let pass = self.password()?;
        let client = self.client()?;
        let mut attempt = 1_u32;
        loop {
            let (failure, err) = match self.send_once(client, &pass, params, body.clone()) {
                Ok(text) => return Ok(text),
                Err(e) => e,
            };
            if retry_after(failure, repeat, attempt) {
                log::warn!(target: "rivet::load::clickhouse", "ClickHouse attempt {attempt} failed, retrying: {err:#}");
                std::thread::sleep(Duration::from_millis(crate::tuning::retry_backoff_ms(
                    RETRY_BASE_MS,
                    attempt,
                    0,
                )));
                attempt += 1;
                continue;
            }
            return Err(err.context(format!(
                "ClickHouse statement failed on attempt {attempt} of {MAX_ATTEMPTS}"
            )));
        }
    }

    /// One HTTP attempt: the response text, or how it failed and why.
    fn send_once(
        &self,
        client: &reqwest::blocking::Client,
        pass: &crate::secret::Secret,
        params: &[(&str, &str)],
        body: bytes::Bytes,
    ) -> std::result::Result<String, (Failure, anyhow::Error)> {
        let resp = client
            .post(self.server.url.expose())
            .basic_auth(&self.server.user, Some(pass.expose()))
            .query(&[("wait_end_of_query", "1")])
            .query(&never_a_duplicate())
            .query(params)
            .body(body)
            .send()
            .map_err(|e| {
                let failure = if e.is_connect() {
                    Failure::Connect
                } else {
                    Failure::Transport
                };
                let raw = self.server.url.expose();
                let url = crate::redact::redact_secrets(raw);
                let err = crate::unreachable::describe_http_error(
                    raw,
                    crate::error::Surface::ClickhouseLoad,
                    e,
                );
                (
                    failure,
                    err.context(format!("ClickHouse HTTP request to {url} failed")),
                )
            })?;
        let status = resp.status();
        let code = resp
            .headers()
            .get("X-ClickHouse-Exception-Code")
            .and_then(|v| v.to_str().ok()?.parse().ok());
        if let Some(id) = query_id(resp.headers()) {
            self.journal.record(crate::load::result::WarehouseJob {
                id,
                ..Default::default()
            });
        }
        let text = resp.text().map_err(|e| {
            (
                Failure::Transport,
                anyhow::Error::surfaced(&codes::LOAD_WAREHOUSE_UNAVAILABLE, e)
                    .context("reading the ClickHouse HTTP response"),
            )
        })?;
        match status.is_success() {
            true => Ok(seeded!(
                "clickhouse-unsorted-log-unchecked",
                text.trim(),
                text.trim_end_matches('\n')
            )
            .to_string()),
            false => Err((
                Failure::Status(status.as_u16(), code),
                crate::load::warehouse_http_error(
                    status.as_u16(),
                    format!("ClickHouse (HTTP {status}): {}", trim_ch_error(&text)),
                ),
            )),
        }
    }

    /// Run one idempotent SQL statement and return its output.
    fn query(&self, sql: &str) -> Result<String> {
        self.post(
            &[],
            bytes::Bytes::copy_from_slice(sql.as_bytes()),
            Repeat::Safe,
        )
    }

    /// What the server says of the loader's database to its user, from the typed exception code of read-only statements.
    pub fn database_state(&self) -> Result<DatabaseState> {
        let held = self.number(&format!(
            "SELECT count() FROM system.databases WHERE name = {}",
            literal(&self.database)
        ))?;
        if held > 0 {
            return Ok(DatabaseState::Held);
        }
        let db = ClickHouse.quote_ident(&self.database);
        let refused = |r: ServerRefusal| match r.exception {
            Some(UNKNOWN_DATABASE) => Ok(DatabaseState::Missing(crate::load::warehouse_http_code(
                r.status,
            ))),
            Some(ACCESS_DENIED) => {
                let code = crate::load::warehouse_http_code(r.status);
                Ok(seeded!(
                    "check-reads-denied-as-missing",
                    DatabaseState::Missing(code),
                    DatabaseState::Denied(code)
                ))
            }
            _ => Err(r.error),
        };
        match self.ask_once(&format!("SHOW TABLES FROM {db}"))? {
            Err(r) => refused(r),
            Ok(_) => match self.ask_once(&format!("EXISTS DATABASE {db}"))? {
                Err(r) => refused(r),
                Ok(_) => Ok(DatabaseState::Held),
            },
        }
    }

    /// One statement sent once: its output, or the refusal the server answered it with.
    fn ask_once(&self, sql: &str) -> Result<std::result::Result<String, ServerRefusal>> {
        let body = bytes::Bytes::copy_from_slice(sql.as_bytes());
        match self.send_once(self.client()?, &self.password()?, &[], body) {
            Ok(text) => Ok(Ok(text)),
            Err((Failure::Status(status, exception), error)) => Ok(Err(ServerRefusal {
                status,
                exception,
                error,
            })),
            Err((_, error)) => Err(error),
        }
    }

    /// Run one SQL statement that must not run twice unless it never reached the server.
    fn query_once(&self, sql: &str) -> Result<String> {
        self.post(
            &[],
            bytes::Bytes::copy_from_slice(sql.as_bytes()),
            Repeat::Undelivered,
        )
    }

    /// A single `u64` from a `SELECT` returning one number.
    fn number(&self, sql: &str) -> Result<u64> {
        let out = self.query(sql)?;
        out.parse::<u64>()
            .or_code(&codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE)
            .with_context(|| format!("ClickHouse returned `{out}` for `{sql}`"))
    }

    /// Insert every part in `uris` into `target`; the rows those parts hold.
    fn insert_uris(
        &self,
        target: &str,
        uris: &[String],
        parts: &[Part],
        repeat: Repeat,
        read: Option<&PartRead>,
    ) -> Result<u64> {
        uris.iter()
            .zip(parts)
            .enumerate()
            .map(|(i, (uri, part))| {
                let rows = self.insert_one(target, uri, part, repeat, read)?;
                crate::test_hook::maybe_panic_at_chunk("clickhouse_after_part", to_i64(i));
                Ok(rows)
            })
            .sum()
    }

    /// Insert one part into `target`, its row count; a pushed part's own footer is checked again.
    fn insert_one(
        &self,
        target: &str,
        uri: &str,
        part: &Part,
        repeat: Repeat,
        read: Option<&PartRead>,
    ) -> Result<u64> {
        let (bucket, key) = crate::load::split_object_uri(uri)?;
        let pull = self
            .parts
            .named_collection
            .as_ref()
            .filter(|_| pullable(bucket, key));
        let (query, body) = match pull {
            Some(nc) => (
                match read {
                    Some(r) => r.insert_sql(
                        target,
                        &pull_source(
                            nc,
                            crate::load::scheme_of(uri),
                            bucket,
                            key,
                            Some(&r.structure(part)),
                        ),
                        part,
                    ),
                    None => format!(
                        "INSERT INTO {target} SELECT * FROM {}",
                        pull_source(nc, crate::load::scheme_of(uri), bucket, key, None)
                    ),
                },
                bytes::Bytes::new(),
            ),
            None => {
                let bytes = self
                    .store()?
                    .read(key)
                    .with_context(|| format!("reading {uri} for the ClickHouse load"))?;
                let meta = parquet_footer(&bytes).with_context(|| format!("reading {uri}"))?;
                refuse_unholdable_temporals(&meta, uri)?;
                let insert = match read {
                    Some(r) => format!(
                        "{} FORMAT Parquet",
                        r.insert_sql(
                            target,
                            &format!("input({})", literal(&r.structure(part))),
                            part
                        )
                    ),
                    None => format!("INSERT INTO {target} FORMAT Parquet"),
                };
                (insert, bytes::Bytes::from(bytes))
            }
        };
        let params = [
            ("query", query.as_str()),
            ("input_format_null_as_default", "0"),
            ("async_insert", "0"),
            ("use_structure_from_insertion_table_in_table_functions", "1"),
        ];
        self.post(&params, body, repeat)
            .with_context(|| format!("inserting {uri} into {target}"))?;
        Ok(part.rows)
    }

    /// Why the existing table `name` cannot take this load as its change log, read from the catalog; `restart` says how to start over without it.
    fn existing_changelog_conflict(
        &self,
        name: &str,
        restart: &str,
        shape: &ChangelogShape<'_>,
        replicated: bool,
        pk: &[String],
        full: &[TargetColumnSpec],
    ) -> Result<Option<String>> {
        let found = self.query(&format!(
            "SELECT engine, sorting_key, partition_key FROM system.tables WHERE {} FORMAT TSVRaw",
            self.system_filter(name, "name")
        ))?;
        let mut found = found.trim_end_matches('\n').splitn(3, '\t');
        let (Some(engine), Some(sorting_key), partition_key) =
            (found.next(), found.next(), found.next().unwrap_or(""))
        else {
            return Ok(None);
        };
        let cols = self.query(&format!(
            "SELECT name, type FROM system.columns WHERE {} FORMAT TSVRaw",
            self.system_filter(name, "table")
        ))?;
        let existing: Vec<(&str, &str)> = cols.lines().filter_map(|l| l.split_once('\t')).collect();
        let declared: Vec<String> = full
            .iter()
            .map(|s| column_type(s, shape.not_null.contains(&s.column_name)))
            .collect();
        let canonical = self.query(&canonical_types_sql(&declared))?;
        let wanted: Vec<(&str, &str)> = full
            .iter()
            .map(|s| s.column_name.as_str())
            .zip(canonical.split('\t'))
            .collect();
        let held = TargetLoader::fqtn(self, name);
        let other_fill = self.column_of_another_fill(name, full)?;
        for warning in zone_less_columns(&held, &existing, &wanted) {
            log::warn!(target: "rivet::load::clickhouse", "{warning}");
        }
        Ok(changelog_conflict(
            &held,
            restart,
            shape,
            pk,
            (engine, sorting_key, partition_key),
            &existing,
            &wanted,
        )
        .or_else(|| {
            other_fill.map(|column| {
                format!(
                    "column `{column}` of `{held}` was there before the source added the column of that \
                     name it has now, so the rows already loaded would show the old column's values. \
                     Nothing was written. {restart}"
                )
            })
        })
        .or_else(|| {
            on_one_replica(engine, replicated).then(|| {
                format!(
                    "{} Nothing was written. {restart}",
                    one_replica_cause(&held, engine)
                )
            })
        }))
    }

    /// The first column of `table` whose rows without a value of it read otherwise than `specs` say.
    fn column_of_another_fill(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
    ) -> Result<Option<String>> {
        for spec in specs {
            let wanted = default_clause(spec);
            let Some(wanted) = wanted.strip_prefix(DEFAULT) else {
                continue;
            };
            let held = self.query(&format!(
                "SELECT 1, default_expression FROM system.columns WHERE {} AND name = {} FORMAT TSVRaw",
                self.system_filter(table, "table"),
                literal(&spec.column_name)
            ))?;
            let same = match held.trim_end().split_once('\t') {
                None => held.trim().is_empty(),
                Some((_, held)) => {
                    let asked = format!("SELECT toString({held}) = toString({wanted}) FORMAT TSV");
                    self.query(&asked)?.trim() == "1"
                }
            };
            if !same {
                return Ok(Some(spec.column_name.clone()));
            }
        }
        Ok(None)
    }

    /// The columns of `table`, each with its type, that rows without a value read a default in and that `specs` no longer have.
    fn filled_columns_gone(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
    ) -> Result<Vec<(String, String)>> {
        let held = self.query(&format!(
            "SELECT name, type FROM system.columns WHERE {} AND default_kind = 'DEFAULT' FORMAT TSVRaw",
            self.system_filter(table, "table")
        ))?;
        let gone = |name: &str| !specs.iter().any(|s| s.column_name == name);
        Ok(held
            .lines()
            .filter_map(|l| l.split_once('\t'))
            .filter(|(name, _)| gone(name))
            .map(|(name, held_as)| (name.to_string(), held_as.to_string()))
            .collect())
    }

    /// The engine `system.tables` names for `table`; empty when there is none.
    fn engine(&self, table: &str) -> Result<String> {
        self.query(&format!(
            "SELECT engine FROM system.tables WHERE {} FORMAT TSV",
            self.system_filter(table, "name")
        ))
    }

    /// Whether the loader's database is a `Replicated` one, which copies table definitions to every replica and rows only of `Replicated…` tables.
    fn in_replicated_database(&self) -> Result<bool> {
        let engine = self.query(&format!(
            "SELECT engine FROM system.databases WHERE name = {} FORMAT TSV",
            literal(&self.database)
        ))?;
        Ok(engine.trim() == "Replicated")
    }

    /// `name = 'x' AND database = 'y'` for a `system.*` lookup of `table`.
    fn system_filter(&self, table: &str, name_col: &str) -> String {
        format!(
            "database = {} AND {name_col} = {}",
            literal(&self.database),
            literal(table)
        )
    }
}

impl TargetLoader for ClickhouseLoader {
    fn fqtn(&self, table: &str) -> String {
        format!("{}.{}", self.database, table)
    }

    fn materialize(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        expected_rows: Option<u64>,
    ) -> Result<u64> {
        if let Some(c) = unsafe_column(&self.tables.cluster_by) {
            return Err(crate::load::refused(
                crate::error::codes::LOAD_IDENTIFIER_UNSAFE,
                format!(
                    "ClickHouse load: `cluster_by` column `{}` is not a plain SQL identifier",
                    c.escape_default()
                ),
            ));
        }
        let parts = crate::load::before_write(checked_parts(
            || self.store(),
            uris,
            self.role(PartRole::CdcBaseline),
        ))?;
        let target = self.quoted(table);
        let swap = self.quoted(&swap_table(table));
        let engine = table_engine("MergeTree", self.in_replicated_database()?);
        self.query(&create_table_sql(
            "CREATE OR REPLACE TABLE",
            &swap,
            &columns_ddl(specs, &[]),
            &engine,
            self.tables.partition_by.as_deref(),
            &order_by(&self.tables.cluster_by),
        ))?;
        crate::test_hook::maybe_panic_at("clickhouse_full_after_swap_created");
        let read = PartRead::of(specs, &[], None, &[]);
        self.insert_uris(&swap, uris, &parts, Repeat::Undelivered, read.as_ref())?;
        let rows = self.number(&format!(
            "SELECT count() FROM {swap} SETTINGS select_sequential_consistency = 1"
        ))?;
        crate::load::check_staged_rows(&self.fqtn(table), rows, expected_rows, || {
            if let Err(e) = self.query(&format!("DROP TABLE IF EXISTS {swap}")) {
                log::warn!(target: "rivet::load::clickhouse", "could not drop the staged table {swap}: {e:#}; the next load of the table replaces it");
            }
        })?;
        crate::test_hook::maybe_panic_at("clickhouse_full_before_swap_in");
        for (sql, repeat, hook) in swap_in(self.object_kind(table)?, &swap, &target) {
            self.post(&[], bytes::Bytes::from(sql), repeat)?;
            if let Some(point) = hook {
                crate::test_hook::maybe_panic_at(point);
            }
        }
        Ok(rows)
    }

    fn append_changelog(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        pk: &[String],
        over_held: Option<i64>,
    ) -> Result<u64> {
        let parts = crate::load::before_write(checked_parts(
            || self.store(),
            uris,
            self.role(PartRole::CdcChangeLog),
        ))?;
        let full = changelog_specs(specs);
        let changes = self.quoted(&format!("{table}__changes"));
        let shape = crate::load::before_write(changelog_shape(
            self.tables.cdc,
            table,
            pk,
            self.tables.partition_by.as_deref(),
        ))?;
        let replicated = self.in_replicated_database()?;
        let log = format!("{table}__changes");
        let restart = restart_log(
            &TargetLoader::fqtn(self, &log),
            &TargetLoader::fqtn(self, table),
        );
        refuse_conflict(
            self.existing_changelog_conflict(&log, &restart, &shape, replicated, pk, &full)?,
        )?;
        let ddl = columns_ddl(&full, shape.not_null) + &shape.version_column;
        self.query(&create_table_sql(
            "CREATE TABLE IF NOT EXISTS",
            &changes,
            &ddl,
            &table_engine(shape.engine, replicated),
            shape.partition,
            &shape.order_by,
        ))?;
        if let Some(alter) = alter_add_columns_sql(&changes, &full, shape.not_null) {
            self.query(&alter)
                .with_context(|| format!("adding new columns to `{table}__changes`"))?;
        }
        let gone = self.filled_columns_gone(&log, &full)?;
        let read = changelog_read(specs, shape.not_null, over_held, &gone);
        let kept = if uris.len() > 3 {
            uris.len() - 1
        } else {
            uris.len()
        };
        let left: u64 = parts.iter().skip(kept).map(|p| p.rows).sum();
        let sent = self.insert_uris(
            &changes,
            uris.get(..kept).unwrap_or(uris),
            &parts,
            changelog_repeat(self.tables.cdc),
            read.as_ref(),
        )?;
        Ok(sent + left)
    }

    fn warehouse(&self) -> &'static dyn Warehouse {
        &crate::clickhouse::ClickHouse
    }

    fn create_view(&self, _table: &str, view_sql: &str) -> Result<()> {
        self.query(view_sql).map(|_| ())
    }

    fn create_current_view(
        &self,
        table: &str,
        pk: &[&str],
        order: &cdc::CompactOrder,
    ) -> Result<()> {
        let sql = match order {
            cdc::CompactOrder::Cdc(_) => clickhouse_final_view(
                &TargetLoader::fqtn(self, table),
                &TargetLoader::fqtn(self, &format!("{table}__changes")),
            ),
            cdc::CompactOrder::Cursor(cursor) => cdc::inc_dedup_view_sql(
                &crate::clickhouse::ClickHouse,
                &TargetLoader::fqtn(self, table),
                &TargetLoader::fqtn(self, &format!("{table}__changes")),
                pk,
                cursor,
            ),
        };
        self.create_view(table, &sql)
    }

    fn changes_has_prior_changes(&self, table: &str) -> Result<bool> {
        let changes = format!("{table}__changes");
        if let ObjectKind::Absent = self.object_kind(&changes)? {
            return Ok(false);
        }
        let filter = seeded!(
            "rebaseline-over-a-first-baseline",
            " WHERE __op IS NOT NULL",
            ""
        );
        let out = self.query(&format!(
            "SELECT if(count() > 0, 'true', 'false') FROM {}{filter}",
            self.quoted(&changes)
        ))?;
        out.parse::<bool>()
            .or_code(&codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE)
            .with_context(|| format!("ClickHouse returned `{out}` for a prior-changes probe"))
    }

    fn object_kind(&self, table: &str) -> Result<ObjectKind> {
        Ok(object_kind_of(&self.engine(table)?))
    }

    fn column_overlap(&self, table: &str, names: &[&str]) -> Result<(u64, u64)> {
        let wanted = names
            .iter()
            .map(|n| literal(&n.to_lowercase()))
            .collect::<Vec<_>>()
            .join(", ");
        let out = self.query(&format!(
            "SELECT count(), countIf(lower(name) IN ({})) FROM system.columns WHERE {} FORMAT TSV",
            if wanted.is_empty() { "''" } else { &wanted },
            self.system_filter(table, "table")
        ))?;
        parse_pair(&out).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                format!("ClickHouse returned `{out}` for a column-overlap probe of `{table}`"),
            )
        })
    }

    fn row_count(&self, table: &str) -> Result<u64> {
        self.number(&format!("SELECT count() FROM {}", self.quoted(table)))
    }

    fn check_adoption(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        pk: &[String],
    ) -> Result<()> {
        let held = TargetLoader::fqtn(self, table);
        if self.tables.cdc {
            return Err(crate::load::refused(
                crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
                format!(
                    "`{held}` is a table from an earlier whole-table load; a ClickHouse CDC change log is \
                 a ReplacingMergeTree, which a table cannot become in place (ADR-0035 CH11). \
                 Drop or rename `{held}`, set a new `destination.prefix`, then `rivet run` and \
                 `rivet load` — nothing was changed. The change log holds only changes from the \
                 stream's anchor on: to keep serving the table's existing rows, also set \
                 `cdc.initial: snapshot` (or a `cdc.backfill:`) before that run — the stream is \
                 already anchored, so the snapshot overlaps it and no change falls between them"
                ),
            ));
        }
        let shape = changelog_shape(
            self.tables.cdc,
            table,
            pk,
            self.tables.partition_by.as_deref(),
        )?;
        let restart = format!(
            "Drop `{held}`, then start the export over with `rivet state reset`, `rivet run` and \
             `rivet load`"
        );
        refuse_conflict(self.existing_changelog_conflict(
            table,
            &restart,
            &shape,
            self.in_replicated_database()?,
            pk,
            &changelog_specs(specs),
        )?)?;
        checked_parts(|| self.store(), uris, self.role(PartRole::CdcChangeLog)).map(|_| ())
    }

    fn adopt_as_changelog(&self, table: &str) -> Result<()> {
        let from = self.quoted(table);
        let to = self.quoted(&format!("{table}__changes"));
        self.query_once(&format!("RENAME TABLE {from} TO {to}"))?;
        self.query(&format!(
            "ALTER TABLE {to} ADD COLUMN IF NOT EXISTS `__op` Nullable(String) FIRST, \
             ADD COLUMN IF NOT EXISTS `__pos` Nullable(String) AFTER `__op`, \
             ADD COLUMN IF NOT EXISTS `__seq` Nullable(Int64) AFTER `__pos`"
        ))
        .map(|_| ())
    }

    fn compact(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
        _order: cdc::CompactOrder,
    ) -> Result<crate::load::CompactReport> {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "`rivet compact` reached `{}`, which {:?} never compacts",
            self.fqtn(table),
            self.warehouse()
        )
    }

    fn flag_absent_from_buffer(
        &self,
        table: &str,
        _specs: &[TargetColumnSpec],
        _pk: &[String],
    ) -> Result<u64> {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_LOAD_INVARIANT,
            "a base-and-buffer re-baseline reached `{}`, which {:?} never compacts",
            self.fqtn(table),
            self.warehouse()
        )
    }

    fn shape(&self) -> Option<&dyn crate::load::ShapeControl> {
        None
    }

    fn renames(&self) -> Option<&dyn RenameControl> {
        Some(self)
    }
}

impl RenameControl for ClickhouseLoader {
    fn tables_with_rows(&self, table: &str) -> Vec<String> {
        vec![format!("{table}__changes"), table.to_string()]
    }

    fn held_columns(&self, table: &str) -> Result<Vec<HeldColumn>> {
        if self.object_kind(table)? != ObjectKind::Table {
            return Ok(Vec::new());
        }
        let held = self.query(&format!(
            "SELECT is_in_partition_key + is_in_sorting_key + is_in_primary_key, name \
             FROM system.columns WHERE {} ORDER BY position FORMAT TSVRaw",
            self.system_filter(table, "table")
        ))?;
        let column = |(keys, name): (&str, &str)| HeldColumn {
            name: name.to_string(),
            lays_out: keys != "0",
        };
        let columns = held.lines().filter_map(|l| l.split_once('\t'));
        Ok(columns.map(column).collect())
    }

    fn rename_column(&self, table: &str, from: &str, to: &str) -> Result<()> {
        self.query(&format!(
            "ALTER TABLE {} RENAME COLUMN {} TO {}",
            self.quoted(table),
            ClickHouse.quote_ident(from),
            ClickHouse.quote_ident(to)
        ))
        .with_context(|| format!("renaming column `{from}` of `{table}`"))
        .map(|_| ())
    }

    fn same_column(&self, a: &str, b: &str) -> bool {
        a == b
    }
}

/// Whether ClickHouse can read `bucket/key` through a table function as written.
fn pullable(bucket: &str, key: &str) -> bool {
    format!("{bucket}/{key}")
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '='))
}

/// The table function reading one part through `collection`.
fn pull_source(
    collection: &str,
    scheme: &str,
    bucket: &str,
    key: &str,
    structure: Option<&str>,
) -> String {
    let structure = structure.map_or(String::new(), |s| format!(", structure = {}", literal(s)));
    match scheme {
        "az" => format!(
            "azureBlobStorage({collection}, container = {}, blob_path = {}, format = 'Parquet'{structure})",
            literal(bucket),
            literal(key)
        ),
        s => format!(
            "{}({collection}, filename = {}, format = 'Parquet'{structure})",
            if s == "s3" { "s3" } else { "gcs" },
            literal(&format!("{bucket}/{key}"))
        ),
    }
}

/// The table a whole-table load of `table` fills and counts before it takes `table`'s place.
fn swap_table(table: &str) -> String {
    format!("{table}__rivet_swap")
}

/// The statements that put a filled `swap` table in `target`'s place, each with whether it may be resent and the fault point after it.
fn swap_in(
    existing: ObjectKind,
    swap: &str,
    target: &str,
) -> Vec<(String, Repeat, Option<&'static str>)> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match existing {
        ObjectKind::Absent => vec![(
            format!("RENAME TABLE {swap} TO {target}"),
            Repeat::Undelivered,
            None,
        )],
        _ => vec![
            (
                format!("EXCHANGE TABLES {swap} AND {target}"),
                Repeat::Undelivered,
                Some("clickhouse_full_after_exchange"),
            ),
            (format!("DROP TABLE IF EXISTS {swap}"), Repeat::Safe, None),
        ],
    }
}

/// A CDC log collapses a resent part's copies by key and version.
fn changelog_repeat(cdc: bool) -> Repeat {
    if cdc {
        Repeat::Safe
    } else {
        Repeat::Undelivered
    }
}

/// Whether attempt `attempt` failing with `failure` earns another for a `repeat` statement.
fn retry_after(failure: Failure, repeat: Repeat, attempt: u32) -> bool {
    let transient = match failure {
        Failure::Connect => true,
        Failure::Transport => repeat == Repeat::Safe,
        Failure::Status(status, code) => {
            repeat == Repeat::Safe
                && (matches!(status, 429 | 502 | 503 | 504) || matches!(code, Some(202 | 252)))
        }
    };
    transient && attempt < MAX_ATTEMPTS
}

/// The id ClickHouse gave the statement it answered (`X-ClickHouse-Query-Id`), when it sent one.
fn query_id(headers: &reqwest::header::HeaderMap) -> Option<String> {
    headers
        .get("X-ClickHouse-Query-Id")
        .and_then(|v| v.to_str().ok())
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// Settings under which the server keeps an insert equal to an earlier one; since 26.2 it ignores `insert_deduplicate`, so a token no other request carries sets each insert apart.
fn never_a_duplicate() -> [(&'static str, String); 2] {
    let token = format!(
        "rivet-{:016x}{:016x}",
        RandomState::new().hash_one(std::process::id()),
        RandomState::new().hash_one(SystemTime::now())
    );
    let (deduplicate, token) = (
        "1",
        if token.is_empty() {
            token
        } else {
            String::new()
        },
    );
    [
        ("insert_deduplicate", deduplicate.to_string()),
        ("insert_deduplication_token", token),
    ]
}

/// The HTTP client, trusting `ca_file`'s certificates beside the built-in roots.
fn http_client(ca_file: Option<&str>) -> Result<reqwest::blocking::Client> {
    let mut extra = Vec::new();
    if let Some(path) = ca_file {
        let pem = std::fs::read(path)
            .or_code(&codes::LOAD_TLS_CA_INVALID)
            .with_context(|| format!("ClickHouse load: cannot read `load.ca_file` {path}"))?;
        extra = reqwest::Certificate::from_pem_bundle(&pem)
            .or_code(&codes::LOAD_TLS_CA_INVALID)
            .with_context(|| format!("ClickHouse load: `load.ca_file` {path} is not PEM"))?;
        if extra.is_empty() {
            crate::rivet_bail!(
                crate::error::codes::LOAD_TLS_CA_INVALID,
                "ClickHouse load: `load.ca_file` {path} holds no PEM certificate"
            );
        }
    }
    crate::http::blocking_client(extra)
        .or_code(&codes::INTERNAL_LOAD_INVARIANT)?
        .timeout(HTTP_TIMEOUT)
        .pool_max_idle_per_host(0)
        .build()
        .or_code(&codes::INTERNAL_LOAD_INVARIANT)
        .context("building the ClickHouse HTTP client")
}

/// Two tab-separated counts, as a `SELECT a, b … FORMAT TSV` returns them.
fn parse_pair(tsv: &str) -> Option<(u64, u64)> {
    let (a, b) = tsv.trim().split_once('\t')?;
    Some((a.parse().ok()?, b.parse().ok()?))
}

/// The first of `cols` that is not a plain SQL identifier.
fn unsafe_column(cols: &[String]) -> Option<&String> {
    cols.iter().find(|c| !crate::load::is_safe_load_ident(c))
}

/// A change log's columns: rivet's meta columns, then the data columns.
fn changelog_specs(specs: &[TargetColumnSpec]) -> Vec<TargetColumnSpec> {
    let mut full = cdc::meta_column_specs(&crate::clickhouse::ClickHouse);
    full.extend(
        specs
            .iter()
            .filter(|s| !cdc::is_meta_column(&s.column_name))
            .cloned(),
    );
    full
}

/// How a change-log part is read: its meta columns come with the data columns, so a UUID read never drops them; `seq` is the `__seq` of every row, where the part holds none.
fn changelog_read(
    specs: &[TargetColumnSpec],
    not_null: &[String],
    seq: Option<i64>,
    gone: &[(String, String)],
) -> Option<PartRead> {
    PartRead::of(&changelog_specs(specs), not_null, seq, gone)
}

/// The engine, key and version column of a change log (ADR-0035 CH2, CH10).
struct ChangelogShape<'a> {
    engine: &'static str,
    partition: Option<&'a str>,
    order_by: String,
    not_null: &'a [String],
    version_column: String,
}

/// A CDC log collapses versions by the PK; an incremental log is a plain `MergeTree`.
fn changelog_shape<'a>(
    cdc: bool,
    table: &str,
    pk: &'a [String],
    partition: Option<&'a str>,
) -> Result<ChangelogShape<'a>> {
    if !cdc {
        return Ok(ChangelogShape {
            engine: "MergeTree",
            partition,
            order_by: order_by(&[]),
            not_null: &[],
            version_column: String::new(),
        });
    }
    if pk.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_PRIMARY_KEY_MISSING,
            "ClickHouse CDC load of `{table}` needs a primary key: the change log collapses \
             versions by key (ADR-0035 CH2) — set `load.pk`"
        );
    }
    Ok(ChangelogShape {
        engine: "ReplacingMergeTree(__ver)",
        partition,
        order_by: order_by(pk),
        not_null: pk,
        version_column: format!(
            ",\n  `__ver` UInt256 MATERIALIZED {}",
            rivet_core::facade::change_order::clickhouse_version_expr()
        ),
    })
}

/// `engine` as a load creates it: the replicated form in a `Replicated` database.
fn table_engine(engine: &str, replicated: bool) -> String {
    let prefix = match seeded!("clickhouse-rows-on-one-replica", false, replicated) {
        true => "Replicated",
        false => "",
    };
    format!("{prefix}{engine}")
}

/// Whether a table of `engine` keeps its rows on the one replica that took them.
fn on_one_replica(engine: &str, replicated: bool) -> bool {
    replicated && !engine.starts_with("Replicated") && !engine.starts_with("Shared")
}

/// What is wrong with a table that keeps its rows on one replica.
fn one_replica_cause(table: &str, engine: &str) -> String {
    format!(
        "`{table}` is a {engine} in a Replicated database: its rows are only on the replica that \
         took them, and the others serve it without them."
    )
}

/// How to start the change log `changes` under `view` over.
fn restart_log(changes: &str, view: &str) -> String {
    format!(
        "Drop `{changes}` and `{view}`, then start the log over: an incremental \
         export with `rivet state reset`; a CDC stream with its re-baseline. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// A refusal for the reason `why`, when there is one.
fn refuse_conflict(why: Option<String>) -> Result<()> {
    match why {
        None => Ok(()),
        Some(why) => Err(crate::load::refused(
            crate::error::codes::LOAD_TARGET_OBJECT_CONFLICT,
            why,
        )),
    }
}

/// Why an existing change log (`engine`, `sorting_key`, `partition_key`, column types) cannot take a load shaped `shape` over `wanted`, or `None`.
fn changelog_conflict(
    changes: &str,
    restart: &str,
    shape: &ChangelogShape<'_>,
    pk: &[String],
    (engine, sorting_key, partition_key): (&str, &str, &str),
    existing: &[(&str, &str)],
    wanted: &[(&str, &str)],
) -> Option<String> {
    let want_engine = shape.engine.split('(').next().unwrap_or(shape.engine);
    let engine = ["Replicated", "Shared"]
        .iter()
        .find_map(|p| engine.strip_prefix(p))
        .unwrap_or(engine);
    if engine != want_engine {
        return Some(format!(
            "`{changes}` is a {engine}, but this load writes a {want_engine} change log \
             (the export's mode changed; ADR-0035). Nothing was written. {restart}"
        ));
    }
    let sorting_key = sorting_key.trim();
    let key: Vec<String> = seeded!(
        "clickhouse-paren-sorting-key",
        sorting_key,
        sorting_key
            .strip_prefix('(')
            .and_then(|k| k.strip_suffix(')'))
            .filter(|k| !k.contains(['(', ')']))
            .unwrap_or(sorting_key)
    )
    .split(',')
    .map(|c| c.trim().trim_matches('`').to_string())
    .filter(|c| !c.is_empty())
    .collect();
    if want_engine == "ReplacingMergeTree" && key != pk {
        return Some(format!(
            "`{changes}` collapses versions by ({}), but `load.pk` is now ({}): rows the old key \
             already merged cannot be told apart again. Nothing was written. {restart}",
            key.join(", "),
            pk.join(", ")
        ));
    }
    let bare = |e: &str| e.replace(['`', ' '], "");
    if let Some(declared) = shape.partition
        && bare(declared) != bare(partition_key)
    {
        let existing = if partition_key.is_empty() {
            "nothing"
        } else {
            partition_key
        };
        return Some(format!(
            "`{changes}` is partitioned by {existing}, but the load declares {declared}; \
             ClickHouse cannot re-partition a table in place. Nothing was written. Set \
             `partition:` back to keep the log, or take the new partition: {restart}"
        ));
    }
    wanted.iter().find_map(|&(name, want)| {
        let (_, have) = existing.iter().find(|(n, _)| *n == name)?;
        (*have != want && !zone_less_of(have, want)).then(|| {
            if let Some(depth) = uuid_bytes_depth(have, want) {
                return uuid_bytes_conflict(changes, name, want, depth, restart);
            }
            format!(
                "column `{name}` of `{changes}` is {have}, but the export now resolves it to {want}; \
                 inserting would convert every value silently. Nothing was written. If the source only \
                 widened the column and kept every value (an integer to a larger one), widen it with \
                 `ALTER TABLE {changes} MODIFY COLUMN `{name}` {want}` (not possible for a key column). \
                 If the source computed new values (`ALTER COLUMN ... TYPE ... USING`) or rounded them \
                 (fewer digits after the point), that would keep or cut the old ones: take the new \
                 type with the source's values: {restart}"
            )
        })
    })
}

/// The `Array` depth of a column an earlier release landed as `FixedString(16)` bytes where `want` is a native `UUID`.
fn uuid_bytes_depth(have: &str, want: &str) -> Option<usize> {
    (want.contains("UUID") && have == want.replace("UUID", "FixedString(16)"))
        .then(|| want.matches("Array(").count())
}

/// The refusal for a log whose UUID column holds the 16 raw bytes, with the statements that convert it in place.
fn uuid_bytes_conflict(
    changes: &str,
    name: &str,
    want: &str,
    depth: usize,
    restart: &str,
) -> String {
    let new = format!("{name}__uuid");
    format!(
        "column `{name}` of `{changes}` holds UUIDs as FixedString(16) raw bytes, as a rivet \
         release before the native UUID load wrote them, but this load writes {want}. Nothing \
         was written. Convert the column in place with these statements, in order (not possible \
         for a key column):\n\
         ALTER TABLE {changes} ADD COLUMN `{new}` {want}\n\
         ALTER TABLE {changes} UPDATE `{new}` = {} WHERE 1 SETTINGS mutations_sync = 2\n\
         ALTER TABLE {changes} DROP COLUMN `{name}`\n\
         ALTER TABLE {changes} RENAME COLUMN `{new}` TO `{name}`\n\
         Or take the new type: {restart}",
        uuid_from_bytes(&format!("`{name}`"), depth)
    )
}

/// Whether `have` is `want` without the zone rivet declares timestamps in.
fn zone_less_of(have: &str, want: &str) -> bool {
    let zoned = format!(", '{}')", crate::types::target::CLICKHOUSE_TIMESTAMP_ZONE);
    want.contains(&zoned) && have == want.replace(&zoned, ")")
}

/// A warning for each existing column declared without the zone rivet now declares.
fn zone_less_columns(
    changes: &str,
    existing: &[(&str, &str)],
    wanted: &[(&str, &str)],
) -> Vec<String> {
    wanted
        .iter()
        .filter_map(|&(name, want)| {
            let (_, have) = existing.iter().find(|(n, _)| *n == name)?;
            zone_less_of(have, want).then(|| {
                format!(
                    "column `{name}` of `{changes}` is {have}: ClickHouse shows its values in the \
                     server's time zone, not as the source wrote them; rivet declares {want} for \
                     new tables and keeps loading this one as it is. To read the values as written: \
                     `ALTER TABLE {changes} MODIFY COLUMN `{name}` {want}` (not possible for a key column)"
                )
            })
        })
        .collect()
}

/// One row, tab-separated: how ClickHouse itself spells each of `types`, so a declared `Decimal64(6)` compares equal to the catalog's `Decimal(18, 6)`.
fn canonical_types_sql(types: &[String]) -> String {
    let cols = types
        .iter()
        .map(|t| format!("toTypeName(defaultValueOfTypeName({}))", literal(t)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT {cols} FORMAT TSVRaw")
}

/// The `PARTITION BY` expression for a `partition:` column at a granularity (ADR-0035 CH8).
pub(crate) fn partition_expr(
    export: &str,
    spec: &crate::load::plan::PartitionSpec,
    column_type: &dyn Fn(&str) -> Result<TargetType>,
) -> Result<(crate::load::plan::PartitionKey, String)> {
    use crate::load::plan::{Granularity, PartitionForm, PartitionKey};
    if spec.expiration_days.is_some() || spec.require_filter {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: a ClickHouse load sets no partition expiry or partition filter — \
             drop `expiration_days` / `require_filter` from `partition` (a TTL is the table \
             owner's decision)"
        );
    }
    let (column, granularity) = match &spec.form {
        PartitionForm::Column {
            column,
            granularity,
        } => (column, *granularity),
        PartitionForm::Range { .. } => crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: `range` is BigQuery's integer-range partitioning; a ClickHouse \
             load partitions by a date or time `column` + `granularity`"
        ),
        PartitionForm::Ingestion(_) => crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: ClickHouse has no load-time partitions — partition by \
             `column: _rivet_exported_at` (the export stamp) instead"
        ),
    };
    let ty = column_type(column)?;
    let t = crate::load::plan::base_type(&ty);
    let TargetType::ClickHouse(ch @ (ChType::Date32 | ChType::DateTime64(..))) = &ty else {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: cannot partition on `{column}` ({t}); a ClickHouse load partitions \
             a Date32 or DateTime64 column by time"
        );
    };
    let c = ClickHouse.quote_ident(column);
    let expr = match granularity {
        Granularity::Hour if !matches!(ch, ChType::DateTime64(..)) => crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: `{column}` is a {t}, which has no hours — partition it by day, \
             month or year"
        ),
        Granularity::Hour => format!("intDiv(toYYYYMMDDhhmmss({c}), 10000)"),
        Granularity::Day => format!("toYYYYMMDD({c})"),
        Granularity::Month => format!("toYYYYMM({c})"),
        Granularity::Year => format!("toYear({c})"),
    };
    Ok((
        PartitionKey::Time {
            column: Some(column.clone()),
            granularity,
        },
        expr,
    ))
}

/// `CREATE … <fqtn> (<ddl>) ENGINE = <engine> [PARTITION BY …] ORDER BY <key>`, allowing a Nullable key.
fn create_table_sql(
    verb: &str,
    fqtn: &str,
    ddl: &str,
    engine: &str,
    partition: Option<&str>,
    key: &str,
) -> String {
    let partition = partition.map_or(String::new(), |p| format!(" PARTITION BY {p}"));
    format!(
        "{verb} {fqtn} (\n{ddl}\n) ENGINE = {engine}{partition} ORDER BY {key} SETTINGS \
         allow_nullable_key = 1"
    )
}

/// One `` `name` Type `` line per spec; `not_null` columns are declared without `Nullable`.
fn columns_ddl(specs: &[TargetColumnSpec], not_null: &[String]) -> String {
    specs
        .iter()
        .map(|s| {
            format!(
                "  `{}` {}{}",
                s.column_name,
                column_type(s, not_null.contains(&s.column_name)),
                default_clause(s)
            )
        })
        .collect::<Vec<_>>()
        .join(",\n")
}

/// The native type a spec lands as: `Nullable(T)` unless it is a key column or a container.
fn column_type(spec: &TargetColumnSpec, not_null: bool) -> String {
    typed(spec, not_null, landed_type)
}

/// The type a spec's Parquet column is read as: `column_type`, with a UUID as its 16 bytes.
fn file_column_type(spec: &TargetColumnSpec, not_null: bool) -> String {
    typed(spec, not_null, file_type)
}

/// A spec's declared type through `land`, wrapped as `column_type` documents.
fn typed(spec: &TargetColumnSpec, not_null: bool, land: fn(&ChType) -> ChType) -> String {
    #[expect(clippy::wildcard_enum_match_arm)]
    let t = match &spec.target_type {
        TargetType::ClickHouse(t) => TargetType::ClickHouse(land(t)),
        other => other.clone(),
    };
    if not_null || matches!(t, TargetType::ClickHouse(ChType::Array(_))) {
        t.to_string()
    } else {
        format!("Nullable({t})")
    }
}

/// What a column's default follows in its declaration.
const DEFAULT: &str = " DEFAULT ";

/// ` DEFAULT …` for a column whose value in the rows written without it is known.
fn default_clause(spec: &TargetColumnSpec) -> String {
    match (&spec.fill, &spec.target_type) {
        (Some(fill), TargetType::ClickHouse(t)) => {
            format!("{DEFAULT}{}", fill_sql(fill, &landed_type(t)))
        }
        _ => String::new(),
    }
}

/// `fill` as an expression of type `t`, which the server refuses when it is none.
fn fill_sql(fill: &FillValue, t: &ChType) -> String {
    let cast = |value: String| format!("CAST({value}, {})", literal(&t.to_string()));
    match (fill, t) {
        (FillValue::Null, _) => "NULL".to_string(),
        (FillValue::Text(text), ChType::Decimal64(_)) => cast(literal(
            &seconds_of_day(text).unwrap_or_else(|| text.clone()),
        )),
        (FillValue::Text(text), _) => cast(literal(text)),
        (FillValue::Hex(hex), ChType::Uuid) => {
            format!(
                "toUUID(UUIDNumToString({}))",
                fill_sql(&FillValue::Hex(hex.clone()), &ChType::FixedString16)
            )
        }
        (FillValue::Hex(hex), _) => cast(format!("unhex({})", literal(hex))),
        (FillValue::List(items), _) => {
            let item = if let ChType::Array(item) = t { item } else { t };
            let items: Vec<String> = items.iter().map(|i| fill_sql(i, item)).collect();
            cast(format!("[{}]", items.join(", ")))
        }
    }
}

/// `HH:MM:SS[.fraction]` as the seconds of the day, the number a time column lands as.
fn seconds_of_day(time: &str) -> Option<String> {
    let (whole, fraction) = time.split_once('.').unwrap_or((time, "0"));
    let seconds = whole.split(':').try_fold(0_u32, |sum, part| {
        sum.checked_mul(60)?.checked_add(part.parse().ok()?)
    })?;
    Some(format!("{seconds}.{fraction}"))
}

/// A resolved type with JSON, also as an Array element, replaced by what it lands as.
fn landed_type(t: &ChType) -> ChType {
    #[expect(clippy::wildcard_enum_match_arm)]
    match t {
        ChType::Json => ChType::String,
        ChType::Uuid => seeded!(
            "clickhouse-uuid-lands-as-bytes",
            ChType::FixedString16,
            ChType::Uuid
        ),
        ChType::Array(inner) => ChType::Array(Box::new(landed_type(inner))),
        other => other.clone(),
    }
}

/// `landed_type` with a UUID, also as an Array element, as the 16 bytes a Parquet reader sees.
fn file_type(t: &ChType) -> ChType {
    #[expect(clippy::wildcard_enum_match_arm)]
    match t {
        ChType::Uuid => ChType::FixedString16,
        ChType::Array(inner) => ChType::Array(Box::new(file_type(inner))),
        other => landed_type(other),
    }
}

/// How many `Array`s wrap the UUID of a resolved type, or `None` when it holds no UUID.
fn uuid_depth(t: &ChType) -> Option<usize> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match t {
        ChType::Uuid => Some(0),
        ChType::Array(inner) => uuid_depth(inner).map(|d| d + 1),
        _ => None,
    }
}

/// The expression turning `expr`, `depth` arrays of 16-byte values, into native UUIDs.
fn uuid_from_bytes(expr: &str, depth: usize) -> String {
    if depth == 0 {
        return format!("toUUID(UUIDNumToString({expr}))");
    }
    let item = format!("x{depth}");
    format!(
        "arrayMap({item} -> {}, {expr})",
        uuid_from_bytes(&item, depth - 1)
    )
}

/// How a part is read into its table column by column, instead of as it is.
struct PartRead(Vec<PartColumn>);

/// One column of a [`PartRead`].
struct PartColumn {
    /// The table's column.
    name: String,
    /// The part's column; empty when no column of the part is it.
    file: String,
    /// The value inserted.
    select: String,
    /// The type the part's column is read as.
    file_type: String,
    lacking: Lacking,
}

/// What the rows of a part without a column get.
enum Lacking {
    /// What the reader makes of it: NULL.
    Read,
    /// The default the table has for the rows written before the column was there.
    TableDefault,
    /// This value: the source no longer has the column, so the table's default is not theirs.
    Value(String),
}

impl PartRead {
    /// The read for `specs`, or `None` when none holds a UUID or a known fill, `gone` names no column (with its type) the table fills and the source no longer has, and no row gets a `seq`: the part is inserted as it is.
    fn of(
        specs: &[TargetColumnSpec],
        not_null: &[String],
        seq: Option<i64>,
        gone: &[(String, String)],
    ) -> Option<Self> {
        #[expect(clippy::wildcard_enum_match_arm)]
        let depth = |s: &TargetColumnSpec| match &s.target_type {
            TargetType::ClickHouse(t) => uuid_depth(t),
            _ => None,
        };
        let filled = |s: &TargetColumnSpec| {
            s.fill.is_some()
                && seeded!(
                    "clickhouse-part-without-a-filled-column-left-null",
                    false,
                    true
                )
        };
        let converts = specs
            .iter()
            .any(|s| depth(s).is_some() && seeded!("clickhouse-uuid-lands-as-bytes", false, true));
        let elsewhere = |s: &TargetColumnSpec| s.read_from.is_some();
        let as_is = !converts
            && !specs.iter().any(|s| filled(s) || elsewhere(s))
            && seq.is_none()
            && gone.is_empty();
        let known = specs.iter().map(|s| {
            let file = match &s.read_from {
                None => s.column_name.clone(),
                Some(FileColumn::Named(held)) => held.clone(),
                Some(FileColumn::Absent) => String::new(),
            };
            let q = ClickHouse.quote_ident(&file);
            PartColumn {
                name: s.column_name.clone(),
                file,
                select: match (depth(s), seq) {
                    (_, Some(seq)) if s.column_name == cdc::SEQ_COLUMN => seq.to_string(),
                    (Some(d), _) => format!("{} AS {q}", uuid_from_bytes(&q, d)),
                    (None, _) => q,
                },
                file_type: file_column_type(s, not_null.contains(&s.column_name)),
                lacking: if filled(s) || elsewhere(s) {
                    Lacking::TableDefault
                } else {
                    Lacking::Read
                },
            }
        });
        let gone = gone.iter().map(|(name, held_as)| {
            let q = ClickHouse.quote_ident(name);
            PartColumn {
                name: name.clone(),
                file: name.clone(),
                select: if held_as.contains("UUID") {
                    let depth = held_as.matches("Array(").count();
                    format!("{} AS {q}", uuid_from_bytes(&q, depth))
                } else {
                    q
                },
                file_type: held_as.replace("UUID", "FixedString(16)"),
                lacking: Lacking::Value(format!("defaultValueOfTypeName({})", literal(held_as))),
            }
        });
        (!as_is).then(|| Self(known.chain(gone).collect()))
    }

    /// The structure `part` is read under.
    fn structure(&self, part: &Part) -> String {
        let read = self
            .0
            .iter()
            .filter(|c| matches!(c.lacking, Lacking::Read) || part.columns.contains(&c.file));
        read.map(|c| format!("{} {}", ClickHouse.quote_ident(&c.file), c.file_type))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// `INSERT INTO target (columns) SELECT … FROM source` for `part`, the UUID columns converted.
    fn insert_sql(&self, target: &str, source: &str, part: &Part) -> String {
        let (columns, values): (Vec<String>, Vec<&str>) = self
            .0
            .iter()
            .filter_map(|c| {
                let value = match &c.lacking {
                    Lacking::Read => &c.select,
                    _ if part.columns.contains(&c.file) => &c.select,
                    Lacking::TableDefault => return None,
                    Lacking::Value(value) => value,
                };
                Some((ClickHouse.quote_ident(&c.name), value.as_str()))
            })
            .unzip();
        format!(
            "INSERT INTO {target} ({}) SELECT {} FROM {source}",
            columns.join(", "),
            values.join(", ")
        )
    }
}

/// `ALTER TABLE … ADD COLUMN IF NOT EXISTS …` for every spec, or `None` when there are none.
fn alter_add_columns_sql(
    fqtn: &str,
    specs: &[TargetColumnSpec],
    not_null: &[String],
) -> Option<String> {
    if specs.is_empty() {
        return None;
    }
    let adds = specs
        .iter()
        .map(|s| {
            format!(
                "ADD COLUMN IF NOT EXISTS `{}` {}{}",
                s.column_name,
                column_type(s, not_null.contains(&s.column_name)),
                default_clause(s)
            )
        })
        .collect::<Vec<_>>()
        .join(",\n  ");
    Some(format!("ALTER TABLE {fqtn}\n  {adds}"))
}

/// `(`a`, `b`)`, or `tuple()` for no columns.
fn order_by(cols: &[String]) -> String {
    if cols.is_empty() {
        return "tuple()".to_string();
    }
    let quoted: Vec<String> = cols.iter().map(|c| ClickHouse.quote_ident(c)).collect();
    format!("({})", quoted.join(", "))
}

/// A ClickHouse string literal.
fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The kind of object a `system.tables.engine` value names; empty = absent.
fn object_kind_of(engine: &str) -> ObjectKind {
    match engine.trim() {
        "" => ObjectKind::Absent,
        "View" => ObjectKind::View,
        e if e.ends_with("MergeTree") => ObjectKind::Table,
        _ => ObjectKind::Other,
    }
}

/// What a part is loaded as, which decides the checks it takes and the remedy a refusal names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PartRole {
    Batch,
    CdcBaseline,
    CdcChangeLog,
}

/// What a load knows of one part from its footer.
struct Part {
    rows: u64,
    columns: Vec<String>,
}

/// Every part in `uris`, in order, each checked for a date or timestamp, or a NULL list, ClickHouse cannot hold and, for a change log, the head of `__pos` for a position it cannot version.
fn checked_parts<'s>(
    store: impl FnOnce() -> Result<&'s GcsStore>,
    uris: &[String],
    role: PartRole,
) -> Result<Vec<Part>> {
    if uris.is_empty() {
        return Ok(Vec::new());
    }
    let store = store()?;
    crate::load::target_range::map_footers(store, uris, |key, uri, meta| {
        refuse_unholdable_temporals(meta, uri)?;
        refuse_null_lists(store, key, meta, uri, role)?;
        if role == PartRole::CdcChangeLog {
            refuse_unorderable_positions(store, key, meta, uri)?;
        }
        let fields = meta.file_metadata().schema().get_fields().iter();
        Ok(Part {
            rows: footer_rows(meta)?,
            columns: fields.map(|f| f.name().to_string()).collect(),
        })
    })
}

/// Refuse a part holding a NULL list, which a ClickHouse Array cannot keep and would load as `[]`, before any table is created.
fn refuse_null_lists(
    store: &GcsStore,
    key: &str,
    meta: &parquet::file::metadata::ParquetMetaData,
    uri: &str,
    role: PartRole,
) -> Result<()> {
    let columns = seeded!(
        "clickhouse-null-array-loads-as-empty",
        Vec::new(),
        crate::load::part_lists::list_columns(meta)
    );
    match crate::load::part_lists::first_null_list(
        store,
        key,
        meta,
        &columns,
        role == PartRole::CdcChangeLog,
    )? {
        None => Ok(()),
        Some(column) => crate::rivet_bail!(
            crate::error::codes::LOAD_VALUE_OUT_OF_TARGET_RANGE,
            "{uri}: column `{column}` holds a NULL list, and a ClickHouse Array cannot be NULL: it would load as [], the same value as an empty list. \
             Nothing was written and no table was created. {}",
            crate::load::part_lists::null_list_remedy(
                column,
                seeded!(
                    "clickhouse-cdc-null-array-names-a-query",
                    false,
                    role != PartRole::Batch
                )
            )
        ),
    }
}

/// Refuse a change-log part whose `__pos` head is of a shape ClickHouse cannot version, before any table is created.
fn refuse_unorderable_positions(
    store: &GcsStore,
    key: &str,
    meta: &parquet::file::metadata::ParquetMetaData,
    uri: &str,
) -> Result<()> {
    for pos in crate::load::part_pos::head_positions(store, key, meta)? {
        if let Some(why) = rivet_core::facade::change_order::clickhouse_legacy_refusal(&pos) {
            return Err(crate::load::refused(
                crate::error::codes::LOAD_CDC_POSITION_UNORDERABLE,
                format!(
                    "{uri}: {why}. Nothing was written and no table was created. {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ),
            ));
        }
    }
    Ok(())
}

/// Refuse a part holding a date or timestamp outside the range ClickHouse holds, or one its footer cannot bound.
fn refuse_unholdable_temporals(
    meta: &parquet::file::metadata::ParquetMetaData,
    uri: &str,
) -> Result<()> {
    crate::load::target_range::refuse_outside_ranges(
        meta,
        uri,
        &crate::types::target::CLICKHOUSE_TEMPORAL_RANGES,
    )
}

/// A Parquet file's footer metadata.
fn parquet_footer(file: &[u8]) -> Result<parquet::file::metadata::ParquetMetaData> {
    use parquet::file::metadata::{FooterTail, ParquetMetaDataReader};
    const TAIL: usize = 8;
    let tail = file.last_chunk::<TAIL>().ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::LOAD_STAGING_OBJECT_UNSAFE,
            "too short to be a Parquet file",
        )
    })?;
    let len = FooterTail::try_new(tail)
        .or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)?
        .metadata_length();
    let footer = file
        .len()
        .checked_sub(TAIL + len)
        .and_then(|start| file.get(start..file.len() - TAIL))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_STAGING_OBJECT_UNSAFE,
                "the Parquet footer is longer than the file",
            )
        })?;
    ParquetMetaDataReader::decode_metadata(footer).or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)
}

/// The row count a Parquet footer declares.
fn footer_rows(meta: &parquet::file::metadata::ParquetMetaData) -> Result<u64> {
    u64::try_from(meta.file_metadata().num_rows())
        .or_code(&codes::LOAD_STAGING_OBJECT_UNSAFE)
        .context("a negative Parquet row count")
}

/// The head of a ClickHouse error, without its stack trace.
fn trim_ch_error(text: &str) -> String {
    text.lines()
        .take(6)
        .collect::<Vec<_>>()
        .join("\n")
        .chars()
        .take(4000)
        .collect()
}

/// The ClickHouse target.
#[derive(Debug)]
pub struct ClickHouse;

impl Warehouse for ClickHouse {
    fn label(&self) -> &'static str {
        "ClickHouse"
    }

    fn except_keyword(&self) -> &'static str {
        "EXCEPT"
    }

    fn quote_fqtn(&self, fqtn: &str) -> String {
        fqtn.split('.')
            .map(|p| format!("`{p}`"))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn quote_ident(&self, col: &str) -> String {
        format!("`{col}`")
    }

    fn position_order(&self, _engine: crate::config::SourceType) -> Vec<String> {
        vec!["__ver".into()]
    }

    fn parse_text(&self, text: &str, ty: &TargetType) -> Option<String> {
        match ty {
            TargetType::ClickHouse(ChType::Json | ChType::Array(_)) => None,
            TargetType::ClickHouse(t) => Some(format!(
                "accurateCastOrNull({text}, {})",
                literal(&t.to_string())
            )),
            TargetType::BigQuery(_)
            | TargetType::Snowflake(_)
            | TargetType::DuckDb(_)
            | TargetType::Unmapped => None,
        }
    }

    fn sorts_null_first_descending(&self) -> bool {
        false
    }

    fn meta_types(&self) -> (TargetType, TargetType) {
        (ChType::String.into(), ChType::Int64.into())
    }

    fn flag_type(&self) -> TargetType {
        ChType::Bool.into()
    }

    fn shape_unverified_note(&self, fqtn: &str) -> String {
        format!(
            "  note: `{fqtn}` — ClickHouse re-creates a whole-table load in the declared shape and \
             refuses a change log whose declared partition differs; `cluster_by` is not compared \
             with an existing change log"
        )
    }

    fn keeps_a_full_table_as_baseline(&self) -> bool {
        false
    }

    fn partition_expr(
        &self,
        export: &str,
        spec: &crate::config::load::PartitionSpec,
        column_type: &dyn Fn(&str) -> Result<TargetType>,
    ) -> Result<(crate::load::plan::PartitionKey, String)> {
        partition_expr(export, spec, column_type)
    }

    fn cluster_limit(&self) -> Option<usize> {
        None
    }

    fn unclusterable(&self, _t: &TargetType) -> Option<&'static str> {
        None
    }

    fn dedups_within_a_partition_only(&self) -> bool {
        true
    }

    fn caps_partitions_per_table(&self) -> bool {
        false
    }

    fn orchestrated_ranges(
        &self,
    ) -> &'static [(
        crate::types::target::TemporalKind,
        crate::types::target::ValueRange,
    )] {
        &[]
    }

    fn refuses_null_lists(&self) -> bool {
        false
    }

    fn asks_with_the_destination_credential(&self) -> bool {
        false
    }

    fn scratch_tables(&self, table: &str, _: crate::load::plan::LoadMode) -> Vec<String> {
        vec![swap_table(table)]
    }
}

/// The ClickHouse loader the load and the check both build from a `load:` block.
pub fn clickhouse_loader(
    url: &crate::secret::Secret,
    database: &str,
    user: &str,
    password_env: &str,
    ca_file: &Option<String>,
    allow_plaintext: bool,
    destination: crate::config::DestinationConfig,
) -> ClickhouseLoader {
    ClickhouseLoader::new(url.expose(), database, user, password_env, destination)
        .ca_file(ca_file.clone())
        .allow_plaintext(allow_plaintext)
}

/// The refusal of a ClickHouse `database` the server does not hold, or holds and hides from the user.
pub fn refused_clickhouse_database(
    state: DatabaseState,
    database: &str,
    user: &str,
) -> Option<crate::load::Missing> {
    match state {
        DatabaseState::Held => None,
        DatabaseState::Missing(code) => Some(crate::load::Missing {
            code,
            text: format!(
                "ClickHouse database `{database}` does not exist, so `rivet load` would fail its \
                 first statement with `UNKNOWN_DATABASE`; rivet does not create databases. Create \
                 it (`CREATE DATABASE {database}`) and grant user `{user}` the privileges the load \
                 needs, then re-run `rivet check`"
            ),
        }),
        DatabaseState::Denied(code) => Some(crate::load::Missing {
            code,
            text: format!(
                "ClickHouse database `{database}` exists but user `{user}` holds no grant on it \
                 (the server answers `ACCESS_DENIED`), so `rivet load` would fail its first \
                 statement with the same refusal; the database is not missing and `CREATE \
                 DATABASE` is not the remedy. Grant the user the privileges the load needs \
                 (`GRANT SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, DROP TABLE, CREATE VIEW, \
                 DROP VIEW ON {database}.* TO {user}`), then re-run `rivet check`"
            ),
        }),
    }
}

/// The ClickHouse current-state view: `FINAL` across partitions, pinned against a profile (ADR-0035 CH5, CH8).
pub fn clickhouse_final_view(view_fqtn: &str, changes_fqtn: &str) -> String {
    let wh = ClickHouse;
    format!(
        "CREATE OR REPLACE VIEW {view} AS\n\
         SELECT * EXCEPT (__op, __pos, __seq, __ver),\n\
         \x20      ifNull(__op = 'delete', false) AS {flag}\n\
         FROM {changes} FINAL\n\
         SETTINGS do_not_merge_across_partitions_select_final = 0",
        view = wh.quote_fqtn(view_fqtn),
        changes = wh.quote_fqtn(changes_fqtn),
        flag = cdc::DELETE_FLAG_COLUMN,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::target::{ExportTarget, TargetInput};
    use crate::types::{RivetType, TypeFidelity};

    const DATETIME64_MIN_SECS: i64 = -2_208_988_800;
    const DATETIME64_MAX_SECS: i64 = 10_413_791_999;

    /// The ClickHouse resolver's own spec for a column of `ty`.
    fn spec(name: &str, ty: RivetType) -> TargetColumnSpec {
        ExportTarget::ClickHouse.resolve_column(TargetInput {
            column_name: name,
            rivet_type: &ty,
            arrow_type: None,
            fidelity: TypeFidelity::Exact,
        })
    }

    /// A list of `inner`.
    fn list(inner: RivetType) -> RivetType {
        RivetType::List {
            inner: Box::new(inner),
        }
    }

    /// A microsecond UTC timestamp.
    fn utc_micros() -> RivetType {
        RivetType::Timestamp {
            unit: crate::types::TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        }
    }

    /// Two requests ask for no deduplication and carry different tokens.
    #[test]
    fn no_two_requests_look_like_one_insert_to_the_server() {
        let ([off, a], [_, b]) = (never_a_duplicate(), never_a_duplicate());
        assert_eq!(off, ("insert_deduplicate", "0".to_string()));
        assert_eq!(a.0, "insert_deduplication_token");
        assert_eq!(a.1.len(), "rivet-".len() + 32, "{a:?}");
        assert_ne!(a.1, b.1);
    }

    #[test]
    fn key_columns_are_not_null_and_the_rest_nullable() {
        let ddl = columns_ddl(
            &[
                spec("id", RivetType::Int64),
                spec("tags", list(RivetType::String)),
                spec("at", utc_micros()),
            ],
            &["id".to_string()],
        );
        assert_eq!(
            ddl,
            "  `id` Int64,\n  `tags` Array(Nullable(String)),\n  `at` Nullable(DateTime64(6, 'UTC'))"
        );
    }

    /// ClickHouse refuses a JSON column fed from Parquet, and `Array(Nullable(JSON))` cannot even be created (measured on 24.8); a UUID lands native.
    #[test]
    fn json_lands_as_its_parquet_type_and_uuid_native_also_inside_an_array() {
        let ddl = columns_ddl(
            &[
                spec("u", RivetType::Uuid),
                spec("j", RivetType::Json),
                spec("us", list(RivetType::Uuid)),
                spec("js", list(RivetType::Json)),
            ],
            &[],
        );
        assert_eq!(
            ddl,
            "  `u` Nullable(UUID),\n  `j` Nullable(String),\n  \
             `us` Array(Nullable(UUID)),\n  `js` Array(Nullable(String))"
        );
    }

    /// A part of one row that holds `columns`.
    fn part(columns: &[&str]) -> Part {
        Part {
            rows: 1,
            columns: columns.iter().map(ToString::to_string).collect(),
        }
    }

    /// The row counts of [`checked_parts`].
    fn checked_part_rows<'s>(
        store: impl FnOnce() -> Result<&'s GcsStore>,
        uris: &[String],
        role: PartRole,
    ) -> Result<Vec<u64>> {
        let parts = checked_parts(store, uris, role)?;
        Ok(parts.iter().map(|p| p.rows).collect())
    }

    /// A column whose earlier rows hold a known value is declared with it, and a part without the column leaves it to the table; once the source has the column no more, such a part gets NULL.
    #[test]
    fn a_known_fill_is_the_columns_default_and_lands_only_where_it_belongs() {
        let mut x = spec("x", RivetType::Int32);
        x.fill = Some(FillValue::Text("7".into()));
        let specs = [spec("id", RivetType::Int64), x];
        let declared = "`x` Nullable(Int32) DEFAULT CAST('7', 'Int32')";
        assert!(columns_ddl(&specs, &[]).contains(declared));
        let alter = alter_add_columns_sql("t", &specs, &[]).expect("one ALTER");
        assert!(
            alter.contains(&format!("ADD COLUMN IF NOT EXISTS {declared}")),
            "{alter}"
        );
        let read = PartRead::of(&specs, &[], None, &[]).expect("a known fill");
        let (without, with) = (part(&["id"]), part(&["id", "x"]));
        assert_eq!(
            read.insert_sql("t", "s", &without),
            "INSERT INTO t (`id`) SELECT `id` FROM s"
        );
        assert_eq!(read.structure(&without), "`id` Nullable(Int64)");
        assert_eq!(
            read.insert_sql("t", "s", &with),
            "INSERT INTO t (`id`, `x`) SELECT `id`, `x` FROM s"
        );
        assert_eq!(
            read.structure(&with),
            "`id` Nullable(Int64), `x` Nullable(Int32)"
        );
        let gone = [("x".to_string(), "Nullable(Int32)".to_string())];
        let read = PartRead::of(&specs[..1], &[], None, &gone).expect("a column gone");
        assert_eq!(
            read.insert_sql("t", "s", &without),
            "INSERT INTO t (`id`, `x`) SELECT `id`, defaultValueOfTypeName('Nullable(Int32)') FROM s"
        );
        assert_eq!(read.structure(&without), "`id` Nullable(Int64)");
        assert_eq!(
            read.insert_sql("t", "s", &with),
            "INSERT INTO t (`id`, `x`) SELECT `id`, `x` FROM s"
        );
        let ids = [("u".to_string(), "Array(Nullable(UUID))".to_string())];
        let read = PartRead::of(&specs[..1], &[], None, &ids).expect("a column gone");
        let held = part(&["id", "u"]);
        assert!(
            read.structure(&held)
                .ends_with("`u` Array(Nullable(FixedString(16)))")
        );
        assert!(
            read.insert_sql("t", "s", &held)
                .contains("arrayMap(x1 -> toUUID(")
        );
    }

    /// A part written before a rename lands by the name it holds the column under; a column that name is not the part's stays out of it.
    #[test]
    fn a_part_is_read_under_the_names_it_holds() {
        let read = |held: Option<FileColumn>, ty: RivetType| TargetColumnSpec {
            read_from: held,
            ..spec("x", ty)
        };
        let named = Some(FileColumn::Named("w".into()));
        let id = spec("id", RivetType::Int64);
        assert!(PartRead::of(std::slice::from_ref(&id), &[], None, &[]).is_none());
        for (held, ty, columns, structure, insert) in [
            (
                named.clone(),
                RivetType::Int64,
                &["id", "w"][..],
                "`id` Nullable(Int64), `w` Nullable(Int64)",
                "INSERT INTO t (`id`, `x`) SELECT `id`, `w` FROM s",
            ),
            (
                named.clone(),
                RivetType::Uuid,
                &["id", "w"],
                "`id` Nullable(Int64), `w` Nullable(FixedString(16))",
                "INSERT INTO t (`id`, `x`) SELECT `id`, toUUID(UUIDNumToString(`w`)) AS `w` FROM s",
            ),
            (
                named,
                RivetType::Int64,
                &["id"],
                "`id` Nullable(Int64)",
                "INSERT INTO t (`id`) SELECT `id` FROM s",
            ),
            (
                Some(FileColumn::Absent),
                RivetType::Int64,
                &["id", "x"],
                "`id` Nullable(Int64)",
                "INSERT INTO t (`id`) SELECT `id` FROM s",
            ),
        ] {
            let r = PartRead::of(&[id.clone(), read(held, ty)], &[], None, &[]).unwrap();
            assert_eq!(r.structure(&part(columns)), structure);
            assert_eq!(r.insert_sql("t", "s", &part(columns)), insert);
        }
    }

    /// Each kind of value is spelled as the type its column lands as.
    #[test]
    fn a_fill_is_spelled_as_its_columns_type() {
        let text = |t: &str| FillValue::Text(t.into());
        for (fill, ty, want) in [
            (text("it's"), RivetType::String, r"CAST('it\'s', 'String')"),
            (
                text("12:34:56.5"),
                RivetType::Time {
                    unit: crate::types::TimeUnit::Microsecond,
                },
                "CAST('45296.5', 'Decimal64(6)')",
            ),
            (
                FillValue::Hex("00ff".into()),
                RivetType::Binary,
                "CAST(unhex('00ff'), 'String')",
            ),
            (
                FillValue::Hex("aa".into()),
                RivetType::Uuid,
                "toUUID(UUIDNumToString(CAST(unhex('aa'), 'FixedString(16)')))",
            ),
            (
                FillValue::List(vec![text("1"), FillValue::Null]),
                list(RivetType::Int32),
                "CAST([CAST('1', 'Int32'), NULL], 'Array(Nullable(Int32))')",
            ),
        ] {
            let mut s = spec("c", ty);
            s.fill = Some(fill);
            assert_eq!(default_clause(&s), format!("{DEFAULT}{want}"));
        }
        assert_eq!(default_clause(&spec("c", RivetType::Int32)), "");
    }

    /// A part with a UUID column is read as its bytes and converted; a part without one is inserted as it always was.
    #[test]
    fn a_part_with_uuid_columns_is_converted_and_one_without_is_untouched() {
        let bare = part(&[]);
        let specs = [
            spec("id", RivetType::Int64),
            spec("u", RivetType::Uuid),
            spec("us", list(RivetType::Uuid)),
            spec("name", RivetType::String),
        ];
        let read = PartRead::of(&specs, &["id".to_string()], None, &[]).expect("holds a uuid");
        assert_eq!(
            read.structure(&bare),
            "`id` Int64, `u` Nullable(FixedString(16)), \
             `us` Array(Nullable(FixedString(16))), `name` Nullable(String)"
        );
        assert_eq!(
            read.insert_sql("d.t", "input('s')", &bare),
            "INSERT INTO d.t (`id`, `u`, `us`, `name`) SELECT `id`, \
             toUUID(UUIDNumToString(`u`)) AS `u`, \
             arrayMap(x1 -> toUUID(UUIDNumToString(x1)), `us`) AS `us`, `name` FROM input('s')"
        );
        let log = changelog_read(&specs, &["id".to_string()], None, &[]).expect("holds a uuid");
        let log = log.insert_sql("t", "s", &bare);
        assert!(
            log.starts_with("INSERT INTO t (`__op`, `__pos`, `__seq`, `id`")
                && log.contains("SELECT `__op`, `__pos`, `__seq`, `id`"),
            "{log}"
        );
        let plain = [spec("id", RivetType::Int64)];
        assert!(changelog_read(&plain, &[], None, &[]).is_none());
        let ranked = changelog_read(&plain, &[], Some(7), &[]).expect("each row gets a rank");
        assert_eq!(
            ranked.insert_sql("t", "s", &bare),
            "INSERT INTO t (`__op`, `__pos`, `__seq`, `id`) SELECT `__op`, `__pos`, 7, `id` FROM s"
        );
        let key = PartRead::of(&specs, &["u".to_string()], None, &[]).expect("holds a uuid");
        let key = key.structure(&bare);
        assert!(key.contains("`u` FixedString(16)"), "{key}");
        assert!(
            PartRead::of(
                &[spec("id", RivetType::Int64), spec("j", RivetType::Json)],
                &[],
                None,
                &[]
            )
            .is_none()
        );
        assert_eq!(
            uuid_from_bytes("c", 2),
            "arrayMap(x2 -> arrayMap(x1 -> toUUID(UUIDNumToString(x1)), x2), c)"
        );
    }

    /// A log an earlier release wrote with `FixedString(16)` is refused with statements that convert it, and no other type pair gets them.
    #[test]
    fn a_log_holding_uuid_bytes_is_refused_with_its_conversion() {
        let pk = ["id".to_string()];
        let shape = changelog_shape(false, "t", &pk, None).unwrap();
        let conflict = |have: &str, want: &str| {
            changelog_conflict(
                "d.t__changes",
                &restart_log("d.t__changes", "d.t"),
                &shape,
                &pk,
                ("MergeTree", "", ""),
                &[("c", have)],
                &[("c", want)],
            )
        };
        let scalar = conflict("Nullable(FixedString(16))", "Nullable(UUID)").expect("refused");
        assert!(
            scalar
                .contains("column `c` of `d.t__changes` holds UUIDs as FixedString(16) raw bytes")
                && scalar
                    .contains("ALTER TABLE d.t__changes ADD COLUMN `c__uuid` Nullable(UUID)\n")
                && scalar.contains(
                    "ALTER TABLE d.t__changes UPDATE `c__uuid` = toUUID(UUIDNumToString(`c`)) \
                     WHERE 1 SETTINGS mutations_sync = 2\n"
                )
                && scalar.contains("ALTER TABLE d.t__changes DROP COLUMN `c`\n")
                && scalar.contains("ALTER TABLE d.t__changes RENAME COLUMN `c__uuid` TO `c`\n")
                && scalar.contains("Or take the new type: Drop `d.t__changes` and `d.t`")
                && !scalar.contains("MODIFY COLUMN"),
            "{scalar}"
        );
        let array =
            conflict("Array(Nullable(FixedString(16)))", "Array(Nullable(UUID))").expect("refused");
        assert!(
            array.contains("= arrayMap(x1 -> toUUID(UUIDNumToString(x1)), `c`) WHERE 1"),
            "{array}"
        );
        let other = conflict("Nullable(FixedString(16))", "Nullable(String)").expect("refused");
        assert!(other.contains("MODIFY COLUMN"), "{other}");
        assert_eq!(conflict("Nullable(UUID)", "Nullable(UUID)"), None);
        assert_eq!(uuid_bytes_depth("Nullable(String)", "Nullable(UUID)"), None);
        assert_eq!(uuid_bytes_depth("Nullable(Int32)", "Nullable(Int64)"), None);
        assert_eq!(
            uuid_bytes_depth("Nullable(FixedString(16))", "Nullable(UUID)"),
            Some(0)
        );
    }

    #[test]
    fn a_cdc_log_collapses_by_key_and_an_incremental_log_does_not() {
        let pk = ["id".to_string()];
        let cdc = changelog_shape(true, "t", &pk, None).unwrap();
        assert_eq!(cdc.engine, "ReplacingMergeTree(__ver)");
        assert_eq!(cdc.order_by, "(`id`)");
        assert_eq!(cdc.not_null, &pk);
        assert!(cdc.version_column.contains("`__ver` UInt256 MATERIALIZED"));
        let inc = changelog_shape(false, "t", &pk, None).unwrap();
        assert_eq!(
            (inc.engine, inc.order_by.as_str()),
            ("MergeTree", "tuple()")
        );
        assert!(inc.not_null.is_empty() && inc.version_column.is_empty());
        let err = changelog_shape(true, "t", &[], None)
            .err()
            .expect("no key refuses");
        assert!(err.to_string().contains("needs a primary key"), "{err}");
    }

    #[test]
    fn the_log_puts_rivets_columns_first_and_never_twice() {
        let names: Vec<String> = changelog_specs(&[
            spec("__op", RivetType::String),
            spec("id", RivetType::Int64),
        ])
        .into_iter()
        .map(|s| s.column_name)
        .collect();
        assert_eq!(names, ["__op", "__pos", "__seq", "id"]);
    }

    /// An existing log is refused before any write when the load would corrupt it.
    #[test]
    fn an_existing_change_log_that_this_load_would_corrupt_is_refused() {
        let pk = ["id".to_string()];
        let cdc = changelog_shape(true, "t", &pk, None).unwrap();
        let inc = changelog_shape(false, "t", &pk, None).unwrap();
        let tz = "Nullable(DateTime64(6, 'UTC'))";
        let cdc_want = [("id", "Int64"), ("at", tz)];
        let inc_want = [("id", "Nullable(Int64)"), ("at", tz)];
        let cols = [("id", "Int64"), ("at", tz), ("__op", "Nullable(String)")];
        let inc_cols = [("id", "Nullable(Int64)"), ("at", tz)];
        let conflict = |shape: &ChangelogShape<'_>,
                        key: &[String],
                        existing: (&str, &str),
                        cols: &[(&str, &str)],
                        want: &[(&str, &str)]| {
            let (engine, sorting) = existing;
            changelog_conflict(
                "d.t__changes",
                &restart_log("d.t__changes", "d.t"),
                shape,
                key,
                (engine, sorting, ""),
                cols,
                want,
            )
        };
        assert_eq!(
            conflict(&cdc, &pk, ("ReplacingMergeTree", "id"), &cols, &cdc_want),
            None
        );
        assert_eq!(
            conflict(&inc, &pk, ("MergeTree", ""), &inc_cols, &inc_want),
            None
        );
        assert_eq!(
            conflict(
                &cdc,
                &pk,
                ("ReplicatedReplacingMergeTree", "id"),
                &cols,
                &cdc_want
            ),
            None,
            "a replicated or cloud engine is the same engine"
        );
        assert_eq!(
            conflict(&inc, &pk, ("SharedMergeTree", ""), &inc_cols, &inc_want),
            None
        );

        let mode = conflict(&inc, &pk, ("ReplacingMergeTree", "id"), &cols, &inc_want)
            .expect("cdc -> incremental");
        assert!(
            mode.contains("is a ReplacingMergeTree") && mode.contains("Nothing was written"),
            "{mode}"
        );
        assert!(
            conflict(&cdc, &pk, ("MergeTree", ""), &cols, &cdc_want).is_some(),
            "incremental -> cdc"
        );

        let wider = ["id".to_string(), "tenant".to_string()];
        let cdc2 = changelog_shape(true, "t", &wider, None).unwrap();
        let key = conflict(
            &cdc2,
            &wider,
            ("ReplacingMergeTree", "id"),
            &cols,
            &cdc_want,
        )
        .expect("pk changed");
        assert!(
            key.contains("collapses versions by (id)") && key.contains("(id, tenant)"),
            "{key}"
        );
        assert_eq!(
            conflict(
                &cdc2,
                &wider,
                ("ReplacingMergeTree", "id, `tenant`"),
                &cols,
                &cdc_want
            ),
            None,
            "the catalog's spelling of the same key"
        );
        assert_eq!(
            conflict(
                &cdc,
                &pk,
                ("ReplacingMergeTree", "(`id`)"),
                &cols,
                &cdc_want
            ),
            None,
            "a one-column key as ClickHouse 26 spells it"
        );
        assert!(
            conflict(
                &cdc,
                &pk,
                ("ReplacingMergeTree", "(id, toDate(at))"),
                &cols,
                &cdc_want
            )
            .is_some(),
            "a key that is an expression is not this load's key"
        );

        let narrow = [("id", "Int64"), ("at", "Nullable(DateTime64(3, 'UTC'))")];
        let ty = conflict(&cdc, &pk, ("ReplacingMergeTree", "id"), &narrow, &cdc_want)
            .expect("a type changed");
        assert!(
            ty.contains("column `at`") && ty.contains("MODIFY COLUMN"),
            "{ty}"
        );
        assert_eq!(
            canonical_types_sql(&["Decimal64(6)".into(), tz.into()]),
            "SELECT toTypeName(defaultValueOfTypeName('Decimal64(6)')), \
             toTypeName(defaultValueOfTypeName('Nullable(DateTime64(6, \\'UTC\\'))')) FORMAT TSVRaw"
        );
    }

    /// A declared partition must match the log's (as the catalog spells it).
    #[test]
    fn a_change_log_partitioned_otherwise_than_declared_is_refused() {
        let pk = ["id".to_string()];
        let cols = [("id", "Int64")];
        let declared = "toYYYYMM(`created_at`)";
        let conflict = |partition: Option<&str>, existing: &str| {
            let shape = changelog_shape(true, "t", &pk, partition).unwrap();
            changelog_conflict(
                "d.t__changes",
                &restart_log("d.t__changes", "d.t"),
                &shape,
                &pk,
                ("ReplacingMergeTree", "id", existing),
                &cols,
                &cols,
            )
        };
        assert_eq!(conflict(Some(declared), "toYYYYMM(created_at)"), None);
        assert_eq!(conflict(None, "toYear(created_at)"), None);
        assert_eq!(conflict(None, ""), None);
        let moved = conflict(Some(declared), "toYear(created_at)").expect("granularity changed");
        assert!(
            moved.contains("partitioned by toYear(created_at), but the load declares toYYYYMM")
                && moved.contains("in place. Nothing was written. Set `partition:` back")
                && moved.contains("Drop `d.t__changes` and `d.t`")
                && !moved.contains(": Nothing"),
            "{moved}"
        );
        let added = conflict(Some(declared), "").expect("partition added to a flat log");
        assert!(added.contains("is partitioned by nothing"), "{added}");
    }

    /// A timestamp column an earlier release declared without a zone loads on with a warning.
    #[test]
    fn a_zone_less_timestamp_column_is_kept_with_a_warning() {
        let pk = ["id".to_string()];
        let want = "Nullable(DateTime64(6, 'UTC'))";
        let conflict = |have: &str| {
            let shape = changelog_shape(true, "t", &pk, None).unwrap();
            changelog_conflict(
                "d.t__changes",
                &restart_log("d.t__changes", "d.t"),
                &shape,
                &pk,
                ("ReplacingMergeTree", "id", ""),
                &[("id", "Int64"), ("at", have)],
                &[("id", "Int64"), ("at", want)],
            )
        };
        assert_eq!(conflict("Nullable(DateTime64(6))"), None);
        assert_eq!(conflict(want), None);
        for refused in [
            "Nullable(DateTime64(3))",
            "Nullable(DateTime64(6, 'Asia/Tokyo'))",
            "DateTime64(6)",
            "Nullable(String)",
        ] {
            assert!(
                conflict(refused).is_some(),
                "{refused} must stay a conflict"
            );
        }
        let warned = zone_less_columns(
            "d.t__changes",
            &[
                ("id", "Int64"),
                ("at", "Nullable(DateTime64(6))"),
                ("tags", "Array(Nullable(DateTime64(3)))"),
            ],
            &[
                ("id", "Int64"),
                ("at", want),
                ("tags", "Array(Nullable(DateTime64(3, 'UTC')))"),
            ],
        );
        assert_eq!(warned.len(), 2, "{warned:?}");
        assert!(
            warned[0].contains("column `at` of `d.t__changes` is Nullable(DateTime64(6))")
                && warned[0].contains(
                    "ALTER TABLE d.t__changes MODIFY COLUMN `at` Nullable(DateTime64(6, 'UTC'))"
                ),
            "{}",
            warned[0]
        );
        assert!(zone_less_columns("d.t__changes", &[("at", want)], &[("at", want)]).is_empty());
    }

    #[test]
    fn a_cluster_column_that_is_not_an_identifier_is_named() {
        let cols = ["id".to_string(), "a;b".to_string()];
        assert_eq!(unsafe_column(&cols), Some(&cols[1]));
        assert_eq!(unsafe_column(&cols[..1]), None);
    }

    #[test]
    fn new_columns_are_added_only_when_there_are_some() {
        assert_eq!(alter_add_columns_sql("`d`.`t`", &[], &[]), None);
        let sql = alter_add_columns_sql(
            "`d`.`t`",
            &[spec("id", RivetType::Int64), spec("v", RivetType::String)],
            &["id".into()],
        )
        .expect("one ALTER");
        assert!(
            sql.contains("ADD COLUMN IF NOT EXISTS `id` Int64,"),
            "{sql}"
        );
        assert!(
            sql.contains("ADD COLUMN IF NOT EXISTS `v` Nullable(String)"),
            "{sql}"
        );
    }

    #[test]
    fn order_by_quotes_each_column_or_is_tuple() {
        assert_eq!(order_by(&[]), "tuple()");
        assert_eq!(
            order_by(&["id".to_string(), "order".to_string()]),
            "(`id`, `order`)"
        );
    }

    #[test]
    fn system_engine_maps_to_object_kind() {
        assert_eq!(object_kind_of(""), ObjectKind::Absent);
        assert_eq!(object_kind_of("View\n"), ObjectKind::View);
        assert_eq!(object_kind_of("ReplacingMergeTree"), ObjectKind::Table);
        assert_eq!(object_kind_of("MergeTree"), ObjectKind::Table);
        assert_eq!(object_kind_of("Dictionary"), ObjectKind::Other);
    }

    /// The pre-write check returns every part's rows in order, reads more parts than one wave holds, and reports the FIRST out-of-range part.
    #[test]
    fn the_pre_write_check_counts_every_part_and_names_the_first_one_out_of_range() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, secs: &[i64]| {
            let micros: Vec<i64> = secs.iter().map(|s| s * 1_000_000).collect();
            let col = arrow::array::TimestampMicrosecondArray::from(micros).with_timezone("UTC");
            let batch = arrow::record_batch::RecordBatch::try_from_iter([(
                "ts",
                crate::test_arrow::array_ref(col),
            )])
            .unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            std::fs::write(dir.path().join(name), buf).unwrap();
            format!("gs://b/{name}")
        };
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let good: Vec<String> = (0..crate::load::target_range::FOOTER_READERS + 3)
            .map(|i| write(&format!("p{i:02}.parquet"), &vec![0; i + 1]))
            .collect();
        assert_eq!(
            checked_part_rows(|| Ok(&store), &good, PartRole::Batch).unwrap(),
            (1..=u64::try_from(good.len()).unwrap()).collect::<Vec<_>>(),
            "one count per part, in the order given"
        );
        assert_eq!(
            checked_part_rows(
                || Err(test_anyhow!("no store is opened for a load of no parts")),
                &[],
                PartRole::Batch
            )
            .unwrap(),
            Vec::<u64>::new()
        );

        let mut mixed = good.clone();
        mixed.insert(1, write("late.parquet", &[DATETIME64_MAX_SECS + 1]));
        mixed.push(write("early.parquet", &[DATETIME64_MIN_SECS - 1]));
        let err = format!(
            "{:#}",
            checked_part_rows(|| Ok(&store), &mixed, PartRole::Batch).unwrap_err()
        );
        assert!(
            err.contains("gs://b/late.parquet")
                && err.contains("outside ClickHouse DateTime64's range"),
            "the first bad part in list order is the one named: {err}"
        );
        let gone = vec![good[0].clone(), "gs://b/absent.parquet".to_string()];
        let err = format!(
            "{:#}",
            checked_part_rows(|| Ok(&store), &gone, PartRole::Batch).unwrap_err()
        );
        assert!(
            err.contains("reading the footer of gs://b/absent.parquet"),
            "{err}"
        );
    }

    const LEGACY_POS: &str = r#"{"_data":"826A4E","rt":"826A4E"}"#;

    fn part_of_positions(dir: &std::path::Path, name: &str, pos: &[Option<&str>]) -> String {
        let ids = arrow::array::Int64Array::from_iter_values(0..i64::try_from(pos.len()).unwrap());
        let batch = arrow::record_batch::RecordBatch::try_from_iter([
            ("id", crate::test_arrow::array_ref(ids)),
            (
                "__pos",
                crate::test_arrow::array_ref(arrow::array::StringArray::from(pos.to_vec())),
            ),
        ])
        .unwrap();
        let mut buf = Vec::new();
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        std::fs::write(dir.join(name), buf).unwrap();
        format!("gs://b/{name}")
    }

    /// A Mongo part without clusterTime is refused before any write with the one re-baseline remedy.
    #[test]
    fn a_legacy_mongo_part_is_refused_before_any_write_and_every_other_shape_passes() {
        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let ok = [
            Some(r#"{"_data":"826A4E","rt":"826A4E","ct":7,"ord":1}"#),
            Some(r#"{"_data":"826A4E","rt":"826A4E","ct":0,"ord":0}"#),
            Some(r#"{"file":"binlog.000047","pos":10840633}"#),
            Some(r#"{"lsn":"3D/484A4908"}"#),
            Some(r#"{"lsn":"0000002d000000d80194"}"#),
            None,
        ];
        let good: Vec<String> = ok
            .iter()
            .enumerate()
            .map(|(i, p)| part_of_positions(dir.path(), &format!("g{i}.parquet"), &[*p, *p]))
            .collect();
        assert_eq!(
            checked_part_rows(|| Ok(&store), &good, PartRole::CdcChangeLog).unwrap(),
            vec![2; good.len()]
        );
        let legacy = part_of_positions(dir.path(), "legacy.parquet", &[None, Some(LEGACY_POS)]);
        let mixed = vec![good[0].clone(), legacy.clone()];
        let err = checked_part_rows(|| Ok(&store), &mixed, PartRole::CdcChangeLog).unwrap_err();
        assert!(err.is::<crate::load::Refused>(), "{err:#}");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_CDC_POSITION_UNORDERABLE")
        );
        assert_eq!(
            format!("{err:#}"),
            format!(
                "{legacy}: rivet: this MongoDB __pos carries no clusterTime (the part was written by a rivet older than the clusterTime stamp), so ClickHouse cannot order it against its neighbours (ADR-0035 CH7). Nothing was written and no table was created. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )
        );
        assert_eq!(
            checked_part_rows(|| Ok(&store), &mixed, PartRole::Batch).unwrap(),
            vec![2, 2],
            "a load that is not a change log never reads __pos"
        );
    }

    /// A NULL list is refused before any write with its column and both remedies; an empty list and a NULL element pass.
    #[test]
    fn a_null_list_is_refused_before_any_write_and_an_empty_list_or_null_element_passes() {
        use arrow::array::ListArray;
        use arrow::datatypes::Int32Type;
        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let write = |name: &str, rows: Vec<Option<Vec<Option<i32>>>>| {
            let col = ListArray::from_iter_primitive::<Int32Type, _, _>(rows);
            let batch = arrow::record_batch::RecordBatch::try_from_iter([(
                "tags",
                crate::test_arrow::array_ref(col),
            )])
            .unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            std::fs::write(dir.path().join(name), buf).unwrap();
            format!("gs://b/{name}")
        };
        let clean = write(
            "clean.parquet",
            vec![Some(vec![]), Some(vec![Some(1), None])],
        );
        let nulls = write("nulls.parquet", vec![Some(vec![Some(1)]), None]);
        assert_eq!(
            checked_part_rows(|| Ok(&store), std::slice::from_ref(&clean), PartRole::Batch)
                .unwrap(),
            vec![2]
        );
        let both = vec![clean, nulls.clone()];
        let err = checked_part_rows(|| Ok(&store), &both, PartRole::Batch).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE")
        );
        assert_eq!(
            format!("{err:#}"),
            format!(
                "{nulls}: column `tags` holds a NULL list, and a ClickHouse Array cannot be NULL: it would load as [], the same value as an empty list. \
                 Nothing was written and no table was created. In the export's `query:` read it as COALESCE(tags, '{{}}') AS tags to load [] on purpose, \
                 or as tags::text AS tags to keep the NULL, or correct the source value."
            )
        );
        for role in [PartRole::CdcBaseline, PartRole::CdcChangeLog] {
            let err =
                checked_part_rows(|| Ok(&store), std::slice::from_ref(&nulls), role).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE")
            );
            assert_eq!(
                format!("{err:#}"),
                format!(
                    "{nulls}: column `tags` holds a NULL list, and a ClickHouse Array cannot be NULL: it would load as [], the same value as an empty list. \
                     Nothing was written and no table was created. A CDC export cannot reshape `tags` in its config, and the part holding the NULL stays staged, so fixing the source alone does not lift this refusal. \
                     Give every row a list in `tags` in the source (an empty list if [] is what is meant), then re-baseline the stream. {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                )
            );
        }
    }

    /// A NULL list in a change-log delete row passes only for the change-log role; every other role refuses it.
    #[test]
    fn a_null_list_in_a_delete_row_passes_only_for_the_change_log_role() {
        use arrow::array::{ListArray, StringArray};
        use arrow::datatypes::Int32Type;

        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let tags =
            ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)]), None]);
        let ops = StringArray::from(vec![
            crate::source::cdc::ChangeOp::Insert.as_str(),
            crate::source::cdc::ChangeOp::Delete.as_str(),
        ]);
        let batch = arrow::record_batch::RecordBatch::try_from_iter([
            ("tags", crate::test_arrow::array_ref(tags)),
            ("__op", crate::test_arrow::array_ref(ops)),
        ])
        .unwrap();
        let mut buf = Vec::new();
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        std::fs::write(dir.path().join("del.parquet"), buf).unwrap();
        let part = vec!["gs://b/del.parquet".to_string()];
        assert_eq!(
            checked_part_rows(|| Ok(&store), &part, PartRole::CdcChangeLog).unwrap(),
            vec![2]
        );
        for role in [PartRole::Batch, PartRole::CdcBaseline] {
            let err = checked_part_rows(|| Ok(&store), &part, role).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
                "{role:?}"
            );
        }
    }

    #[test]
    fn a_part_is_refused_only_past_either_end_of_datetime64() {
        let part = |secs: i64| {
            let col = arrow::array::TimestampMicrosecondArray::from(vec![secs * 1_000_000])
                .with_timezone("UTC");
            let batch = arrow::record_batch::RecordBatch::try_from_iter([(
                "ts",
                crate::test_arrow::array_ref(col),
            )])
            .unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            parquet_footer(&buf).unwrap()
        };
        for ok in [DATETIME64_MIN_SECS, 0, DATETIME64_MAX_SECS] {
            assert!(
                refuse_unholdable_temporals(&part(ok), "gs://b/p").is_ok(),
                "{ok}"
            );
        }
        for bad in [DATETIME64_MIN_SECS - 1, DATETIME64_MAX_SECS + 1] {
            let err = refuse_unholdable_temporals(&part(bad), "gs://b/p").unwrap_err();
            assert!(
                format!("{err:#}").contains("outside ClickHouse DateTime64's range"),
                "{bad}"
            );
        }
    }

    /// A Date32 part is refused only past either end of the range ClickHouse holds.
    #[test]
    fn a_date_part_is_refused_only_past_either_end_of_date32() {
        let part = |days: i32| {
            let col = arrow::array::Date32Array::from(vec![days]);
            let batch = arrow::record_batch::RecordBatch::try_from_iter([(
                "d",
                crate::test_arrow::array_ref(col),
            )])
            .unwrap();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            parquet_footer(&buf).unwrap()
        };
        let (lo, hi) = (-25_567, 120_529);
        for ok in [lo, 0, hi] {
            assert!(
                refuse_unholdable_temporals(&part(ok), "gs://b/p").is_ok(),
                "{ok}"
            );
        }
        for (bad, shown) in [(lo - 1, "1899-12-31"), (hi + 1, "2300-01-01")] {
            let err = refuse_unholdable_temporals(&part(bad), "gs://b/p").unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"),
                "{bad}"
            );
            let text = format!("{err:#}");
            assert!(
                text.contains(&format!("column `d` holds {shown}"))
                    && text.contains("outside ClickHouse Date32's range")
                    && text.contains("Cast the column to text in the export's `query:`"),
                "{text}"
            );
        }
    }

    /// A part whose timestamp the footer cannot bound is refused.
    #[test]
    fn a_part_the_footer_cannot_clear_is_refused() {
        use parquet::file::properties::{EnabledStatistics, WriterProperties};

        let part = |groups: &[Vec<Option<i64>>], stats: EnabledStatistics| {
            let props = WriterProperties::builder()
                .set_statistics_enabled(stats)
                .build();
            let batches: Vec<_> = groups
                .iter()
                .map(|g| {
                    let secs: Vec<Option<i64>> =
                        g.iter().map(|s| s.map(|s| s * 1_000_000)).collect();
                    let col =
                        arrow::array::TimestampMicrosecondArray::from(secs).with_timezone("UTC");
                    arrow::record_batch::RecordBatch::try_from_iter([(
                        "ts",
                        crate::test_arrow::array_ref(col),
                    )])
                    .unwrap()
                })
                .collect();
            let mut buf = Vec::new();
            let mut w =
                parquet::arrow::ArrowWriter::try_new(&mut buf, batches[0].schema(), Some(props))
                    .unwrap();
            for batch in &batches {
                w.write(batch).unwrap();
                w.flush().unwrap();
            }
            w.close().unwrap();
            parquet_footer(&buf).unwrap()
        };
        let late = Some(DATETIME64_MAX_SECS + 1);
        let hidden = part(&[vec![None], vec![late]], EnabledStatistics::Chunk);
        let err = format!(
            "{:#}",
            refuse_unholdable_temporals(&hidden, "gs://b/p").unwrap_err()
        );
        assert!(
            err.contains("outside ClickHouse DateTime64's range"),
            "{err}"
        );
        let blind = part(&[vec![Some(0)]], EnabledStatistics::None);
        let err = format!(
            "{:#}",
            refuse_unholdable_temporals(&blind, "gs://b/p").unwrap_err()
        );
        assert!(err.contains("has no min/max statistics"), "{err}");
        assert!(
            refuse_unholdable_temporals(
                &part(&[vec![None], vec![Some(0)]], EnabledStatistics::Chunk),
                "gs://b/p"
            )
            .is_ok(),
            "an all-NULL row group beside an in-range one loads"
        );
    }

    #[test]
    fn a_failed_request_does_not_print_the_urls_password() {
        crate::host_env::set("RIVET_CH_REDACT_TEST_PASSWORD", "x");
        let loader = ClickhouseLoader::new(
            "http://u:hunter2@127.0.0.1:1",
            "d",
            "u",
            "RIVET_CH_REDACT_TEST_PASSWORD",
            crate::config::DestinationConfig::default(),
        );
        let err = format!("{:#}", loader.query("SELECT 1").unwrap_err());
        assert!(
            !err.contains("hunter2") && err.contains("127.0.0.1:1"),
            "{err}"
        );
    }

    /// A server that answers 401 with the request it got does not put the Basic credential in the printed error.
    #[test]
    fn an_echoed_basic_credential_is_not_printed() {
        use base64::Engine as _;
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = crate::test_stub::bind();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let (mut head, mut length) = (String::new(), 0usize);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.trim_end().is_empty() {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    length = v.trim().parse().unwrap();
                }
                head.push_str(line.trim_end());
                head.push_str(" | ");
            }
            reader.read_exact(&mut vec![0u8; length]).unwrap();
            write!(
                stream,
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{head}",
                head.len()
            )
            .unwrap();
        });
        let password = "Cq3a9e1f07b2c4d85@:/?#&\u{c9}zZk6b1d0c7e9a2f4";
        crate::host_env::set("RIVET_CH_ECHO_TEST_PASSWORD", password);
        let loader = ClickhouseLoader::new(
            &format!("http://{addr}"),
            "d",
            "rivet",
            "RIVET_CH_ECHO_TEST_PASSWORD",
            crate::config::DestinationConfig::default(),
        );
        let shown = crate::redact::redact_error(&loader.query_once("SELECT 1").unwrap_err());
        let sent = base64::engine::general_purpose::STANDARD.encode(format!("rivet:{password}"));
        assert!(
            shown.to_lowercase().contains("authorization: basic"),
            "{shown}"
        );
        assert!(!shown.contains(&sent[..16]), "{shown}");
        assert!(!shown.contains(&sent[sent.len() - 16..]), "{shown}");
    }

    /// An empty `X-ClickHouse-Query-Id` names no statement.
    #[test]
    fn an_empty_query_id_names_no_statement() {
        let mut headers = reqwest::header::HeaderMap::new();
        assert_eq!(query_id(&headers), None);
        headers.insert("X-ClickHouse-Query-Id", "".parse().unwrap());
        assert_eq!(query_id(&headers), None);
        headers.insert("X-ClickHouse-Query-Id", "q-1".parse().unwrap());
        assert_eq!(query_id(&headers).as_deref(), Some("q-1"));
    }

    /// Every statement ClickHouse answers is journaled under the query id it sent back.
    #[test]
    fn an_answered_statement_is_journaled_under_its_query_id() {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = crate::test_stub::bind();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for (n, stream) in listener.incoming().take(2).enumerate() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut length = 0usize;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let line = line.trim_end();
                    if line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':')
                        && k.eq_ignore_ascii_case("content-length")
                    {
                        length = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0u8; length];
                reader.read_exact(&mut body).unwrap();
                let id = if n == 0 {
                    "X-ClickHouse-Query-Id: q-123\r\n"
                } else {
                    ""
                };
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\n{id}Content-Length: 1\r\nConnection: close\r\n\r\n1"
                )
                .unwrap();
            }
        });
        crate::host_env::set("RIVET_CH_JOURNAL_TEST_PASSWORD", "x");
        let journal = crate::load::result::JobJournal::new(true);
        let loader = ClickhouseLoader::new(
            &format!("http://{addr}"),
            "d",
            "u",
            "RIVET_CH_JOURNAL_TEST_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .journaled(journal.clone());
        assert_eq!(loader.query("SELECT 1").unwrap(), "1");
        assert_eq!(loader.query("SELECT 1").unwrap(), "1");
        let ids: Vec<String> = journal.jobs().into_iter().map(|j| j.id).collect();
        assert_eq!(ids, ["q-123"], "an answer without an id records nothing");
    }

    #[test]
    fn the_row_count_is_the_parquet_footers() {
        let batch = arrow::record_batch::RecordBatch::try_from_iter([(
            "id",
            crate::test_arrow::array_ref(arrow::array::Int64Array::from(vec![1, 2, 3])),
        )])
        .unwrap();
        let mut buf = Vec::new();
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        assert_eq!(footer_rows(&parquet_footer(&buf).unwrap()).unwrap(), 6);
        assert!(
            parquet_footer(&buf[..4]).is_err(),
            "a truncated file is refused"
        );
    }

    #[test]
    #[ignore = "live: requires docker compose clickhouse"]
    fn the_change_log_keeps_the_latest_source_position_whatever_the_insert_order() {
        crate::host_env::set("RIVET_CH_VERSION_TEST_PASSWORD", "rivet");
        let db = format!("rivet_chver_{}", std::process::id());
        let loader = ClickhouseLoader::new(
            "http://127.0.0.1:8123",
            &db,
            "rivet",
            "RIVET_CH_VERSION_TEST_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .cdc(true);
        loader
            .query(&format!("CREATE DATABASE IF NOT EXISTS {db}"))
            .unwrap();
        let specs = [spec("id", RivetType::Int64), spec("v", RivetType::String)];
        loader
            .append_changelog("t", &specs, &[], &["id".to_string()], None)
            .unwrap();
        let rows = [
            (1, r#"{"lsn":"3D/484A4908"}"#, 0, "win"),
            (1, r#"{"lsn":"A/0"}"#, -1, "snapshot"),
            (1, r#"{"lsn":"9/FFFFFFFF"}"#, 3, "old"),
            (2, r#"{"file":"mysql-bin.1000000","pos":4}"#, 0, "win"),
            (2, r#"{"file":"mysql-bin.999999","pos":999999}"#, 7, "old"),
            (3, r#"{"lsn":"0000002b000000000001"}"#, 0, "win"),
            (3, r#"{"lsn":"0000002a000001a80004"}"#, 9, "old"),
            (4, r#"{"lsn":"A/0"}"#, -1, "win"),
            (4, r#"{"lsn":"9/FFFFFFFF"}"#, 0, "old"),
            (5, r#"{"lsn":"A/0"}"#, 1, "win"),
            (5, r#"{"lsn":"A/0"}"#, -1, "snapshot"),
            (6, r#"{"low_water":"5","commit_scn":"1000"}"#, 0, "win"),
            (6, r#"{"low_water":"900","commit_scn":"999"}"#, 9, "old"),
            (7, r#"{"low_water":"5","commit_scn":"1000"}"#, 1, "win"),
            (7, r#"{"low_water":"5","commit_scn":"1000"}"#, 0, "old"),
        ];
        let changes = loader.quoted("t__changes");
        loader
            .query(&format!("SYSTEM STOP MERGES {changes}"))
            .unwrap();
        for (id, pos, seq, v) in rows {
            loader
                .query(&format!(
                    "INSERT INTO {changes} (__op, __pos, __seq, id, v) VALUES \
                     ('update', {}, {seq}, {id}, '{v}')",
                    literal(pos)
                ))
                .unwrap();
        }
        loader
            .create_current_view(
                "t",
                &["id"],
                &cdc::CompactOrder::Cdc(crate::config::SourceType::Postgres),
            )
            .unwrap();
        let got = loader
            .query(&format!(
                "SELECT id, v FROM `{db}`.`t` ORDER BY id FORMAT TSV"
            ))
            .unwrap();
        loader.query(&format!("DROP DATABASE {db}")).unwrap();
        assert_eq!(
            got,
            "1\twin\n2\twin\n3\twin\n4\twin\n5\twin\n6\twin\n7\twin"
        );
    }

    /// A `__pos` of no known shape, or a Mongo one without a clusterTime, fails the insert loudly.
    #[test]
    #[ignore = "live: requires docker compose clickhouse"]
    fn an_unknown_position_shape_fails_the_insert() {
        crate::host_env::set("RIVET_CH_SHAPE_TEST_PASSWORD", "rivet");
        let db = format!("rivet_chshape_{}", std::process::id());
        let loader = ClickhouseLoader::new(
            "http://127.0.0.1:8123",
            &db,
            "rivet",
            "RIVET_CH_SHAPE_TEST_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .cdc(true);
        loader
            .query(&format!("CREATE DATABASE IF NOT EXISTS {db}"))
            .unwrap();
        loader
            .append_changelog(
                "t",
                &[spec("id", RivetType::Int64)],
                &[],
                &["id".to_string()],
                None,
            )
            .unwrap();
        let changes = loader.quoted("t__changes");
        let insert = |pos: &str| {
            loader.query(&format!(
                "INSERT INTO {changes} (__op, __pos, __seq, id) VALUES ('update', {}, 0, 1)",
                literal(pos)
            ))
        };
        let known = insert(r#"{"lsn":"0/1"}"#);
        let mongo = insert(r#"{"_data":"8263","ct":5,"ord":1}"#);
        let legacy = insert(r#"{"_data":"8263"}"#);
        let unknown = insert(r#"{"x":1}"#);
        loader.query(&format!("DROP DATABASE {db}")).unwrap();
        known.expect("a PostgreSQL LSN is versioned");
        mongo.expect("a Mongo position with a clusterTime is versioned");
        let e = format!(
            "{:#}",
            unknown.expect_err("a shape of no engine has no version")
        );
        assert!(e.contains("unrecognised __pos shape"), "{e}");
        let e = format!(
            "{:#}",
            legacy.expect_err("a Mongo token alone has no version")
        );
        assert!(e.contains("carries no clusterTime"), "{e}");
        assert!(e.contains("older than the clusterTime stamp"), "{e}");
    }

    /// Through a named collection ClickHouse reads the part itself.
    #[test]
    #[ignore = "live: requires docker compose clickhouse (with dev/clickhouse/named_collections.xml) + minio"]
    fn a_pulled_part_lands_by_column_name_and_a_null_key_refuses() {
        crate::host_env::set("RIVET_CH_PULL_TEST_PASSWORD", "rivet");
        crate::host_env::set("RIVET_CH_PULL_TEST_MINIO_KEY", "minioadmin");
        let db = format!("rivet_chpull_{}", std::process::id());
        let store: crate::config::DestinationConfig = serde_yaml_ng::from_str(
            "{ type: s3, bucket: rivet-qa-ch-pull, region: us-east-1, \
             endpoint: \"http://127.0.0.1:9000\", access_key_env: RIVET_CH_PULL_TEST_MINIO_KEY, \
             secret_key_env: RIVET_CH_PULL_TEST_MINIO_KEY }",
        )
        .expect("an S3 destination");
        let loader = ClickhouseLoader::new(
            "http://127.0.0.1:8123",
            &db,
            "rivet",
            "RIVET_CH_PULL_TEST_PASSWORD",
            store,
        )
        .cdc(true)
        .named_collection(Some("rivet_stand_minio".into()));
        let ps = std::process::Command::new("docker")
            .args(["ps", "--filter", "publish=9000", "--format", "{{.Names}}"])
            .output()
            .expect("spawn `docker ps`");
        let minio = String::from_utf8_lossy(&ps.stdout)
            .lines()
            .next()
            .map(str::to_string)
            .expect("no running container publishes host port 9000 (MinIO)");
        let made = std::process::Command::new("docker")
            .args(["exec", &minio, "sh", "-c"])
            .arg(
                "mc alias set local http://127.0.0.1:9000 minioadmin minioadmin >/dev/null \
                 && mc mb --ignore-existing local/rivet-qa-ch-pull",
            )
            .output()
            .expect("spawn `docker exec`");
        assert!(
            made.status.success(),
            "`mc mb local/rivet-qa-ch-pull` in container `{minio}` failed ({}): {}",
            made.status,
            String::from_utf8_lossy(&made.stderr)
        );
        let write = |name: &str, select: &str| {
            loader
                .query(&format!(
                    "INSERT INTO FUNCTION s3(rivet_stand_minio, filename = 'rivet-qa-ch-pull/{db}/{name}', \
                     format = 'Parquet') {select} SETTINGS s3_truncate_on_insert = 1"
                ))
                .unwrap();
        };
        write(
            "ok.parquet",
            "SELECT 'b' AS v, toInt64(0) AS __seq, '{\"lsn\":\"0/2\"}' AS __pos, toInt64(1) AS id, \
             'update' AS __op UNION ALL SELECT 'a', 0, '{\"lsn\":\"0/1\"}', 1, 'insert' \
             UNION ALL SELECT 'c', 0, '{\"lsn\":\"0/1\"}', 2, 'insert'",
        );
        write(
            "null_key.parquet",
            "SELECT 'x' AS v, CAST(NULL, 'Nullable(Int64)') AS id",
        );
        loader
            .query(&format!("CREATE DATABASE IF NOT EXISTS {db}"))
            .unwrap();
        let specs = [spec("id", RivetType::Int64), spec("v", RivetType::String)];
        let pk = ["id".to_string()];
        let uri = |name: &str| format!("gs://rivet-qa-ch-pull/{db}/{name}");
        let written = loader
            .append_changelog("t", &specs, &[uri("ok.parquet")], &pk, None)
            .unwrap();
        let refused = loader.append_changelog("t", &specs, &[uri("null_key.parquet")], &pk, None);
        loader
            .create_current_view(
                "t",
                &["id"],
                &cdc::CompactOrder::Cdc(crate::config::SourceType::Postgres),
            )
            .unwrap();
        let got = loader
            .query(&format!(
                "SELECT id, v FROM `{db}`.`t` ORDER BY id FORMAT TSV"
            ))
            .unwrap();
        loader.query(&format!("DROP DATABASE {db}")).unwrap();
        assert_eq!(written, 3, "the count is what ClickHouse wrote");
        assert_eq!(
            got, "1\tb\n2\tc",
            "columns matched by name, the later version won"
        );
        let e = format!("{:#}", refused.expect_err("a NULL key must refuse"));
        assert!(e.contains("id") && e.contains("NULL"), "{e}");
    }

    #[test]
    fn a_first_full_load_renames_and_a_later_one_exchanges_then_drops() {
        assert_eq!(
            swap_in(ObjectKind::Absent, "s", "t"),
            [("RENAME TABLE s TO t".to_string(), Repeat::Undelivered, None)]
        );
        assert_eq!(
            swap_in(ObjectKind::Table, "s", "t"),
            [
                (
                    "EXCHANGE TABLES s AND t".to_string(),
                    Repeat::Undelivered,
                    Some("clickhouse_full_after_exchange")
                ),
                ("DROP TABLE IF EXISTS s".to_string(), Repeat::Safe, None)
            ]
        );
        assert_eq!(parse_pair("7\t3\n"), Some((7, 3)));
        assert_eq!(parse_pair("7"), None);
        assert_eq!(parse_pair("x\t3"), None);
    }

    /// The first statement of a remote `http://` loader is refused by code before any socket opens.
    #[test]
    fn a_remote_plaintext_url_is_refused_when_the_client_is_built() {
        let loader = |url: &str| ClickhouseLoader::new(url, "raw", "u", "P", Default::default());
        let e = loader("http://ch.internal:8123/").client().unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_CONFIG_REMOTE_PLAINTEXT")
        );
        let text = format!("{e:#}");
        assert!(text.contains("`ch.internal:8123`"), "{text}");
        assert!(text.contains("load.allow_plaintext: true"), "{text}");
        for ok in ["https://ch.internal:8443", "http://127.0.0.1:8123"] {
            assert!(loader(ok).client().is_ok(), "{ok}");
        }
        assert!(
            loader("http://ch.internal:8123")
                .allow_plaintext(true)
                .client()
                .is_ok()
        );
    }

    /// The pure SQL and naming helpers, each pinned to its exact text.
    #[test]
    fn ddl_names_and_error_trimming_render_exactly() {
        assert_eq!(
            create_table_sql(
                "CREATE TABLE IF NOT EXISTS",
                "`d`.`t`",
                "  `id` Int64",
                "ReplacingMergeTree(__ver)",
                None,
                "(`id`)"
            ),
            "CREATE TABLE IF NOT EXISTS `d`.`t` (\n  `id` Int64\n) ENGINE = ReplacingMergeTree(__ver) \
             ORDER BY (`id`) SETTINGS allow_nullable_key = 1"
        );
        assert_eq!(
            create_table_sql(
                "CREATE TABLE",
                "`d`.`t`",
                "  `id` Int64",
                "MergeTree",
                Some("toYYYYMM(`ts`)"),
                "tuple()"
            ),
            "CREATE TABLE `d`.`t` (\n  `id` Int64\n) ENGINE = MergeTree PARTITION BY toYYYYMM(`ts`) \
             ORDER BY tuple() SETTINGS allow_nullable_key = 1"
        );
        let loader = ClickhouseLoader::new("http://ch:8123/", "raw", "u", "P", Default::default());
        assert_eq!(TargetLoader::fqtn(&loader, "orders"), "raw.orders");
        assert_eq!(loader.quoted("orders"), "`raw`.`orders`");
        assert_eq!(
            loader.system_filter("o'r", "name"),
            "database = 'raw' AND name = 'o\\'r'"
        );
        let long = format!("Code: 60. DB::Exception: x\n{}", "trace\n".repeat(20));
        let trimmed = trim_ch_error(&long);
        assert_eq!(trimmed.lines().count(), 6, "the head, not the stack trace");
        assert!(trimmed.starts_with("Code: 60."));
    }

    #[test]
    fn only_a_plain_key_is_read_by_clickhouse_itself() {
        assert!(pullable("b", "exports/t/snapshot/part-000=1_run.parquet"));
        for key in [
            "t/a?b.parquet",
            "t/a*b.parquet",
            "t/{a,b}.parquet",
            "t/x%20y.parquet",
            "Order Details/p.parquet",
            "Détails/p.parquet",
            "t/a#b.parquet",
        ] {
            assert!(!pullable("b", key), "{key}");
        }
    }

    #[test]
    fn a_pull_reads_the_part_with_the_function_of_its_store() {
        assert_eq!(
            pull_source("nc", "gs", "b", "p/part'1.parquet", None),
            "gcs(nc, filename = 'b/p/part\\'1.parquet', format = 'Parquet')"
        );
        assert_eq!(
            pull_source("nc", "s3", "b", "p/a.parquet", None),
            "s3(nc, filename = 'b/p/a.parquet', format = 'Parquet')"
        );
        assert_eq!(
            pull_source("nc", "az", "c", "p/a.parquet", None),
            "azureBlobStorage(nc, container = 'c', blob_path = 'p/a.parquet', format = 'Parquet')"
        );
        assert_eq!(
            pull_source(
                "nc",
                "s3",
                "b",
                "p/a.parquet",
                Some("`u` Nullable(FixedString(16))")
            ),
            "s3(nc, filename = 'b/p/a.parquet', format = 'Parquet', \
             structure = '`u` Nullable(FixedString(16))')"
        );
    }

    /// A lost answer is resent only where a second run is harmless.
    #[test]
    fn only_a_harmless_repeat_is_resent_and_never_past_the_budget() {
        use Failure::*;
        use Repeat::*;
        for repeat in [Safe, Undelivered] {
            assert!(retry_after(Connect, repeat, 1), "{repeat:?}");
            assert!(retry_after(Connect, repeat, MAX_ATTEMPTS - 1), "{repeat:?}");
            assert!(!retry_after(Connect, repeat, MAX_ATTEMPTS), "{repeat:?}");
            assert!(
                !retry_after(Status(500, Some(349)), repeat, 1),
                "a NULL key"
            );
            assert!(
                !retry_after(Status(400, Some(62)), repeat, 1),
                "a syntax error"
            );
            assert!(!retry_after(Status(403, None), repeat, 1), "auth");
        }
        assert!(retry_after(Transport, Safe, 1));
        assert!(!retry_after(Transport, Undelivered, 1));
        for status in [429, 502, 503, 504] {
            assert!(retry_after(Status(status, None), Safe, 1), "{status}");
            assert!(
                !retry_after(Status(status, None), Undelivered, 1),
                "{status}"
            );
        }
        for code in [202, 252] {
            assert!(retry_after(Status(500, Some(code)), Safe, 1), "{code}");
            assert!(
                !retry_after(Status(500, Some(code)), Undelivered, 1),
                "{code}"
            );
        }
        assert!(!retry_after(Transport, Safe, MAX_ATTEMPTS));
        assert_eq!(MAX_ATTEMPTS, 5);
        assert_eq!(changelog_repeat(true), Safe, "a CDC log collapses copies");
        assert_eq!(
            changelog_repeat(false),
            Undelivered,
            "an incremental log keeps them"
        );
    }

    /// `load.ca_file` is read when the client is built.
    #[test]
    fn a_ca_file_must_exist_and_hold_a_certificate() {
        const CA: &str = "-----BEGIN CERTIFICATE-----
MIIBhzCCAS2gAwIBAgIUWztYYpCs1NyMKmvB7Bax29YmgMowCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNcml2ZXQtdGVzdC1jYTAgFw0yNjA5MjkyMDAyNDJaGA8yMTI2
MDkwNTIwMDI0MlowGDEWMBQGA1UEAwwNcml2ZXQtdGVzdC1jYTBZMBMGByqGSM49
AgEGCCqGSM49AwEHA0IABDnl0o+5mROtcCyvAOytFappXSft92U7GqO9OZ1F3yD+
WIdop7cCa/fMfPgTmZFsU4MUAD+7kclPWub8WFCPikGjUzBRMB0GA1UdDgQWBBSO
1pHNF9NUPaPAMrTPsin0x+VbCDAfBgNVHSMEGDAWgBSO1pHNF9NUPaPAMrTPsin0
x+VbCDAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0gAMEUCIHphUR1wZCCD
XuvoDdmSxlWD2Luc2HNVLlb0+FfdTP66AiEA/kHRfo1HOlxB43y04rUf4ViuH1Fd
J10BsZgn5wxFlM4=
-----END CERTIFICATE-----
";
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, body: &str| {
            let p = dir.path().join(name);
            std::fs::write(&p, body).unwrap();
            p.display().to_string()
        };
        let missing = dir.path().join("absent.pem").display().to_string();
        let err = format!("{:#}", http_client(Some(&missing)).unwrap_err());
        assert!(
            err.contains("cannot read `load.ca_file`") && err.contains(&missing),
            "{err}"
        );
        let junk = write("junk.pem", "not a certificate\n");
        let err = format!("{:#}", http_client(Some(&junk)).unwrap_err());
        assert!(
            err.contains("holds no PEM certificate") && err.contains(&junk),
            "{err}"
        );
        assert!(http_client(Some(&write("ca.pem", CA))).is_ok());
        assert!(http_client(None).is_ok());
        assert_eq!(
            crate::error::error_code(&http_client(Some(&junk)).unwrap_err()),
            Some("RIVET_LOAD_TLS_CA_INVALID")
        );
    }

    /// A full load asks the server to count its swap table before any statement names the target: a wrong count drops the swap table and leaves the target.
    #[test]
    fn a_full_load_swaps_in_only_a_table_the_server_counted_right() {
        const DROP: &str = "DROP TABLE IF EXISTS `d`.`t__rivet_swap`";
        const COUNT: &str =
            "SELECT count() FROM `d`.`t__rivet_swap` SETTINGS select_sequential_consistency = 1";
        crate::host_env::set("RIVET_CH_SWAP_PASSWORD", "x");
        for (expected, drop_status, swapped) in [
            (Some(3), 200, false),
            (Some(3), 500, false),
            (Some(2), 200, true),
            (None, 200, true),
        ] {
            let stand =
                crate::test_stub::http::Stand::start(move |seen, _| match seen.text.as_str() {
                    COUNT => (200, "2".into()),
                    DROP => (drop_status, String::new()),
                    s if s.starts_with("SELECT engine") => (200, "MergeTree".into()),
                    _ => (200, String::new()),
                });
            let loader = ClickhouseLoader::new(
                stand.endpoint(),
                "d",
                "u",
                "RIVET_CH_SWAP_PASSWORD",
                crate::config::DestinationConfig::default(),
            );
            let specs = [spec("id", RivetType::Int64)];
            let got = loader.materialize("t", &specs, &[], expected);
            let sent: Vec<String> = stand.seen().into_iter().map(|r| r.text).collect();
            let case = format!("{expected:?} {drop_status}: {sent:#?}");
            let counted = sent.iter().position(|s| s == COUNT);
            let named = sent.iter().position(|s| s.contains("`d`.`t`"));
            assert!(counted.is_some(), "{case}");
            assert_eq!(named.is_some(), swapped, "{case}");
            assert!(sent.iter().any(|s| s == DROP), "{case}");
            match swapped {
                true => {
                    assert_eq!(got.unwrap(), 2, "the server's count: {case}");
                    assert!(counted < named, "{case}");
                }
                false => assert_eq!(
                    crate::error::error_code(&got.unwrap_err()),
                    Some("RIVET_LOAD_COUNT_MISMATCH"),
                    "a drop that fails hides nothing: {case}"
                ),
            }
        }
    }

    /// Every part is inserted into the named table by its own statement, in order, and the rows returned are the rows the parts hold.
    #[test]
    fn every_part_is_inserted_and_its_rows_are_counted() {
        crate::host_env::set("RIVET_CH_PARTS_PASSWORD", "x");
        let stand = crate::test_stub::http::Stand::start(|_, _| (200, String::new()));
        let loader = ClickhouseLoader::new(
            stand.endpoint(),
            "d",
            "u",
            "RIVET_CH_PARTS_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .named_collection(Some("nc".into()));
        let uris = ["s3://b/one.parquet", "s3://b/two.parquet"].map(String::from);
        let parts = [2, 5].map(|rows| Part {
            rows,
            ..part(&["id"])
        });
        let rows = loader
            .insert_uris("`d`.`t`", &uris, &parts, Repeat::Undelivered, None)
            .unwrap();
        assert_eq!(rows, 7);
        let sent: Vec<String> = stand.seen().into_iter().map(|r| r.query).collect();
        assert_eq!(sent.len(), 2, "{sent:#?}");
        assert!(sent[0].contains("one.parquet"), "{sent:#?}");
        assert!(sent[1].contains("two.parquet"), "{sent:#?}");
    }

    /// In a `Replicated` database every table a load creates is a replicated one, and a plain table there is neither appended to nor renamed.
    #[test]
    fn a_replicated_database_takes_replicated_tables() {
        crate::host_env::set("RIVET_CH_REPLICA_PASSWORD", "x");
        for (database, existing, prefix, refused) in [
            ("Atomic", "MergeTree", "", false),
            ("Replicated", "MergeTree", "Replicated", true),
            ("Replicated", "ReplicatedMergeTree", "Replicated", false),
            ("Replicated", "SharedMergeTree", "Replicated", false),
        ] {
            let stand =
                crate::test_stub::http::Stand::start(move |seen, _| match seen.text.as_str() {
                    s if s.contains("system.databases") => (200, format!("{database}\n")),
                    s if s.starts_with("SELECT engine, sorting_key") => {
                        (200, format!("{existing}\t\t\n"))
                    }
                    s if s.starts_with("SELECT engine") => (200, format!("{existing}\n")),
                    s if s.starts_with("SELECT count()") => (200, "0".into()),
                    _ => (200, String::new()),
                });
            let loader = ClickhouseLoader::new(
                stand.endpoint(),
                "d",
                "u",
                "RIVET_CH_REPLICA_PASSWORD",
                crate::config::DestinationConfig::default(),
            );
            let specs = [spec("id", RivetType::Int64)];
            loader.materialize("t", &specs, &[], None).unwrap();
            let appended = loader.append_changelog("t", &specs, &[], &[], None);
            let adopted = loader.check_adoption("t", &specs, &[], &[]);
            let sent: Vec<String> = stand.seen().into_iter().map(|r| r.text).collect();
            let case = format!("{database} {existing}: {sent:#?}");
            let created: Vec<&String> = sent.iter().filter(|s| s.starts_with("CREATE")).collect();
            assert_eq!(created.len(), if refused { 1 } else { 2 }, "{case}");
            let engine = format!("ENGINE = {prefix}MergeTree ");
            assert!(created.iter().all(|s| s.contains(&engine)), "{case}");
            assert!(!sent.iter().any(|s| s.starts_with("RENAME")), "{case}");
            for (result, said) in [
                (appended.map(|_| ()), "then start the log over"),
                (adopted, "then start the export over"),
            ] {
                let Err(e) = result else {
                    assert!(!refused, "{case}");
                    continue;
                };
                assert!(refused, "{e:#}: {case}");
                assert_eq!(
                    crate::error::error_code(&e),
                    Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT")
                );
                let text = format!("{e:#}");
                assert!(
                    text.contains(said) && text.contains("only on the replica"),
                    "{text}"
                );
            }
        }
    }

    /// An existing log is compared with the load whatever the catalog leaves empty: a log that sorts and partitions by nothing is checked too.
    #[test]
    fn a_log_that_sorts_by_nothing_is_checked_before_an_append() {
        crate::host_env::set("RIVET_CH_LOG_PASSWORD", "x");
        for (held, sorted, refused) in [
            ("Nullable(Int32)", "", true),
            ("Nullable(Int32)", "id", true),
            ("Nullable(Int64)", "", false),
        ] {
            let stand =
                crate::test_stub::http::Stand::start(move |seen, _| match seen.text.as_str() {
                    s if s.starts_with("SELECT engine, sorting_key") => {
                        (200, format!("MergeTree\t{sorted}\t\n"))
                    }
                    s if s.starts_with("SELECT name, type") => (200, format!("id\t{held}\n")),
                    s if s.starts_with("SELECT toTypeName") => (
                        200,
                        "Nullable(String)\tNullable(String)\tNullable(Int64)\tNullable(Int64)\n"
                            .into(),
                    ),
                    _ => (200, String::new()),
                });
            let loader = ClickhouseLoader::new(
                stand.endpoint(),
                "d",
                "u",
                "RIVET_CH_LOG_PASSWORD",
                crate::config::DestinationConfig::default(),
            );
            let specs = [spec("id", RivetType::Int64)];
            let got = loader.append_changelog("t", &specs, &[], &["id".to_string()], None);
            let sent: Vec<String> = stand.seen().into_iter().map(|r| r.text).collect();
            let case = format!("{held} sorted by {sorted:?}: {sent:#?}");
            assert_eq!(got.is_err(), refused, "{case}");
            let writes = sent.iter().any(|s| !s.starts_with("SELECT"));
            assert_eq!(writes, !refused, "{case}");
            let asked = loader.check_adoption("t", &specs, &[], &["id".to_string()]);
            assert_eq!(asked.is_err(), refused, "asked before the rename: {case}");
            for (e, held) in [(got.err(), "`d.t__changes`"), (asked.err(), "`d.t`")] {
                let Some(e) = e else { continue };
                assert_eq!(
                    crate::error::error_code(&e),
                    Some("RIVET_LOAD_TARGET_OBJECT_CONFLICT"),
                    "{case}"
                );
                let said = format!("{e:#}");
                assert!(said.contains(&format!("of {held} is")), "{said}");
            }
        }
    }

    /// The ClickHouse stops before any statement name their codes and stay refusals.
    #[test]
    fn each_clickhouse_stop_before_a_statement_carries_its_code() {
        let loader = ClickhouseLoader::new(
            "http://127.0.0.1:1",
            "d",
            "u",
            "RIVET_CH_UNSET_PASSWORD",
            crate::config::DestinationConfig::default(),
        )
        .cluster_by(vec!["a b".into()]);
        let e = loader.materialize("t", &[], &[], None).unwrap_err();
        assert!(e.is::<crate::load::Refused>(), "{e:#}");
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_IDENTIFIER_UNSAFE")
        );
        let Err(e) = changelog_shape(true, "t", &[], None) else {
            panic!("a CDC log without a key is refused");
        };
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_LOAD_PRIMARY_KEY_MISSING")
        );
    }

    #[test]
    fn a_literal_cannot_break_out_of_its_quotes() {
        assert_eq!(literal("a'b\\c"), r"'a\'b\\c'");
    }
}

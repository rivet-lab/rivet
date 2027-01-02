use crate::config::dial::postgres::POSTGRES;
use lite::Lite as _;
use rusqlite::Connection;

use crate::error::Result;

mod cdc_snapshot_store;
mod checkpoint;
mod command;
pub(crate) mod copy;
mod cursor;
mod file_log;
mod journal_store;
mod kept;
mod keyset_range;
mod lite;
mod load_journal_store;
mod load_lease;
pub use crate::config::unit_name::split_giant;
pub use cdc_snapshot_store::{BaselineRecord, joins_capture};
pub use command::{CommandState, Lent, StateOf};
pub use cursor::{Accepted, Landing, ProgressClaim, ProgressKey, shown_source};
pub use cursor::{FoundTable, incarnation_of_tables, population_of};
pub use load_lease::{LoadLease, NOTHING_DONE, file_token, lock_wait_s, set_lock_wait};
mod load_spec_store;
mod metrics;
mod migrations;
use migrations::{migrate, migrate_pg};
/// The role of each state table, read by the failed-run oracle of the scenario harness (not an API).
#[doc(hidden)]
pub(crate) mod for_tests {
    pub use crate::state::migrations::{TABLE_ROLES, TableRole};
}
mod copied;
mod pg_session;
mod progression;
mod row;
mod run_aggregate;
mod run_shape;
mod run_status_store;
mod schema;
mod shape;
mod slot_position_store;
mod write_turn;

pub use cdc_snapshot_store::BaselineLog;
pub use checkpoint::ChunkRuns;
pub use checkpoint::ChunkTasks;
#[allow(unused_imports)]
pub use checkpoint::{ChunkTaskInfo, StrategySnapshot};
pub use cursor::Cursors;
pub use cursor::Progress;
pub use file_log::PartLog;
#[allow(unused_imports)]
pub use file_log::{DurablePart, FilePart, FileRecord};
pub use journal_store::Journals;
pub use keyset_range::KeysetRanges;
#[allow(unused_imports)]
pub use keyset_range::{KeysetRangePart, KeysetRangeRow};
pub use load_journal_store::Loads;
pub use load_journal_store::{
    DeliveredRun, LeftBehind, LoadRecord, LoadStatus, LoadedRuns, TargetTable,
};
pub use load_lease::Leases;
#[allow(unused_imports)]
pub use load_spec_store::{LoadSpec, LoadSpecColumn};
pub use load_spec_store::{LoadSpecs, LoadedBy};
#[allow(unused_imports)]
pub use metrics::ExportMetric;
pub use metrics::MetricRow;
pub use metrics::Metrics;
pub use metrics::REPAIR_MODE;
pub use progression::Progression;
#[allow(unused_imports)]
pub use progression::{Boundary, ExportProgression};
#[allow(unused_imports)]
pub use run_aggregate::{RunAggregate, RunAggregateEntry};
pub use run_shape::{RunShape, source_table_field};
pub use run_status_store::Runs;
pub use run_status_store::{CleanedBy, OnLeaseLoss, RecordedRun, UnfinishedRuns};
pub use run_status_store::{ContinuedRun, FinishOutcome, RunScope, RunsAt};
pub use schema::Schemas;
#[allow(unused_imports)]
pub use schema::{
    CatalogMark, PendingBaselines, SchemaChange, SchemaColumn, arrow_schema_to_columns,
    schema_change_between, schema_fingerprint,
};
pub use slot_position_store::{SlotPositions, SlotStream};

const STATE_DB_NAME: &str = ".rivet_state.db";

/// Convert SQLite `?N` placeholders to PostgreSQL `$N` style.
pub(super) fn pg_sql(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        let numbered = c == '?' && chars.peek().is_some_and(char::is_ascii_digit);
        out.push(if numbered { '$' } else { c });
    }
    out
}

/// Open a Postgres client for the state backend, honoring the URL's `sslmode`.
pub(super) fn connect_pg(url: &str) -> Result<postgres::Client> {
    let tls = state_url_tls(url)?;
    crate::config::dial::postgres::connect_state(url, tls.as_ref())
        .map_err(|e| state_connect_failed(url, &e))
}

/// [`connect_pg`] for a session that keeps its URL to dial again.
fn connect_pg_again(url: &crate::secret::Secret) -> Result<postgres::Client> {
    connect_pg(url.expose())
}

/// The state backend's refusal of a failed connect, over the verdict the connect seam gave its cause.
fn state_connect_failed(url: &str, cause: &anyhow::Error) -> anyhow::Error {
    let message = format!(
        "state(pg): connect to '{}': {:#}",
        crate::redact::redact_secrets(url),
        cause
    );
    if seeded!("state-connect-verdict-dropped", true, false) {
        return crate::error::coded(crate::error::codes::STATE_BACKEND_FAILED, message);
    }
    crate::error::coded_over(crate::error::codes::STATE_BACKEND_FAILED, message, cause)
}

/// The last `sslmode` value of a state URL, if it names one.
fn url_sslmode(url: &str) -> Option<&str> {
    let query = url.split_once('?').map_or("", |(_, q)| q);
    query
        .split('&')
        .filter_map(|pair| pair.split_once('=').or(Some((pair, ""))))
        .filter(|(key, _)| *key == "sslmode")
        .map(|(_, value)| value)
        .next_back()
}

/// Whether the state URL opts out of TLS itself with `sslmode=disable`.
fn opts_out_of_tls(url: &str) -> bool {
    url_sslmode(url) == Some("disable")
        && seeded!("remote-pg-state-plaintext-refused", url.is_empty(), true)
}

/// The TLS a state URL asks for: its `sslmode`, an explicit plaintext for `sslmode=disable`, and a coded refusal for a remote host whose URL says neither (the source's `tls:` block, which the shared dial names, does not exist for the state).
fn state_url_tls(url: &str) -> Result<Option<crate::config::TlsConfig>> {
    if let Some(tls) = crate::config::url::url_tls(url).1 {
        return Ok(Some(tls));
    }
    if opts_out_of_tls(url) {
        return Ok(Some(crate::config::TlsConfig {
            mode: crate::config::TlsMode::Disable,
            ..Default::default()
        }));
    }
    if !crate::config::url::host_is_loopback(url) {
        let asked = url_sslmode(url).map_or_else(
            || "names no `sslmode`".to_string(),
            |m| format!("says `sslmode={m}`, which rivet cannot negotiate"),
        );
        crate::rivet_bail!(
            crate::error::codes::STATE_URL_TLS_REQUIRED,
            "state(pg): `RIVET_STATE_URL` ('{}') points at a remote host and {asked}, so the \
             state's credentials and cursors would cross the network unencrypted. Add \
             `?sslmode=require` (or `verify-ca` / `verify-full`) with TLS enabled on the state \
             server, or `?sslmode=disable` to accept plaintext on a private network.",
            crate::redact::redact_secrets(url)
        );
    }
    Ok(None)
}

/// Internal storage for the active database connection.
pub(super) enum StateConn {
    Sqlite(rusqlite::Connection),
    Postgres(Box<pg_session::PgSession>),
}

crate::engine::enum_with_variant_names! {
    /// Serialisable reference that identifies a state database without holding a live connection.
    #[derive(Clone)]
    pub enum StateRef {
        Sqlite(std::path::PathBuf),
        Postgres(crate::secret::Secret),
    }
}

/// An error with its cause appended: `postgres::Error` displays only "db error", the server's message is its source.
pub(super) fn pg_detail(e: &dyn std::error::Error) -> String {
    match e.source() {
        Some(cause) => format!("{e}: {cause}"),
        None => e.to_string(),
    }
}

/// `RIVET_STATE_BACKEND_FAILED` for the PostgreSQL state statement `what`, over the server's own verdict.
pub(super) fn pg_failed(what: &str, e: &postgres::Error) -> anyhow::Error {
    let message = format!("{what}: {}", pg_detail(e));
    crate::error::coded_from(
        crate::error::codes::STATE_BACKEND_FAILED,
        &POSTGRES,
        message,
        e,
    )
}

pub(crate) const SQLITE_BUSY_TIMEOUT_MS: i64 = 10_000;

/// Create the state file that is not there yet for its owner alone; SQLite gives its `-wal` and `-shm` the same rights, and names why a file cannot be made.
fn make_private(db_path: &std::path::Path) {
    if db_path.to_string_lossy() == ":memory:" || db_path.exists() {
        return;
    }
    match crate::private_file::create_new(db_path) {
        Ok(_empty) => {}
        Err(e) => {
            log::debug!(target: "rivet::state", "state: {} is left for SQLite to make ({e})", db_path.display())
        }
    }
}

pub(crate) fn open_connection(db_path: &std::path::Path) -> Result<Connection> {
    copied::refuse_a_copied_state(db_path)?;
    make_private(db_path);
    let conn = Connection::open(db_path).map_err(|e| {
        crate::error::coded_driver(
            crate::error::codes::STATE_NOT_WRITABLE,
            &crate::error::NO_DRIVER,
            &if state_dir_exists(db_path) {
                format!("state: cannot open {}", db_path.display())
            } else {
                missing_state_dir_message(db_path)
            },
            e,
        )
    })?;
    if let Err(e) = conn.execute_batch("PRAGMA journal_mode=WAL;") {
        log::warn!(target: "rivet::state",
            "state: WAL journal mode unavailable ({}); \
             running in default mode — concurrent writes may be slower",
            e
        );
    }
    if let Err(e) = conn.execute_batch(&format!(
        "PRAGMA busy_timeout = {};",
        SQLITE_BUSY_TIMEOUT_MS
    )) {
        log::warn!(target: "rivet::state",
            "state: failed to set busy_timeout ({}); \
             concurrent writers may surface SQLITE_BUSY immediately",
            e
        );
    }
    Ok(conn)
}

/// The SQLite file a `RIVET_STATE_URL` of the form `sqlite:<path>` names.
fn sqlite_state_path(url: &str, config_path: &str) -> Option<std::path::PathBuf> {
    let path = url.strip_prefix("sqlite:")?;
    let path = path.strip_prefix("//").unwrap_or(path);
    let path = std::path::Path::new(path);
    Some(if path.is_absolute() {
        path.to_path_buf()
    } else {
        config_dir_of(config_path).join(path)
    })
}

/// The directory a config path's state is anchored to.
fn config_dir_of(config_path: &str) -> &std::path::Path {
    std::path::Path::new(config_path)
        .parent()
        .unwrap_or(std::path::Path::new("."))
}

/// Whether the SQLite file at `path` holds state a run wrote: an export cursor or a run.
fn holds_state(path: &std::path::Path) -> bool {
    state_file_rows(path).is_ok_and(|n| n > 0)
}

/// The cursors and runs the SQLite file at `path` holds (0 for none); a file that is no database is `STATE_FILE_CORRUPT`.
fn state_file_rows(path: &std::path::Path) -> Result<i64> {
    if !path.exists() {
        return Ok(0);
    }
    let read = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .and_then(|c| state_rows(&c));
    match read {
        Ok(n) => Ok(n),
        Err(e)
            if seeded!(
                "state-copy-corrupt-source-read-as-empty",
                false,
                matches!(
                    e.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::NotADatabase | rusqlite::ErrorCode::DatabaseCorrupt)
                )
            ) =>
        {
            Err(crate::error::coded(
                crate::error::codes::STATE_FILE_CORRUPT,
                format!(
                    "state: `{}` is not a readable SQLite database ({e}): the file is CORRUPT, \
                     not empty. Restore it from a backup, or name the file that holds the state \
                     (the config whose `.rivet_state.db` holds it, or its \
                     `RIVET_STATE_URL=sqlite:<path>`)",
                    path.display()
                ),
            ))
        }
        Err(e) if lite::held(&e) => Err(lite::failed(e)),
        Err(_) => Ok(0),
    }
}

/// The export cursors plus the runs a SQLite state holds.
fn state_rows(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT (SELECT COUNT(*) FROM export_state) + (SELECT COUNT(*) FROM run_status)",
        [],
        |r| r.get::<_, i64>(0),
    )
}

/// Refuse a `sqlite:` target that holds nothing while the file beside the config holds this config's state.
fn refuse_a_state_left_behind(beside: &std::path::Path, target: &std::path::Path) -> Result<()> {
    let resolved =
        |p: &std::path::Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let same = |a: &std::path::Path, b: &std::path::Path| resolved(a) == resolved(b);
    if same(beside, target)
        || !holds_state(beside)
        || holds_state(target)
        || seeded!(
            "sqlite-state-url-ignored-or-moved-blind",
            !target.as_os_str().is_empty(),
            false
        )
    {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::STATE_URL_LEAVES_STATE_BEHIND,
        "RIVET_STATE_URL names `{}`, which holds no state, while `{}` beside the config holds this \
         config's cursors and runs: opening the new file would start every export over and leave \
         the load journal behind. Nothing was opened. Copy the state to the new place with every \
         run stopped (`sqlite3 {} \".backup {}\"`, which takes the `-wal` file with it), or unset \
         RIVET_STATE_URL to keep using the file beside the config.",
        target.display(),
        beside.display(),
        beside.display(),
        target.display()
    )
}

/// The one text every site that meets a SQLite state in a missing directory raises.
fn missing_state_dir_message(path: &std::path::Path) -> String {
    format!(
        "state(sqlite): the directory of `{}` does not exist, so no state can be kept there; create the directory or point RIVET_STATE_URL at one that exists",
        path.display()
    )
}

/// Whether the directory a SQLite state file lives in exists.
fn state_dir_exists(path: &std::path::Path) -> bool {
    path.parent()
        .is_some_and(|d| d.as_os_str().is_empty() || d.is_dir())
}

/// The value of `RIVET_STATE_URL`, when it is set.
pub(crate) fn state_url_var() -> Option<crate::secret::Secret> {
    crate::host_env::EnvVar::StateUrl.var().ok().map(Into::into)
}

/// The PostgreSQL state `RIVET_STATE_URL` names, if it names one.
fn named_state_server(url: &crate::secret::Secret) -> Result<Option<&str>> {
    let named = postgres_state_url(url.expose());
    seeded!(
        "state-url-typo-falls-back-to-sqlite",
        Ok(named.ok().flatten()),
        named
    )
}

/// The SQLite file `RIVET_STATE_URL` names for the config at `config_path`, if it names one.
fn named_state_file(url: &crate::secret::Secret, config_path: &str) -> Option<std::path::PathBuf> {
    sqlite_state_path(url.expose(), config_path)
}

/// The PostgreSQL URL a `RIVET_STATE_URL` value names, `None` for an empty one (SQLite).
fn postgres_state_url(url: &str) -> Result<Option<&str>> {
    if url.is_empty() || url.starts_with("sqlite:") {
        return Ok(None);
    }
    if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        return Ok(Some(url));
    }
    let is_scheme = |s: &str| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c))
    };
    let what = match url.split_once("://") {
        Some((scheme, _)) if is_scheme(scheme) => format!("has the scheme `{scheme}://`"),
        _ => "is not a URL".to_string(),
    };
    crate::rivet_bail!(
        crate::error::codes::STATE_URL_SCHEME_UNSUPPORTED,
        "RIVET_STATE_URL {what}; the state backends are PostgreSQL and a SQLite file, and a \
         URL rivet cannot use is not replaced by the file beside the config. No state was \
         opened and nothing was read or written. Set RIVET_STATE_URL to a `postgres://` or \
         `postgresql://` URL or to `sqlite:<path>`, or unset it to keep the state in \
         `{STATE_DB_NAME}` beside the config."
    )
}

/// [`StateStore::names_a_server`] over the variable's value: anything set and not a SQLite file.
fn names_a_server_in(url: Option<&str>) -> bool {
    url.is_some_and(|u| !u.is_empty() && !u.starts_with("sqlite:"))
}

/// Entry point for all persistent state: a SQLite file beside the config, or PostgreSQL when `RIVET_STATE_URL` is set.
pub struct StateStore {
    pub(super) db: Db,
}

/// The connection to the state, and the SQL that runs on either backend.
pub(super) struct Db {
    pub(super) conn: StateConn,
    /// Serialisable reference for reconnection (parallel chunk workers).
    pub(super) state_ref: StateRef,
    /// Whether a [`Db::transaction`] is open on `conn`.
    pub(super) in_tx: std::cell::Cell<bool>,
    /// Whether that transaction is rolled back whatever it does.
    pub(super) rehearses: std::cell::Cell<bool>,
    /// The statements of the open transaction that write.
    pub(super) writes: std::cell::RefCell<Vec<String>>,
    /// What the command was told before.
    pub(super) kept: std::sync::Arc<kept::Kept>,
}

impl StateStore {
    /// Open the appropriate backend.
    pub fn open(config_path: &str) -> Result<Self> {
        if let Some(url) = state_url_var() {
            if let Some(path) = named_state_file(&url, config_path) {
                refuse_a_state_left_behind(&config_dir_of(config_path).join(STATE_DB_NAME), &path)?;
                return Self::open_at_path(&path);
            }
            if let Some(url) = named_state_server(&url)? {
                return Self::open_postgres(url);
            }
        }
        Self::open_sqlite(config_path)
    }

    /// [`StateStore::open`] for a reader: a SQLite state that does not exist yet, in a directory that does, is `None` and is not created, unless it leaves the state beside the config behind.
    pub fn open_if_present(config_path: &str) -> Result<Option<Self>> {
        if !Self::names_a_server() {
            let path = Self::state_db_path(config_path);
            if !path.exists()
                && seeded!(
                    "setup-green-over-dead-state-sqlite-open",
                    true,
                    state_dir_exists(&path)
                )
            {
                let beside = config_dir_of(config_path).join(STATE_DB_NAME);
                seeded!(
                    "check-skips-a-state-left-behind",
                    Ok(()),
                    refuse_a_state_left_behind(&beside, &path)
                )?;
                return Ok(None);
            }
        }
        Self::open(config_path).map(Some)
    }

    /// [`StateStore::open_if_present`] for the state kept beside the config in `config_dir`.
    pub fn open_beside_if_present(config_dir: &std::path::Path) -> Result<Option<Self>> {
        Self::open_if_present(&config_dir.join(STATE_DB_NAME).to_string_lossy())
    }

    /// Whether `RIVET_STATE_URL` names a state server, so the state does not live beside the config.
    pub fn names_a_server() -> bool {
        names_a_server_in(state_url_var().as_ref().map(crate::secret::Secret::expose))
    }

    /// Which state `config_path` uses and that it answers, without creating or migrating it.
    pub fn probe(config_path: &str) -> Result<String> {
        if let Some(url) = state_url_var()
            && let Some(url) = named_state_server(&url)?
        {
            let session = pg_session::PgSession::open(url)?;
            session
                .ask(true, |c| c.simple_query("SELECT 1").map(drop))?
                .map_err(|e| {
                    pg_failed(
                        &format!(
                            "state(pg): '{}' took the connection and not `SELECT 1`",
                            crate::redact::redact_secrets(url)
                        ),
                        &e,
                    )
                })?;
            return Ok(format!(
                "postgres {}",
                seeded!(
                    "state-url-query-password-unmasked",
                    crate::redact::redact_url_passwords(url),
                    crate::redact::redact_secrets(url)
                )
            ));
        }
        let path = Self::state_db_path(config_path);
        refuse_a_state_left_behind(&config_dir_of(config_path).join(STATE_DB_NAME), &path)?;
        copied::refuse_a_copied_state(&path)?;
        if path.exists() {
            let conn =
                Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                    .and_then(|c| {
                        c.query_row("SELECT count(*) FROM sqlite_master", [], |r| {
                            r.get::<_, i64>(0)
                        })
                        .map(|_| c)
                    });
            if let Err(e) = conn
                && seeded!("setup-green-over-dead-state-sqlite", false, true)
            {
                crate::rivet_bail!(
                    crate::error::codes::STATE_BACKEND_FAILED,
                    "state(sqlite): `{}` cannot be read: {e}",
                    path.display()
                );
            }
        } else if !state_dir_exists(&path) {
            crate::rivet_bail!(
                crate::error::codes::STATE_BACKEND_FAILED,
                "{}",
                missing_state_dir_message(&path)
            );
        }
        Ok(format!("sqlite {}", path.display()))
    }

    /// Reopen the store a [`StateRef`] points at.
    pub fn open_at_ref(state_ref: &StateRef) -> Result<Self> {
        match state_ref {
            StateRef::Sqlite(db_path) => {
                let conn = open_connection(db_path)?;
                migrate(&conn)?;
                Ok(Self {
                    db: Db {
                        conn: StateConn::Sqlite(conn),
                        state_ref: StateRef::Sqlite(db_path.clone()),
                        in_tx: Default::default(),
                        rehearses: Default::default(),
                        writes: Default::default(),
                        kept: Default::default(),
                    },
                })
            }
            StateRef::Postgres(url) => Self::open_postgres(url.expose()),
        }
    }

    fn open_sqlite(config_path: &str) -> Result<Self> {
        if config_path.is_empty() {
            crate::rivet_bail!(
                crate::error::codes::INTERNAL_STATE_INVARIANT,
                "state: refusing to open a state database from an EMPTY path — \
                 it would resolve to './{STATE_DB_NAME}' in the current working \
                 directory rather than beside the config. Pass the config path, \
                 or reopen from a StateRef with StateStore::open_at_ref()."
            );
        }
        let config_dir = std::path::Path::new(config_path)
            .parent()
            .unwrap_or(std::path::Path::new("."));
        let db_path = config_dir.join(STATE_DB_NAME);
        let conn = open_connection(&db_path)?;
        migrate(&conn)?;
        Ok(Self {
            db: Db {
                conn: StateConn::Sqlite(conn),
                state_ref: StateRef::Sqlite(db_path),
                in_tx: Default::default(),
                rehearses: Default::default(),
                writes: Default::default(),
                kept: Default::default(),
            },
        })
    }

    fn open_postgres(url: &str) -> Result<Self> {
        static WARNED: std::sync::Once = std::sync::Once::new();
        if is_plaintext_remote(url) && opts_out_of_tls(url) {
            WARNED.call_once(|| {
            log::warn!(target: "rivet::state", 
                "state(pg): plaintext to a remote host, as `sslmode=disable` in RIVET_STATE_URL \
                 asks; use `sslmode=require` (or verify-ca / verify-full) outside a private network"
            );
            });
        }
        let session = pg_session::PgSession::open(url)?;
        session.ask(false, migrate_pg)??;
        Ok(Self {
            db: Db {
                conn: StateConn::Postgres(Box::new(session)),
                state_ref: StateRef::Postgres(url.into()),
                in_tx: Default::default(),
                rehearses: Default::default(),
                writes: Default::default(),
                kept: Default::default(),
            },
        })
    }

    /// Path to `.rivet_state.db` for SQLite deployments.
    pub fn state_db_path(config_path: &str) -> std::path::PathBuf {
        state_url_var()
            .and_then(|url| named_state_file(&url, config_path))
            .unwrap_or_else(|| config_dir_of(config_path).join(STATE_DB_NAME))
    }

    /// Serialisable connection reference for parallel chunk workers.
    pub fn state_ref(&self) -> &StateRef {
        &self.db.state_ref
    }

    /// In-memory SQLite store for unit tests.
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory().lite()?;
        migrate(&conn)?;
        Ok(Self {
            db: Db {
                conn: StateConn::Sqlite(conn),
                state_ref: StateRef::Sqlite(std::path::PathBuf::from(":memory:")),
                in_tx: Default::default(),
                rehearses: Default::default(),
                writes: Default::default(),
                kept: Default::default(),
            },
        })
    }

    /// What the store knows of the baselines of a change stream.
    pub fn baselines(&self) -> BaselineLog<'_> {
        BaselineLog { store: self }
    }

    /// What the store knows of the replication slots its change streams read.
    pub fn slot_positions(&self) -> SlotPositions<'_> {
        SlotPositions { store: self }
    }

    /// The runs of chunked exports.
    pub fn chunk_runs(&self) -> ChunkRuns<'_> {
        ChunkRuns { store: self }
    }

    /// The chunks of a chunked run.
    pub fn chunk_tasks(&self) -> ChunkTasks<'_> {
        ChunkTasks { store: self }
    }

    /// The stored cursors.
    pub fn cursors(&self) -> Cursors<'_> {
        Cursors { store: self }
    }

    /// Whose stored progress a run may go on from.
    pub fn progress(&self) -> Progress<'_> {
        Progress { store: self }
    }

    /// The files the runs wrote.
    pub fn parts(&self) -> PartLog<'_> {
        PartLog { store: self }
    }

    /// The journals of the runs.
    pub fn journals(&self) -> Journals<'_> {
        Journals { store: self }
    }

    /// The key ranges of a parallel keyset run.
    pub fn keyset_ranges(&self) -> KeysetRanges<'_> {
        KeysetRanges { store: self }
    }

    /// The loads into a warehouse.
    pub fn loads(&self) -> Loads<'_> {
        Loads { store: self }
    }

    /// The leases two loads of one table wait on.
    pub fn leases(&self) -> Leases<'_> {
        Leases { store: self }
    }

    /// What a run recorded for its load.
    pub fn load_specs(&self) -> LoadSpecs<'_> {
        LoadSpecs { store: self }
    }

    /// What the runs measured.
    pub fn metrics(&self) -> Metrics<'_> {
        Metrics { store: self }
    }

    /// How far each export has committed and verified.
    pub fn progression(&self) -> Progression<'_> {
        Progression { store: self }
    }

    /// The schema and the value shape an export had last.
    pub fn schemas(&self) -> Schemas<'_> {
        Schemas { store: self }
    }

    /// The status of the runs.
    pub fn runs(&self) -> Runs<'_> {
        Runs { store: self }
    }

    /// Rewrite a SQLite state DB without its free pages; `(bytes_before, bytes_after)`, `None` on Postgres.
    pub fn vacuum(&self) -> Result<Option<(i64, i64)>> {
        let StateConn::Sqlite(c) = &self.db.conn else {
            return Ok(None);
        };
        let size = || -> Result<i64> {
            c.query_row(
                "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
                [],
                |r| r.get(0),
            )
            .lite()
        };
        let before = size()?;
        c.execute_batch("VACUUM;").lite()?;
        c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .lite()?;
        Ok(Some((before, size()?)))
    }

    /// Run raw SQL on an in-memory store, to put it in a state no product path reaches.
    #[cfg(any(test, feature = "testkit"))]
    pub fn exec_for_test(&self, sql: &str) {
        if let StateConn::Sqlite(c) = &self.db.conn {
            c.execute_batch(sql)
                .unwrap_or_else(|e| test_panic!("{e:?}"));
        }
    }

    /// Open a SQLite store at an explicit file path (tests that need a file-backed store another connection can reopen).
    pub fn open_at_path(db_path: &std::path::Path) -> Result<Self> {
        let conn = open_connection(db_path)?;
        migrate(&conn)?;
        Ok(Self {
            db: Db {
                conn: StateConn::Sqlite(conn),
                state_ref: StateRef::Sqlite(db_path.to_path_buf()),
                in_tx: Default::default(),
                rehearses: Default::default(),
                writes: Default::default(),
                kept: Default::default(),
            },
        })
    }
}

/// A state URL that reaches a non-loopback host without an `sslmode` asking for TLS.
fn is_plaintext_remote(url: &str) -> bool {
    !crate::config::url::host_is_loopback(url) && crate::config::url::url_tls(url).1.is_none()
}

#[cfg(test)]
mod vacuum {
    use crate::state::StateStore;

    #[test]
    fn vacuum_returns_the_free_pages_and_keeps_every_row() {
        let dir = tempfile::tempdir().unwrap();
        let s = StateStore::open_at_path(&dir.path().join("state.db")).unwrap();
        s.exec_for_test(
            "CREATE TABLE junk (b BLOB);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
             INSERT INTO junk SELECT randomblob(1000) FROM n;
             DELETE FROM junk WHERE rowid > 10;",
        );
        let (before, after) = s.vacuum().unwrap().unwrap();
        assert!(
            before > 1_500_000 && after < before / 4,
            "{before} -> {after}"
        );
        let left =
            s.db.query_opt("SELECT COUNT(*) FROM junk", &[], |r| r.i64(0))
                .unwrap();
        assert_eq!(left, Some(10));
    }
}

#[cfg(test)]
mod plaintext_remote_warning {
    use crate::state::is_plaintext_remote;

    #[test]
    fn only_a_remote_host_without_tls_is_plaintext_remote() {
        assert!(is_plaintext_remote("postgres://u:p@db.example.com/s"));
        assert!(!is_plaintext_remote(
            "postgres://u:p@db.example.com/s?sslmode=require"
        ));
        assert!(!is_plaintext_remote("postgres://u:p@localhost/s"));
        assert!(!is_plaintext_remote("postgres://u:p@127.0.0.1:5432/s"));
        assert!(!is_plaintext_remote("postgres://u:p@[::1]:5432/s"));
        assert!(
            is_plaintext_remote("postgres://u:localhost@db.example.com/s"),
            "a password that spells a loopback name is not a loopback host"
        );
    }
}

#[cfg(test)]
mod state_url_guard {
    use crate::state::postgres_state_url;

    #[test]
    fn a_postgres_url_in_either_spelling_is_the_postgres_backend_and_an_empty_one_is_sqlite() {
        for url in ["postgres://u:p@h:5432/s", "postgresql://u:p@h/s"] {
            assert_eq!(postgres_state_url(url).unwrap(), Some(url));
        }
        assert_eq!(postgres_state_url("").unwrap(), None);
    }

    #[test]
    fn any_other_state_url_is_refused_by_code_with_both_remedies_and_no_secret() {
        let cases = [
            (
                "postgre://u:hunter2@h:5432/s",
                "has the scheme `postgre://`",
            ),
            ("mysql+ssl://u:hunter2@h/s", "has the scheme `mysql+ssl://`"),
            ("postgres", "is not a URL"),
            ("postgresql:/u:hunter2@h/s", "is not a URL"),
            ("u:hunter2@h:5432/s", "is not a URL"),
            ("hunter2 x://h/s", "is not a URL"),
            ("://h/s", "is not a URL"),
            (" ", "is not a URL"),
        ];
        for (url, what) in cases {
            let err = postgres_state_url(url).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_URL_SCHEME_UNSUPPORTED"),
                "{url}"
            );
            assert_eq!(crate::error::classify_exit(&err), 1, "{url}");
            let said = err.to_string();
            assert_eq!(
                said,
                format!(
                    "RIVET_STATE_URL {what}; the state backends are PostgreSQL and a SQLite \
                     file, and a URL rivet cannot use is not replaced by the file beside the \
                     config. No state was opened and nothing was read or written. Set \
                     RIVET_STATE_URL to a `postgres://` or `postgresql://` URL or to \
                     `sqlite:<path>`, or unset it to keep the state in `.rivet_state.db` beside \
                     the config."
                ),
                "{url}"
            );
            assert!(!said.contains("hunter2"), "{said}");
        }
    }
}

#[cfg(test)]
mod empty_state_path_guard {
    use crate::state::{StateStore, connect_pg};

    /// An empty config path must FAIL the open, not resolve to the CWD.
    #[test]
    fn an_empty_path_and_a_refused_state_connection_carry_their_codes() {
        let err = StateStore::open("")
            .err()
            .expect("an empty path is refused");
        crate::error::assert_coded(&err, "RIVET_INTERNAL_STATE_INVARIANT", 6);
        let err = connect_pg("postgres://u:p@127.0.0.1:1/db")
            .err()
            .expect("nothing listens on port 1");
        crate::error::assert_coded(&err, "RIVET_STATE_BACKEND_FAILED", 2);
    }

    #[test]
    fn an_empty_config_path_is_refused_rather_than_resolved_to_the_cwd() {
        let msg = match StateStore::open("") {
            Ok(_) => panic!(
                "an empty path must not open a store — it silently becomes \
                 ./.rivet_state.db in the process CWD"
            ),
            Err(e) => e.to_string(),
        };
        assert!(
            msg.contains("EMPTY path"),
            "the error must name the cause, not just fail: {msg}"
        );
        assert!(
            msg.contains("open_at_ref"),
            "…and name the seam that replaces it, since every caller that hits \
             this is a worker that already holds a StateRef: {msg}"
        );
    }

    /// A REAL path with no parent component still works.
    #[test]
    fn a_bare_filename_still_opens_beside_itself() {
        let d = tempfile::tempdir().unwrap();
        let cfg = d.path().join("rivet.yaml");
        std::fs::write(&cfg, "exports: []").unwrap();
        assert!(
            StateStore::open(cfg.to_str().unwrap()).is_ok(),
            "a real config path must still open"
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::state::{make_private, open_connection};
    /// A new state file is its owner's alone, one that is there keeps its rights, and the in-memory name makes no file.
    #[cfg(unix)]
    #[test]
    fn a_new_state_file_is_its_owners_and_memory_makes_none() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("s.db");
        let mode = || std::fs::metadata(&db).unwrap().permissions().mode() & 0o777;
        drop(open_connection(&db).unwrap());
        assert_eq!(mode(), 0o600);
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o640)).unwrap();
        drop(open_connection(&db).unwrap());
        assert_eq!(mode(), 0o640);
        let memory = std::path::Path::new(":memory:");
        make_private(memory);
        assert!(!memory.exists());
    }

    /// A reader's open creates no SQLite file, returns `None` while none exists in an existing directory, refuses a missing directory, and opens the file that does exist.
    #[test]
    fn open_if_present_creates_nothing_and_opens_what_exists() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("r.yaml");
        std::fs::write(&cfg, "x: 1\n").unwrap();
        let cfg = cfg.to_str().unwrap();
        assert!(StateStore::open_if_present(cfg).unwrap().is_none());
        assert!(!dir.path().join(".rivet_state.db").exists());
        StateStore::open(cfg).unwrap();
        assert!(StateStore::open_if_present(cfg).unwrap().is_some());

        let gone = dir.path().join("missing").join("c.yaml");
        let err = StateStore::open_if_present(gone.to_str().unwrap())
            .err()
            .expect("a state in a directory that does not exist is refused, not absent");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_NOT_WRITABLE"),
            "{err:#}"
        );
        assert!(
            format!("{err:#}").contains("does not exist, so no state can be kept there"),
            "{err:#}"
        );
        assert!(!dir.path().join("missing").exists());
    }

    /// Round-10 mutants: the NOTADB `||` in the migrate-lock error split was un-graded.
    #[test]
    fn a_garbage_state_db_reports_corruption_not_a_phantom_process() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("r.yaml");
        std::fs::write(&cfg, "x: 1\n").unwrap();
        std::fs::write(dir.path().join(".rivet_state.db"), b"garbage-not-a-db").unwrap();
        let err = match StateStore::open(cfg.to_str().unwrap()) {
            Err(e) => format!("{e:#}"),
            Ok(_) => panic!("garbage bytes must refuse"),
        };
        assert!(
            err.contains("CORRUPT"),
            "the operator must be told the file is corrupt, never to wait on a \
             phantom migrating process: {err}"
        );
        assert!(!err.contains("wait for it to finish"), "{err}");
    }

    use crate::state::{StateRef, StateStore, pg_detail, pg_sql, state_connect_failed};

    /// A state host that does not resolve exits as the source host does, by the verdict the connect seam gave.
    #[test]
    fn a_state_host_that_cannot_resolve_exits_as_a_source_host_does() {
        let url = "postgres://u:p@db.invalid:5432/d";
        let lookup = "error connecting to server: failed to lookup address information";
        for kind in [
            std::io::ErrorKind::Other,
            std::io::ErrorKind::ConnectionRefused,
        ] {
            let failed = std::io::Error::new(kind, lookup);
            let cause = rivet_core::facade::unreachable::cause_by_wire(
                &crate::error::NO_DRIVER,
                url,
                &failed,
            );
            let source = source_failed(
                url,
                cause,
                crate::error::Said::by(&crate::error::NO_DRIVER, &failed),
            );
            let state = state_connect_failed(url, &source);
            assert_eq!(crate::error::classify_exit(&source), 2, "{kind:?}");
            assert_eq!(crate::error::classify_exit(&state), 2, "{kind:?}");
            assert_eq!(
                crate::error::error_code(&state),
                Some("RIVET_STATE_BACKEND_FAILED"),
                "{kind:?}"
            );
        }
    }

    /// A state connect that failed for any other reason exits as the same failure on the source side does.
    #[test]
    fn a_state_connect_that_failed_otherwise_exits_as_the_source_side_does() {
        let url = "postgres://u:p@db.example:5432/d";
        for cause in crate::error::ConnectCause::ALL {
            let said = crate::error::Said::of(&test_anyhow!("db error"));
            let source = source_failed(url, cause, said);
            let state = state_connect_failed(url, &source);
            assert_eq!(
                crate::error::classify_exit(&state),
                crate::error::classify_exit(&source),
                "{cause:?}"
            );
        }
    }

    /// The failed dial of a PostgreSQL source at `url`.
    fn source_failed(
        url: &str,
        cause: crate::error::ConnectCause,
        said: crate::error::Said,
    ) -> anyhow::Error {
        let engine = crate::config::SourceType::Postgres;
        crate::config::dial::source_dial_failed(engine, url, cause, said)
    }

    #[test]
    fn pg_sql_converts_placeholders() {
        assert_eq!(
            pg_sql("SELECT ?1, ?2 FROM t WHERE x = ?3"),
            "SELECT $1, $2 FROM t WHERE x = $3"
        );
        assert_eq!(
            pg_sql("INSERT INTO t VALUES (?1, ?2)"),
            "INSERT INTO t VALUES ($1, $2)"
        );
        assert_eq!(pg_sql("no placeholders"), "no placeholders");
        assert_eq!(pg_sql("?10 AND ?11"), "$10 AND $11");
    }

    /// Only `?` followed by a digit is a placeholder; a bare `?` stays, at the end of the text too.
    #[test]
    fn a_question_mark_without_a_digit_is_not_a_placeholder() {
        assert_eq!(pg_sql("WHERE a ? b"), "WHERE a ? b");
        assert_eq!(pg_sql("WHERE a = ?1 OR b ?"), "WHERE a = $1 OR b ?");
        assert_eq!(pg_sql("?"), "?");
        assert_eq!(pg_sql(""), "");
    }

    /// The SQLite state file sits in the config's own directory, whatever the config is called.
    #[test]
    fn the_sqlite_state_file_lives_beside_the_config() {
        use std::path::Path;
        assert_eq!(
            StateStore::state_db_path("/etc/rivet/prod.yaml"),
            Path::new("/etc/rivet/.rivet_state.db")
        );
        assert_eq!(
            StateStore::state_db_path("configs/nightly.yaml"),
            Path::new("configs/.rivet_state.db")
        );
        assert_eq!(
            StateStore::state_db_path("rivet.yaml"),
            Path::new(".rivet_state.db")
        );

        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("r.yaml");
        let named = StateStore::state_db_path(cfg.to_str().unwrap());
        assert!(!named.exists());
        let store = StateStore::open_sqlite(cfg.to_str().unwrap()).unwrap();
        assert!(
            named.is_file(),
            "the path the CLI names must be the file the store created: {}",
            named.display()
        );
        assert!(
            matches!(store.state_ref(), StateRef::Sqlite(opened) if *opened == named),
            "the store must be the SQLite file at {}",
            named.display()
        );
    }

    #[test]
    fn pg_detail_appends_the_cause_the_error_itself_does_not_print() {
        #[derive(Debug)]
        struct Outer(std::io::Error);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("db error")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let e = Outer(std::io::Error::other(
            "ERROR: column \"columns_json\" does not exist",
        ));
        assert_eq!(
            pg_detail(&e),
            "db error: ERROR: column \"columns_json\" does not exist"
        );
        assert_eq!(pg_detail(&std::io::Error::other("plain")), "plain");
    }

    /// Every spelling of a query-pair password the general redactor masks, with the key's own case kept.
    const QUERY_PASSWORD_URLS: [&str; 8] = [
        "postgresql://rivet@127.0.0.1:5433/postgres?password=Qp7ZkSecret",
        "postgresql://rivet@127.0.0.1:5433/postgres?sslmode=disable&password=Qp7ZkSecret&application_name=x",
        "postgresql://rivet@127.0.0.1:5433/postgres?PASSWORD=Qp7ZkSecret",
        "postgresql://rivet@127.0.0.1:5433/postgres?Password=Qp7ZkSecret&options=-csearch_path%3Dp",
        "postgresql://rivet@127.0.0.1:5433/postgres?sslpassword=Qp7ZkSecret",
        "postgresql://rivet@127.0.0.1:5433/postgres?passwd=Qp7ZkSecret",
        "postgresql://rivet@127.0.0.1:5433/postgres?pwd=Qp7ZkSecret",
        "postgresql://rivet:Un7Secret@127.0.0.1:5433/postgres?password=Qp7ZkSecret",
    ];

    #[test]
    fn a_state_url_query_password_is_masked_in_every_spelling() {
        for url in QUERY_PASSWORD_URLS {
            let out = crate::redact::redact_secrets(url);
            assert!(
                !out.contains("Qp7ZkSecret") && !out.contains("Un7Secret"),
                "{url} -> {out}"
            );
        }
    }
}

#[cfg(test)]
mod probe_tests {
    use crate::state::StateStore;

    /// `probe` names the SQLite file beside the config, and refuses one it cannot read or a directory that does not exist, creating nothing.
    #[test]
    fn a_sqlite_probe_names_the_file_and_refuses_what_it_cannot_read() {
        if crate::host_env::EnvVar::StateUrl
            .var()
            .is_ok_and(|u| !u.is_empty())
        {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("c.yaml");
        let cfg = cfg.to_str().unwrap();
        let at = StateStore::probe(cfg).unwrap();
        assert_eq!(
            at,
            format!("sqlite {}", dir.path().join(".rivet_state.db").display())
        );
        assert!(
            !dir.path().join(".rivet_state.db").exists(),
            "the probe creates nothing"
        );

        std::fs::write(
            dir.path().join(".rivet_state.db"),
            b"not a database at all, just text",
        )
        .unwrap();
        let err = StateStore::probe(cfg).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_BACKEND_FAILED"),
            "{err:#}"
        );

        let gone = dir.path().join("missing").join("c.yaml");
        let err = StateStore::probe(gone.to_str().unwrap()).unwrap_err();
        assert!(format!("{err:#}").contains("does not exist"), "{err:#}");

        std::fs::remove_file(dir.path().join(".rivet_state.db")).unwrap();
        StateStore::open(cfg).unwrap();
        assert!(StateStore::probe(cfg).unwrap().starts_with("sqlite "));
    }
}

#[cfg(test)]
mod state_url_tls_tests {
    use crate::config::TlsMode;
    use crate::state::state_url_tls;

    #[test]
    fn a_remote_state_url_without_sslmode_is_refused_with_the_state_remedies() {
        for url in [
            "postgresql://u:p@10.0.0.5:5432/s",
            "postgresql://u:p@db.internal/s?sslmode=prefer",
            "postgresql://u:p@db.internal/s?sslmode=disable&sslmode=allow",
        ] {
            let err = state_url_tls(url).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_STATE_URL_TLS_REQUIRED"),
                "{url}: {err:#}"
            );
            assert_eq!(crate::error::classify_exit(&err), 5, "{url}");
            let text = format!("{err:#}");
            assert!(
                text.contains("?sslmode=require") && text.contains("?sslmode=disable"),
                "{text}"
            );
            assert!(
                !text.contains("source.tls") && !text.contains(":p@"),
                "{text}"
            );
        }
    }

    #[test]
    fn sslmode_disable_is_the_operators_opt_out_on_any_host() {
        for url in [
            "postgresql://u:p@10.0.0.5:5432/s?sslmode=disable",
            "postgresql://u:p@db.internal/s?connect_timeout=5&sslmode=disable",
            "postgresql://u:p@db.internal/s?sslmode=require&sslmode=disable",
        ] {
            let tls = state_url_tls(url).unwrap().expect("an explicit plaintext");
            assert_eq!(tls.mode, TlsMode::Disable, "{url}");
            crate::config::dial::require_tls_or_loopback(url, Some(&tls)).unwrap();
        }
    }

    #[test]
    fn loopback_stays_plaintext_and_an_enforced_sslmode_negotiates() {
        assert!(
            state_url_tls("postgresql://u:p@127.0.0.1:5433/s")
                .unwrap()
                .is_none()
        );
        assert!(
            state_url_tls("postgresql://u:p@localhost/s")
                .unwrap()
                .is_none()
        );
        let tls = state_url_tls("postgresql://u:p@db.internal/s?sslmode=verify-full")
            .unwrap()
            .unwrap();
        assert_eq!(tls.mode, TlsMode::VerifyFull);
    }
}

#[cfg(test)]
mod names_a_server_tests {
    use crate::state::{StateStore, names_a_server_in};

    #[test]
    fn a_server_is_named_by_any_set_url_but_a_sqlite_file() {
        assert!(!names_a_server_in(None));
        assert!(!names_a_server_in(Some("")));
        assert!(!names_a_server_in(Some("sqlite:/var/lib/rivet/state.db")));
        assert!(names_a_server_in(Some("postgresql://u@db/s")));
    }

    /// The wrapper reads `RIVET_STATE_URL`: checked here against the value this process has, and, when it has none, once more in a child of this test binary that has a PostgreSQL URL.
    #[test]
    fn names_a_server_reads_rivet_state_url() {
        let url = crate::host_env::EnvVar::StateUrl.var().ok();
        assert_eq!(
            StateStore::names_a_server(),
            names_a_server_in(url.as_deref())
        );
        if url.is_none() {
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "state::names_a_server_tests::names_a_server_reads_rivet_state_url",
                    "--test-threads",
                    "1",
                ])
                .env("RIVET_STATE_URL", "postgresql://u@db/s")
                .output()
                .unwrap();
            assert!(
                child.status.success()
                    && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
                "{}{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
        }
    }
}

#[cfg(test)]
mod sqlite_state_url_tests {
    use crate::state::{
        StateStore, holds_state, postgres_state_url, refuse_a_state_left_behind, sqlite_state_path,
        state_file_rows,
    };

    #[test]
    fn a_sqlite_url_names_its_file_and_a_relative_one_is_anchored_to_the_config() {
        let cfg = "/etc/rivet/app.yaml";
        let p = |u: &str| sqlite_state_path(u, cfg);
        assert_eq!(
            p("sqlite:/var/lib/rivet/state.db"),
            Some("/var/lib/rivet/state.db".into())
        );
        assert_eq!(
            p("sqlite:///var/lib/rivet/state.db"),
            Some("/var/lib/rivet/state.db".into())
        );
        assert_eq!(
            p("sqlite:state/app.db"),
            Some("/etc/rivet/state/app.db".into())
        );
        assert_eq!(p("postgresql://u@h/s"), None);
        assert_eq!(p(""), None);
        assert_eq!(postgres_state_url("sqlite:/x.db").unwrap(), None);
    }

    #[test]
    fn a_sqlite_url_that_leaves_the_state_beside_the_config_behind_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let beside = dir.path().join(".rivet_state.db");
        let target = dir.path().join("other").join("state.db");
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        refuse_a_state_left_behind(&beside, &target).unwrap();
        let s = StateStore::open_at_path(&beside).unwrap();
        s.cursors().update_legacy("orders", "42").unwrap();
        drop(s);
        let err = refuse_a_state_left_behind(&beside, &target).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_URL_LEAVES_STATE_BEHIND")
        );
        assert_eq!(crate::error::classify_exit(&err), 5);
        refuse_a_state_left_behind(&beside, &beside).unwrap();
        std::fs::copy(&beside, &target).unwrap();
        refuse_a_state_left_behind(&beside, &target).unwrap();
    }

    /// `holds_state` at its threshold: a migrated state with no row holds nothing, one cursor row is state.
    #[test]
    fn a_state_holds_something_from_its_first_row() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("s.db");
        assert!(!holds_state(&db), "no file");
        let s = StateStore::open_at_path(&db).unwrap();
        assert!(!holds_state(&db), "a migrated state with no row");
        s.cursors().update_legacy("orders", "1").unwrap();
        assert!(holds_state(&db), "one cursor row");
    }

    /// A file that is no database holds no state for the left-behind guard, and is `STATE_FILE_CORRUPT` for a reader that asks.
    #[test]
    fn a_file_that_is_no_database_is_corrupt_for_the_reader_and_empty_for_the_guard() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("s.db");
        std::fs::write(&db, "not a sqlite database ".repeat(60)).unwrap();
        assert!(!holds_state(&db));
        let err = state_file_rows(&db).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_FILE_CORRUPT")
        );
        assert_eq!(state_file_rows(&dir.path().join("none.db")).unwrap(), 0);
    }

    /// A state file another program holds is a failure to retry, never a file without rows.
    #[test]
    fn a_state_file_another_program_holds_is_not_read_as_empty() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("held.db");
        let holder = rusqlite::Connection::open(&db).unwrap();
        holder
            .execute_batch(
                "CREATE TABLE export_state (n); CREATE TABLE run_status (n); \
                 INSERT INTO export_state VALUES (1); BEGIN EXCLUSIVE;",
            )
            .unwrap();
        let err = state_file_rows(&db).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_STATE_BACKEND_FAILED", 2);
        holder.execute_batch("COMMIT;").unwrap();
        assert_eq!(state_file_rows(&db).unwrap(), 1);
    }

    /// Each condition that lets a `sqlite:` target open, alone.
    #[test]
    fn each_reason_to_open_a_sqlite_target_is_enough_on_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let beside = dir.path().join(".rivet_state.db");
        let s = StateStore::open_at_path(&beside).unwrap();
        s.cursors().update_legacy("orders", "1").unwrap();
        drop(s);
        let sub = dir.path().join("sub");
        std::fs::create_dir(&sub).unwrap();
        let respelled = sub
            .join(std::path::Component::ParentDir)
            .join(".rivet_state.db");
        refuse_a_state_left_behind(&beside, &respelled).unwrap();
        let empty_dir = tempfile::tempdir().unwrap();
        refuse_a_state_left_behind(
            &empty_dir.path().join(".rivet_state.db"),
            &empty_dir.path().join("t.db"),
        )
        .unwrap();
        let both = dir.path().join("both.db");
        let t = StateStore::open_at_path(&both).unwrap();
        t.cursors().update_legacy("orders", "2").unwrap();
        drop(t);
        refuse_a_state_left_behind(&beside, &both).unwrap();
        let err = refuse_a_state_left_behind(&beside, &dir.path().join("new.db")).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_URL_LEAVES_STATE_BEHIND")
        );
    }
}

#[cfg(test)]
mod open_refusal {
    use crate::state::StateStore;

    #[test]
    fn an_unopenable_sqlite_file_stops_with_state_not_writable() {
        let dir = tempfile::tempdir().unwrap();
        let err = StateStore::open_at_path(&dir.path().join("missing-dir/x.db"))
            .err()
            .expect("the open must be refused");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_NOT_WRITABLE")
        );
        assert!(err.to_string().contains("missing-dir"), "{err:#}");
    }
}

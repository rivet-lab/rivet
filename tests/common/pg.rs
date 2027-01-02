//! Postgres test helpers: connection, RAII table guard, canonical seeders.

#![allow(dead_code)]

use postgres::{Client as PgClient, NoTls};

use crate::common::env;
use crate::common::env::POSTGRES_URL;
use crate::common::need::{self, Sole};
use crate::common::unique_name;
use rivet::config::SourceType;

/// Open a fresh Postgres connection to the primary instance.  Panics on
/// failure with the driver's message — callers declare `needs::<Postgres>()`
/// first to get an actionable error if the stack is down.
pub fn pg_connect() -> PgClient {
    crate::common::drove(SourceType::Postgres);
    PgClient::connect(POSTGRES_URL, NoTls).expect("connect to postgres")
}

/// A schema of its own on the live postgres DB, dropped on drop; `url()` reaches it first through `search_path`.
pub struct ScratchSchema {
    pub name: String,
}

impl ScratchSchema {
    /// Create `<tag>_<unique>`, lowercased.
    pub fn new(tag: &str) -> Self {
        let name = unique_name(tag).to_lowercase();
        pg_connect()
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {name} CASCADE; CREATE SCHEMA {name}"
            ))
            .expect("create the scratch schema");
        Self { name }
    }
    /// The primary URL whose session `search_path` is this schema, then `public`.
    pub fn url(&self) -> String {
        format!(
            "{POSTGRES_URL}?options=-c%20search_path%3D{},public",
            self.name
        )
    }
}

impl Drop for ScratchSchema {
    fn drop(&mut self) {
        let _ = PgClient::connect(POSTGRES_URL, NoTls).and_then(|mut c| {
            c.batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.name))
        });
    }
}

/// Make the catalog estimate `rows` rows for `table`, kept by turning autovacuum off on it: a table the planner thinks is that large.
pub fn pg_catalog_says_rows(c: &mut PgClient, table: &str, rows: i64) {
    c.batch_execute(&format!(
        "ALTER TABLE {table} SET (autovacuum_enabled = false);
         UPDATE pg_class SET reltuples = {rows} WHERE oid = '{table}'::regclass;"
    ))
    .expect("set the catalog row estimate (the stand's rivet role is a superuser)");
}

/// RAII handle that drops the table on test exit (panic-safe via `Drop`).
/// Without this, a test that seeds `orders_xyz` and then fails leaves the
/// table behind, polluting the next run.
pub struct PgTable {
    name: String,
    /// The instance the table LIVES on — Drop must connect here, not to a
    /// hardcoded primary (r4 bughunt: CDC-instance tables were never dropped).
    url: String,
}

impl PgTable {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Wrap an already-created table (custom schema, seeded by the test itself)
    /// in the RAII drop guard, so tests that need a non-canonical shape don't
    /// roll their own `DropPgTable`. The table is dropped on guard drop.
    pub fn adopt(name: String) -> Self {
        Self::adopt_on(POSTGRES_URL, name)
    }

    /// Adopt a table living on a NON-primary instance (pg-cdc :5434). The Drop
    /// guard connects to the STORED url — it hardcoded :5432 for years, so
    /// every CDC-instance table was "dropped" on the wrong server where IF
    /// EXISTS made it a silent no-op and the isolation instance accumulated
    /// fixtures unboundedly (r4 bughunt; the Slot guard always did this right).
    pub fn adopt_on(url: &str, name: String) -> Self {
        PgTable {
            name,
            url: url.to_string(),
        }
    }
}

impl Drop for PgTable {
    fn drop(&mut self) {
        // Best-effort cleanup: if the drop fails we've already caused more
        // damage than this can unwind.  Do NOT panic from Drop.
        if let Ok(mut c) = PgClient::connect(&self.url, NoTls) {
            let _ = c.execute(&format!("DROP TABLE IF EXISTS {}", self.name), &[]);
        }
    }
}

/// The stand server's `postgres` database: a second source beside `rivet` for a same-named table.
pub fn pg_other_database_url() -> String {
    crate::common::drove(SourceType::Postgres);
    let (server, _) = POSTGRES_URL.rsplit_once('/').expect("a database path");
    format!("{server}/postgres")
}

/// Create `table` in the `SqlEngine::table` shape with ids `1..=rows` in the database at `url`, with its drop guard.
pub fn pg_same_table_on(url: &str, table: &str, rows: i64) -> PgTable {
    crate::common::drove_url(url);
    PgClient::connect(url, NoTls)
        .expect("connect to the other database")
        .batch_execute(&format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, ext_id BIGINT NOT NULL UNIQUE, \
             server_time TIMESTAMP NOT NULL, updated_at TIMESTAMP NULL, time_spent INT NULL); \
             INSERT INTO {table} (id, ext_id, server_time, time_spent) \
             SELECT g, g * 10, (now() AT TIME ZONE 'UTC') - INTERVAL '180 minutes', 10 \
             FROM generate_series(1, {rows}) g"
        ))
        .expect("create the same-named table");
    PgTable::adopt_on(url, table.to_string())
}

/// Create a uniquely-named Postgres table populated with `row_count` rows of
/// the canonical `(id BIGINT, name TEXT, amount NUMERIC, created_at TIMESTAMPTZ)`
/// shape used throughout the live-test suite.  Returns a `PgTable` guard
/// plus the table name so the caller can inject it into a rivet YAML config.
pub fn seed_pg_numeric_table(row_count: i64) -> PgTable {
    let name = unique_name("rivet_qa_tbl");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {name} (
            id BIGINT PRIMARY KEY,
            name TEXT NOT NULL,
            amount NUMERIC(12,2) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );"
    ))
    .expect("create test table");

    // Insert in a single VALUES statement — fast enough for row counts up to
    // a few thousand, which is all live tests need.
    if row_count > 0 {
        let mut sql = format!("INSERT INTO {name} (id, name, amount, created_at) VALUES ");
        for i in 0..row_count {
            if i > 0 {
                sql.push_str(", ");
            }
            // created_at spaced one second apart so cursor-based pagination
            // has something deterministic to walk.
            sql.push_str(&format!(
                "({i}, 'row_{i}', {:.2}, now() - ({} || ' seconds')::interval)",
                crate::common::f64_of(i) * 1.5,
                row_count - i
            ));
        }
        c.batch_execute(&sql).expect("seed rows");
    }

    PgTable::adopt(name)
}

/// Seed a wide-text Postgres table: `(id BIGINT, payload TEXT, updated_at TIMESTAMPTZ)`
/// where every row contains `payload_len` repetitions of 'x'.  Useful for triggering the
/// batch memory cap — with 2000 rows and 600-char payloads the Arrow StringArray
/// buffer is ~1.2 MB, more than one megabyte in one batch.
///
/// `payload_len = 0` uses the default of 600 characters.
pub fn seed_pg_wide_table(row_count: i64, payload_len: usize) -> PgTable {
    let payload_len = if payload_len == 0 { 600 } else { payload_len };
    let name = unique_name("rivet_wide_tbl");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {name} (
            id BIGINT PRIMARY KEY,
            payload TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );"
    ))
    .expect("create wide table");

    if row_count > 0 {
        c.batch_execute(&format!(
            "INSERT INTO {name} (id, payload, updated_at)
             SELECT g, repeat('x', {payload_len}),
                    now() - (interval '1 second') * ({row_count} + 1 - g)
             FROM generate_series(1, {row_count}) g;"
        ))
        .expect("seed wide table rows");
    }

    PgTable::adopt(name)
}

/// Create `table` with `cols` in the database at `url`, dropped with the guard.
pub fn pg_table_on(url: &str, table: &str, cols: &str) -> PgTable {
    postgres::Client::connect(url, postgres::NoTls)
        .and_then(|mut c| {
            c.batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}; CREATE TABLE {table} ({cols})"
            ))
        })
        .unwrap_or_else(|e| panic!("create {table}: {e:?}"));
    PgTable::adopt_on(url, table.to_string())
}

/// A database of its own on the CDC server, dropped with its sessions: a slot made in it reads no other cell's transactions.
pub struct CdcDb {
    name: String,
    url: String,
}

impl CdcDb {
    /// Create the database, named after `label`.
    pub fn new(label: &str) -> Self {
        let name = unique_name(label).to_lowercase();
        let mut admin = postgres::Client::connect(super::env::postgres_cdc_url(), postgres::NoTls)
            .expect("connect cdc admin");
        admin
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .expect("create dedicated cdc db");
        let base = super::env::postgres_cdc_url()
            .rsplit_once('/')
            .expect("cdc url has a /db path")
            .0;
        Self {
            url: format!("{base}/{name}"),
            name,
        }
    }
    /// Its URL.
    pub fn url(&self) -> &str {
        &self.url
    }
    /// Its name.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// A session in it.
    pub fn connect(&self) -> postgres::Client {
        postgres::Client::connect(&self.url, postgres::NoTls).expect("connect dedicated cdc db")
    }
}

impl Drop for CdcDb {
    fn drop(&mut self) {
        if let Ok(mut admin) =
            postgres::Client::connect(super::env::postgres_cdc_url(), postgres::NoTls)
        {
            let _ = admin.batch_execute(&format!(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE datname = '{}' AND pid <> pg_backend_pid()",
                self.name
            ));
            let _ = admin.batch_execute(&format!("DROP DATABASE IF EXISTS {}", self.name));
        }
    }
}

/// A login of its own on one PostgreSQL server, dropped with what it owns and was granted in the server's `rivet` database.
pub struct PgRole {
    server: String,
    pub name: String,
}

impl PgRole {
    /// Create the login on the server at `url` with `attributes`.
    pub fn on(url: &str, label: &str, attributes: &str) -> Self {
        let role = Self {
            server: url.to_string(),
            name: crate::common::unique_name(label),
        };
        role.as_owner(&format!(
            "CREATE ROLE {} LOGIN PASSWORD 'rivet' {attributes}",
            role.name
        ))
        .unwrap_or_else(|e| panic!("the login {}: {e:?}", role.name));
        role
    }

    /// `url` with this login in place of the stand's.
    pub fn url(&self, url: &str) -> String {
        url.replace("rivet:rivet@", &format!("{}:rivet@", self.name))
    }

    /// Run `sql` as the stand's own login.
    fn as_owner(&self, sql: &str) -> Result<(), postgres::Error> {
        postgres::Client::connect(&self.server, postgres::NoTls)?.batch_execute(sql)
    }
}

impl Drop for PgRole {
    fn drop(&mut self) {
        let n = &self.name;
        if let Err(e) = self.as_owner(&format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '{n}'; \
             DROP OWNED BY {n}; DROP ROLE {n}"
        )) {
            eprintln!("could not drop the role {n}: {e:?}");
        }
    }
}

/// RAII guard for a logical replication slot: on scope exit it terminates the
/// slot's walsender (a timed-out run leaves it active) and drops the slot.
pub struct Slot {
    name: String,
    url: String,
}
impl Slot {
    /// Guard `name` on the CDC stand; build it BEFORE the first command that can create the slot.
    pub fn new(name: impl Into<String>) -> Self {
        Self::on(env::postgres_cdc_url(), name)
    }

    /// Guard the slot a `rivet cdc` without `--slot` makes on the CDC stand, one name for every such run: a cell takes the server in turn for it, and what a killed one left goes first.
    pub fn the_default(
        in_turn: &crate::common::need::Held<crate::common::need::PostgresCdc>,
    ) -> Self {
        let slot = || Self {
            name: rivet::config::DEFAULT_PG_SLOT.to_string(),
            url: in_turn.url(),
        };
        drop(slot());
        slot()
    }

    /// Guard `name` on the instance at `url`; panics unless `name` is minted by this process, so a sweep can judge a leaked slot's owner.
    pub fn on(url: &str, name: impl Into<String>) -> Self {
        let name = name.into();
        assert!(
            crate::common::minted_here(&name),
            "slot `{name}` is not a name `unique_name` minted in this process: a killed run would leave it where no sweep can judge its owner"
        );
        Self {
            name,
            url: url.to_string(),
        }
    }
}
impl Drop for Slot {
    fn drop(&mut self) {
        let Ok(mut c) = postgres::Client::connect(&self.url, postgres::NoTls) else {
            return;
        };
        for _ in 0..50 {
            let _ = c.execute(
                "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
                 WHERE slot_name = $1 AND active_pid IS NOT NULL",
                &[&self.name],
            );
            if c.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                 WHERE slot_name = $1",
                &[&self.name],
            )
            .is_ok()
            {
                let _ = c.batch_execute(&format!("DROP PUBLICATION IF EXISTS \"{}\"", self.name));
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }
}

/// Create the publication the slot named `slot` is read through, over `tables` (spelled as SQL), as a table owner does for an account without the right.
pub fn publish_tables(client: &mut postgres::Client, slot: &str, tables: &[&str]) {
    client
        .batch_execute(&format!(
            "CREATE PUBLICATION \"{slot}\" FOR TABLE {}",
            tables.join(", ")
        ))
        .expect("publish the captured tables");
}

/// Publish `table` on the cdc-standby primary for a slot on its standby, and wait until the standby holds the publication; the guard drops it.
pub fn publish_for_the_standby(slot: &str, table: &str) -> Slot {
    use crate::common::env::{PG_STANDBY_PRIMARY_URL, PG_STANDBY_URL};
    let connect = |url| postgres::Client::connect(url, postgres::NoTls).expect("connect the pair");
    let guard = Slot::on(PG_STANDBY_PRIMARY_URL, slot.to_string());
    publish_tables(&mut connect(PG_STANDBY_PRIMARY_URL), slot, &[table]);
    let mut standby = connect(PG_STANDBY_URL);
    for _ in 0..60 {
        let held = standby
            .query("SELECT 1 FROM pg_publication WHERE pubname = $1", &[&slot])
            .expect("ask the standby");
        if !held.is_empty() {
            return guard;
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    panic!("fixture: the standby never held publication {slot}");
}

/// The server's version as `server_version_num`.
pub fn server_version(client: &mut postgres::Client) -> i32 {
    client
        .query_one("SELECT current_setting('server_version_num')::int4", &[])
        .expect("ask the server's version")
        .get(0)
}

/// Create `slot` as a first run of rivet does on this server: `pgoutput` with a publication over `tables` from PostgreSQL 14 on, `test_decoding` below it.
pub fn anchor_slot(client: &mut postgres::Client, slot: &str, tables: &[&str]) {
    if server_version(client) < 140_000 {
        return text_slot(client, slot);
    }
    publish_tables(client, slot, tables);
    make_slot(client, slot, "pgoutput");
}

/// Create a `test_decoding` slot named `slot`, which rivet reads with its text parser.
pub fn text_slot(client: &mut postgres::Client, slot: &str) {
    make_slot(client, slot, "test_decoding");
}

/// The two ways a cell makes its slot: read through `pgoutput`, and through `test_decoding`.
pub const SLOT_KINDS: [fn(&mut postgres::Client, &str, &[&str]); 2] =
    [anchor_slot, |client, slot, _| text_slot(client, slot)];

/// Create a logical slot with `plugin`.
fn make_slot(client: &mut postgres::Client, slot: &str, plugin: &str) {
    client
        .execute(
            "SELECT pg_create_logical_replication_slot($1, $2)",
            &[&slot, &plugin],
        )
        .expect("create the slot");
}

/// The `(lsn, line)` of every change the slot still holds, in the server's own text whatever the slot's plugin; the slot does not move.
pub fn slot_lines(client: &mut postgres::Client, slot: &str) -> Vec<(String, String)> {
    let copy = crate::common::unique_name("rivet_peek_copy");
    client
        .execute(
            "SELECT pg_copy_logical_replication_slot($1, $2, true, 'test_decoding')",
            &[&slot, &copy],
        )
        .expect("copy the slot");
    let rows = client
        .query(
            "SELECT lsn::text, data FROM pg_logical_slot_peek_changes($1, NULL, NULL)",
            &[&copy],
        )
        .expect("peek the copy");
    client
        .execute("SELECT pg_drop_replication_slot($1)", &[&copy])
        .expect("drop the copy");
    rows.iter().map(|r| (r.get(0), r.get(1))).collect()
}

/// The query for the commit position of the transaction that holds the last TRUNCATE of `table` in the slot (another session's commit may land inside it), where its owner advances the slot to; read through a temporary `test_decoding` copy.
pub fn past_the_truncate_sql(slot: &str, table: &str) -> String {
    let copy = crate::common::unique_name("rivet_peek_copy");
    format!(
        "WITH c AS MATERIALIZED (SELECT * FROM pg_copy_logical_replication_slot('{slot}', '{copy}', true, 'test_decoding')), \
              p AS MATERIALIZED (SELECT x.lsn, x.xid::text AS xid, x.data FROM c, LATERAL pg_logical_slot_peek_changes(c.slot_name, NULL, NULL) x) \
         SELECT min(lsn)::text FROM p WHERE data LIKE 'COMMIT%' \
         AND xid = (SELECT xid FROM p WHERE data LIKE '%{table}%: TRUNCATE:%' ORDER BY lsn DESC LIMIT 1)"
    )
}

/// RAII guard for a SERVER-LEVEL PostgreSQL setting — reverts it on scope exit.
///
/// The STATE axis is the most productive one this repo has (the `timestamptz`
/// rendering corruption, `datestyle='German, DMY'` nulling every timestamp,
/// `bytea_output='escape'` corrupting every bytea, and PostgreSQL's two-phase
/// immunity were all settled by flipping one server setting), and until now it was
/// also the most expensive: every probe hand-rolled `ALTER SYSTEM SET`, a container
/// restart, the probe, and a revert — with the revert conditional on the test
/// actually reaching the end.
///
/// That conditional revert is the real hazard, not the typing. A hand-drifted
/// container is how this repo produced two false "verified" claims in one day, so
/// the revert belongs in `Drop` where a panic cannot skip it.
///
/// Two flavours because PostgreSQL has two kinds of setting: most are reloadable
/// (`pg_reload_conf`), while `PGC_POSTMASTER` ones — `max_prepared_transactions`,
/// `wal_level`, `max_replication_slots` — need the server restarted.
pub struct PgSetting {
    name: String,
    container: Option<&'static str>,
}

impl PgSetting {
    /// A reloadable setting: `ALTER SYSTEM SET` + `pg_reload_conf()`.
    pub fn set(name: &str, value: &str) -> Self {
        Self::apply(name, value);
        reload();
        Self {
            name: name.to_string(),
            container: None,
        }
    }

    /// A `PGC_POSTMASTER` setting: `ALTER SYSTEM SET` + a container restart, then
    /// waits for the server to accept connections again. `container` is the docker
    /// name (`rivet-postgres-cdc-1`).
    ///
    /// EXCLUSIVE. The restart kills every open connection to that stand, and
    /// `cargo test` runs tests in parallel — MEASURED: one restart-using test took
    /// an unrelated bounded-drain test down with it, which reads as a product
    /// failure and is a fixture breaking its neighbours. A caller must gate itself
    /// (an env var plus `--test-threads=1`) or not use this variant. `set` is free
    /// of the problem entirely, so prefer it whenever the setting is reloadable.
    pub fn set_with_restart(
        _alone: &Sole<need::PostgresCdc>,
        name: &str,
        value: &str,
        container: &'static str,
    ) -> Self {
        Self::apply(name, value);
        restart(container);
        Self {
            name: name.to_string(),
            container: Some(container),
        }
    }

    /// What the server reports for this setting RIGHT NOW — so a test can assert
    /// the flip took effect before drawing any conclusion from it. A probe that
    /// silently ran at the default is the "absence is not success" shape.
    pub fn current(name: &str) -> String {
        let mut c = connect();
        c.query_one(&format!("SHOW {name}"), &[])
            .map(|r| r.get::<_, String>(0))
            .unwrap_or_default()
    }

    fn apply(name: &str, value: &str) {
        let mut c = connect();
        c.batch_execute(&format!("ALTER SYSTEM SET {name} = '{value}'"))
            .unwrap_or_else(|e| panic!("ALTER SYSTEM SET {name}: {e}"));
    }
}

impl Drop for PgSetting {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(&url(), postgres::NoTls) {
            let _ = c.batch_execute(&format!("ALTER SYSTEM RESET {}", self.name));
        }
        match self.container {
            Some(name) => restart(name),
            None => reload(),
        }
    }
}

fn url() -> String {
    env::postgres_cdc_url().to_string()
}

fn connect() -> postgres::Client {
    crate::common::drove(SourceType::Postgres);
    postgres::Client::connect(&url(), postgres::NoTls).expect("connect postgres-cdc")
}

fn reload() {
    if let Ok(mut c) = postgres::Client::connect(&url(), postgres::NoTls) {
        let _ = c.batch_execute("SELECT pg_reload_conf()");
    }
}

/// Restart the container and WAIT for the server to answer — returning before it
/// is up turns every later step into a connection error that reads like a product
/// failure.
fn restart(container: &str) {
    let _ = std::process::Command::new("docker")
        .args(["restart", container])
        .output();
    for _ in 0..60 {
        if postgres::Client::connect(&url(), postgres::NoTls).is_ok() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    panic!("postgres container `{container}` did not accept connections after a restart");
}

// ─── CDC fixture SCENARIOS ────────────────────────────────────────────────────
//
// These live here, not in whatever script needed them first, for the reason the
// rig exists at all: each encodes a THRESHOLD that a naive fixture does not cross,
// and every one of them was rediscovered the hard way before it was written down.
// A scenario in a scratch script is a threshold the next person pays for again.

/// A value PostgreSQL must store OUT OF LINE, so a TOASTed column really is one.
///
/// THE THRESHOLD: `repeat('y', 9000)` does NOT work. PGLZ compresses it to almost
/// nothing, the value stays inline, and an UPDATE that leaves it alone emits no
/// unchanged-TOAST marker at all — MEASURED, and it nearly produced the conclusion
/// that `pgoutput` does not send the marker. Concatenated md5s are incompressible.
///
/// Returns the SQL expression, not a literal: 12 KB of hex in a test body is noise,
/// and the server generating it is also what makes it genuinely random.
pub fn incompressible_text_sql(groups: usize) -> String {
    format!(
        "(SELECT string_agg(md5(g::text||random()::text),'') \
         FROM generate_series(1,{groups}) g)"
    )
}

/// The column types that broke the TEXT reader, in one table.
///
/// Not an arbitrary selection — each one is a defect this repository measured:
/// quoted/comma text (parser boundaries), an array (142 lines of literal parsing,
/// and an inner NULL indistinguishable from the word), a non-UTC `timestamptz`
/// (rendered in the reader's session zone), `uuid` (36-char text nulled by a
/// 16-byte guard), `bytea` (`bytea_output` sensitive), `numeric` (exactness),
/// `jsonb`, and an out-of-line TOAST column.
pub fn pg_hard_types_ddl(table: &str) -> String {
    format!(
        "CREATE TABLE {table}(\
           id BIGINT PRIMARY KEY, txt TEXT, arr INT[], ts TIMESTAMPTZ, u UUID, \
           b BYTEA, n NUMERIC(20,4), f DOUBLE PRECISION, ok BOOLEAN, d DATE, \
           j JSONB, big TEXT)"
    )
}

/// One row of [`pg_hard_types_ddl`] with every column populated.
pub fn pg_hard_types_row(table: &str, id: i64) -> String {
    format!(
        "INSERT INTO {table} VALUES ({id}, 'a,b \"q\"', ARRAY[1,NULL,3], \
         '2026-03-01 12:00:00+05', '11111111-2222-3333-4444-555555555555', \
         '\\x00ff', '-12345.6789', 2.5, true, '2026-03-02', '{{\"k\":[1,2]}}', {})",
        incompressible_text_sql(400)
    )
}

/// The same table with every nullable column NULL.
///
/// THE THRESHOLD: a NULL *inside* an array value is NOT a NULL cell on the wire.
/// A fixture carrying only `ARRAY[1,NULL,3]` never produces the `n` tag, and
/// `Cell::Null -> Cell::Text` SURVIVED it — measured. A row of column-level NULLs
/// is what grades the tag.
pub fn pg_all_null_row(table: &str, id: i64) -> String {
    format!(
        "INSERT INTO {table} VALUES ({id},NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)"
    )
}

/// Wrap statements in ONE transaction.
///
/// THE THRESHOLD, and the one that has now cost six re-captures across this
/// codebase: with a SINGLE row per transaction, `committed on the last event`,
/// `committed on every event` and `committed on the first` are the same answer, so
/// every one of those mutants survives. Three rows separate all three.
pub fn in_one_transaction(statements: &[String]) -> String {
    format!("BEGIN;\n{};\nCOMMIT;", statements.join(";\n"))
}

/// ONE transaction holding `rows` inserts — the fixture an oversized-transaction
/// test needs.
///
/// A single `BEGIN … COMMIT`, because the subject is a transaction LARGER than the
/// in-memory cap: N separate one-row transactions never reach the cap however many
/// of them there are. The threshold this fixture has to cross is per-transaction,
/// which is exactly the kind a row-count fixture misses.
///
/// Shaped for [`crate::common::cdc_id_ops`]: `(id INT, v INT, pad TEXT)`, so the
/// canonical CDC read-back applies without a bespoke reader. The `pad` is
/// deliberately not tiny — a spill is measured in rows AND bytes, and a two-integer
/// table can cross a row cap while a byte cap never notices it.
pub const ONE_TRANSACTION_DDL: &str = "(id INT PRIMARY KEY, v INT, pad TEXT)";

pub fn one_transaction_of(table: &str, rows: usize) -> String {
    transaction_over(table, 1..=rows)
}

/// One transaction over an explicit id range — for a fixture that needs a SECOND
/// transaction after the big one.
///
/// A mechanism that ends the read window early (to hand out a spilled tail in
/// order) is only observable when something follows it in the same window: with a
/// single transaction, ending the window early and draining it normally look
/// identical. Measured — the `stopped_to_spool` guard could be inverted with a
/// one-transaction fixture still green.
pub fn transaction_over(table: &str, ids: std::ops::RangeInclusive<usize>) -> String {
    transaction_over_wide(table, ids, 200)
}

/// [`transaction_over`] with the `pad` width chosen — for a HEAVY-row fixture.
///
/// The row cap and the BYTE cap are different activation thresholds: a narrow row
/// crosses `RIVET_CDC_MAX_TX_ROWS` while `RIVET_CDC_MAX_TX_BYTES` never fires, and
/// a wide one (a `content_items`-shaped table: long text, JSON, markup) does the
/// opposite. A fixture that only ever crosses the row cap tests half the guard.
///
/// ONE set-based statement, so it is one transaction at any size — the per-row
/// `INSERT` form builds a multi-megabyte SQL string at a million rows and measures
/// the seeding rather than rivet.
pub fn transaction_over_wide(
    table: &str,
    ids: std::ops::RangeInclusive<usize>,
    pad: usize,
) -> String {
    let (lo, hi) = (*ids.start(), *ids.end());
    format!(
        "INSERT INTO {table} SELECT g, g, repeat('x', {pad}) FROM \
         generate_series({lo}, {hi}) g"
    )
}

#[cfg(test)]
mod slot_name_tests {
    use super::{Slot, unique_name};

    /// A URL that does not parse, so a guard's drop connects nowhere and does nothing.
    const NOWHERE: &str = "";

    /// A slot guard takes only a name minted in this process: a fixed slot, a suffixed, counterless or unmarked name and another process's name are refused.
    #[test]
    fn a_slot_guard_refuses_a_name_no_sweep_can_judge() {
        let other_pid = std::process::id() + 1;
        for name in [
            "rivet_rivet_public_cdc".to_string(),
            format!("{}_other", unique_name("oc_ckshare_slot")),
            format!("rivet_x_slot_{other_pid}r0"),
            format!("rivet_plugin_{}", std::process::id()),
            format!("rivet_plugin_{}_0", std::process::id()),
        ] {
            let built = std::panic::catch_unwind(|| drop(Slot::on(NOWHERE, name.clone())));
            assert!(built.is_err(), "`{name}` was guarded");
        }
        drop(Slot::on(NOWHERE, unique_name("rivet_init_delta_slot")));
        drop(Slot::on(NOWHERE, crate::common::host_unique_name("x_slot")));
    }
}

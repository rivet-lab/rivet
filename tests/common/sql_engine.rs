//! One handle over MySQL, PostgreSQL, SQL Server and Oracle for live scenarios run on each.

#![allow(dead_code)]

use crate::common::pg;
use crate::common::{
    MSSQL_URL, MYSQL_URL, MssqlTable, MysqlTable, POSTGRES_URL, PgTable, Rig, mssql_exec,
    mssql_exec_once, mssql_query_strings, mysql_connect, mysql_root_connect, need, pg_connect,
    read_all_parts, unique_name,
};
#[cfg(feature = "oracle")]
use crate::common::{ORACLE_URL, OracleTable, ora_exec, ora_text_rows, try_ora_exec};
use ::mysql::prelude::Queryable;
use arrow::array::{Array, Int32Array, Int64Array};
use rivet::config::SourceType;
use std::path::Path;

/// The compose service of a second database and the accessor of its URL.
type SecondService = (&'static str, fn() -> String);

#[derive(Clone, Copy, Debug)]
pub enum SqlEngine {
    Mysql,
    Pg,
    Mssql,
    #[cfg(feature = "oracle")]
    Oracle,
}

/// The live driver of a source engine: a SQL engine, or MongoDB.
#[derive(Clone, Copy, Debug)]
pub enum LiveSource {
    Sql(SqlEngine),
    Mongo,
}

impl LiveSource {
    /// The driver of `kind`; a build without the `oracle` feature has none for Oracle.
    pub fn of(kind: SourceType) -> LiveSource {
        crate::common::drove(kind);
        match kind {
            SourceType::Postgres => LiveSource::Sql(SqlEngine::Pg),
            SourceType::Mysql => LiveSource::Sql(SqlEngine::Mysql),
            SourceType::Mssql => LiveSource::Sql(SqlEngine::Mssql),
            #[cfg(feature = "oracle")]
            SourceType::Oracle => LiveSource::Sql(SqlEngine::Oracle),
            #[cfg(not(feature = "oracle"))]
            SourceType::Oracle => stop(format!("{kind:?}: this build has no Oracle source")),
            SourceType::Mongo => LiveSource::Mongo,
        }
    }
}

/// A seeded full-mode export: its rig, its key column and the parts one run writes where the engine fixes that count.
pub struct SeededFull {
    pub rig: Rig,
    pub key: &'static str,
    pub parts: Option<usize>,
    _source: Box<dyn std::any::Any>,
}

/// A full export of `kind` over a source holding the keys `1..=n`, delivering into a directory DuckDB reads.
pub fn seeded_full(kind: SourceType, n: i64) -> SeededFull {
    seeded_full_with::<need::DuckDb>(kind, n).0
}

/// [`seeded_full`] of a cell that needs the services `N`, DuckDB among them, and their handles.
pub fn seeded_full_with<N: need::Needs>(kind: SourceType, n: i64) -> (SeededFull, N::Held) {
    let driver = LiveSource::of(kind);
    let held = need::needs_source::<N>(kind);
    let (rig, key, parts, source): (Rig, _, _, Box<dyn std::any::Any>) = match driver {
        LiveSource::Sql(e) => {
            let columns = format!("id {} PRIMARY KEY, name VARCHAR(20) NOT NULL", e.int64());
            let (table, guard) = e.create("seeded_full", &columns);
            e.insert_rows(&table, "id, name", 1..=n, |i| format!("({i}, 'n{i}')"));
            let rig = e
                .rig(&table)
                .query(&format!("SELECT id, name FROM {table}"));
            (rig, "id", Some(1), guard)
        }
        LiveSource::Mongo => {
            let db = unique_name("seeded_full");
            let url = mongo_url(kind, &db);
            let source = crate::common::MongoTest::connect_url(&url, &db);
            source.seed_int_id("t", n);
            let rig = Rig::mongo_batch("t")
                .source_url(&url)
                .mongo("page_size: 50");
            let guard = MongoCollection {
                db: source,
                name: "t".to_string(),
            };
            (rig, "_id", None, Box::new(guard))
        }
    };
    let seeded = SeededFull {
        rig: rig.mode("full").duckdb_oracle(),
        key,
        parts,
        _source: source,
    };
    (seeded, held)
}

/// The SQL engine of `kind`, for a body whose matrix row grades no MongoDB cell.
pub fn sql(kind: SourceType) -> SqlEngine {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => engine,
        LiveSource::Mongo => stop(format!("{kind:?} has no SQL engine")),
    }
}

/// The URL of MongoDB database `db` for a body run for `kind`; stops when `kind` drives a SQL engine.
pub fn mongo_url(kind: SourceType, db: &str) -> String {
    match LiveSource::of(kind) {
        LiveSource::Mongo => crate::common::MongoTest::url(27017, db),
        LiveSource::Sql(_) => stop(format!("{kind:?} is not a MongoDB source")),
    }
}

/// The arm of a body for an engine its matrix row grades `na` or `gap`: no generated cell calls it.
pub fn no_cell(kind: SourceType) -> ! {
    stop(format!(
        "{kind:?} has no generated cell in this row: the matrix grades it na or gap"
    ))
}

/// Stop a body called for an engine it has no cell for; a wiring fault, not a check of the property.
fn stop(why: String) -> ! {
    std::panic::panic_any(why)
}

/// The name of the table `guard` drops, with the guard.
fn named<T: 'static>(guard: T, name: fn(&T) -> &str) -> (String, Box<dyn std::any::Any>) {
    (name(&guard).to_string(), Box::new(guard))
}

/// The statement that makes table `name` from `shape`, a column list or an engine's copy form.
pub fn create_sql(name: &str, shape: &str) -> String {
    format!("CREATE TABLE {name} {shape}")
}

/// The statement that removes the table `name`.
pub fn drop_table_sql(name: &str) -> String {
    format!("DROP TABLE {name}")
}

/// Hashes of 64 characters in the text of one wide row.
pub const WIDE_HASHES: usize = 47;

/// The documents `1..=rows`, each as wide as a row of [`SqlEngine::wide_rows`].
pub fn wide_documents(rows: i64) -> impl Iterator<Item = mongodb::bson::Document> {
    let hash = |id: i64, k: usize| {
        let text = format!("{id}-{k}");
        let sum = openssl::hash::hash(openssl::hash::MessageDigest::sha256(), text.as_bytes());
        let sum = sum.expect("sha256");
        sum.iter().map(|b| format!("{b:02x}")).collect::<String>()
    };
    let pad = move |id: i64| (0..WIDE_HASHES).map(|k| hash(id, k)).collect::<String>();
    (1..=rows).map(move |id| mongodb::bson::doc! { "_id": id, "pad": pad(id) })
}

/// The statement that adds `rows`, a VALUES list or a query, to `table`.
pub fn add_rows_sql(table: &str, rows: &str) -> String {
    format!("INSERT INTO {table} {rows}")
}

/// A seeded template copied with its rows under a name `unique_name` minted, the one object a mutating cell writes; dropped with the guard.
pub struct SeedClone {
    name: String,
    _drop: Box<dyn std::any::Any>,
}

impl SeedClone {
    /// The clone's table (MongoDB: collection) name on the batch stand.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// A MongoDB collection of the stand's `rivet` database, dropped on scope exit.
pub struct MongoCollection {
    pub db: crate::common::MongoTest,
    pub name: String,
}

impl Drop for MongoCollection {
    fn drop(&mut self) {
        self.db.drop_collection(&self.name);
    }
}

/// Copy the seeded `template` of `kind`'s batch stand, rows, keys and defaults as the engine's copy form keeps them, under a fresh S4 name.
pub fn clone_template(kind: SourceType, template: &str) -> SeedClone {
    crate::common::drove(kind);
    let minted = unique_name(&format!("{template}_clone"));
    let fill = add_rows_sql(&minted, &format!("SELECT * FROM {template}"));
    let (name, _drop): (String, Box<dyn std::any::Any>) = match kind {
        SourceType::Postgres => {
            let copy = create_sql(&minted, &format!("(LIKE {template} INCLUDING ALL)"));
            SqlEngine::Pg.exec(&format!("{copy}; {fill}"));
            (minted.clone(), Box::new(PgTable::adopt(minted)))
        }
        SourceType::Mysql => {
            SqlEngine::Mysql.exec(&create_sql(&minted, &format!("LIKE {template}")));
            SqlEngine::Mysql.exec(&fill);
            (minted.clone(), Box::new(MysqlTable::adopt(minted)))
        }
        SourceType::Mssql => {
            SqlEngine::Mssql.exec(&format!("SELECT * INTO {minted} FROM {template}"));
            (minted.clone(), Box::new(MssqlTable::adopt(minted)))
        }
        #[cfg(feature = "oracle")]
        SourceType::Oracle => {
            let upper = minted.to_uppercase();
            SqlEngine::Oracle.exec(&create_sql(&upper, &format!("AS SELECT * FROM {template}")));
            (upper.clone(), Box::new(OracleTable::adopt(upper)))
        }
        #[cfg(not(feature = "oracle"))]
        SourceType::Oracle => stop(format!("{kind:?}: this build has no Oracle source")),
        SourceType::Mongo => {
            let db = crate::common::MongoTest::connect_url(&mongo_url(kind, "rivet"), "rivet");
            db.run_command_on(
                "rivet",
                mongodb::bson::doc! {
                    "aggregate": template,
                    "pipeline": [{ "$out": minted.as_str() }],
                    "cursor": {},
                },
            )
            .unwrap_or_else(|e| panic!("mongo: clone {template} into {minted}: {e}"));
            let guard = MongoCollection {
                db,
                name: minted.clone(),
            };
            (minted, Box::new(guard))
        }
    };
    SeedClone { name, _drop }
}

/// A view of the batch stand (see [`SqlEngine::view`]).
pub struct View {
    engine: SqlEngine,
    name: String,
}

impl View {
    /// The view's name as the server keeps it.
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl Drop for View {
    fn drop(&mut self) {
        self.engine.exec(&format!("DROP VIEW {}", self.name));
    }
}

impl SqlEngine {
    /// The source engine this driver opens.
    pub fn source_type(self) -> SourceType {
        match self {
            SqlEngine::Mysql => SourceType::Mysql,
            SqlEngine::Pg => SourceType::Postgres,
            SqlEngine::Mssql => SourceType::Mssql,
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => SourceType::Oracle,
        }
    }

    /// Record that the running generated cell opened this engine.
    fn drove(self) {
        crate::common::drove(self.source_type());
    }

    /// Declare this engine's batch stand entry as the cell's need.
    pub fn alive(self) {
        self.alive_with::<()>();
    }

    /// Declare this engine's batch stand entry and `N` as the cell's needs, and hand back `N`'s handles.
    pub fn alive_with<N: need::Needs>(self) -> N::Held {
        self.drove();
        need::needs_source::<N>(self.source_type())
    }

    /// [`SqlEngine::alive`] of a cell that opens a [`SqlEngine::second_database`]: the service that database lives in is declared beside the engine's own entry.
    pub fn alive_with_second_database(self) {
        self.drove();
        let mut sources = vec![need::source_entry(self.source_type())];
        sources.extend(self.second_service().map(|(s, _)| need::service_entry(s)));
        need::needs_beside::<()>(&sources);
    }

    /// Whether the engine's catalog holds unquoted names in upper case (Oracle).
    pub fn folds_upper(self) -> bool {
        self.source_type() == SourceType::Oracle
    }

    /// The batch stand's source URL.
    pub fn url(self) -> &'static str {
        self.drove();
        match self {
            SqlEngine::Mysql => MYSQL_URL,
            SqlEngine::Pg => POSTGRES_URL,
            SqlEngine::Mssql => MSSQL_URL,
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => ORACLE_URL,
        }
    }

    /// Run setup SQL, panicking on error.
    pub fn exec(self, sql: &str) {
        self.drove();
        match self {
            SqlEngine::Mysql => mysql_connect().query_drop(sql).expect("mysql exec"),
            SqlEngine::Pg => pg_connect().batch_execute(sql).expect("pg exec"),
            SqlEngine::Mssql => mssql_exec(sql),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => ora_exec(sql),
        }
    }

    /// Runs `sql` once; the server's own refusal on failure.
    pub fn try_exec(self, sql: &str) -> Result<(), String> {
        self.drove();
        match self {
            SqlEngine::Mysql => mysql_connect().query_drop(sql).map_err(|e| e.to_string()),
            SqlEngine::Pg => pg_connect().batch_execute(sql).map_err(|e| e.to_string()),
            SqlEngine::Mssql => mssql_exec_once(sql),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => try_ora_exec(sql),
        }
    }

    /// The `id`s of `from` (a table and what follows it), in the server's order.
    pub fn ids(self, from: &str) -> Vec<i64> {
        self.drove();
        let sql = &format!("SELECT id FROM {from}");
        match self {
            SqlEngine::Mysql => mysql_connect().query(sql).expect("mysql ids"),
            SqlEngine::Pg => pg_connect()
                .query(sql, &[])
                .expect("pg ids")
                .iter()
                .map(|r| r.get::<_, i64>(0))
                .collect(),
            SqlEngine::Mssql => {
                mssql_query_strings(&format!("SELECT CAST(id AS VARCHAR(20)) FROM {from}"))
                    .iter()
                    .map(|id| id.parse().expect("an integer id"))
                    .collect()
            }
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => ora_text_rows(sql)
                .into_iter()
                .filter_map(|r| r.into_iter().next().flatten())
                .map(|id| id.parse().expect("an integer id"))
                .collect(),
        }
    }

    /// Whether the server itself puts the key `k` of row `id` apart from the number it prints of it, as MySQL does at the limit of a `FLOAT(M,D)`.
    pub fn differs_from_its_text(self, table: &str, id: usize) -> bool {
        if !matches!(self, SqlEngine::Mysql) {
            return false;
        }
        let row = format!("FROM {table} WHERE id = {id}");
        let mut conn = mysql_connect();
        let text: Option<String> = conn
            .query_first(format!("SELECT CONCAT(k + 0e0) {row}"))
            .ok()
            .flatten();
        let found = text.map(|text| format!("SELECT id {row} AND k >= {text} AND k <= {text}"));
        found.is_some_and(|sql| !matches!(conn.query_first::<i64, _>(sql), Ok(Some(_))))
    }

    /// `name` as this engine's DDL/SQL must spell it to keep it lower-case (Oracle folds bare names up).
    pub fn col(self, name: &str) -> String {
        match self {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => format!("\"{name}\""),
            _ => name.to_string(),
        }
    }

    /// The schema the stand's own login finds a bare table name in.
    pub fn own_schema(self) -> &'static str {
        match self {
            SqlEngine::Pg => "public",
            SqlEngine::Mssql => "dbo",
            SqlEngine::Mysql => "rivet",
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => "RIVET",
        }
    }

    /// The statement that creates the schema `name`; SQL Server takes it only as a batch of its own.
    pub fn create_schema_sql(self, name: &str) -> String {
        let create = format!("CREATE SCHEMA {name}");
        if matches!(self, SqlEngine::Mssql) {
            return format!("EXEC('{create}')");
        }
        create
    }

    /// The exact decimal column type of `precision` and `scale`.
    pub fn decimal(self, precision: u8, scale: u8) -> String {
        match self {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => format!("NUMBER({precision}, {scale})"),
            SqlEngine::Pg => format!("NUMERIC({precision}, {scale})"),
            _ => format!("DECIMAL({precision}, {scale})"),
        }
    }

    /// A column type of bytes, and `AB` as its literal.
    pub fn bytes(self) -> (&'static str, &'static str) {
        match self {
            SqlEngine::Pg => ("BYTEA", "'AB'"),
            SqlEngine::Mysql => ("VARBINARY(9)", "'AB'"),
            SqlEngine::Mssql => ("VARBINARY(9)", "0x4142"),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => ("RAW(9)", "HEXTORAW('4142')"),
        }
    }

    /// Column types whose values a warehouse holds otherwise than as the source's text: each with one value as a literal, and that value as the text an application would store.
    pub fn told_as_text(self) -> Vec<(&'static str, &'static str, &'static str)> {
        const ID: (&str, &str) = (
            "'12345678-1234-1234-1234-123456789012'",
            "12345678-1234-1234-1234-123456789012",
        );
        let (bytes, ab) = self.bytes();
        let more = match self {
            SqlEngine::Pg => vec![
                ("UUID", ID.0, ID.1),
                ("INTERVAL", "'1 day 02:00'", "1 day 02:00"),
            ],
            SqlEngine::Mysql => vec![("TIME(6)", "'13:14:15.5'", "13:14:15.5")],
            SqlEngine::Mssql => vec![
                ("TIME(6)", "'13:14:15.5'", "13:14:15.5"),
                ("UNIQUEIDENTIFIER", ID.0, ID.1),
            ],
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => vec![(
                "INTERVAL DAY TO SECOND",
                "INTERVAL '1 02:00:00' DAY TO SECOND",
                "1 day 02:00",
            )],
        };
        [vec![(bytes, ab, "AB")], more].concat()
    }

    /// The 64-bit integer column type.
    pub fn int64(self) -> &'static str {
        match self {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => "NUMBER(19)",
            _ => "BIGINT",
        }
    }

    /// The widest integer column delivered as a 64-bit one.
    pub fn delivered_int64(self) -> &'static str {
        match self {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => "NUMBER(18)",
            _ => self.int64(),
        }
    }

    /// The 32-bit integer column type.
    pub fn int32(self) -> &'static str {
        match self {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => "NUMBER(9)",
            SqlEngine::Pg => "INTEGER",
            SqlEngine::Mysql => "INT",
            SqlEngine::Mssql => "INT",
        }
    }

    /// Widen the integer column `column` of `table` to [`SqlEngine::int64`], keeping its rows.
    pub fn widen_to_int64(self, table: &str, column: &str) {
        self.retype(table, column, self.int64());
    }

    /// Change `column` of `table` to the type `to`, keeping its rows.
    pub fn retype(self, table: &str, column: &str, to: &str) {
        self.exec(&match self {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => format!("ALTER TABLE {table} MODIFY {column} {to}"),
            SqlEngine::Pg => format!("ALTER TABLE {table} ALTER COLUMN {column} TYPE {to}"),
            SqlEngine::Mysql => format!("ALTER TABLE {table} MODIFY {column} {to}"),
            SqlEngine::Mssql => format!("ALTER TABLE {table} ALTER COLUMN {column} {to}"),
        });
    }

    /// The `(id, v)` integer pairs of `table` (columns made with [`SqlEngine::col`]), ordered by id.
    pub fn id_v_pairs(self, table: &str) -> Vec<(i64, i64)> {
        self.drove();
        let text = |rows: Vec<(String, String)>| -> Vec<(i64, i64)> {
            rows.into_iter()
                .map(|(a, b)| (a.parse().expect("id"), b.parse().expect("v")))
                .collect()
        };
        match self {
            SqlEngine::Mysql => mysql_connect()
                .query(format!("SELECT id, v FROM {table} ORDER BY id"))
                .expect("mysql read"),
            SqlEngine::Pg => pg_connect()
                .query(&format!("SELECT id, v FROM {table} ORDER BY id"), &[])
                .expect("pg read")
                .iter()
                .map(|r| (r.get(0), r.get(1)))
                .collect(),
            SqlEngine::Mssql => text(
                mssql_query_strings(&format!(
                    "SELECT CONCAT(id, CHAR(9), v) FROM {table} ORDER BY id"
                ))
                .into_iter()
                .map(|l| {
                    let (a, b) = l.split_once('\t').expect("two columns");
                    (a.to_string(), b.to_string())
                })
                .collect(),
            ),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => text(
                ora_text_rows(&format!(
                    "SELECT TO_CHAR(\"id\"), TO_CHAR(\"v\") FROM {table} ORDER BY \"id\""
                ))
                .into_iter()
                .map(|r| (r[0].clone().expect("id"), r[1].clone().expect("v")))
                .collect(),
            ),
        }
    }

    /// SQL for UTC now minus `minutes`.
    pub fn ago(self, minutes: i64) -> String {
        match self {
            SqlEngine::Mysql => format!("UTC_TIMESTAMP(6) - INTERVAL {minutes} MINUTE"),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                format!("SYS_EXTRACT_UTC(SYSTIMESTAMP) - NUMTODSINTERVAL({minutes}, 'MINUTE')")
            }
            SqlEngine::Pg => {
                format!("(now() AT TIME ZONE 'UTC') - INTERVAL '{minutes} minutes'")
            }
            SqlEngine::Mssql => format!("DATEADD(MINUTE, -{minutes}, SYSUTCDATETIME())"),
        }
    }

    /// The port a source URL of this engine means when it names none.
    pub fn default_port(self) -> u16 {
        match self {
            SqlEngine::Mysql => 3306,
            SqlEngine::Pg => 5432,
            SqlEngine::Mssql => 1433,
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => 1521,
        }
    }

    /// The timestamp-without-zone column type, microseconds kept.
    pub fn timestamp(self) -> &'static str {
        match self {
            SqlEngine::Mysql => "DATETIME(6)",
            SqlEngine::Pg => "TIMESTAMP",
            SqlEngine::Mssql => "DATETIME2(6)",
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => "TIMESTAMP(6)",
        }
    }

    /// `text` (`YYYY-MM-DD HH:MM:SS.ffffff`) as a literal of [`SqlEngine::timestamp`].
    pub fn timestamp_literal(self, text: &str) -> String {
        match self {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => format!("TIMESTAMP '{text}'"),
            _ => format!("'{text}'"),
        }
    }

    /// `name` as a quoted identifier in this engine's SQL.
    pub fn quoted(self, name: &str) -> String {
        match self {
            SqlEngine::Pg => format!("\"{name}\""),
            SqlEngine::Mysql => format!("`{name}`"),
            SqlEngine::Mssql => format!("[{name}]"),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => format!("\"{name}\""),
        }
    }

    /// The widest integer column type range chunking accepts as its key (Oracle: `NUMBER(18)`).
    pub fn range_int(self) -> &'static str {
        match self {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => "NUMBER(18)",
            _ => self.int64(),
        }
    }

    /// The column definitions of [`SqlEngine::table`], with integer columns of type `i`.
    fn standard_columns(self, i: &str) -> String {
        let ts = self.timestamp();
        let text = match self {
            SqlEngine::Mysql => "VARCHAR(64) CHARACTER SET utf8mb4",
            SqlEngine::Pg => "TEXT",
            SqlEngine::Mssql => "NVARCHAR(64)",
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => "NVARCHAR2(64)",
        };
        format!(
            "id {i} PRIMARY KEY, ext_id {i} NOT NULL UNIQUE, \
             server_time {ts} NOT NULL, updated_at {ts} NULL, time_spent INT NULL, label {text} NULL"
        )
    }

    /// `text` as a string literal of this engine (`NULL` for none).
    pub fn text_literal(self, text: Option<&str>) -> String {
        let Some(text) = text else {
            return "NULL".to_string();
        };
        let quoted = text.replace('\'', "''");
        match self {
            SqlEngine::Mysql => format!("'{}'", quoted.replace('\\', "\\\\")),
            SqlEngine::Pg => format!("'{quoted}'"),
            SqlEngine::Mssql => format!("N'{quoted}'"),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                let mut units = String::new();
                for c in quoted.chars() {
                    match c {
                        ' '..='~' if c != '\\' => units.push(c),
                        _ => {
                            for u in c.encode_utf16(&mut [0; 2]) {
                                units.push_str(&format!("\\{u:04X}"));
                            }
                        }
                    }
                }
                format!("UNISTR('{units}')")
            }
        }
    }

    /// The engine's seeded numeric fixture of `rows` rows and its drop guard.
    pub fn numeric_table(self, rows: i64) -> (String, Box<dyn std::any::Any>) {
        self.drove();
        match self {
            SqlEngine::Mysql => named(
                crate::common::seed_mysql_numeric_table(rows),
                MysqlTable::name,
            ),
            SqlEngine::Pg => named(crate::common::seed_pg_numeric_table(rows), PgTable::name),
            SqlEngine::Mssql => named(
                crate::common::seed_mssql_numeric_table(rows),
                MssqlTable::name,
            ),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => named(
                crate::common::seed_oracle_numeric_table(rows),
                OracleTable::name,
            ),
        }
    }

    /// A fresh `(id, ext_id, server_time, updated_at, time_spent, label)` table and its drop guard.
    pub fn table(self, prefix: &str) -> (String, Box<dyn std::any::Any>) {
        self.create(prefix, &self.standard_columns(self.int64()))
    }

    /// [`SqlEngine::table`] with a key range chunking accepts on every engine.
    pub fn range_table(self, prefix: &str) -> (String, Box<dyn std::any::Any>) {
        self.create(prefix, &self.standard_columns(self.range_int()))
    }

    /// [`SqlEngine::table`] whose `id` is unique and not null, but not a primary key.
    pub fn table_without_a_primary_key(self, prefix: &str) -> (String, Box<dyn std::any::Any>) {
        let columns = self.standard_columns(self.int64());
        self.create(
            prefix,
            &columns.replacen("PRIMARY KEY", "NOT NULL UNIQUE", 1),
        )
    }

    /// Create `table` again as [`SqlEngine::range_table`] made it, after a cell dropped it (the first guard still drops it).
    pub fn range_table_again(self, table: &str) {
        self.exec(&create_sql(
            table,
            &format!("({})", self.standard_columns(self.range_int())),
        ));
    }

    /// Give `table` the name `to` in the same schema, any characters allowed.
    pub fn rename(self, table: &str, to: &str) {
        let (from, quoted) = (self.quoted(table), self.quoted(to));
        self.exec(&match self {
            SqlEngine::Pg => format!("ALTER TABLE {from} RENAME TO {quoted}"),
            SqlEngine::Mysql => format!("RENAME TABLE {from} TO {quoted}"),
            SqlEngine::Mssql => format!("EXEC sp_rename '{from}', '{to}'"),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => format!("ALTER TABLE {from} RENAME TO {quoted}"),
        });
    }

    /// Give `column` of `table` the name `to`, both spelled exactly.
    pub fn rename_column(self, table: &str, column: &str, to: &str) {
        let (from, quoted) = (self.quoted(column), self.quoted(to));
        let rename = || format!("ALTER TABLE {table} RENAME COLUMN {from} TO {quoted}");
        self.exec(&match self {
            SqlEngine::Mssql => format!("EXEC sp_rename '{table}.{from}', '{to}', 'COLUMN'"),
            SqlEngine::Mysql | SqlEngine::Pg => rename(),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => rename(),
        });
    }

    /// Drop `table` under the guard that made it.
    pub fn drop_table(self, table: &str) {
        self.exec(&format!("DROP TABLE {table}"));
    }

    /// Drop `table`, made by [`SqlEngine::range_table`], and create it again with the rows it held.
    pub fn drop_and_create_again(self, table: &str) {
        let (kept, _guard) = self.range_table("kept");
        let copy = |to: &str, from: &str| {
            self.exec(&add_rows_sql(to, &format!("SELECT * FROM {from}")));
        };
        copy(&kept, table);
        self.drop_table(table);
        self.range_table_again(table);
        copy(table, &kept);
    }

    /// Do `act` while `table`, made by [`SqlEngine::range_table`], lacks its rows past the id `last`, then put them back as they were.
    pub fn without_the_rows_past<T>(self, table: &str, last: i64, act: impl FnOnce() -> T) -> T {
        let (kept, _guard) = self.range_table("kept");
        let past = format!("FROM {table} WHERE {} > {last}", self.col("id"));
        self.exec(&add_rows_sql(&kept, &format!("SELECT * {past}")));
        self.exec(&format!("DELETE {past}"));
        let done = act();
        self.exec(&add_rows_sql(table, &format!("SELECT * FROM {kept}")));
        done
    }

    /// Whether the catalog numbers a table anew when it is created again, where a login may read the number (not MySQL).
    pub fn numbers_a_new_table(self) -> bool {
        !matches!(self, SqlEngine::Mysql)
    }

    /// The compose service and URL of this engine's second database when its server cannot create one, else None; the skip-policy guard and the cell generator read the arms.
    fn second_service(self) -> Option<SecondService> {
        match self {
            SqlEngine::Mysql => None,
            SqlEngine::Pg => None,
            SqlEngine::Mssql => None,
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => Some(("oracle-latin1", crate::common::oracle_latin1_url)),
        }
    }

    /// A second database of this engine (another source key): a scratch one on the stand server, or the compose service [`SqlEngine::second_service`] names.
    pub fn second_database(self, tag: &str) -> SecondDatabase {
        self.drove();
        if let Some((service, url)) = self.second_service() {
            crate::common::require_url_reachable(&url(), service);
            return SecondDatabase {
                engine: self,
                name: String::new(),
                server: self.url().to_string(),
                tables: Default::default(),
            };
        }
        self.scratch_database(tag)
    }

    /// A database of the caller's own on the stand server, dropped with the value; no compose service beside the engine's own is reached.
    pub fn scratch_database(self, tag: &str) -> SecondDatabase {
        self.scratch_database_named(unique_name(tag))
    }

    /// Two scratch databases whose names differ only in letter case; `None` where the server holds such names for one.
    pub fn databases_apart_by_case(self, tag: &str) -> Option<[SecondDatabase; 2]> {
        if !matches!(self, SqlEngine::Pg | SqlEngine::Mysql) {
            return None;
        }
        let name = unique_name(tag);
        Some([name.to_uppercase(), name].map(|n| self.scratch_database_named(n)))
    }

    /// A PostgreSQL database of `encoding` on the CDC server, whose table `t` holds the ids 1 to 50 and the text `ok`.
    pub fn encoded_database(encoding: &str) -> SecondDatabase {
        let server = crate::common::postgres_cdc_url().to_string();
        let options =
            format!("ENCODING '{encoding}' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0");
        let name = unique_name("rivet_badtext");
        let database = SqlEngine::Pg.scratch_database_on(server, name, &options);
        database.exec(
            "CREATE TABLE t (id INT PRIMARY KEY, sound TEXT, note TEXT, c CHAR(5)); \
             INSERT INTO t SELECT g, 'ok', 'ok', 'ok' FROM generate_series(1, 50) g",
        );
        database
    }

    /// Create the scratch database `name` on the stand server.
    fn scratch_database_named(self, name: String) -> SecondDatabase {
        self.scratch_database_on(self.url().to_string(), name, "")
    }

    /// Create the scratch database `name` on the server of `server` with `options` after the name.
    fn scratch_database_on(self, server: String, name: String, options: &str) -> SecondDatabase {
        self.drove();
        let database = SecondDatabase {
            engine: self,
            name,
            server,
            tables: Default::default(),
        };
        let name = database.sql_name();
        let create = format!("CREATE DATABASE {name} {options}");
        match self {
            SqlEngine::Mysql => mysql_root_connect()
                .query_drop(format!("{create}; GRANT ALL ON {name}.* TO 'rivet'@'%'"))
                .expect("mysql create database as root"),
            SqlEngine::Pg => database.exec_on_server(&create),
            SqlEngine::Mssql => self.exec(&create),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => self.exec(&create),
        }
        database
    }

    /// A fresh table with the given column definitions and its drop guard.
    pub fn create(self, prefix: &str, columns: &str) -> (String, Box<dyn std::any::Any>) {
        self.drove();
        #[cfg(feature = "oracle")]
        if let SqlEngine::Oracle = self {
            let t = OracleTable::create(prefix, columns);
            return (t.name().to_string(), Box::new(t));
        }
        let name = unique_name(prefix);
        self.exec(&create_sql(&name, &format!("({columns})")));
        let guard: Box<dyn std::any::Any> = match self {
            SqlEngine::Mysql => Box::new(MysqlTable::adopt(name.clone())),
            SqlEngine::Pg => Box::new(PgTable::adopt(name.clone())),
            SqlEngine::Mssql => Box::new(MssqlTable::adopt(name.clone())),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => unreachable!("created above"),
        };
        (name, guard)
    }

    /// A fresh view over `select`, dropped on scope exit.
    pub fn view(self, prefix: &str, select: &str) -> View {
        let minted = unique_name(prefix);
        let name = if self.folds_upper() {
            minted.to_uppercase()
        } else {
            minted
        };
        self.exec(&format!("CREATE VIEW {name} AS {select}"));
        View { engine: self, name }
    }

    /// The drop guard of a view the cell created as `name`.
    pub fn view_made(self, name: String) -> View {
        View { engine: self, name }
    }

    /// The INSERT of `ids` with `ext_id = id * 10`, `server_time` `minutes_ago`, `time_spent` and the [`label_of`] each id.
    fn insert_sql(
        self,
        table: &str,
        ids: std::ops::RangeInclusive<i64>,
        minutes_ago: i64,
        spent: Option<i32>,
    ) -> String {
        let spent = spent.map_or("NULL".to_string(), |v| v.to_string());
        let rows: Vec<String> = ids
            .map(|i| {
                let label = self.text_literal(label_of(i));
                format!(
                    "({i}, {}, {}, {spent}, {label})",
                    i * 10,
                    self.ago(minutes_ago)
                )
            })
            .collect();
        add_rows_sql(
            table,
            &format!(
                "(id, ext_id, server_time, time_spent, label) VALUES {}",
                rows.join(", ")
            ),
        )
    }

    /// Insert `ids` with `ext_id = id * 10`, `server_time` `minutes_ago` and `time_spent`.
    pub fn insert(
        self,
        table: &str,
        ids: std::ops::RangeInclusive<i64>,
        minutes_ago: i64,
        spent: Option<i32>,
    ) {
        self.exec(&self.insert_sql(table, ids, minutes_ago, spent));
    }

    /// Insert one row per id of `ids` into `columns` of `table`, `row` giving each VALUES tuple.
    pub fn insert_rows(
        self,
        table: &str,
        columns: &str,
        ids: std::ops::RangeInclusive<i64>,
        row: impl Fn(i64) -> String,
    ) {
        let ids: Vec<i64> = ids.collect();
        for batch in ids.chunks(500) {
            let rows: Vec<String> = batch.iter().map(|&i| row(i)).collect();
            let values = format!("({columns}) VALUES {}", rows.join(", "));
            self.exec(&add_rows_sql(table, &values));
        }
    }

    /// The columns [`SqlEngine::wide_rows`] fills: a key, a time and a text.
    pub fn wide_columns(self) -> String {
        let (int, time, wide) = (self.range_int(), self.timestamp(), 64 * WIDE_HASHES);
        format!("id {int} PRIMARY KEY, made {time}, pad VARCHAR({wide})")
    }

    /// The statement that gives `table` the rows `1..=rows`, at most 10,000, each dated now and as wide as [`WIDE_HASHES`] hashes, which no codec makes small.
    pub fn wide_rows(self, table: &str, rows: i64) -> String {
        let dual = if self.folds_upper() { " FROM dual" } else { "" };
        let digits: Vec<String> = (0..10).map(|d| format!("SELECT {d} AS d{dual}")).collect();
        let digits = digits.join(" UNION ALL ");
        let n = "(a.d + 10 * b.d + 100 * c.d + 1000 * e.d + 1)";
        let hash = |k: usize| match self {
            SqlEngine::Mssql => {
                format!("CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', CONCAT({n}, '-{k}')), 2)")
            }
            SqlEngine::Pg => format!("encode(sha256(CAST({n} || '-{k}' AS bytea)), 'hex')"),
            SqlEngine::Mysql => format!("SHA2(CONCAT({n}, '-{k}'), 256)"),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => format!("RAWTOHEX(STANDARD_HASH({n} || '-{k}', 'SHA256'))"),
        };
        let hashes: Vec<String> = (0..WIDE_HASHES).map(hash).collect();
        let pad = if self.folds_upper() {
            hashes.join(" || ")
        } else {
            format!("CONCAT({})", hashes.join(", "))
        };
        let select = format!(
            "SELECT {n}, CURRENT_TIMESTAMP, {pad} FROM ({digits}) a CROSS JOIN ({digits}) b \
             CROSS JOIN ({digits}) c CROSS JOIN ({digits}) e WHERE {n} <= {rows}"
        );
        add_rows_sql(table, &format!("(id, made, pad) {select}"))
    }

    /// Append what `select` returns to `columns` of `table`.
    pub fn insert_select(self, table: &str, columns: &str, select: &str) {
        self.exec(&add_rows_sql(table, &format!("({columns}) {select}")));
    }

    /// Make the catalog's row estimate of `table` its real row count: the engine's statistics command (SQL Server counts rows without one).
    pub fn refresh_row_estimate(self, table: &str) {
        if let Some(sql) = self.row_estimate_sql(table) {
            self.exec(&sql);
        }
    }

    /// The statement behind [`SqlEngine::refresh_row_estimate`], for an engine that needs one.
    pub fn row_estimate_sql(self, table: &str) -> Option<String> {
        match self {
            SqlEngine::Mysql => Some(format!("ANALYZE TABLE {table}")),
            SqlEngine::Pg => Some(format!("ANALYZE {table}")),
            SqlEngine::Mssql => None,
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => Some(format!(
                "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{table}'); END;"
            )),
        }
    }

    /// Whether the server numbers columns on, and so proves a rename.
    pub fn numbers_columns(self) -> bool {
        matches!(self, SqlEngine::Pg | SqlEngine::Mssql)
    }

    /// `rig` restaged to `mode` with `lines`, each key column spelled as this engine's catalog holds it (Oracle: upper case).
    pub fn staged(self, rig: Rig, mode: &str, lines: &[&str]) -> Rig {
        let lines: Vec<String> = lines.iter().map(|l| self.line(l)).collect();
        let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
        rig.restage(mode, &lines)
    }

    /// The export line `line`, the column it names spelled as this engine stores a bare name.
    pub fn line(self, line: &str) -> String {
        const KEYS: &[&str] = &[
            "chunk_by_key",
            "chunk_column",
            "cursor_column",
            "time_column",
            "cursor_fallback_column",
            "partition_by",
        ];
        match line.split_once(": ") {
            Some((k, v)) if self.folds_upper() && KEYS.contains(&k) => {
                format!("{k}: {}", v.to_uppercase())
            }
            _ => line.to_string(),
        }
    }

    /// A login of this engine that may only read `table`, dropped with the guard; its sessions can be killed and its SELECT revoked and granted back. Oracle: the stand's own user, its sessions told apart by the statement that names `table`.
    pub fn reader(self, table: &str) -> Reader {
        self.reader_or_login(table, false)
    }

    /// A login other than the stand's own under which the bare name `table` reads the same table; its password can be rotated. Oracle: a user of its own whose sessions take the stand user's schema.
    pub fn second_login(self, table: &str) -> Reader {
        self.reader_or_login(table, true)
    }

    /// The reader of `table`; with `own` the engine whose reader is the stand's user gets a user of its own.
    fn reader_or_login(self, table: &str, own: bool) -> Reader {
        self.drove();
        let name = unique_name("sab_reader");
        let own_user = own && self.folds_upper();
        let (name, url, held): (_, _, Option<Box<dyn std::any::Any>>) = match self {
            SqlEngine::Pg => {
                let role = pg::PgRole::on(POSTGRES_URL, "sab_reader", "");
                (
                    role.name.clone(),
                    role.url(POSTGRES_URL),
                    Some(Box::new(role)),
                )
            }
            SqlEngine::Mysql => {
                mysql_root_connect()
                    .query_drop(format!("CREATE USER '{name}'@'%' IDENTIFIED BY 'rivet'"))
                    .expect("mysql create user as root");
                let url = MYSQL_URL.replace("rivet:rivet@", &format!("{name}:rivet@"));
                (name, url, None)
            }
            SqlEngine::Mssql => {
                self.exec(&format!(
                    "CREATE LOGIN {name} WITH PASSWORD = 'Rivet_Passw0rd!', CHECK_POLICY = OFF; \
                     CREATE USER {name} FOR LOGIN {name}"
                ));
                let url = MSSQL_URL.replace("sa:", &format!("{name}:"));
                (name, url, None)
            }
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle if own_user => {
                let user = crate::common::OracleLogonUser::create(
                    "sab_login",
                    table,
                    "EXECUTE IMMEDIATE 'ALTER SESSION SET CURRENT_SCHEMA = RIVET';",
                );
                let name = user.name().to_string();
                let password = crate::common::OracleLogonUser::PASSWORD;
                let url = ORACLE_URL.replace("rivet:rivet@", &format!("{name}:{password}@"));
                (name, url, Some(Box::new(user)))
            }
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => ("RIVET".to_string(), ORACLE_URL.to_string(), None),
        };
        assert!(!own_user || held.is_some(), "a user of its own is held");
        let reader = Reader {
            engine: self,
            name,
            table: table.to_string(),
            url,
            held,
        };
        if !self.folds_upper() {
            reader.grant();
        }
        reader
    }

    /// A batch rig for this engine.
    pub fn rig(self, export: &str) -> Rig {
        self.drove();
        match self {
            SqlEngine::Mysql => Rig::mysql_batch(export),
            SqlEngine::Pg => Rig::pg_batch(export),
            SqlEngine::Mssql => Rig::mssql_batch(export),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => Rig::oracle_batch(export),
        }
    }
}

/// Why a kill that hit `killed` sessions of `login` is not a source session taken away, else `None`.
pub(crate) fn not_killed(login: &str, killed: usize) -> Option<String> {
    (killed == 0)
        .then(|| format!("sabotage: no session of {login} appeared to kill: the run was not met"))
}

#[test]
fn a_kill_that_hit_no_session_took_nothing_away() {
    assert_eq!(not_killed("t", 1), None);
    assert_eq!(
        not_killed("t", 0).as_deref(),
        Some("sabotage: no session of t appeared to kill: the run was not met")
    );
}

/// A login that may only read one table (see [`SqlEngine::reader`]).
pub struct Reader {
    engine: SqlEngine,
    name: String,
    table: String,
    url: String,
    held: Option<Box<dyn std::any::Any>>,
}

impl Reader {
    /// The source URL that logs in as this reader.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Let this login read the values the server keeps for the rows older than a column added with a default.
    pub fn may_read_kept_defaults(&self) {
        let n = &self.name;
        match self.engine {
            SqlEngine::Pg => {}
            SqlEngine::Mysql => mysql_root_connect()
                .query_drop(format!("GRANT PROCESS ON *.* TO '{n}'@'%'"))
                .expect("mysql grant as root"),
            SqlEngine::Mssql => self
                .engine
                .exec(&format!("ALTER ROLE db_owner ADD MEMBER {n}")),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                crate::common::ora_system_exec(&format!("GRANT SELECT ANY DICTIONARY TO {n}"));
            }
        }
    }

    /// `GRANT SELECT ... TO` or `REVOKE SELECT ... FROM` this reader on its table, as the engine's administrator.
    fn select(&self, verb: &str, prep: &str) {
        let (t, n) = (&self.table, &self.name);
        match self.engine {
            SqlEngine::Pg => self
                .engine
                .exec(&format!("{verb} SELECT ON {t} {prep} {n}")),
            SqlEngine::Mysql => mysql_root_connect()
                .query_drop(format!("{verb} SELECT ON rivet.{t} {prep} '{n}'@'%'"))
                .expect("mysql grant as root"),
            SqlEngine::Mssql => self
                .engine
                .exec(&format!("{verb} SELECT ON dbo.{t} {prep} {n}")),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                assert!(self.held.is_some(), "the stand's own user owns its tables");
                self.engine
                    .exec(&format!("{verb} SELECT ON {t} {prep} {n}"));
            }
        }
    }

    /// The kill handles of this login's sessions.
    fn sessions(&self) -> Vec<String> {
        let n = &self.name;
        match self.engine {
            SqlEngine::Pg => pg_connect()
                .query(
                    "SELECT pid::text FROM pg_stat_activity WHERE usename = $1 ORDER BY 1",
                    &[n],
                )
                .expect("pg_stat_activity")
                .iter()
                .map(|r| r.get(0))
                .collect(),
            SqlEngine::Mysql => mysql_root_connect()
                .query::<u64, _>(format!(
                    "SELECT id FROM information_schema.processlist WHERE user = '{n}' ORDER BY id"
                ))
                .expect("processlist")
                .into_iter()
                .map(|id| id.to_string())
                .collect(),
            SqlEngine::Mssql => mssql_query_strings(&format!(
                "SELECT CAST(session_id AS VARCHAR(12)) FROM sys.dm_exec_sessions \
                 WHERE login_name = '{n}' ORDER BY 1"
            )),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                let of_the_stand_user = format!(
                    "JOIN v$sql q ON q.sql_id = NVL(s.sql_id, s.prev_sql_id) \
                     AND q.sql_text LIKE '%{}%' AND q.sql_text NOT LIKE '%v$session%' \
                     AND q.rows_processed > 0",
                    self.table
                );
                let told_apart = match self.held {
                    Some(_) => "",
                    None => of_the_stand_user.as_str(),
                };
                let sql = format!(
                    "SELECT TO_CHAR(s.sid) || ',' || TO_CHAR(s.serial#) FROM v$session s \
                     {told_apart} WHERE s.username = '{n}' ORDER BY 1"
                );
                match crate::common::ora_system_conn().query(&sql, &[]) {
                    Ok(rows) => rows
                        .filter_map(|r| r.ok()?.get::<Option<String>>(0).ok()?)
                        .collect(),
                    Err(_) => Vec::new(),
                }
            }
        }
    }

    /// Kill one session on the server by its handle; a session already gone is not an error.
    fn kill_session(&self, handle: &str) {
        match self.engine {
            SqlEngine::Pg => {
                let pid: i32 = handle.parse().expect("a backend pid");
                let _ = pg_connect().query("SELECT pg_terminate_backend($1)", &[&pid]);
            }
            SqlEngine::Mysql => {
                let _ = mysql_root_connect().query_drop(format!("KILL {handle}"));
            }
            SqlEngine::Mssql => {
                let _ = crate::common::mssql_exec_once(&format!("KILL {handle}"));
            }
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                let kill = format!("ALTER SYSTEM KILL SESSION '{handle}' IMMEDIATE");
                let _ = crate::common::ora_system_conn().execute(&kill, &[]);
            }
        }
    }

    /// Whether the same sessions of this login have been there for 300 ms.
    pub fn reads(&self) -> bool {
        let before = self.sessions();
        std::thread::sleep(std::time::Duration::from_millis(300));
        !before.is_empty() && self.sessions() == before
    }

    /// Kill on the server every session of this login once the same ones have been there for 300 ms; panics when none appears in 60 s. Returns how many were killed.
    pub fn kill_sessions(&self) -> usize {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let mut seen: Option<(Vec<String>, std::time::Instant)> = None;
        let mut killed = 0;
        while killed == 0 && std::time::Instant::now() < deadline {
            let now = self.sessions();
            match &seen {
                Some((prev, since)) if !now.is_empty() && *prev == now => {
                    if since.elapsed() >= std::time::Duration::from_millis(300) {
                        for s in &now {
                            self.kill_session(s);
                        }
                        killed = now.len();
                    }
                }
                _ if now.is_empty() => seen = None,
                _ => seen = Some((now, std::time::Instant::now())),
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        if let Some(why) = not_killed(&self.name, killed) {
            panic!("{why}");
        }
        killed
    }

    /// Give this login another password, as the engine's administrator, and return the source URL that carries it.
    pub fn rotate_password(&mut self) -> &str {
        self.lengthen_password("2")
    }

    /// [`Self::rotate_password`] to the old password with `more` after it, written raw into the URL.
    pub fn lengthen_password(&mut self, more: &str) -> &str {
        let n = &self.name;
        let (head, tail) = self.url.split_once('@').expect("a URL with userinfo");
        let (user, old) = head.rsplit_once(':').expect("a URL with a password");
        let new = format!("{old}{more}");
        let url = format!("{user}:{new}@{tail}");
        match self.engine {
            SqlEngine::Pg => self
                .engine
                .exec(&format!("ALTER ROLE {n} PASSWORD '{new}'")),
            SqlEngine::Mysql => mysql_root_connect()
                .query_drop(format!("ALTER USER '{n}'@'%' IDENTIFIED BY '{new}'"))
                .expect("mysql alter user as root"),
            SqlEngine::Mssql => self
                .engine
                .exec(&format!("ALTER LOGIN {n} WITH PASSWORD = '{new}'")),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                assert!(
                    self.held.is_some(),
                    "the stand's own user keeps its password"
                );
                crate::common::ora_system_exec(&format!("ALTER USER {n} IDENTIFIED BY \"{new}\""));
            }
        }
        self.url = url;
        &self.url
    }

    /// Create the reader's table name once more, with integer columns of type `int` and holding its rows `ids`, in the schema this login finds a bare name in first; `None` on MySQL, where the URL names the database.
    pub fn table_in_its_own_schema(
        &self,
        int: &str,
        ids: std::ops::RangeInclusive<i64>,
    ) -> Option<OwnSchema> {
        let (e, n) = (self.engine, &self.name);
        let own = OwnSchema {
            engine: e,
            name: n.clone(),
            table: format!("{n}.{}", self.table),
            of: format!("{}.{}", e.own_schema(), self.table),
        };
        match e {
            SqlEngine::Mysql => return None,
            SqlEngine::Pg => e.exec(&format!("{} AUTHORIZATION {n}", e.create_schema_sql(n))),
            SqlEngine::Mssql => e.exec(&format!(
                "{}; ALTER USER {n} WITH DEFAULT_SCHEMA = {n}; GRANT SELECT ON SCHEMA::{n} TO {n}",
                e.create_schema_sql(n)
            )),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                crate::common::ora_system_exec(&format!("ALTER TRIGGER SYSTEM.{n}_LOGON DISABLE"));
                crate::common::ora_system_exec(&format!("ALTER USER {n} QUOTA UNLIMITED ON USERS"));
            }
        }
        own.create(&e.standard_columns(int));
        own.copy(ids);
        Some(own)
    }

    /// Take this reader's SELECT on its table away.
    pub fn revoke(&self) {
        self.select("REVOKE", "FROM");
    }

    /// Give this reader's SELECT on its table back.
    pub fn grant(&self) {
        self.select("GRANT", "TO");
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        let n = &self.name;
        let run = || match self.engine {
            SqlEngine::Pg => {}
            SqlEngine::Mysql => mysql_root_connect()
                .query_drop(format!("DROP USER IF EXISTS '{n}'@'%'"))
                .expect("mysql drop user"),
            SqlEngine::Mssql => {
                for spid in mssql_query_strings(&format!(
                    "SELECT CAST(session_id AS VARCHAR(12)) FROM sys.dm_exec_sessions WHERE login_name = '{n}'"
                )) {
                    let _ = crate::common::mssql_exec_once(&format!("KILL {spid}"));
                }
                self.engine.exec(&format!("DROP USER {n}; DROP LOGIN {n}"))
            }
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {}
        };
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).is_err() {
            eprintln!("could not drop the reader {n}");
        }
    }
}

/// A login's own schema holding a table of the stand's name (see [`Reader::table_in_its_own_schema`]); on SQL Server dropped with this guard, elsewhere with the login.
pub struct OwnSchema {
    engine: SqlEngine,
    pub name: String,
    table: String,
    /// The stand's table the rows are copied from.
    of: String,
}

impl OwnSchema {
    /// Run `sql` with the rights to write in this schema.
    fn exec(&self, sql: &str) {
        match self.engine {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => crate::common::ora_system_exec(sql),
            e => e.exec(sql),
        }
    }

    /// Create the table of this schema with `columns`, owned by the login.
    fn create(&self, columns: &str) {
        self.exec(&create_sql(&self.table, &format!("({columns})")));
        if matches!(self.engine, SqlEngine::Pg) {
            let owner = format!("ALTER TABLE {} OWNER TO {}", self.table, self.name);
            self.exec(&owner);
        }
    }

    /// Drop the table of this schema.
    fn drop_table(&self) {
        self.exec(&drop_table_sql(&self.table));
    }

    /// Create the table of this schema again, empty, with integer columns of type `int`: with the keys of the stand's table, or with a repeatable `id` and a nullable `ext_id`.
    pub fn create_again(&self, int: &str, keys: bool) {
        self.drop_table();
        let columns = self.engine.standard_columns(int);
        self.create(&match keys {
            true => columns,
            false => columns.replacen("PRIMARY KEY", "NOT NULL", 1).replacen(
                "NOT NULL UNIQUE",
                "NULL",
                1,
            ),
        });
    }

    /// Add the column `amount` of type `ty` holding `value` in every row.
    pub fn add_amount(&self, ty: &str, value: &str) {
        self.exec(&format!("ALTER TABLE {} ADD amount {ty}", self.table));
        self.exec(&format!("UPDATE {} SET amount = {value}", self.table));
    }

    /// Copy the rows `ids` of the stand's table into the table of this schema.
    pub fn copy(&self, ids: std::ops::RangeInclusive<i64>) {
        let (of, from, to) = (&self.of, ids.start(), ids.end());
        let rows = format!("SELECT * FROM {of} WHERE id BETWEEN {from} AND {to}");
        self.exec(&add_rows_sql(&self.table, &rows));
    }
}

impl Drop for OwnSchema {
    fn drop(&mut self) {
        if !matches!(self.engine, SqlEngine::Mssql) {
            return;
        }
        drop_schema(&|sql| self.exec(sql), &self.name, &self.table);
    }
}

/// A scratch database beside the stand's own, dropped with this guard.
pub struct SecondDatabase {
    engine: SqlEngine,
    pub name: String,
    /// The URL of the stand server it is on.
    server: String,
    /// Tables to drop one by one where the database itself outlives the guard (Oracle).
    tables: std::cell::RefCell<Vec<String>>,
}

impl SecondDatabase {
    /// The source URL of this database: the stand URL with another database path.
    pub fn url(&self) -> String {
        if let Some((_, url)) = self.engine.second_service() {
            return url();
        }
        let (server, _) = self.server.rsplit_once('/').expect("a database path");
        format!("{server}/{}", self.name)
    }

    /// The database's name as SQL spells it, its letter case kept where the server keeps it.
    fn sql_name(&self) -> String {
        match self.engine {
            SqlEngine::Pg => format!("\"{}\"", self.name),
            SqlEngine::Mysql => format!("`{}`", self.name),
            SqlEngine::Mssql => self.name.clone(),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => self.name.clone(),
        }
    }

    /// Run `sql` on the PostgreSQL server this database is on.
    fn exec_on_server(&self, sql: &str) {
        postgres::Client::connect(&self.server, postgres::NoTls)
            .and_then(|mut c| c.batch_execute(sql))
            .expect("pg exec on the server");
    }

    /// Run setup SQL where `table` resolves inside this database.
    pub fn exec(&self, sql: &str) {
        match self.engine {
            SqlEngine::Pg => postgres::Client::connect(&self.url(), postgres::NoTls)
                .expect("connect to the second database")
                .batch_execute(sql)
                .expect("pg exec"),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => crate::common::ora_exec_on(&self.url(), sql),
            _ => self.engine.exec(sql),
        }
    }

    /// `table` as setup SQL names it: bare on its own connection (PostgreSQL), qualified elsewhere.
    fn qualified(&self, table: &str) -> String {
        match self.engine {
            SqlEngine::Pg => table.to_string(),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => table.to_string(),
            SqlEngine::Mssql => format!("{}.dbo.{table}", self.name),
            _ => format!("{}.{table}", self.sql_name()),
        }
    }

    /// Create `table` here with the columns of [`SqlEngine::table`] and insert `ids`.
    pub fn table_with(&self, table: &str, ids: std::ops::RangeInclusive<i64>) {
        let (e, t) = (self.engine, self.qualified(table));
        self.exec(&create_sql(
            &t,
            &format!("({})", e.standard_columns(e.range_int())),
        ));
        self.tables.borrow_mut().push(t.clone());
        self.exec(&e.insert_sql(&t, ids, 180, Some(10)));
    }

    /// Create the view `view` over `id` and `ext_id` of a table of its own here that holds `ids`.
    pub fn view_with(&self, view: &str, ids: std::ops::RangeInclusive<i64>) {
        let rows = format!("{view}_rows");
        self.table_with(&rows, ids);
        let (view, rows) = (self.qualified(view), self.qualified(&rows));
        self.exec(&format!(
            "CREATE OR REPLACE VIEW {view} AS SELECT id, ext_id FROM {rows}"
        ));
    }

    /// Insert `ids` under the view of [`SecondDatabase::view_with`].
    pub fn insert(&self, view: &str, ids: std::ops::RangeInclusive<i64>) {
        let rows = self.qualified(&format!("{view}_rows"));
        self.exec(&self.engine.insert_sql(&rows, ids, 180, Some(10)));
    }
}

impl Drop for SecondDatabase {
    fn drop(&mut self) {
        #[cfg(feature = "oracle")]
        if let SqlEngine::Oracle = self.engine {
            for t in self.tables.borrow().iter() {
                let url = self.url();
                let drop = format!("DROP TABLE {t} PURGE");
                if std::panic::catch_unwind(|| crate::common::ora_exec_on(&url, &drop)).is_err() {
                    eprintln!("could not drop {t} in the second Oracle database");
                }
            }
            return;
        }
        let drop = match self.engine {
            SqlEngine::Pg => format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", self.sql_name()),
            SqlEngine::Mssql => format!(
                "ALTER DATABASE {0} SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE {0}",
                self.name
            ),
            SqlEngine::Mysql => {
                format!("DROP DATABASE IF EXISTS {}", self.sql_name())
            }
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                format!("DROP DATABASE IF EXISTS {}", self.name)
            }
        };
        let run = || match self.engine {
            SqlEngine::Mysql => mysql_root_connect().query_drop(&drop).expect("mysql drop"),
            SqlEngine::Pg => self.exec_on_server(&drop),
            SqlEngine::Mssql => self.engine.exec(&drop),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => self.engine.exec(&drop),
        };
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).is_err() {
            eprintln!("could not drop scratch database {}", self.name);
        }
    }
}

/// A schema (on MySQL a database, on Oracle a user) holding a table of the name a source table has, with a key and columns of its own; dropped with this guard.
pub struct Namesake {
    engine: SqlEngine,
    /// The server, as the URL of the source table names it.
    url: String,
    name: String,
    table: String,
    /// The user that is the schema on Oracle; dropped with all it owns.
    _user: Option<Box<dyn std::any::Any>>,
}

impl Namesake {
    /// Creates a table named `table` in a new schema on the server of `url` and adds the rows `ids`; the login of `url` may read it.
    pub fn beside(
        engine: SqlEngine,
        url: &str,
        table: &str,
        ids: std::ops::RangeInclusive<i64>,
    ) -> Self {
        engine.drove();
        let (name, user): (_, Option<Box<dyn std::any::Any>>) = match engine {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => {
                let user = crate::common::OracleUser::create("namesake", table);
                (user.name().to_string(), Some(Box::new(user)))
            }
            _ => (unique_name("namesake"), None),
        };
        let made = Self {
            engine,
            url: url.to_string(),
            table: format!("{name}.{table}"),
            name,
            _user: user,
        };
        let n = &made.name;
        made.exec(&match engine {
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => format!("ALTER USER {n} QUOTA UNLIMITED ON USERS"),
            e => e.create_schema_sql(n),
        });
        let (int, there) = (engine.range_int(), &made.table);
        let columns = format!("(id {int} NOT NULL, v {int} PRIMARY KEY, elsewhere {int} NULL)");
        made.exec(&create_sql(there, &columns));
        for id in ids {
            made.exec(&add_rows_sql(there, &format!("VALUES ({id}, {id}, NULL)")));
        }
        match engine {
            SqlEngine::Mysql => made.exec(&format!("GRANT SELECT ON {n}.* TO 'rivet'@'%'")),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => made.exec(&format!("GRANT SELECT ON {there} TO rivet")),
            _ => {}
        }
        made
    }

    /// Run `sql` as the administrator of the server.
    fn exec(&self, sql: &str) {
        match self.engine {
            SqlEngine::Pg => postgres::Client::connect(&self.url, postgres::NoTls)
                .expect("connect to the server of the source")
                .batch_execute(sql)
                .expect("pg exec"),
            SqlEngine::Mysql => {
                let root = self.url.replace("rivet:rivet@", "root:rivet@");
                mysql::Pool::new(root.as_str())
                    .and_then(|pool| pool.get_conn())
                    .and_then(|mut c| c.query_drop(sql))
                    .expect("mysql exec as root");
            }
            SqlEngine::Mssql if self.url == MSSQL_URL => mssql_exec(sql),
            SqlEngine::Mssql => crate::common::mssql_cdc_exec(sql),
            #[cfg(feature = "oracle")]
            SqlEngine::Oracle => crate::common::ora_system_exec(sql),
        }
    }
}

impl Drop for Namesake {
    fn drop(&mut self) {
        if !self.engine.folds_upper() {
            drop_schema(&|sql| self.exec(sql), &self.name, &self.table);
        }
    }
}

/// Drops `table` and then the schema `name` that held nothing else, by `exec`; on a failure says what is left.
fn drop_schema(exec: &dyn Fn(&str), name: &str, table: &str) {
    let drop = || {
        exec(&drop_table_sql(table));
        exec(&format!("DROP SCHEMA {name}"));
    };
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(drop)).is_err() {
        eprintln!("could not drop the schema {name}");
    }
}

/// The text the shared table stores beside `id`: one shape a reader of text may mishandle per residue of the id.
pub fn label_of(id: i64) -> Option<&'static str> {
    match id % 8 {
        0 => Some("caf\u{e9}"),
        1 => Some("\u{65e5}\u{672c}\u{8a9e}"),
        2 => Some("\u{1f600}"),
        3 => Some("it's \"x\""),
        4 => None,
        5 => Some("\u{3b1}\u{3b2}\u{3b3}  "),
        6 => Some("a\\b%_"),
        _ => Some("tab\there"),
    }
}

/// Panics unless every `label` of `batch` is the [`label_of`] its row's id; a batch without the two columns holds nothing to compare.
pub fn labels_are_the_ids_own(batch: &arrow::record_batch::RecordBatch) {
    let schema = batch.schema();
    let at = |name: &str| {
        schema
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case(name))
    };
    let (Some(id), Some(label)) = (at("id"), at("label")) else {
        return;
    };
    let Some(id) = batch.column(id).as_any().downcast_ref::<Int64Array>() else {
        return;
    };
    let label = arrow::compute::cast(batch.column(label), &arrow::datatypes::DataType::Utf8)
        .expect("a label column reads as text");
    let label = label
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .expect("text");
    for row in 0..batch.num_rows() {
        let got = (!label.is_null(row)).then(|| label.value(row));
        assert_eq!(
            got,
            label_of(id.value(row)),
            "the label of id {} is not the text the source holds",
            id.value(row)
        );
    }
}

/// The column `name` of `b`, matched in either case (Oracle's are upper-case).
fn column(b: &arrow::record_batch::RecordBatch, name: &str) -> arrow::array::ArrayRef {
    let schema = b.schema();
    let i = schema
        .fields()
        .iter()
        .position(|f| f.name().eq_ignore_ascii_case(name))
        .unwrap_or_else(|| panic!("no `{name}` column in {:?}", schema.fields()));
    b.column(i).clone()
}

/// Sorted `(id, time_spent)` of every part under `out`.
pub fn read_id_spent(out: &Path) -> Vec<(i64, Option<i32>)> {
    let mut rows = Vec::new();
    for b in read_all_parts(out) {
        labels_are_the_ids_own(&b);
        let (id, spent) = (column(&b, "id"), column(&b, "time_spent"));
        let id = id.as_any().downcast_ref::<Int64Array>().unwrap();
        let spent = spent.as_any().downcast_ref::<Int32Array>().unwrap();
        for i in 0..b.num_rows() {
            rows.push((id.value(i), (!spent.is_null(i)).then(|| spent.value(i))));
        }
    }
    rows.sort();
    rows
}

/// Sorted ids of every part under `out`.
pub fn read_ids(out: &Path) -> Vec<i64> {
    sorted_ids(&read_all_parts(out), |b| column(b, "id"))
}

/// Sorted `id` values of `batches`.
pub fn ids_of(batches: &[arrow::record_batch::RecordBatch]) -> Vec<i64> {
    sorted_ids(batches, |b| {
        b.column_by_name("id").expect("an id column").clone()
    })
}

/// Sorted values of the BIGINT column `id` picks in each batch.
fn sorted_ids(
    batches: &[arrow::record_batch::RecordBatch],
    id: impl Fn(&arrow::record_batch::RecordBatch) -> arrow::array::ArrayRef,
) -> Vec<i64> {
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            labels_are_the_ids_own(b);
            let col = id(b);
            let col = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("a BIGINT id");
            col.values().to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[cfg(test)]
mod tests {
    use super::{Int64Array, SqlEngine, label_of, labels_are_the_ids_own};
    use arrow::array::{ArrayRef, StringArray};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    /// A batch of `ids` under an `id` column, with `labels` under `name`.
    fn batch(ids: &[i64], name: &str, labels: Vec<Option<&str>>) -> RecordBatch {
        let id: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
        let label: ArrayRef = Arc::new(StringArray::from(labels));
        RecordBatch::try_from_iter([("id", id), (name, label)]).expect("a batch")
    }

    /// The comparison passes the text each id owns, in either case of the column name, and panics on one changed character, a lost NULL and a NULL in place of text.
    #[test]
    fn the_label_comparison_fails_on_any_text_that_is_not_the_ids_own() {
        let ids: Vec<i64> = (0..16).collect();
        let own = || ids.iter().map(|i| label_of(*i)).collect::<Vec<_>>();
        labels_are_the_ids_own(&batch(&ids, "label", own()));
        labels_are_the_ids_own(&batch(&ids, "LABEL", own()));
        labels_are_the_ids_own(&batch(&ids, "other", vec![Some("x"); 16]));
        let spoiled = |at: usize, with: Option<&'static str>| {
            let mut labels = own();
            labels[at] = with;
            let batch = batch(&ids, "label", labels);
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                labels_are_the_ids_own(&batch)
            }))
            .is_err()
        };
        assert!(spoiled(0, Some("cafe")), "an accent lost");
        assert!(spoiled(2, Some("\u{fffd}")), "a character replaced");
        assert!(spoiled(4, Some("")), "a NULL read as empty text");
        assert!(
            spoiled(5, Some("\u{3b1}\u{3b2}\u{3b3}")),
            "trailing spaces cut"
        );
        assert!(spoiled(7, None), "text read as NULL");
    }

    /// Every residue has its own shape, and each engine spells the quote, the backslash and the text outside ASCII its own way.
    #[test]
    fn a_label_is_written_as_the_engines_own_literal() {
        let shapes: std::collections::BTreeSet<_> = (0..8).map(label_of).collect();
        assert_eq!(shapes.len(), 8);
        assert_eq!(
            label_of(-3),
            label_of(7),
            "a negative id takes the last shape"
        );
        let lit = |e: SqlEngine, id: i64| e.text_literal(label_of(id));
        assert_eq!(lit(SqlEngine::Pg, 3), r#"'it''s "x"'"#);
        assert_eq!(lit(SqlEngine::Pg, 6), r"'a\b%_'");
        assert_eq!(lit(SqlEngine::Mysql, 6), r"'a\\b%_'");
        assert_eq!(lit(SqlEngine::Mssql, 0), "N'caf\u{e9}'");
        assert_eq!(lit(SqlEngine::Mysql, 4), "NULL");
        #[cfg(feature = "oracle")]
        {
            assert_eq!(lit(SqlEngine::Oracle, 2), r"UNISTR('\D83D\DE00')");
            assert_eq!(lit(SqlEngine::Oracle, 6), r"UNISTR('a\005Cb%_')");
            assert_eq!(lit(SqlEngine::Oracle, 3), r#"UNISTR('it''s "x"')"#);
        }
    }
}

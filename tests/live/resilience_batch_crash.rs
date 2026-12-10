//! Batch crash-point cells: one body per `UnitPhase` (crate `rivet-scenarios`), one `#[test]` per runner, unfolded from `UnitPhase::ALL` by `for_each_unit_phase!`.
//!
//! Module path `resilience_batch_crash::<hook>::<runner>`; the runner axis is `runner_cells!`, one entry per `SourceType` (matched exhaustively) with the runners it drives.

use crate::common::*;
use mysql::prelude::Queryable;
use rivet::config::SourceType;
use rivet::for_each_unit_phase;
use rivet_scenarios::{Row, Stand, UnitPhase, grade, guarantees};
use std::marker::PhantomData;

const PANIC_ENV: &str = "RIVET_TEST_PANIC_AT";
const INJECTED: &str = "rivet test-hook: injected";
const LEDGER: &str = include_str!("../../docs/resilience-matrix.yaml");

/// Engine adapter: how to seed a fixture, build its batch rig, read the destination and grow the source.
pub trait BatchEngine {
    const SERVICE: LiveService;
    /// The ledger key and test name of this runner.
    const RUNNER: &'static str;
    /// Whether an incremental run stores a cursor the cells can assert on.
    const TRACKS_CURSOR: bool;
    /// Name of the integer id column in the delivered parquet.
    const ID_COLUMN: &'static str;
    /// DuckDB expression over the delivered parquet that reads the `v` value of a row.
    const VALUE_EXPR: &'static str = "v";
    /// Rows per page where the engine exports by pages.
    const PAGE: Option<i64> = None;
    /// Seed `rows` rows with ids 1..=rows, the value `row<id>` and an updated_at column ascending in id.
    fn seed(rows: i64) -> SeededTable;
    /// Rig that exports `table` as `export`.
    fn rig(table: &str, export: &str) -> Rig;
    /// Rows the source table holds, counted at the source.
    fn source_rows(table: &str) -> i64;
    /// Every `(id, v)` row the source table holds, read through the engine's client.
    fn source_values(table: &str) -> Vec<Row>;
    /// Insert ids `after + 1..=after + 3` with updated_at past the seeded cursor.
    fn insert_late(table: &str, after: i64);
    /// Parts one full export of `rows` rows writes.
    fn parts(_rows: i64) -> usize {
        1
    }
    /// Rows the first part holds, which a crash right after its write leaves orphaned.
    fn first_part_rows(rows: i64) -> i64 {
        rows
    }
}

/// Fixture handle: its name plus a guard that removes the fixture on scope exit.
pub struct SeededTable {
    name: String,
    _guard: Box<dyn std::any::Any>,
}

impl SeededTable {
    /// The fixture's name: the table, or the database of a collection.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Drops a named fixture through its engine's drop fn.
struct Drops(String, fn(&str));

impl Drop for Drops {
    /// Drop the fixture.
    fn drop(&mut self) {
        (self.1)(&self.0);
    }
}

pub struct Postgres;
pub struct Mysql;
pub struct Mssql;
#[cfg(feature = "oracle")]
pub struct Oracle;
pub struct MongoKeyset;
pub struct MongoSingle;

impl BatchEngine for Postgres {
    const SERVICE: LiveService = LiveService::Postgres;
    const RUNNER: &'static str = "postgres";
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

    /// Seed `(id BIGINT PK, v TEXT, updated_at TIMESTAMPTZ)`.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11");
        pg_connect()
            .batch_execute(&format!(
                "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL);
                 INSERT INTO {name} (id, v, updated_at)
                 SELECT g, 'row' || g, now() - (interval '1 minute') * ({rows} - g)
                 FROM generate_series(1, {rows}) g;"
            ))
            .unwrap();
        let guard = Drops(name.clone(), |t| {
            if let Ok(mut c) = postgres::Client::connect(POSTGRES_URL, postgres::NoTls) {
                let _ = c.execute(&format!("DROP TABLE IF EXISTS {t}"), &[]);
            }
        });
        SeededTable {
            name,
            _guard: Box::new(guard),
        }
    }

    /// Incremental Postgres rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::pg_batch(export)
            .query(&format!("SELECT id, v, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        pg_connect()
            .query_one(&format!("SELECT count(*) FROM {table}"), &[])
            .unwrap()
            .get(0)
    }

    /// Every `(id, v)` row of the table.
    fn source_values(table: &str) -> Vec<Row> {
        pg_connect()
            .query(&format!("SELECT id, v FROM {table}"), &[])
            .unwrap()
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect()
    }

    /// Append the next three ids one hour ahead.
    fn insert_late(table: &str, after: i64) {
        pg_connect()
            .batch_execute(&format!(
                "INSERT INTO {table} (id, v, updated_at)
                 SELECT g, 'row' || g, now() + (interval '1 hour') * g FROM generate_series({}, {}) g;",
                after + 1,
                after + 3
            ))
            .unwrap();
    }
}

impl BatchEngine for Mysql {
    const SERVICE: LiveService = LiveService::Mysql;
    const RUNNER: &'static str = "mysql";
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

    /// Seed `(id BIGINT PK, v VARCHAR, updated_at DATETIME)`.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11_mysql");
        let mut c = mysql_connect();
        c.query_drop(format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v VARCHAR(32) NOT NULL, updated_at DATETIME NOT NULL) ENGINE=InnoDB;"
        ))
        .expect("create mysql qa11 table");
        if rows > 0 {
            let vals: Vec<String> = (1..=rows)
                .map(|i| {
                    format!(
                        "({i}, 'row{i}', DATE_SUB(NOW(), INTERVAL {} SECOND))",
                        rows - i
                    )
                })
                .collect();
            c.query_drop(format!(
                "INSERT INTO {name} (id, v, updated_at) VALUES {}",
                vals.join(", ")
            ))
            .expect("seed mysql qa11 rows");
        }
        let guard = Drops(name.clone(), |t| {
            if let Ok(pool) = mysql::Pool::new(MYSQL_URL)
                && let Ok(mut c) = pool.get_conn()
            {
                let _ = c.query_drop(format!("DROP TABLE IF EXISTS {t}"));
            }
        });
        SeededTable {
            name,
            _guard: Box::new(guard),
        }
    }

    /// Incremental MySQL rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::mysql_batch(export)
            .query(&format!("SELECT id, v, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        mysql_connect()
            .query_first(format!("SELECT COUNT(*) FROM {table}"))
            .expect("count mysql qa11 rows")
            .expect("COUNT returns a row")
    }

    /// Every `(id, v)` row of the table.
    fn source_values(table: &str) -> Vec<Row> {
        mysql_connect()
            .query(format!("SELECT id, v FROM {table}"))
            .expect("read mysql qa11 rows")
    }

    /// Append the next three ids one to three hours ahead.
    fn insert_late(table: &str, after: i64) {
        mysql_connect()
            .query_drop(format!(
                "INSERT INTO {table} (id, v, updated_at) VALUES \
                 ({a}, 'row{a}', DATE_ADD(NOW(), INTERVAL 1 HOUR)), \
                 ({b}, 'row{b}', DATE_ADD(NOW(), INTERVAL 2 HOUR)), \
                 ({c}, 'row{c}', DATE_ADD(NOW(), INTERVAL 3 HOUR))",
                a = after + 1,
                b = after + 2,
                c = after + 3
            ))
            .expect("insert mysql late rows");
    }
}

impl BatchEngine for Mssql {
    const SERVICE: LiveService = LiveService::Mssql;
    const RUNNER: &'static str = "mssql";
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

    /// Seed `(id BIGINT PK, v VARCHAR, updated_at DATETIME2(6))`, matching rivet's microsecond mapping.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11_mssql");
        mssql_drop_table(&name);
        mssql_exec(&format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v VARCHAR(32) NOT NULL, updated_at DATETIME2(6) NOT NULL);"
        ));
        if rows > 0 {
            let vals: Vec<String> = (1..=rows)
                .map(|i| {
                    format!(
                        "({i}, 'row{i}', DATEADD(SECOND, -{}, SYSUTCDATETIME()))",
                        rows - i
                    )
                })
                .collect();
            for batch in vals.chunks(MSSQL_ROWS_PER_INSERT) {
                mssql_exec(&format!(
                    "INSERT INTO {name} (id, v, updated_at) VALUES {}",
                    batch.join(", ")
                ));
            }
        }
        SeededTable {
            name: name.clone(),
            _guard: Box::new(Drops(name, mssql_drop_table)),
        }
    }

    /// Incremental MSSQL rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::mssql_batch(export)
            .query(&format!("SELECT id, v, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        mssql_query_i64(&format!("SELECT COUNT(*) FROM {table}"))
    }

    /// Every `(id, v)` row of the table.
    fn source_values(table: &str) -> Vec<Row> {
        mssql_query_strings(&format!(
            "SELECT CAST(id AS VARCHAR(20)) + '|' + v FROM {table}"
        ))
        .iter()
        .map(|r| pair_of(r))
        .collect()
    }

    /// Append the next three ids one to three hours ahead.
    fn insert_late(table: &str, after: i64) {
        mssql_exec(&format!(
            "INSERT INTO {table} (id, v, updated_at) VALUES \
             ({a}, 'row{a}', DATEADD(HOUR, 1, SYSUTCDATETIME())), \
             ({b}, 'row{b}', DATEADD(HOUR, 2, SYSUTCDATETIME())), \
             ({c}, 'row{c}', DATEADD(HOUR, 3, SYSUTCDATETIME()))",
            a = after + 1,
            b = after + 2,
            c = after + 3
        ));
    }
}

#[cfg(feature = "oracle")]
impl BatchEngine for Oracle {
    const SERVICE: LiveService = LiveService::Oracle;
    const RUNNER: &'static str = "oracle";
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "ID";

    /// Seed `(ID NUMBER PK, V VARCHAR2, UPDATED_AT TIMESTAMP)` with one row per id.
    fn seed(rows: i64) -> SeededTable {
        let t = OracleTable::create(
            "ora_qa11",
            "id NUMBER(10) PRIMARY KEY, v VARCHAR2(32) NOT NULL, updated_at TIMESTAMP(6) NOT NULL",
        );
        ora_exec(&format!(
            "INSERT INTO {} SELECT LEVEL, 'row' || LEVEL, TIMESTAMP '2024-01-01 00:00:00' + NUMTODSINTERVAL(LEVEL, 'SECOND') \
             FROM dual CONNECT BY LEVEL <= {rows}",
            t.name()
        ));
        SeededTable {
            name: t.name().to_string(),
            _guard: Box::new(t),
        }
    }

    /// Incremental Oracle rig on `UPDATED_AT`; the source table is named by the seed.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::oracle_batch(table)
            .export_named(export)
            .mode("incremental")
            .export_line("cursor_column: UPDATED_AT")
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        ora_text_rows(&format!("SELECT TO_CHAR(COUNT(*)) FROM {table}"))
            .first()
            .and_then(|r| r.first().cloned().flatten())
            .and_then(|n| n.parse().ok())
            .expect("COUNT returns a number")
    }

    /// Every `(id, v)` row of the table.
    fn source_values(table: &str) -> Vec<Row> {
        ora_text_rows(&format!("SELECT TO_CHAR(id), v FROM {table}"))
            .iter()
            .map(|r| {
                let cell = |i: usize| r[i].clone().expect("a seeded cell is not null");
                (cell(0).parse().expect("an integer id"), cell(1))
            })
            .collect()
    }

    /// Append the next three ids one to three seconds past the seeded cursor.
    fn insert_late(table: &str, after: i64) {
        ora_exec(&format!(
            "INSERT INTO {table} SELECT LEVEL + {after}, 'row' || (LEVEL + {after}), TIMESTAMP '2024-01-01 00:00:00' + NUMTODSINTERVAL(LEVEL + {after}, 'SECOND') \
             FROM dual CONNECT BY LEVEL <= 3"
        ));
    }
}

/// The rig both Mongo runners share: full export of `t` in the database `table`, read back through DuckDB.
fn mongo_rig(table: &str, export: &str) -> Rig {
    Rig::mongo_batch("t")
        .export_named(export)
        .source_url(&MongoTest::url(MONGO_PORT, table))
        .duckdb_oracle()
}

impl BatchEngine for MongoKeyset {
    const SERVICE: LiveService = LiveService::Mongo;
    const RUNNER: &'static str = "mongo";
    const TRACKS_CURSOR: bool = false;
    const ID_COLUMN: &'static str = "_id";
    const VALUE_EXPR: &'static str = "json_extract_string(document, '$.v')";
    const PAGE: Option<i64> = Some(MONGO_PAGE);

    /// Seed collection `t` of a fresh database with `{_id, v: "row<id>"}`; the database is the table name.
    fn seed(rows: i64) -> SeededTable {
        require_alive(LiveService::DuckDb);
        let db = unique_name("crash");
        MongoTest::connect(MONGO_PORT, &db).seed_int_id("t", rows);
        let guard = Drops(db.clone(), |d| {
            MongoTest::connect(MONGO_PORT, d).drop_database();
        });
        SeededTable {
            name: db,
            _guard: Box::new(guard),
        }
    }

    /// Keyset full export of `t` in the database `table`, `MONGO_PAGE` rows per page.
    fn rig(table: &str, export: &str) -> Rig {
        mongo_rig(table, export).mongo(&format!("page_size: {MONGO_PAGE}"))
    }

    /// Count the documents of `t`.
    fn source_rows(table: &str) -> i64 {
        i64::try_from(MongoTest::connect(MONGO_PORT, table).count("t")).expect("a small count")
    }

    /// Every `(_id, v)` pair of `t`.
    fn source_values(table: &str) -> Vec<Row> {
        MongoTest::connect(MONGO_PORT, table)
            .current_state_i64("t", "v")
            .into_iter()
            .collect()
    }

    /// Append the next three ids into `t`.
    fn insert_late(table: &str, after: i64) {
        MongoTest::connect(MONGO_PORT, table).append_int_id("t", after + 1, 3);
    }

    /// One part per page.
    fn parts(rows: i64) -> usize {
        usize::try_from((rows + MONGO_PAGE - 1) / MONGO_PAGE).expect("a positive page count")
    }

    /// One page.
    fn first_part_rows(rows: i64) -> i64 {
        rows.min(MONGO_PAGE)
    }
}

impl BatchEngine for MongoSingle {
    const SERVICE: LiveService = LiveService::Mongo;
    const RUNNER: &'static str = "mongo_single";
    const TRACKS_CURSOR: bool = false;
    const ID_COLUMN: &'static str = "_id";
    const VALUE_EXPR: &'static str = MongoKeyset::VALUE_EXPR;

    /// The collection the keyset runner seeds.
    fn seed(rows: i64) -> SeededTable {
        MongoKeyset::seed(rows)
    }

    /// Full export of `t` with no `page_size`: the single-runner snapshot, one part.
    fn rig(table: &str, export: &str) -> Rig {
        mongo_rig(table, export)
    }

    /// Count the documents of `t`.
    fn source_rows(table: &str) -> i64 {
        MongoKeyset::source_rows(table)
    }

    /// Every `(_id, v)` pair of `t`.
    fn source_values(table: &str) -> Vec<Row> {
        MongoKeyset::source_values(table)
    }

    /// Append the next three ids into `t`.
    fn insert_late(table: &str, after: i64) {
        MongoKeyset::insert_late(table, after);
    }
}

const MONGO_PORT: u16 = 27017;
const MSSQL_ROWS_PER_INSERT: usize = 1000;
const MONGO_PAGE: i64 = 3;

/// The `(id, v)` pair of an `id|v` text row.
fn pair_of(text: &str) -> Row {
    let (id, v) = text.split_once('|').expect("an `id|v` row");
    (id.trim().parse().expect("an integer id"), v.to_string())
}

/// The ledger row of a phase, `batch_crash_<hook>`.
fn ledger_row(phase: UnitPhase) -> serde_yaml_ng::Value {
    let doc: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(LEDGER).expect("docs/resilience-matrix.yaml parses");
    let id = format!("batch_crash_{}", phase.hook());
    doc["scenarios"]
        .as_sequence()
        .and_then(|rows| rows.iter().find(|r| r["id"].as_str() == Some(&id)))
        .cloned()
        .unwrap_or_else(|| panic!("docs/resilience-matrix.yaml has no row `{id}`"))
}

/// The ledger's `na:` reason for a runner's cell at a phase, where the runner never reaches the hook; a row with no cell for the runner is an error.
fn ledger_na(runner: &str, phase: UnitPhase) -> Option<String> {
    let row = ledger_row(phase);
    let cell = if row[runner].is_null() {
        &row["runners"][runner]
    } else {
        &row[runner]
    };
    assert!(
        !cell.is_null(),
        "docs/resilience-matrix.yaml row `batch_crash_{}` has no cell for the runner `{runner}`",
        phase.hook()
    );
    cell["na"].as_str().map(str::to_string)
}

/// Whether two strings are byte-equal, usable in a const assertion.
const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// One runner's live cell: its seeded table, the rig that exports it and the export's name.
struct LiveStand<E: BatchEngine> {
    table: Option<SeededTable>,
    rig: Option<Rig>,
    export: String,
    engine: PhantomData<E>,
}

impl<E: BatchEngine> LiveStand<E> {
    /// A cell on a live `E` with nothing seeded yet.
    fn new() -> Self {
        require_alive(E::SERVICE);
        Self {
            table: None,
            rig: None,
            export: unique_name("qa11"),
            engine: PhantomData,
        }
    }

    /// The rig, which exists once the body has seeded.
    fn rig(&self) -> &Rig {
        self.rig.as_ref().expect("the body seeds before it runs")
    }

    /// The seeded table's name.
    fn table(&self) -> &str {
        &self
            .table
            .as_ref()
            .expect("the body seeds before it reads the source")
            .name
    }
}

impl<E: BatchEngine> Stand for LiveStand<E> {
    type Dest = DiskDestination;

    /// Whether this engine keeps a cursor.
    fn tracks_cursor(&self) -> bool {
        E::TRACKS_CURSOR
    }

    /// The engine's page size, where it pages.
    fn page_size(&self) -> Option<i64> {
        E::PAGE
    }

    /// Seed the table and build the rig.
    fn seed(&mut self, rows: i64) {
        let table = E::seed(rows);
        self.rig = Some(E::rig(&table.name, &self.export));
        self.table = Some(table);
    }

    /// Count at the source.
    fn source_rows(&self) -> i64 {
        E::source_rows(self.table())
    }

    /// Read every row at the source.
    fn source_values(&self) -> Vec<Row> {
        E::source_values(self.table())
    }

    /// Grow the source past the stored cursor.
    fn insert_late(&self, after: i64) {
        E::insert_late(self.table(), after);
    }

    /// Run with the hook injected; it must die there.
    fn crash_at(&self, phase: UnitPhase) {
        let out = self
            .rig()
            .run_args_env(&["--export", &self.export], &[(PANIC_ENV, phase.hook())]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success(),
            "rivet run with {PANIC_ENV}={} must exit non-zero; stderr:\n{stderr}",
            phase.hook()
        );
        assert!(
            stderr.contains(INJECTED),
            "the run must die at the hook, not elsewhere; stderr:\n{stderr}"
        );
    }

    /// A run with no hook must succeed.
    fn recover(&self) {
        let rec = self.rig().run_args(&["--export", &self.export]);
        assert!(
            rec.status.success(),
            "recovery run must succeed; stderr:\n{}",
            String::from_utf8_lossy(&rec.stderr)
        );
    }

    /// Parts a full export of `rows` rows writes.
    fn parts_for(&self, rows: i64) -> usize {
        E::parts(rows)
    }

    /// Rows of the first part.
    fn first_part_rows(&self, rows: i64) -> i64 {
        E::first_part_rows(rows)
    }

    /// File-log rows of the export.
    fn manifest_rows(&self) -> i64 {
        file_log_rows(&self.rig().config_path(), &self.export)
    }

    /// Run statuses of the export.
    fn run_statuses(&self) -> Vec<String> {
        run_statuses_and_cursor(&self.rig().config_path(), &self.export).0
    }

    /// Stored cursor of the export.
    fn cursor(&self) -> Option<String> {
        run_statuses_and_cursor(&self.rig().config_path(), &self.export).1
    }

    /// The rig's out dir.
    fn destination(&self) -> DiskDestination {
        DiskDestination::of(self.rig().out_dir(), E::ID_COLUMN, E::VALUE_EXPR)
    }
}

/// A runner that never reaches a phase: the hook must not fire, and the run succeeds.
fn hook_stays_silent<E: BatchEngine>(phase: UnitPhase, why: &str) {
    let mut stand = LiveStand::<E>::new();
    stand.seed(3);
    let out = stand
        .rig()
        .run_args_env(&["--export", &stand.export], &[(PANIC_ENV, phase.hook())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && !stderr.contains(INJECTED),
        "the ledger's na for {} on {} says the hook cannot fire ({why}): the run must succeed without the injection; stderr:\n{stderr}",
        phase.hook(),
        E::RUNNER
    );
}

/// One live cell: the silent check where the ledger marks the runner `na:` at the phase, else the phase's body.
fn cell<E: BatchEngine>(phase: UnitPhase) {
    println!("guarantees at stake in this cell: {:?}", guarantees(phase));
    match ledger_na(E::RUNNER, phase) {
        Some(why) => hook_stays_silent::<E>(phase, &why),
        None => grade(phase, &mut LiveStand::<E>::new()),
    }
}

/// The phase callback of `for_each_unit_phase!`: one module per phase, with a `#[test]` per runner of `runner_cells!` and the phase's `cells()`.
macro_rules! phase_cells {
    ([$runners:tt] $($(#[$doc:meta])* $variant:ident => $hook:ident, parks: $parks:literal;)+) => {
        $(
            pub mod $hook {
                use super::*;
                phase_cells!(@runners $variant, $runners);
            }
        )+

        /// Every `(phase, runner)` cell the unfolding generated.
        fn all_cells() -> Vec<(UnitPhase, &'static str)> {
            let mut out = Vec::new();
            $( out.extend($hook::cells().into_iter().map(|r| (UnitPhase::$variant, r))); )+
            out
        }
    };
    (@runners $variant:ident, {$($(#[cfg($($gate:tt)*)])? $kind:ident => $why:literal [$($test:ident: $adapter:ident),+ $(,)?];)+}) => {
        /// The runners of this phase's built cells.
        pub fn cells() -> Vec<&'static str> {
            let mut out = Vec::new();
            $(
                $(#[cfg($($gate)*)])?
                out.extend([$(stringify!($test)),+]);
            )+
            out
        }

        $(
            $(#[cfg($($gate)*)])?
            phase_cells!(@tests $variant, $why [$($test: $adapter),+]);
        )+
    };
    (@tests $variant:ident, $why:literal [$($test:ident: $adapter:ident),+]) => {
        $(
            const _: () = assert!(
                same(stringify!($test), <$adapter as BatchEngine>::RUNNER),
                "a cell's test name is its runner's ledger key"
            );

            #[test]
            #[ignore = $why]
            fn $test() {
                cell::<$adapter>(UnitPhase::$variant)
            }
        )+
    };
}

/// The runner axis: every `SourceType` once, with the runners it drives; the exhaustive matches refuse a new engine that has no entry.
macro_rules! runner_cells {
    ($($(#[cfg($($gate:tt)*)])? $kind:ident => $why:literal [$($test:ident: $adapter:ident),+ $(,)?];)+) => {
        /// The engines of the runner axis.
        const KINDS: &[SourceType] = &[$(SourceType::$kind),+];

        /// The runners that drive `kind`.
        fn runners_of(kind: SourceType) -> &'static [&'static str] {
            match kind {
                $(SourceType::$kind => &[$(stringify!($test)),+],)+
            }
        }

        /// Whether this build compiles the engine's runners.
        fn is_built(kind: SourceType) -> bool {
            match kind {
                $(SourceType::$kind => $(cfg!($($gate)*) &&)? true,)+
            }
        }

        for_each_unit_phase!(phase_cells, {
            $($(#[cfg($($gate)*)])? $kind => $why [$($test: $adapter),+];)+
        });
    };
}

runner_cells! {
    Postgres => "live: requires docker compose stand" [postgres: Postgres];
    Mysql => "live: requires docker compose stand" [mysql: Mysql];
    Mssql => "live: requires docker compose stand" [mssql: Mssql];
    #[cfg(feature = "oracle")]
    Oracle => "live: requires docker compose oracle" [oracle: Oracle];
    Mongo => "live: requires docker compose up -d mongo" [mongo: MongoKeyset, mongo_single: MongoSingle];
}

/// The cells the unfolding generated are every phase by every built runner, and the ledger's `na:` cells are the ones no body grades.
#[test]
fn the_generated_cells_are_every_phase_by_every_runner_minus_the_ledger_na() {
    let cells = all_cells();
    let axis: Vec<&str> = KINDS
        .iter()
        .filter(|k| is_built(**k))
        .flat_map(|k| runners_of(*k).iter().copied())
        .collect();
    assert!(
        axis.len() >= 5,
        "the runner axis holds the five engines' runners: {axis:?}"
    );
    assert_eq!(
        cells.len(),
        UnitPhase::ALL.len() * axis.len(),
        "a cell for every phase of UnitPhase::ALL and every built runner"
    );
    for &phase in UnitPhase::ALL {
        for runner in &axis {
            assert!(
                cells.contains(&(phase, *runner)),
                "no cell for {} on {runner}",
                phase.hook()
            );
        }
    }
    let silent = cells
        .iter()
        .filter(|(p, r)| ledger_na(r, *p).is_some())
        .count();
    let graded = cells
        .iter()
        .filter(|(p, r)| ledger_na(r, *p).is_none())
        .count();
    assert_eq!(
        graded,
        UnitPhase::ALL.len() * axis.len() - silent,
        "graded cells are the product minus the ledger's na"
    );
}

//! Source conformance (docs/source-conformance-matrix.yaml): every method of the `Source` and
//! `Catalog` traits called directly, one cell per method and engine, with ONE body per method for the
//! four SQL engines and one for MongoDB. What an engine answers differently is a named expectation of
//! that engine below, never a second body.

use std::cell::{Cell, RefCell};

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;

use crate::common::need::{Mongo, needs};
use crate::common::*;
use crate::kept_types::kept_types_keep_values;
use crate::server_truth::{
    a_hypertable_keeps_its_key, named_keys_hold, the_primary_key_tells_rows_apart,
};
use rivet::config::{IncrementalCursorMode, SourceType};
use rivet::source::catalog::{
    CapturedFacts, CapturedTable, Catalog, ColumnMark, Filled, HoldsNull, Replaced, nullability,
};
use rivet::source::cdc::ReadableColumns;
use rivet::source::cdc::value::RivetValue;
use rivet::source::cursor_plan::IncrementalCursorPlan;
use rivet::source::{BatchSink, Described, ExportRequest, KeySampler, Source, TableIntrospection};
use rivet::tuning::{SourceTuning, StatementLimits};
use rivet::types::{ColumnOverrides, EngineTypes, TypeMapping};
use rivet_core::facade::answer::{Answer, Evidence, No};
use rivet_core::facade::error::{Result, error_code};
use rivet_core::facade::sql::{FoundRelation, NamePart, Sighting, Statement, TableName};
use rivet_scenarios::source_method::SourceMethod;

/// A connected source that records which methods its caller asked.
struct Noted {
    source: Box<dyn Source>,
    asked: RefCell<Vec<SourceMethod>>,
}

impl Noted {
    /// The source of `kind` at `url`, nothing asked yet.
    fn connect(kind: SourceType, url: &str) -> Noted {
        Noted {
            source: rivet::engines::connect(kind, url, None, None).expect("connect"),
            asked: RefCell::default(),
        }
    }
}

/// Implements both traits for [`Noted`] from the list the matrix rows are made of: each method records itself and asks the source.
macro_rules! note_methods {
    (
        Source { $($sv:ident: $sw:literal => fn $sn:ident($($ss:tt)*) -> $sr:ty;)+ }
        Catalog { $($cv:ident: $cw:literal => fn $cn:ident($($cs:tt)*) -> $cr:ty;)+ }
    ) => {
        impl Source for Noted {
            $(note_method!($sv $sn ($($ss)*) $sr; source);)+

            fn catalog(&mut self) -> &mut dyn Catalog {
                self
            }
        }

        impl Catalog for Noted {
            $(note_method!($cv $cn ($($cs)*) $cr; catalog);)+
        }
    };
}

/// One method of [`note_methods!`].
macro_rules! note_method {
    ($variant:ident $name:ident (&$self:ident) $ret:ty; source) => {
        fn $name(&$self) -> $ret {
            $self.asked.borrow_mut().push(SourceMethod::$variant);
            $self.source.$name()
        }
    };
    ($variant:ident $name:ident (&mut $self:ident $(, $arg:ident: $ty:ty)*) $ret:ty; source) => {
        fn $name(&mut $self $(, $arg: $ty)*) -> $ret {
            $self.asked.borrow_mut().push(SourceMethod::$variant);
            $self.source.$name($($arg),*)
        }
    };
    ($variant:ident $name:ident (&mut $self:ident $(, $arg:ident: $ty:ty)*) $ret:ty; catalog) => {
        fn $name(&mut $self $(, $arg: $ty)*) -> $ret {
            $self.asked.borrow_mut().push(SourceMethod::$variant);
            $self.source.catalog().$name($($arg),*)
        }
    };
}

rivet_scenarios::source_methods!(note_methods);

const ROWS: i64 = 40;
const MONGO_PORT: u16 = 27017;
const COLUMNS: [&str; 6] = [
    "id",
    "ext_id",
    "server_time",
    "updated_at",
    "time_spent",
    "label",
];

/// What one export handed its sink: each schema's column names, the type of the first column and its value in every row.
#[derive(Default)]
struct Collected {
    schemas: Vec<Vec<String>>,
    first_column: Vec<i64>,
    first_type: Option<DataType>,
    rows: usize,
}

impl BatchSink for Collected {
    fn set_source_cursor(&mut self, _token: String) {}

    fn note_nulled(&mut self, _column: &str, _n: u64) {}

    fn on_schema(&mut self, schema: SchemaRef) -> Result<()> {
        self.schemas
            .push(schema.fields().iter().map(|f| f.name().clone()).collect());
        self.first_type = schema.fields().first().map(|f| f.data_type().clone());
        Ok(())
    }
    fn on_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.rows += batch.num_rows();
        labels_are_the_ids_own(batch);
        if let Some(ids) = batch.column(0).as_any().downcast_ref::<Int64Array>() {
            self.first_column.extend(ids.iter().flatten());
        }
        Ok(())
    }
}

/// Read `query` whole (of `relation`, for an engine that reads a collection by name) into `sink`; whoever hears its columns waits on a runtime of its own, as a state session that connects again does.
fn export(
    source: &mut Noted,
    query: &Statement,
    relation: Option<&str>,
    sink: &mut Collected,
) -> Result<()> {
    let request = ExportRequest {
        query,
        catalog_hint_query: None,
        incremental: None,
        cursor: None,
        tuning: &SourceTuning::from_config(None),
        column_overrides: &Default::default(),
        page_limit: None,
        base_relation: relation,
        upper_bound: None,
        key_rest: &[],
        key_range: false,
        edge: None,
        judge: None,
    };
    let told = Cell::new(0);
    let waits = |_: Described<'_>| {
        told.set(told.get() + 1);
        let own = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        own.block_on(std::future::ready(Ok(())))
    };
    let done = source.export(&request.judged_by(&waits), sink);
    assert!(
        done.is_err() || told.get() == 1,
        "the columns were told {} times",
        told.get()
    );
    done
}

/// What one whole read of `query` hands its sink.
fn read(source: &mut Noted, query: &str, relation: Option<&str>) -> Collected {
    let mut sink = Collected::default();
    export(source, &Statement::in_test(query), relation, &mut sink).expect("export");
    sink
}

/// The schema a bare name is found in, the read of the server's own number of a table and the read of the database's own name, none where its letter case means nothing.
type Found = (&'static str, fn(&str) -> String, Option<&'static str>);

/// What an engine answers its own way.
struct Ways {
    source_type: SourceType,
    /// The engine name in `server_context`.
    label: &'static str,
    /// The prefix of every harm counter.
    counters: &'static str,
    /// The catalog gives a row size (`avg_row_bytes`).
    sizes_rows: bool,
    /// `native_column_types` adds full types the wire metadata lacks.
    adds_native_types: bool,
    /// `INT` is an integer column (Oracle holds it as `NUMBER(38)`).
    int_is_integer: bool,
    /// Statements that read the governor's counter straight from the server; the first the server answers is the one.
    pressure_sql: &'static [&'static str],
    /// The schemas a sink is handed for a result with no row: the query's columns (`true`) or none (`false`), in order.
    empty_result_schemas: &'static [bool],
    /// A table body holding one timestamp finer than a microsecond and one coarser, with the finer one's name; none where the engine has no such type.
    finer_ddl: Option<(&'static str, &'static str)>,
    /// Where a bare name is found; none where the URL names the database.
    found: Option<Found>,
}

fn ways(engine: SqlEngine) -> Ways {
    match engine {
        SqlEngine::Pg => Ways {
            source_type: SourceType::Postgres,
            label: "postgres",
            pressure_sql: &[
                "SELECT num_requested FROM pg_stat_checkpointer",
                "SELECT checkpoints_req FROM pg_stat_bgwriter",
            ],
            counters: "pg_",
            sizes_rows: true,
            adds_native_types: false,
            int_is_integer: true,
            empty_result_schemas: &[false],
            finer_ddl: None,
            found: Some((
                "public",
                |t| format!("SELECT '{t}'::regclass::oid::text"),
                Some("SELECT current_database()::text"),
            )),
        },
        SqlEngine::Mysql => Ways {
            source_type: SourceType::Mysql,
            label: "mysql",
            pressure_sql: &[
                "SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_log_waits'",
            ],
            counters: "mysql_",
            sizes_rows: true,
            adds_native_types: true,
            int_is_integer: true,
            empty_result_schemas: &[true, false],
            finer_ddl: None,
            found: Some((
                "rivet",
                |t| {
                    format!(
                        "SELECT DATE_FORMAT(CONVERT_TZ(CREATE_TIME, @@session.time_zone, '+00:00'), \
                         '%Y-%m-%dT%H:%i:%sZ') FROM information_schema.TABLES \
                         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '{t}'"
                    )
                },
                None,
            )),
        },
        SqlEngine::Mssql => Ways {
            source_type: SourceType::Mssql,
            label: "mssql",
            pressure_sql: &[
                "SELECT cntr_value FROM sys.dm_os_performance_counters WHERE counter_name LIKE 'Log Flush Waits%' AND instance_name = '_Total'",
            ],
            counters: "mssql_",
            sizes_rows: false,
            adds_native_types: false,
            int_is_integer: true,
            empty_result_schemas: &[true],
            finer_ddl: Some((
                "id INT PRIMARY KEY, t7 DATETIME2(7) NULL, t6 DATETIME2(6) NULL",
                "t7",
            )),
            found: Some((
                "dbo",
                |t| format!("SELECT CAST(OBJECT_ID('{t}') AS VARCHAR(11))"),
                Some("SELECT DB_NAME()"),
            )),
        },
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => Ways {
            source_type: SourceType::Oracle,
            label: "oracle",
            pressure_sql: &["SELECT value FROM v$sysstat WHERE name = 'redo log space requests'"],
            counters: "oracle_",
            sizes_rows: false,
            adds_native_types: false,
            int_is_integer: false,
            empty_result_schemas: &[true],
            finer_ddl: Some((
                "id INT PRIMARY KEY, t9 TIMESTAMP(9) NULL, t6 TIMESTAMP(6) NULL",
                "t9",
            )),
            found: Some((
                "RIVET",
                |t| {
                    format!(
                        "SELECT TO_CHAR(object_id) FROM user_objects WHERE object_name = UPPER('{t}')"
                    )
                },
                None,
            )),
        },
    }
}

/// The server context is a JSON object naming its engine and a version.
fn context_names_the_engine(s: &mut Noted, label: &str) {
    let text = s.server_context().expect("a server context");
    let json: serde_json::Value = serde_json::from_str(&text).expect("server context is JSON");
    assert_eq!(json["engine"], label, "{text}");
    assert!(
        json["version"].as_str().is_some_and(|v| !v.is_empty()),
        "{text}"
    );
}

/// The harm counters are named after their engine, each once, and none is negative.
fn counters_are_the_engines_own(s: &mut Noted, prefix: &str) {
    let counters = s.harm_counters().expect("harm counters");
    assert!(!counters.is_empty());
    let names: std::collections::BTreeSet<&str> =
        counters.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        names.len(),
        counters.len(),
        "a counter is listed twice: {counters:?}"
    );
    for (name, value) in &counters {
        assert!(
            name.starts_with(prefix) && name.len() > prefix.len(),
            "{name}"
        );
        assert!(*value >= 0, "{name} = {value}");
    }
}

/// What `method` answers on `kind`, asked of a live source; red as well when the body never asks it.
fn a_source_answers(kind: SourceType, method: SourceMethod) {
    let asked = match LiveSource::of(kind) {
        LiveSource::Sql(engine) => a_sql_engine_answers(engine, method),
        LiveSource::Mongo => mongo_answers(method),
    };
    assert!(asked.contains(&method), "{method:?} was never asked");
}

/// The name `engine` gives the column written `name`.
fn column(engine: SqlEngine, name: &str) -> String {
    match engine.folds_upper() {
        true => name.to_uppercase(),
        false => name.to_string(),
    }
}

/// [`column`] of each of `names`.
fn columns(engine: SqlEngine, names: &[&str]) -> Vec<String> {
    names.iter().map(|n| column(engine, n)).collect()
}

/// The body of `method` on a SQL engine, over a table of the ids `1..=ROWS`; the methods it asked.
fn a_sql_engine_answers(engine: SqlEngine, method: SourceMethod) -> Vec<SourceMethod> {
    engine.alive();
    let way = &ways(engine);
    let (table, _guard) = engine.range_table("conf");
    let table = table.as_str();
    engine.insert(table, 1..=ROWS, 5, Some(7));
    let mut noted = Noted::connect(way.source_type, engine.url());
    let s = &mut noted;
    match method {
        SourceMethod::Types => names_its_engine(s, way.source_type),
        SourceMethod::Export => exports_every_row_once(s, engine, table),
        SourceMethod::PinIncarnation => {
            s.pin_incarnation(table, &"00".repeat(16));
            exports_every_row_once(s, engine, table);
        }
        SourceMethod::KeySampler => assert!(s.key_sampler().is_none(), "SQL seeks sample the key"),
        SourceMethod::QueryScalar => answers_scalars(s, engine, table),
        SourceMethod::QueryScalarWithin => {
            crate::live_keyset_parallel::assert_scalar_within_obeys_on(engine, s);
            if matches!(engine, SqlEngine::Pg) {
                names_the_error_of_a_probe_of_a_user_type(s, engine);
            }
        }
        SourceMethod::LimitStatements => {
            crate::live_keyset_parallel::assert_a_question_keeps_the_limit_on(engine, s);
            stops_at_the_lock_limit(s, engine);
        }
        SourceMethod::Renew => renews_without_the_last_limits(s, engine),
        SourceMethod::ReplicationSlotExists => tells_a_slot(s, engine),
        SourceMethod::IntrospectForChunking => {
            introspects(s, engine, table);
            named_keys_hold(s, engine);
        }
        SourceMethod::RefuseUnstreamable => refuses_what_no_stream_captures(s, engine, table),
        SourceMethod::SampleGovernorPressure => samples_the_servers_counter(s, engine),
        SourceMethod::HarmCounters => counters_are_the_engines_own(s, way.counters),
        SourceMethod::ServerContext => context_names_the_engine(s, way.label),
        SourceMethod::TypeMappings => {
            maps_every_column(s, engine, table, |c, q| {
                c.type_mappings(&Statement::in_test(q), &Default::default())
            });
        }
        SourceMethod::StatementMappings => {
            maps_every_column(s, engine, table, |c, q| {
                c.statement_mappings(&Statement::in_test(q), &Default::default())
            });
            types_a_literal_as_the_read_delivers_it(s, table);
        }
        SourceMethod::PrimaryKey => {
            answers_the_key_in_key_order(s, engine, table);
            the_primary_key_tells_rows_apart(s, engine);
            if matches!(engine, SqlEngine::Pg) {
                a_hypertable_keeps_its_key();
            }
        }
        SourceMethod::ReadableColumns => reads_every_column(s, engine, table),
        SourceMethod::ColumnNullable => {
            tells_nullable_columns(s, engine, table);
            proves_no_column_that_holds_null(s, engine);
            proves_no_declaration_the_rows_escape(s, engine);
        }
        SourceMethod::FinerThanMicrosecondColumns => {
            names_finer_columns(engine, table, |t| {
                s.catalog()
                    .finer_than_microsecond_columns(TableName::written(t))
                    .unwrap()
            });
        }
        SourceMethod::FinerThanMicrosecondInQuery => {
            names_finer_columns(engine, table, |t| {
                let query = format!("SELECT * FROM {t}");
                s.catalog()
                    .finer_than_microsecond_in_query(&Statement::in_test(&query))
                    .unwrap()
            });
        }
        SourceMethod::RefuseRead => refuses_the_read_it_cannot_carry(s, engine, table),
        SourceMethod::NativeColumnTypes => adds_native_types(s, way, table),
        SourceMethod::FilledWithoutAChange => names_what_the_server_fills(s, engine, table),
        SourceMethod::HeldByOlderRows => names_what_the_older_rows_hold(s, engine, table),
        SourceMethod::ColumnMarks => marks_columns(s, engine, table),
        SourceMethod::CapturedRelations => resolves_captured_names(s, engine, table),
        SourceMethod::SchemasOf => finds_schemas(s, way, table),
        SourceMethod::SameTable => tells_the_same_table(s, engine, table),
        SourceMethod::CapturedFacts => tells_the_captured_tables(s, engine, table),
    }
    noted.asked.into_inner()
}

/// A lock limit of one second.
const LOCK_LIMIT: StatementLimits = StatementLimits {
    statement_timeout_s: 0,
    question_timeout_s: 0,
    lock_timeout_s: 1,
};

/// The columns of a table another session holds locked are refused at the lock limit, and those of a free table are read under it; the length of the wait is not asked of SQL Server, whose own timer can run several times too fast, but the limit its session holds is.
fn stops_at_the_lock_limit(s: &mut Noted, engine: SqlEngine) {
    let columns = format!(
        "id {} PRIMARY KEY, payload INT NOT NULL",
        engine.range_int()
    );
    let (table, _guard) = engine.create("conf_lock", &columns);
    engine.insert_rows(&table, "id, payload", 1..=1, |i| format!("({i}, {i})"));
    let query = format!("SELECT * FROM {table}");
    let described = |s: &mut Noted| {
        s.catalog()
            .type_mappings(&Statement::in_test(&query), &Default::default())
    };
    s.limit_statements(LOCK_LIMIT).unwrap();
    assert_eq!(described(s).unwrap().len(), 2);
    if let Some(_held) = crate::live_stop_class::locked_against_readers(engine, &table) {
        let started = std::time::Instant::now();
        let refused = described(s).expect_err("the table is locked");
        let waited = started.elapsed().as_millis();
        let refused = format!("{refused:#}");
        assert!(refused.contains(lock_timeout_error(engine)), "{refused}");
        assert!(waited < 15_000, "waited {waited} ms");
        if matches!(engine, SqlEngine::Mssql) {
            let set = s
                .query_scalar(&Statement::in_test("SELECT @@LOCK_TIMEOUT"))
                .unwrap();
            assert_eq!(set.as_deref(), Some("1000"), "the session's limit");
            s.limit_statements(Default::default()).unwrap();
            let set = s
                .query_scalar(&Statement::in_test("SELECT @@LOCK_TIMEOUT"))
                .unwrap();
            assert_eq!(set.as_deref(), Some("-1"), "no limit of the export before");
        } else {
            assert!(waited >= 500, "waited {waited} ms");
        }
    }
}

/// A renewed source waits for a lock past the limit of the export before, and on PostgreSQL another session is told at once what it had read.
fn renews_without_the_last_limits(s: &mut Noted, engine: SqlEngine) {
    let columns = format!(
        "id {} PRIMARY KEY, payload INT NOT NULL",
        engine.range_int()
    );
    let (table, _guard) = engine.create("conf_renew", &columns);
    engine.insert_rows(&table, "id, payload", 1..=3, |i| format!("({i}, {i})"));
    s.limit_statements(LOCK_LIMIT).unwrap();
    assert_eq!(read(s, &format!("SELECT * FROM {table}"), None).rows, 3);
    assert!(s.renew(false), "the connection can be used again");
    assert!(s.renew(true), "the server still answers");
    if matches!(engine, SqlEngine::Pg) {
        let told = "SELECT coalesce(sum(seq_tup_read), 0)::bigint FROM pg_stat_user_tables \
                    WHERE relid = $1::text::regclass";
        let rows: i64 = pg_connect().query_one(told, &[&table]).unwrap().get(0);
        assert!(rows >= 3, "the server was told of {rows} rows");
    }
    if let Some(held) = crate::live_stop_class::locked_against_readers(engine, &table) {
        let query = format!("SELECT * FROM {table}");
        let described = std::thread::scope(|scope| {
            let asked = scope.spawn(|| {
                s.catalog()
                    .type_mappings(&Statement::in_test(&query), &Default::default())
            });
            std::thread::sleep(std::time::Duration::from_millis(2_500));
            drop(held);
            asked.join().unwrap()
        });
        assert_eq!(described.expect("no limit is left").len(), 2);
    }
}

/// What the driver of `engine` says of a wait its server ended at the lock limit.
fn lock_timeout_error(engine: SqlEngine) -> &'static str {
    match engine {
        SqlEngine::Pg => "canceling statement due to lock timeout",
        SqlEngine::Mysql => "ERROR 1205",
        SqlEngine::Mssql => "code: 1222",
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => unreachable!("a reader never waits for a lock on Oracle"),
    }
}

/// The type table is the one of the engine the source reads.
fn names_its_engine(s: &Noted, kind: SourceType) {
    assert_eq!(
        format!("{:?}", s.types().engine_name()),
        format!("{kind:?}"),
        "the engine it reads"
    );
}

/// A number is its text and a NULL is none; Oracle's BINARY_FLOAT, BINARY_DOUBLE and BOOLEAN are text too.
fn answers_scalars(s: &mut Noted, engine: SqlEngine, table: &str) {
    let mut scalar = |sql: String| {
        s.query_scalar(&Statement::in_test(&sql))
            .unwrap_or_else(|e| panic!("{sql}: {e:#}"))
    };
    assert_eq!(
        scalar(format!("SELECT COUNT(*) FROM {table}")).as_deref(),
        Some("40")
    );
    assert_eq!(
        scalar(format!("SELECT MIN(id) FROM {table}")).as_deref(),
        Some("1")
    );
    assert_eq!(
        scalar(format!("SELECT MAX(time_spent) FROM {table} WHERE id < 0")),
        None
    );
    if engine.folds_upper() {
        for (of, want) in [
            ("CAST(1.5 AS BINARY_FLOAT)", "1.5"),
            ("CAST(-0.25 AS BINARY_DOUBLE)", "-0.25"),
            ("TRUE", "true"),
        ] {
            assert_eq!(
                scalar(format!("SELECT {of} FROM dual")).as_deref(),
                Some(want),
                "{of}"
            );
        }
    }
}

/// The key columns in KEY order, none for a table without a key.
fn answers_the_key_in_key_order(s: &mut Noted, engine: SqlEngine, table: &str) {
    let (two_key, _two) = engine.create(
        "conf_pk2",
        "a INT NOT NULL, b INT NOT NULL, v INT, PRIMARY KEY (b, a)",
    );
    let (keyless, _keyless) = engine.create("conf_nopk", "a INT");
    let mut key = |of: &str| s.catalog().primary_key(TableName::written(of)).unwrap();
    assert_eq!(key(table), Some(columns(engine, &["id"])));
    assert_eq!(key(&two_key), Some(columns(engine, &["b", "a"])));
    assert_eq!(key(&keyless), None);
}

/// The integer key, the keyset keys with the primary key first, the row count; none of the keys for a keyless table.
fn introspects(s: &mut Noted, engine: SqlEngine, table: &str) {
    let way = ways(engine);
    let (keyless, _keyless) = engine.create("conf_nopk", "a INT");
    engine.refresh_row_estimate(table);
    let seen = s
        .introspect_for_chunking(TableName::written(table))
        .expect("introspect");
    assert_eq!(seen.single_int_pk, Some(column(engine, "id")));
    assert_eq!(seen.keyset_keys, columns(engine, &["id", "ext_id"]));
    assert_eq!(seen.row_estimate, ROWS);
    assert_eq!(
        seen.avg_row_bytes.is_some_and(|b| b > 0),
        way.sizes_rows,
        "{seen:?}"
    );
    let ints: std::collections::BTreeSet<String> = seen.int_columns.into_iter().collect();
    let want_ints: &[&str] = match way.int_is_integer {
        true => &["id", "ext_id", "time_spent"],
        false => &["id", "ext_id"],
    };
    assert_eq!(ints, columns(engine, want_ints).into_iter().collect());
    let bare = s
        .introspect_for_chunking(TableName::written(&keyless))
        .expect("introspect a keyless table");
    assert_eq!(
        (bare.single_int_pk, bare.keyset_keys, bare.row_estimate),
        (None, vec![], 0)
    );
}

/// One of the catalog's two answers to the columns of a query.
type Maps = fn(&mut dyn Catalog, &str) -> Result<Vec<TypeMapping>>;

/// Every column of the query, in order, with a native and an Arrow type.
fn maps_every_column(s: &mut Noted, engine: SqlEngine, table: &str, maps: Maps) {
    let types = maps(s.catalog(), &format!("SELECT * FROM {table}")).expect("the mappings");
    let names: Vec<&str> = types.iter().map(|t| t.column_name.as_str()).collect();
    assert_eq!(names, columns(engine, &COLUMNS));
    assert!(
        types.iter().all(|t| !t.source_native_type.is_empty()),
        "{names:?}"
    );
    assert_eq!(types[0].arrow_type, Some(DataType::Int64));
    assert_eq!(
        types[2].arrow_type,
        Some(DataType::Timestamp(TimeUnit::Microsecond, None))
    );
    assert_eq!(types[5].arrow_type, Some(DataType::Utf8));
}

/// An integer literal has the Arrow type its read hands the sink.
fn types_a_literal_as_the_read_delivers_it(s: &mut Noted, table: &str) {
    let query = &format!("SELECT 1 AS a FROM {table}");
    let described = s
        .catalog()
        .statement_mappings(&Statement::in_test(query), &Default::default())
        .expect("statement_mappings");
    let mut sink = Collected::default();
    export(s, &Statement::in_test(query), None, &mut sink).expect("the literal is read");
    assert_eq!(described[0].arrow_type.as_ref(), sink.first_type.as_ref());
    assert!(sink.first_type.is_some());
}

/// Full types where the wire lacks them, nothing elsewhere.
fn adds_native_types(s: &mut Noted, way: &Ways, table: &str) {
    let native = s
        .catalog()
        .native_column_types(TableName::written(table))
        .expect("native_column_types");
    match way.adds_native_types {
        true => assert!(
            native.contains(&("server_time".to_string(), "datetime(6)".to_string()))
                && native.len() == COLUMNS.len(),
            "{native:?}"
        ),
        false => assert_eq!(native, vec![]),
    }
}

/// Every column for an account without column grants, and the `SELECT` that names them.
fn reads_every_column(s: &mut Noted, engine: SqlEngine, table: &str) {
    let readable = s
        .catalog()
        .readable_columns(TableName::written(table))
        .expect("readable_columns")
        .expect("the engine says which columns are readable");
    assert_eq!(readable.columns, columns(engine, &COLUMNS));
    assert!(
        readable.select.contains(&column(engine, "label")) && readable.select.contains(table),
        "{}",
        readable.select
    );
}

/// A nullable column of a table is refuted, a NOT NULL one proven, and one the query lacks unknown.
fn tells_nullable_columns(s: &mut Noted, engine: SqlEngine, table: &str) {
    let probe = format!("SELECT * FROM {table}");
    for (name, want) in [
        ("id", Some(false)),
        ("server_time", Some(false)),
        ("updated_at", Some(true)),
        ("no_such_column", None),
    ] {
        let said = s
            .catalog()
            .column_nullable(&Statement::in_test(&probe), &column(engine, name));
        let (said, want) = (said.unwrap(), nullability(want));
        assert_eq!(said.settle(|no| no), want.settle(|no| no), "{name}");
    }
}

/// Over every query [`MadeQuery`] makes of a table with a NOT NULL column, the answer is no proof where the server counts a NULL in that column, and a proof for some where it counts none.
fn proves_no_column_that_holds_null(s: &mut Noted, engine: SqlEngine) {
    let stamp = match engine {
        SqlEngine::Mysql => "DATETIME(6)",
        SqlEngine::Mssql => "DATETIME2(6)",
        SqlEngine::Pg => "TIMESTAMP(6)",
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => "TIMESTAMP(6)",
    };
    let (table, _guard) = engine.create(
        "made",
        &format!("id INT NOT NULL, c {stamp} NOT NULL, d {stamp} NOT NULL"),
    );
    let literal = if engine.folds_upper() {
        "TIMESTAMP "
    } else {
        ""
    };
    engine.insert_rows(&table, "id, c, d", 1..=4, |id| {
        let at = format!("{literal}'2026-01-01 00:00:0{id}'");
        format!("({id}, {at}, {at})")
    });
    let column = column(engine, "c");
    let (mut lies, mut holding, mut proven) = (Vec::new(), 0, 0);
    for made in MadeQuery::all() {
        let Some((query, view)) = made.sql(engine, &table) else {
            continue;
        };
        let _view = view.map(|create| {
            engine.exec(&create);
            engine.view_made(format!("{table}_v"))
        });
        let said = s
            .catalog()
            .column_nullable(&Statement::in_test(&query), &column);
        let nulls = engine.nulls_in(&query, "c");
        let proof = said.expect("column_nullable").settle(|no| no).is_ok();
        holding += usize::from(nulls > 0);
        proven += usize::from(proof);
        if proof && nulls > 0 {
            lies.push(format!("{nulls} NULL: {query}"));
        }
    }
    assert!(lies.is_empty(), "{} lies: {lies:#?}", lies.len());
    assert!(
        holding > 0 && proven > 0,
        "{holding} hold NULL, {proven} proven"
    );
    println!("{engine:?}: {holding} queries hold NULL, {proven} are proven to hold none");
}

/// A column declared NOT NULL over rows the server does not hold to it is not proven: a PostgreSQL parent whose child dropped the constraint, an Oracle constraint enabled with NOVALIDATE. MySQL and SQL Server have no such table.
fn proves_no_declaration_the_rows_escape(s: &mut Noted, engine: SqlEngine) {
    let (columns, made): (_, &[&str]) = match engine {
        SqlEngine::Pg => (
            "id INT NOT NULL, c INT NOT NULL",
            &[
                "ALTER TABLE {n} INHERIT {t}",
                "ALTER TABLE {n} ALTER COLUMN c DROP NOT NULL",
            ],
        ),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => ("id INT NOT NULL, c INT", &[]),
        SqlEngine::Mysql | SqlEngine::Mssql => return,
    };
    let (table, _guard) = engine.create("escaped", columns);
    let child = matches!(engine, SqlEngine::Pg).then(|| engine.create("escaped_child", columns));
    let holder = child.as_ref().map_or(&table, |(name, _)| name);
    let exec = |sql: &str| engine.exec(&sql.replace("{t}", &table).replace("{n}", holder));
    for sql in made {
        exec(sql);
    }
    engine.insert_rows(holder, "id, c", 1..=1, |id| format!("({id}, NULL)"));
    if engine.folds_upper() {
        exec("ALTER TABLE {t} MODIFY (c NOT NULL ENABLE NOVALIDATE)");
    }
    let query = format!("SELECT * FROM {table}");
    let said = s
        .catalog()
        .column_nullable(&Statement::in_test(&query), &column(engine, "c"));
    let nulls = engine.nulls_in(&query, "c");
    assert_eq!(nulls, 1);
    let proof = said.expect("column_nullable").settle(|no| no);
    assert!(proof.is_err(), "{proof:?}");
}

/// `finer` names no column of `table`, and the one finer than a microsecond of a table that has it.
fn names_finer_columns(engine: SqlEngine, table: &str, mut finer: impl FnMut(&str) -> Vec<String>) {
    assert_eq!(finer(table), Vec::<String>::new());
    if let Some((ddl, wide)) = ways(engine).finer_ddl {
        let (wide_table, _guard) = engine.create("conf_ns", ddl);
        assert_eq!(finer(&wide_table), columns(engine, &[wide]));
    }
}

/// A read of a whole table passes with and without a cursor; a cursor finer than a microsecond is refused by Oracle alone.
fn refuses_the_read_it_cannot_carry(s: &mut Noted, engine: SqlEngine, table: &str) {
    let mut code = |table: &str, cursor: Option<&str>| {
        let plan = cursor.map(|name| IncrementalCursorPlan {
            primary_column: column(engine, name),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        let read = s.catalog().refuse_read(
            &Statement::in_test(format!("SELECT * FROM {table}")),
            plan.as_ref(),
        );
        read.err().map(|e| error_code(&e))
    };
    assert_eq!(code(table, None), None);
    assert_eq!(code(table, Some("id")), None);
    if let Some((ddl, wide)) = ways(engine).finer_ddl {
        let (wide_table, _guard) = engine.create("conf_nsread", ddl);
        let refused = engine
            .folds_upper()
            .then_some(Some("RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND"));
        assert_eq!(code(&wide_table, Some(wide)), refused);
        assert_eq!(code(&wide_table, None), None);
    }
}

/// The relation a captured name stands for: found by PostgreSQL and MySQL, spelled as Oracle's catalog spells it, left to the capture on SQL Server.
fn resolves_captured_names(s: &mut Noted, engine: SqlEngine, table: &str) {
    let absent = unique_name("conf_absent");
    let exact = |parts: &[&str]| {
        let part = |name: &&str| NamePart {
            name: name.to_string(),
            quoted: true,
        };
        Some(parts.iter().map(part).collect::<Vec<_>>())
    };
    let want = match engine {
        SqlEngine::Pg => vec![exact(&["public", table]), None],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => vec![
            exact(&[&table.to_uppercase()]),
            exact(&[&absent.to_uppercase()]),
        ],
        SqlEngine::Mysql => vec![exact(&["rivet", table]), None],
        SqlEngine::Mssql => vec![],
    };
    let said = s
        .catalog()
        .captured_relations(&[table.to_string(), absent])
        .unwrap();
    assert_eq!(said, want);
}

/// A filled column in lower case, with `=` and the value of the earlier rows when the server tells one.
fn filled_text(filled: &Filled) -> String {
    let column = filled.column.to_lowercase();
    match &filled.value {
        None => column,
        Some(RivetValue::Int(n)) => format!("{column}={n}"),
        Some(RivetValue::Bytes(b)) => format!("{column}={}", String::from_utf8_lossy(b)),
        Some(_) => format!("{column}=held"),
    }
}

/// A column added with a default over rows already there is named, one without never, also once the default is gone; PostgreSQL and SQL Server tell the value too, SQL Server only to a login that may read its own tables, MySQL and Oracle to none of the logins here.
fn names_what_the_older_rows_hold(s: &mut Noted, engine: SqlEngine, table: &str) {
    let int = engine.int64();
    let gone = unique_name("df_gone");
    let (added, dropped) = match engine {
        SqlEngine::Mssql => (
            format!("ADD gone {int} NULL CONSTRAINT {gone} DEFAULT 7 WITH VALUES"),
            format!("DROP CONSTRAINT {gone}"),
        ),
        SqlEngine::Pg | SqlEngine::Mysql => (
            format!("ADD gone {int} DEFAULT 7"),
            "ALTER COLUMN gone DROP DEFAULT".to_string(),
        ),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => (
            format!("ADD gone {int} DEFAULT 7"),
            "MODIFY gone DEFAULT NULL".to_string(),
        ),
    };
    for change in [
        format!("ADD plain {int}"),
        format!("ADD dflt {int} DEFAULT 7 NOT NULL"),
        added,
        dropped,
    ] {
        engine.exec(&format!("ALTER TABLE {table} {change}"));
    }
    let held = |s: &mut Noted| -> Vec<String> {
        let held = s.catalog().held_by_older_rows(
            TableName::written(table),
            &columns(engine, &["plain", "dflt", "gone"]),
        );
        held.unwrap().iter().map(filled_text).collect()
    };
    let (owner, reader): (&[&str], &[&str]) = match engine {
        SqlEngine::Pg => (&["dflt=7", "gone=7"], &["dflt=7", "gone=7"]),
        SqlEngine::Mssql => (&["dflt=7", "gone=7"], &["dflt"]),
        SqlEngine::Mysql => (&["dflt", "gone"], &["dflt", "gone"]),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => (&["dflt", "gone"], &["dflt", "gone"]),
    };
    assert_eq!(held(s), owner);
    let login = engine.reader(table);
    let mut limited = Noted::connect(ways(engine).source_type, login.url());
    assert_eq!(held(&mut limited), reader, "a login that may only read");
}

/// Columns added over rows already there: each one the server fills without logging it is named, a nullable one without a default never; PostgreSQL tells the value too, MySQL and Oracle do not, since the logins here may not read it.
fn names_what_the_server_fills(s: &mut Noted, engine: SqlEngine, table: &str) {
    let (adds, filled): (&[&str], &[&str]) = match engine {
        SqlEngine::Pg => (
            &[
                "ADD COLUMN plain INT",
                "ADD COLUMN dflt INT DEFAULT 7",
                "ADD COLUMN req INT NOT NULL DEFAULT 7",
                "ADD COLUMN moment TIMESTAMPTZ DEFAULT now()",
                "ADD COLUMN gone INT DEFAULT 7",
                "ALTER COLUMN gone DROP DEFAULT",
            ],
            &["dflt=7", "req=7", "moment=held", "gone=7"],
        ),
        SqlEngine::Mysql => (
            &[
                "ADD COLUMN plain INT",
                "ADD COLUMN dflt INT DEFAULT 7",
                "ADD COLUMN req INT NOT NULL",
                "ADD COLUMN moment DATETIME DEFAULT CURRENT_TIMESTAMP",
                "ADD COLUMN kept INT AS (time_spent + 1) STORED",
                "ADD COLUMN virt INT AS (time_spent + 1) VIRTUAL",
                "ADD COLUMN gone INT DEFAULT 7",
                "ALTER COLUMN gone DROP DEFAULT",
            ],
            &["dflt", "req", "moment", "kept", "virt", "gone"],
        ),
        SqlEngine::Mssql => (
            &["ADD plain INT NULL", "ADD dflt INT NOT NULL DEFAULT 7"],
            &[],
        ),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => (
            &[
                "ADD (plain NUMBER(9))",
                "ADD (dflt NUMBER(9) DEFAULT 7)",
                "ADD (req NUMBER(9) DEFAULT 7 NOT NULL)",
            ],
            &["dflt", "req"],
        ),
    };
    for add in adds {
        engine.exec(&format!("ALTER TABLE {table} {add}"));
    }
    let mut named = |added: &[&str], under_grants: bool| {
        s.catalog()
            .filled_without_a_change(
                TableName::written(table),
                &columns(engine, added),
                under_grants,
            )
            .unwrap()
            .iter()
            .map(filled_text)
            .collect::<Vec<_>>()
    };
    let added = ["plain", "dflt", "req", "moment", "kept", "virt", "gone"];
    let added: Vec<&str> = added
        .into_iter()
        .filter(|c| adds.iter().any(|a| a.contains(c)))
        .collect();
    let mut answered = named(&added, false);
    let mut filled = filled.to_vec();
    if engine.source_type() == SourceType::Oracle {
        answered.sort();
        filled.sort_unstable();
    }
    assert_eq!(answered, filled);
    let under_grants = match engine {
        SqlEngine::Mysql => vec![],
        SqlEngine::Pg | SqlEngine::Mssql => filled,
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => filled,
    };
    let mut answered = named(&added, true);
    if engine.source_type() == SourceType::Oracle {
        answered.sort();
    }
    assert_eq!(answered, under_grants);
    if let SqlEngine::Pg = engine {
        engine.exec(&format!(
            "ALTER TABLE {table} ADD COLUMN num INT GENERATED ALWAYS AS IDENTITY, \
             ADD COLUMN chance DOUBLE PRECISION DEFAULT random(), \
             ADD COLUMN calc INT GENERATED ALWAYS AS (time_spent + 1) STORED, ADD COLUMN bare INT"
        ));
        assert_eq!(
            named(&["num", "chance", "calc", "bare"], false),
            ["num", "chance", "calc"],
            "a table whose file was rewritten"
        );
    }
}

/// The marks of a column follow it through a rename, are another's after a drop and an add, and change together only when a type change writes the rows anew; MySQL and Oracle number no column, and stamp all of them with the last alter of the table.
fn marks_columns(s: &mut Noted, engine: SqlEngine, table: &str) {
    let mut marks = || s.catalog().column_marks(TableName::written(table)).unwrap();
    if matches!(engine, SqlEngine::Mssql) {
        return assert_eq!(marks(), Vec::<ColumnMark>::new());
    }
    engine.exec(&format!("ALTER TABLE {table} ADD w INT"));
    let mut marked = |name: &str| {
        let is_it = |m: &ColumnMark| m.column.eq_ignore_ascii_case(name);
        marks().into_iter().find(is_it).unwrap()
    };
    let was = marked("w");
    let mut altered = |ddl: &str, name: &str| {
        let before = marked(name);
        engine.exec(&format!("ALTER TABLE {table} {ddl}"));
        let now = marked(name);
        (now.definition != before.definition, now.rows != before.rows)
    };
    if !matches!(engine, SqlEngine::Pg) {
        assert_eq!(was.number, None);
        assert_eq!(altered("ADD other INT", "w"), (false, true));
        assert_eq!(altered("MODIFY other VARCHAR(9)", "w"), (false, true));
        assert_eq!(altered("MODIFY other CHAR(9)", "other"), (true, true));
        return kept_types_keep_values(s, engine);
    }
    assert_eq!(altered("ADD COLUMN other INT", "w"), (false, false));
    assert_eq!(
        altered("ALTER COLUMN w SET STATISTICS 9", "w"),
        (true, false)
    );
    assert_eq!(
        altered("ALTER COLUMN w TYPE INT USING w * 2", "w"),
        (true, true)
    );
    assert_eq!(
        altered("ALTER COLUMN other TYPE BIGINT", "w"),
        (false, true)
    );
    engine.exec(&format!("ALTER TABLE {table} RENAME COLUMN w TO x"));
    assert_eq!(marked("x").number, was.number);
    engine.exec(&format!("ALTER TABLE {table} DROP COLUMN x"));
    engine.exec(&format!("ALTER TABLE {table} ADD COLUMN x INT"));
    assert!(marked("x").number > was.number);
}

/// The schema a bare name is found in and the server's own number of the table, none for a name that finds nothing.
fn finds_schemas(s: &mut Noted, way: &Ways, table: &str) {
    let bare = |name: String| {
        vec![NamePart {
            name,
            quoted: false,
        }]
    };
    let asked = [bare(table.to_string()), bare(unique_name("conf_absent"))];
    let want = way.found.map_or(vec![], |(schema, number, database)| {
        let number = s.query_scalar(&Statement::in_test(number(table))).unwrap();
        assert!(number.is_some(), "the server numbers {table}");
        let schema = schema.to_string();
        let database = database.map(|asked| {
            s.query_scalar(&Statement::in_test(asked))
                .unwrap()
                .expect("a name")
        });
        let found = FoundRelation {
            schema,
            number,
            database,
            log: None,
        };
        vec![Some(found), None]
    });
    let mut said = s.catalog().schemas_of(&asked).unwrap();
    for found in said.iter_mut().flatten() {
        let told = found.log.take().unwrap_or_default();
        assert!(
            !told.contains("file"),
            "this login may not read a log: {told}"
        );
    }
    assert_eq!(said, want);
}

/// What `told` proves the same table by, or why it does not.
fn same_by(told: Answer<(), Replaced>) -> std::result::Result<Evidence, No<Replaced>> {
    told.settle(|no| no).map(|same| same.evidence())
}

/// A table altered since is the same table, and one created again under its name is another; a MySQL login that may not read the log tells neither.
fn tells_the_same_table(s: &mut Noted, engine: SqlEngine, table: &str) {
    let name = [NamePart {
        name: table.to_string(),
        quoted: false,
    }];
    let see = |s: &mut Noted| {
        let found = s.catalog().schemas_of(&[name.to_vec()]).unwrap();
        let found = found.into_iter().next().flatten().expect("the table");
        let (number, log) = (found.number.expect("a number"), found.log);
        Sighting { number, log }
    };
    let unread = see(s);
    *s = Noted::connect(ways(engine).source_type, &engine.url_that_reads_the_log());
    let was = see(s);
    engine.exec(&format!("ALTER TABLE {table} ADD conf_later INT"));
    let altered = see(s);
    let (kept, another) = match engine {
        SqlEngine::Mysql => (Evidence::Log, Replaced::Logged),
        SqlEngine::Pg | SqlEngine::Mssql => (Evidence::Catalog, Replaced::Renumbered),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => (Evidence::Catalog, Replaced::Renumbered),
    };
    let told = s.same_table(&name, &was, &altered).unwrap();
    assert_eq!(same_by(told), Ok(kept));
    if matches!(engine, SqlEngine::Mysql) {
        let told = s.same_table(&name, &unread, &altered).unwrap();
        let why = told.settle(|no| format!("{no:?}")).expect_err("unread");
        assert!(why.contains("LogUnread") && why.contains("GRANT"), "{why}");
    }
    engine.drop_table(table);
    engine.range_table_again(table);
    let created = see(s);
    for before in [&was, &altered] {
        let told = s.same_table(&name, before, &created).unwrap();
        assert_eq!(same_by(told), Err(No::Cause(another)));
    }
}

/// `table` captured with all its columns.
fn whole(table: &str) -> CapturedTable {
    CapturedTable {
        relation: table.to_string(),
        readable: None,
    }
}

/// A type of the PostgreSQL stand, dropped with its columns when the cell ends.
struct PgType(String);

impl Drop for PgType {
    fn drop(&mut self) {
        let drop = format!("DROP TYPE IF EXISTS {} CASCADE", self.0);
        let _ = pg_connect().batch_execute(&drop);
    }
}

/// A bounded probe of an enum that fails as it runs says why, not that it ran out of time.
fn names_the_error_of_a_probe_of_a_user_type(s: &mut Noted, engine: SqlEngine) {
    let mood = PgType(unique_name("conf_probed"));
    engine.exec(&format!("CREATE TYPE {} AS ENUM ('a', 'b')", mood.0));
    let probe = format!(
        "SELECT 'a'::{} FROM generate_series(1, 2) g WHERE 1 / (g - 1) = 1",
        mood.0
    );
    let refused = s
        .query_scalar_within(&Statement::in_test(&probe), 30)
        .expect_err("it divides by zero");
    let said = format!("{refused:#}");
    assert!(said.contains("division by zero"), "{said}");
}

/// What the catalog answers of `of` when each question is asked alone.
fn told_alone(s: &mut Noted, of: &CapturedTable) -> CapturedFacts {
    let table = TableName::written(&of.relation);
    let query = match &of.readable {
        Some(readable) => readable.select.clone(),
        None => table.select_all(),
    };
    let catalog = s.catalog();
    CapturedFacts {
        mappings: Some(catalog.type_mappings(&query, &Default::default()).unwrap()),
        marks: catalog.column_marks(table).unwrap(),
        key: catalog.primary_key(table).unwrap(),
    }
}

/// Every table is told in one question what the single questions tell of it, a name that finds nothing is told nothing, and a table another session holds locked is told without a wait.
fn tells_the_captured_tables(s: &mut Noted, engine: SqlEngine, table: &str) {
    if !matches!(engine, SqlEngine::Pg) {
        let told = s.catalog().captured_facts(&[whole(table)]).unwrap();
        return assert!(told.is_empty(), "{told:?}");
    }
    let mood = PgType(unique_name("conf_mood"));
    engine.exec(&format!("CREATE TYPE {} AS ENUM ('a', 'b')", mood.0));
    let (typed, _typed) = engine.create(
        "conf_facts",
        &format!(
            "a INT, b INT, gone INT, n NUMERIC(12, 3), bare NUMERIC, ns NUMERIC(5, 1)[], at TIMESTAMPTZ, \
             \"Odd name\" VARCHAR(7), m {}, d information_schema.cardinal_number, PRIMARY KEY (b, a)",
            mood.0
        ),
    );
    engine.exec(&format!("ALTER TABLE {typed} DROP COLUMN gone"));
    let (keyless, _keyless) = engine.create("conf_facts_nopk", "n NUMERIC(38, 0), t TEXT");
    let part = CapturedTable {
        relation: typed.clone(),
        readable: Some(ReadableColumns {
            columns: vec!["b".into(), "n".into(), "Odd name".into()],
            select: Statement::in_test(format!("SELECT \"b\", \"n\", \"Odd name\" FROM {typed}")),
            unreadable: vec!["a".into()],
        }),
    };
    let asked = [whole(table), whole(&typed), part, whole(&keyless)];
    let mut want: Vec<_> = asked.iter().map(|t| Some(told_alone(s, t))).collect();
    let absent = whole(&unique_name("conf_absent"));
    want.push(None);
    let asked: Vec<CapturedTable> = asked.into_iter().chain([absent]).collect();
    let told = s.catalog().captured_facts(&asked).unwrap();
    assert_eq!(format!("{told:#?}"), format!("{want:#?}"));
    assert_eq!(
        told.iter()
            .flatten()
            .map(|f| f.key.clone())
            .collect::<Vec<_>>(),
        [
            Some(columns(engine, &["id"])),
            Some(columns(engine, &["b", "a"])),
            Some(columns(engine, &["b", "a"])),
            None
        ]
    );
    s.limit_statements(LOCK_LIMIT).unwrap();
    let _held = crate::live_stop_class::locked_against_readers(engine, table);
    let told = s.catalog().captured_facts(&[whole(table)]).unwrap();
    assert!(
        told.iter().flatten().any(|f| f.mappings.is_some()),
        "{told:?}"
    );
}

/// A slot of the server is there and a name that is none is not; an engine without slots refuses by its code.
fn tells_a_slot(s: &mut Noted, engine: SqlEngine) {
    let SqlEngine::Pg = engine else {
        return refuses_slots(s);
    };
    let slot = unique_name("conf_slot");
    let mut session = pg_connect();
    assert!(!s.replication_slot_exists(&slot).unwrap(), "no slot yet");
    session
        .execute(
            "SELECT pg_create_physical_replication_slot($1, false, true)",
            &[&slot],
        )
        .expect("a slot that ends with its session");
    assert!(s.replication_slot_exists(&slot).unwrap(), "the slot");
}

/// The question about a replication slot is refused by its code.
fn refuses_slots(s: &mut Noted) {
    let refused = s
        .replication_slot_exists("s")
        .expect_err("the engine has no replication slot");
    assert_eq!(
        error_code(&refused),
        Some("RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED"),
        "{refused:#}"
    );
}

/// A flat table streams; LogMiner does not give Oracle's CLOB, so a table with one is refused by the column's name.
fn refuses_what_no_stream_captures(s: &mut Noted, engine: SqlEngine, table: &str) {
    s.refuse_unstreamable(TableName::written(table))
        .expect("a flat table streams");
    if engine.folds_upper() {
        let (lob, _lob) = engine.create("conf_lob", "id INT PRIMARY KEY, doc CLOB");
        let refused = s
            .refuse_unstreamable(TableName::written(&lob))
            .expect_err("LogMiner does not give a CLOB");
        assert!(format!("{refused:#}").contains("DOC"), "{refused:#}");
    }
}

/// The sample is the server's own counter, read between two direct reads of it.
fn samples_the_servers_counter(s: &mut Noted, engine: SqlEngine) {
    if let SqlEngine::Pg = engine {
        engine.exec("CHECKPOINT");
    }
    let counter = |s: &mut Noted| {
        let read = |sql: &&str| {
            s.query_scalar(&Statement::in_test(*sql))
                .ok()
                .flatten()?
                .parse::<u64>()
                .ok()
        };
        ways(engine)
            .pressure_sql
            .iter()
            .find_map(read)
            .expect("the governor's counter")
    };
    let (before, sampled, after) = (counter(s), s.sample_governor_pressure(), counter(s));
    assert!(
        sampled.is_some_and(|v| before <= v && v <= after),
        "the sample {sampled:?} is the server's counter, {before} then {after}"
    );
}

/// Every row once under the query's columns, and no row for an empty result.
fn exports_every_row_once(s: &mut Noted, engine: SqlEngine, table: &str) {
    let all = read(s, &format!("SELECT * FROM {table}"), None);
    assert_eq!(all.schemas, vec![columns(engine, &COLUMNS)]);
    let mut ids = all.first_column.clone();
    ids.sort_unstable();
    assert_eq!(
        (i64::try_from(all.rows).unwrap(), ids),
        (ROWS, (1..=ROWS).collect::<Vec<_>>())
    );
    let none = read(s, &format!("SELECT * FROM {table} WHERE id < 0"), None);
    let empty_shapes: Vec<bool> = none.schemas.iter().map(|names| !names.is_empty()).collect();
    assert_eq!(
        (none.rows, empty_shapes.as_slice()),
        (0, ways(engine).empty_result_schemas)
    );
    assert!(
        none.schemas
            .iter()
            .all(|names| names.is_empty() || *names == columns(engine, &COLUMNS))
    );
}

/// The body of `method` on MongoDB, over a collection of the ids `1..=ROWS`; the methods it asked.
fn mongo_answers(method: SourceMethod) -> Vec<SourceMethod> {
    let _mongo = needs::<Mongo>();
    let db = unique_name("conf");
    let _guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(MONGO_PORT, &db);
    m.seed_int_id("t", ROWS);
    let mut noted = Noted::connect(SourceType::Mongo, &MongoTest::url(MONGO_PORT, &db));
    let s = &mut noted;
    let count = "SELECT COUNT(*) FROM (SELECT * FROM t) AS _rivet_reconcile";
    match method {
        SourceMethod::Types => names_its_engine(s, SourceType::Mongo),
        SourceMethod::Export => {
            m.create_empty_collection("none");
            exports_every_document_once(s);
        }
        SourceMethod::PinIncarnation => refuses_another_incarnation(s),
        SourceMethod::KeySampler => samples_its_own_keys(s.key_sampler().expect("a sampler")),
        SourceMethod::QueryScalar => {
            assert_eq!(
                s.query_scalar(&Statement::in_test(count))
                    .unwrap()
                    .as_deref(),
                Some("40")
            );
            assert_eq!(
                s.query_scalar(&Statement::in_test("SELECT MIN(_id) FROM t"))
                    .unwrap(),
                None
            );
        }
        SourceMethod::QueryScalarWithin => {
            for budget in [0, 1] {
                let said = s
                    .query_scalar_within(&Statement::in_test(count), budget)
                    .unwrap();
                assert_eq!(said.as_deref(), Some("40"), "a budget of {budget} s");
            }
        }
        SourceMethod::LimitStatements => {
            s.limit_statements(LOCK_LIMIT).unwrap();
            assert_eq!(
                s.query_scalar(&Statement::in_test(count))
                    .unwrap()
                    .as_deref(),
                Some("40")
            );
            crate::live_stop_class::slow_view(&m, &db);
            crate::live_keyset_parallel::assert_a_question_keeps_the_standing_limit(
                s,
                "SELECT COUNT(*) FROM slow",
                (count, "40"),
            );
        }
        SourceMethod::Renew => {
            m.create_empty_collection("none");
            refuses_another_incarnation(s);
            assert!(s.renew(false), "the connection can be used again");
            assert!(s.renew(true), "the server still answers");
            exports_every_document_once(s);
        }
        SourceMethod::ReplicationSlotExists => refuses_slots(s),
        SourceMethod::IntrospectForChunking => {
            let refused = s
                .introspect_for_chunking(TableName::written("t"))
                .expect_err("no chunked mode");
            assert!(
                format!("{refused:#}").contains("chunked mode is not supported"),
                "{refused:#}"
            );
        }
        SourceMethod::RefuseUnstreamable => {
            s.refuse_unstreamable(TableName::written("t"))
                .expect("a collection streams");
        }
        SourceMethod::SampleGovernorPressure => assert_eq!(
            s.sample_governor_pressure(),
            None,
            "MongoDB has no foreign-pressure counter"
        ),
        SourceMethod::HarmCounters => counters_are_the_engines_own(s, "mongo_"),
        SourceMethod::ServerContext => context_names_the_engine(s, "mongodb"),
        SourceMethod::TypeMappings => {
            maps_the_document(s, |c, q| {
                c.type_mappings(&Statement::in_test(q), &Default::default())
            });
        }
        SourceMethod::StatementMappings => {
            maps_the_document(s, |c, q| {
                c.statement_mappings(&Statement::in_test(q), &Default::default())
            });
        }
        SourceMethod::PrimaryKey => assert_eq!(
            s.catalog().primary_key(TableName::written("t")).unwrap(),
            Some(vec!["_id".to_string()])
        ),
        SourceMethod::ReadableColumns => {
            let unreadable = s
                .catalog()
                .readable_columns(TableName::written("t"))
                .expect_err("a collection with no column-grant view is refused");
            assert_eq!(
                error_code(&unreadable),
                Some("RIVET_SOURCE_COLUMNS_UNREADABLE"),
                "{unreadable:#}"
            );
        }
        SourceMethod::ColumnNullable => {
            let said = s
                .catalog()
                .column_nullable(&Statement::in_test("t"), "_id")
                .unwrap();
            assert_eq!(said.settle(|no| no), nullability(None).settle(|no| no));
        }
        SourceMethod::FinerThanMicrosecondColumns => assert_eq!(
            s.catalog()
                .finer_than_microsecond_columns(TableName::written("t"))
                .unwrap(),
            Vec::<String>::new()
        ),
        SourceMethod::FinerThanMicrosecondInQuery => assert_eq!(
            s.catalog()
                .finer_than_microsecond_in_query(&Statement::in_test("SELECT * FROM t"))
                .unwrap(),
            Vec::<String>::new()
        ),
        SourceMethod::RefuseRead => {
            s.catalog()
                .refuse_read(&Statement::in_test("SELECT * FROM t"), None)
                .unwrap();
            let refused = s
                .catalog()
                .refuse_read(&Statement::in_test("SELECT _id FROM t"), None);
            assert_eq!(
                error_code(&refused.unwrap_err()),
                Some("RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED")
            );
        }
        SourceMethod::NativeColumnTypes => assert_eq!(
            s.catalog()
                .native_column_types(TableName::written("t"))
                .unwrap(),
            Vec::<(String, String)>::new()
        ),
        SourceMethod::HeldByOlderRows => assert_eq!(
            s.catalog()
                .held_by_older_rows(TableName::written("t"), &["document".to_string()])
                .unwrap(),
            vec![]
        ),
        SourceMethod::FilledWithoutAChange => assert_eq!(
            s.catalog()
                .filled_without_a_change(TableName::written("t"), &["document".to_string()], false)
                .unwrap(),
            Vec::<Filled>::new()
        ),
        SourceMethod::ColumnMarks => assert_eq!(
            s.catalog().column_marks(TableName::written("t")).unwrap(),
            Vec::<ColumnMark>::new()
        ),
        SourceMethod::CapturedRelations => assert_eq!(
            s.catalog().captured_relations(&["t".to_string()]).unwrap(),
            vec![]
        ),
        SourceMethod::SchemasOf => {
            let (name, quoted) = ("t".to_string(), false);
            let asked = [vec![NamePart { name, quoted }]];
            assert_eq!(s.catalog().schemas_of(&asked).unwrap(), vec![]);
        }
        SourceMethod::SameTable => {
            let seen = |number: &str| Sighting {
                number: number.to_string(),
                log: None,
            };
            let mut told = |now: &str| s.same_table(&[], &seen("1"), &seen(now)).unwrap();
            assert_eq!(same_by(told("1")), Ok(Evidence::Catalog));
            assert_eq!(same_by(told("2")), Err(No::Cause(Replaced::Renumbered)));
        }
        SourceMethod::CapturedFacts => {
            let told = s.catalog().captured_facts(&[whole("t")]).unwrap();
            assert!(told.is_empty(), "{told:?}");
        }
    }
    noted.asked.into_inner()
}

/// A collection is its `_id` and its document, both text.
fn maps_the_document(s: &mut Noted, maps: Maps) {
    let types = maps(s.catalog(), "SELECT * FROM t").unwrap();
    let names: Vec<&str> = types.iter().map(|t| t.column_name.as_str()).collect();
    assert_eq!(names, ["_id", "document"]);
    assert!(types.iter().all(|t| t.arrow_type == Some(DataType::Utf8)));
}

/// Every document of `t` once under `_id` and `document`, and no row for the empty collection `none`.
fn exports_every_document_once(s: &mut Noted) {
    let document = vec!["_id".to_string(), "document".to_string()];
    let all = read(s, "SELECT * FROM t", Some("t"));
    assert_eq!(
        (i64::try_from(all.rows).unwrap(), &all.schemas),
        (ROWS, &vec![document.clone()])
    );
    let none = read(s, "SELECT * FROM none", Some("none"));
    assert_eq!((none.rows, none.schemas), (0, vec![document]));
}

/// The ceiling is the highest `_id` and nothing lies past it, the cuts are at most one fewer than the ranges and below it, and the read collection's UUID is known.
fn samples_its_own_keys(sampler: &mut dyn KeySampler) {
    let last = sampler.key_ceiling("t", None, 0).unwrap().expect("a key");
    assert_eq!(sampler.key_ceiling("t", Some(&last), 0).unwrap(), None);
    let cuts = sampler.key_bounds("t", 4, None, Some(&last), 0).unwrap();
    let distinct: std::collections::BTreeSet<_> = cuts.iter().collect();
    assert!((1..=3).contains(&cuts.len()), "{cuts:?}");
    assert_eq!(distinct.len(), cuts.len(), "{cuts:?}");
    assert!(
        !cuts.contains(&last),
        "a cut on the ceiling leaves an empty range: {cuts:?}"
    );
    assert!(sampler.read_incarnation("t").is_some());
}

/// A read of a collection pinned to a UUID it does not have stops by its code.
fn refuses_another_incarnation(s: &mut Noted) {
    s.pin_incarnation("t", &"00".repeat(16));
    let refused = export(
        s,
        &Statement::in_test("SELECT * FROM t"),
        Some("t"),
        &mut Collected::default(),
    )
    .expect_err("the collection is not the pinned one");
    assert_eq!(
        error_code(&refused),
        Some("RIVET_SOURCE_COLLECTION_NOT_FOUND"),
        "{refused:#}"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_types_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::Types)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_types_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::Types)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_types_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::Types)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_types_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::Types)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_types_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::Types)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_export_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::Export)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_export_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::Export)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_export_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::Export)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_export_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::Export)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_export_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::Export)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_pin_incarnation_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::PinIncarnation)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_pin_incarnation_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::PinIncarnation)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_pin_incarnation_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::PinIncarnation)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_pin_incarnation_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::PinIncarnation)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_pin_incarnation_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::PinIncarnation)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_key_sampler_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::KeySampler)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_key_sampler_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::KeySampler)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_key_sampler_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::KeySampler)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_key_sampler_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::KeySampler)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_key_sampler_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::KeySampler)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::QueryScalar)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::QueryScalar)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::QueryScalar)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::QueryScalar)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::QueryScalar)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_within_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::QueryScalarWithin)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_within_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::QueryScalarWithin)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_within_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::QueryScalarWithin)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_within_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::QueryScalarWithin)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_query_scalar_within_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::QueryScalarWithin)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_limit_statements_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::LimitStatements)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_limit_statements_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::LimitStatements)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_limit_statements_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::LimitStatements)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_limit_statements_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::LimitStatements)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_limit_statements_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::LimitStatements)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_renew_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::Renew)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_renew_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::Renew)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_renew_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::Renew)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_renew_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::Renew)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_renew_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::Renew)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_replication_slot_exists_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::ReplicationSlotExists)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_replication_slot_exists_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::ReplicationSlotExists)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_replication_slot_exists_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::ReplicationSlotExists)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_replication_slot_exists_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::ReplicationSlotExists)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_replication_slot_exists_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::ReplicationSlotExists)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_introspect_for_chunking_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::IntrospectForChunking)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_introspect_for_chunking_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::IntrospectForChunking)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_introspect_for_chunking_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::IntrospectForChunking)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_introspect_for_chunking_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::IntrospectForChunking)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_introspect_for_chunking_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::IntrospectForChunking)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_unstreamable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::RefuseUnstreamable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_unstreamable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::RefuseUnstreamable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_unstreamable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::RefuseUnstreamable)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_unstreamable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::RefuseUnstreamable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_unstreamable_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::RefuseUnstreamable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_sample_governor_pressure_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::SampleGovernorPressure)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_sample_governor_pressure_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::SampleGovernorPressure)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_sample_governor_pressure_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::SampleGovernorPressure)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_sample_governor_pressure_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::SampleGovernorPressure)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_sample_governor_pressure_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::SampleGovernorPressure)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_harm_counters_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::HarmCounters)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_harm_counters_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::HarmCounters)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_harm_counters_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::HarmCounters)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_harm_counters_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::HarmCounters)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_harm_counters_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::HarmCounters)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_server_context_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::ServerContext)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_server_context_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::ServerContext)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_server_context_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::ServerContext)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_server_context_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::ServerContext)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_server_context_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::ServerContext)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_type_mappings_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::TypeMappings)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_type_mappings_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::TypeMappings)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_type_mappings_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::TypeMappings)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_type_mappings_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::TypeMappings)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_type_mappings_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::TypeMappings)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_statement_mappings_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::StatementMappings)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_statement_mappings_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::StatementMappings)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_statement_mappings_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::StatementMappings)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_statement_mappings_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::StatementMappings)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_statement_mappings_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::StatementMappings)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_primary_key_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::PrimaryKey)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_primary_key_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::PrimaryKey)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_primary_key_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::PrimaryKey)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_primary_key_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::PrimaryKey)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_primary_key_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::PrimaryKey)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_readable_columns_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::ReadableColumns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_readable_columns_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::ReadableColumns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_readable_columns_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::ReadableColumns)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_readable_columns_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::ReadableColumns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_readable_columns_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::ReadableColumns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_nullable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::ColumnNullable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_nullable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::ColumnNullable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_nullable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::ColumnNullable)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_nullable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::ColumnNullable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_nullable_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::ColumnNullable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_columns_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(
        SourceType::Postgres,
        SourceMethod::FinerThanMicrosecondColumns,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_columns_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::FinerThanMicrosecondColumns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_columns_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::FinerThanMicrosecondColumns)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_columns_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(
        SourceType::Oracle,
        SourceMethod::FinerThanMicrosecondColumns,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_columns_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::FinerThanMicrosecondColumns)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_in_query_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(
        SourceType::Postgres,
        SourceMethod::FinerThanMicrosecondInQuery,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_in_query_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::FinerThanMicrosecondInQuery)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_in_query_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::FinerThanMicrosecondInQuery)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_in_query_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(
        SourceType::Oracle,
        SourceMethod::FinerThanMicrosecondInQuery,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_finer_than_microsecond_in_query_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::FinerThanMicrosecondInQuery)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_read_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::RefuseRead)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_read_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::RefuseRead)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_read_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::RefuseRead)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_read_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::RefuseRead)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_refuse_read_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::RefuseRead)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_native_column_types_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::NativeColumnTypes)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_native_column_types_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::NativeColumnTypes)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_native_column_types_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::NativeColumnTypes)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_native_column_types_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::NativeColumnTypes)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_native_column_types_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::NativeColumnTypes)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_filled_without_a_change_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::FilledWithoutAChange)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_filled_without_a_change_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::FilledWithoutAChange)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_filled_without_a_change_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::FilledWithoutAChange)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_filled_without_a_change_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::FilledWithoutAChange)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_filled_without_a_change_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::FilledWithoutAChange)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_held_by_older_rows_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::HeldByOlderRows)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_held_by_older_rows_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::HeldByOlderRows)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_held_by_older_rows_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::HeldByOlderRows)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_held_by_older_rows_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::HeldByOlderRows)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_held_by_older_rows_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::HeldByOlderRows)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_marks_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::ColumnMarks)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_marks_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::ColumnMarks)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_marks_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::ColumnMarks)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_marks_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::ColumnMarks)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_column_marks_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::ColumnMarks)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_relations_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::CapturedRelations)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_relations_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::CapturedRelations)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_relations_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::CapturedRelations)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_relations_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::CapturedRelations)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_relations_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::CapturedRelations)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_schemas_of_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::SchemasOf)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_schemas_of_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::SchemasOf)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_schemas_of_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::SchemasOf)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_schemas_of_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::SchemasOf)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_schemas_of_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::SchemasOf)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_same_table_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::SameTable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_same_table_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::SameTable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_same_table_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::SameTable)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_same_table_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::SameTable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_same_table_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::SameTable)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_facts_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_source_answers(SourceType::Postgres, SourceMethod::CapturedFacts)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_facts_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_source_answers(SourceType::Mysql, SourceMethod::CapturedFacts)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_facts_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_source_answers(SourceType::Mssql, SourceMethod::CapturedFacts)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_facts_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_source_answers(SourceType::Oracle, SourceMethod::CapturedFacts)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_captured_facts_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_source_answers(SourceType::Mongo, SourceMethod::CapturedFacts)
}

// @generated end

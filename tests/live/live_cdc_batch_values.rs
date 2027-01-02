//! One source value under one declared type is one delivered value: the change stream writes what the batch export of the same table writes, or both refuse the value.
//!
//! ```text
//! cargo nextest run --test live_suite --run-ignored only -E 'test(/^live_cdc_batch_values::/)'
//! ```

use crate::common::need::*;
use crate::common::*;
use mongodb::bson::{Bson, doc};
use rivet::config::SourceType;
use std::collections::BTreeMap;

const NOT_EXACT: &str = "RIVET_SOURCE_VALUE_UNREPRESENTABLE";

const KEY_CASE: Refused<'static> = Refused::by_code("RIVET_CONFIG_COLUMN_OVERRIDE_CASE", 1);

/// A source type, the type `columns:` declares over it (`""` for none), and the literals inserted.
type Column = (&'static str, &'static str, &'static [&'static str]);

/// An integer no `float8` holds: 2^53 + 1.
const PAST_FLOAT8: Column = ("BIGINT", "float8", &["9007199254740993"]);

/// The change a cell makes to its rig, given the table.
type Shape<'a> = &'a dyn Fn(Rig, &str) -> Rig;

/// Makes the scenario of `(label, columns DDL, shape)`.
type MakeScenario = fn(&str, &str, Shape<'_>) -> CdcScenario;

/// `rig` ungraded by the rig oracle, for a table that holds a value outside the oracle's own types.
pub(crate) fn ungraded(rig: Rig) -> Rig {
    rig.no_oracle("the oracle reads a zero date as NULL and stops at an infinity or a day outside its own calendar, so it cannot grade their text")
}

/// One engine's side of the comparison.
struct Engine {
    /// Makes the scenario of `(label, columns DDL, shape)`.
    scenario: MakeScenario,
    /// The type of the key column.
    id: &'static str,
    /// The first letter of a value column, in the case the server keeps an unquoted name.
    column: char,
    /// The statement run before the rows, `""` for none.
    setup: &'static str,
    /// Whether the rig oracle reads every value of `delivered` from the source.
    oracle_reads: bool,
    /// The columns whose every value both exports deliver.
    delivered: &'static [Column],
    /// The columns whose one value both exports refuse.
    refused: &'static [Column],
}

#[cfg(feature = "oracle")]
fn oracle_scenario(label: &str, cols: &str, shape: Shape<'_>) -> CdcScenario {
    CdcScenario::oracle_cols_with(label, cols, shape)
}

#[cfg(not(feature = "oracle"))]
fn oracle_scenario(_: &str, _: &str, _: Shape<'_>) -> CdcScenario {
    panic!("oracle engine unavailable in this build")
}

/// The comparison of a SQL engine, `None` for MongoDB, whose rows are documents and take no `columns:` override of a field.
fn sql_engine(kind: SourceType) -> Option<Engine> {
    let of = |scenario, setup, delivered, refused| Engine {
        scenario,
        id: "BIGINT",
        column: 'c',
        setup,
        oracle_reads: false,
        delivered,
        refused,
    };
    Some(match kind {
        SourceType::Postgres => of(
            |l, c, s| CdcScenario::pg_with(l, c, s),
            "",
            POSTGRES,
            &[PAST_FLOAT8],
        ),
        SourceType::Mysql => of(
            |l, c, s| CdcScenario::mysql_with(l, c, s),
            "SET SESSION sql_mode=''",
            MYSQL,
            &[
                PAST_FLOAT8,
                ("BIGINT UNSIGNED", "float8", &["9007199254740993"]),
                ("VARBINARY(4)", "text", &["x'e9ff'"]),
                ("BIT(16)", "text", &["b'1111111100000001'"]),
            ],
        ),
        SourceType::Mssql => Engine {
            oracle_reads: true,
            ..of(
                |l, c, s| CdcScenario::mssql_with(l, c, s),
                "",
                MSSQL,
                &[PAST_FLOAT8],
            )
        },
        SourceType::Oracle => Engine {
            id: "NUMBER(18)",
            column: 'C',
            ..of(
                oracle_scenario,
                "",
                ORACLE,
                &[("NUMBER(18)", "float8", &["9007199254740993"])],
            )
        },
        SourceType::Mongo => return None,
    })
}

/// The change stream of `kind` delivers what its batch export delivers, refuses a value the declared type cannot hold and refuses an override key in another case.
fn a_stream_value_is_the_batch_value(kind: SourceType) {
    needs_stream::<()>(kind);
    let Some(engine) = sql_engine(kind) else {
        return the_stream_delivers_the_batch_document();
    };
    the_stream_delivers_the_batch_value(&engine);
    a_value_the_declared_type_cannot_hold_is_refused(&engine);
    an_override_key_in_another_case_is_refused(&engine);
}

/// The `columns:` line that declares each column of `columns` that has a declared type.
fn declared(engine: &Engine, columns: &[Column]) -> String {
    let of: Vec<String> = columns
        .iter()
        .enumerate()
        .filter(|(_, c)| !c.1.is_empty())
        .map(|(i, c)| format!("{}{i}: \"{}\"", engine.column, c.1))
        .collect();
    format!("columns: {{{}}}", of.join(", "))
}

/// The scenario over `id` and `columns`, its stream anchored before any row.
fn anchored(engine: &Engine, columns: &[Column]) -> CdcScenario {
    let ddl: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{}{i} {} NULL", engine.column, c.0))
        .collect();
    let line = declared(engine, columns);
    let scn = (engine.scenario)(
        "cdc_vs_batch",
        &format!("ID {} PRIMARY KEY, {}", engine.id, ddl.join(", ")),
        &|rig, _| {
            let rig = rig.export_line(&line);
            if engine.oracle_reads {
                rig
            } else {
                ungraded(rig)
            }
        },
    );
    scn.rig.run_ok();
    scn
}

/// Inserts row `id` holding the `id`-th literal of each column, NULL where a column has fewer.
fn insert(scn: &mut CdcScenario, id: usize, columns: &[Column]) {
    let (names, values): (Vec<String>, Vec<&str>) = columns
        .iter()
        .enumerate()
        .map(|(i, c)| (format!("C{i}"), *c.2.get(id - 1).unwrap_or(&"NULL")))
        .unzip();
    let q = format!(
        "INSERT INTO {} (ID, {}) VALUES ({id}, {})",
        scn.table,
        names.join(", "),
        values.join(", ")
    );
    scn.sql(&q);
}

/// Each delivered cell under `dir`, keyed by row and column.
fn cells(dir: &std::path::Path, columns: usize) -> BTreeMap<(String, usize), Option<String>> {
    let ids = dir_parquet_display(dir, "id");
    (0..columns)
        .flat_map(|i| {
            let values = dir_parquet_display(dir, &format!("c{i}"));
            ids.iter()
                .map(move |id| (id.clone().expect("an id"), i))
                .zip(values)
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Every value of the engine's columns streams as the batch export of the same table delivers it.
fn the_stream_delivers_the_batch_value(engine: &Engine) {
    let columns = engine.delivered;
    let mut scn = anchored(engine, columns);
    if !engine.setup.is_empty() {
        scn.sql(engine.setup);
    }
    let rows = columns.iter().map(|c| c.2.len()).max().expect("a column");
    for row in 1..=rows {
        insert(&mut scn, row, columns);
    }
    scn.settle();
    scn.rig.run_ok();
    let streamed = cells(&scn.rig.out_dir(), columns.len());
    assert_eq!(
        streamed.len(),
        rows * columns.len(),
        "every row is streamed"
    );
    let out = tempfile::tempdir().unwrap();
    let batch = scn
        .rig
        .into_full_batch()
        .dest_path(out.path().to_path_buf());
    batch.run_ok();
    let batched = cells(out.path(), columns.len());
    let differ: Vec<String> = batched
        .iter()
        .filter(|(at, want)| streamed.get(at) != Some(want))
        .map(|((row, c), want)| {
            let (ty, to, literals) = columns[*c];
            let literal = row
                .parse::<usize>()
                .ok()
                .and_then(|r| literals.get(r - 1))
                .unwrap_or(&"NULL");
            let got = streamed.get(&(row.clone(), *c));
            format!("{ty} as {to:?}, {literal}: batch {want:?}, stream {got:?}")
        })
        .collect();
    assert!(
        differ.is_empty(),
        "the stream delivers another value than the batch export:\n{}",
        differ.join("\n")
    );
}

/// Each value its declared type cannot hold is refused by the value code on the stream, and the batch export refuses it too.
fn a_value_the_declared_type_cannot_hold_is_refused(engine: &Engine) {
    let mut wrong = Vec::new();
    for column in engine.refused {
        let (ty, columns) = (column.0, [*column]);
        let mut scn = anchored(engine, &columns);
        insert(&mut scn, 1, &columns);
        scn.settle();
        let out = scn.rig.run();
        let got = run_cells(&out, Side::Stream, &scn.rig.out_dir(), "id", &[]);
        if got != Err(Side::Stream.refused(Some(NOT_EXACT), Some(5))) {
            let delivered = dir_parquet_display(&scn.rig.out_dir(), "c0");
            wrong.push(format!("{ty}: {got:?}, delivered {delivered:?}"));
        }
        let out = tempfile::tempdir().unwrap();
        let batch = scn
            .rig
            .into_full_batch()
            .dest_path(out.path().to_path_buf());
        assert!(!batch.run().status.success(), "{ty}: batch delivers it");
    }
    assert!(wrong.is_empty(), "not refused by {NOT_EXACT}: {wrong:?}");
}

/// An override key that names the column in another case is refused by the stream as by the batch export, never ignored.
fn an_override_key_in_another_case_is_refused(engine: &Engine) {
    let other: char = if engine.column.is_uppercase() {
        engine.column.to_ascii_lowercase()
    } else {
        engine.column.to_ascii_uppercase()
    };
    let mut scn = (engine.scenario)(
        "cdc_key_case",
        &format!(
            "ID {} PRIMARY KEY, {}0 INTEGER NULL",
            engine.id, engine.column
        ),
        &|rig, _| rig.export_line(&format!("columns: {{{other}0: text}}")),
    );
    assert_refused(&scn.rig.run(), KEY_CASE);
    insert(&mut scn, 1, &[("INTEGER", "", &["1"])]);
    assert_refused(&scn.rig.into_full_batch().run(), KEY_CASE);
}

const ZERO_DATES: &[&str] = &[
    "'0000-00-00 00:00:00'",
    "'2020-00-00 01:02:03'",
    "'2024-02-29 13:14:15.5'",
];

const POSTGRES: &[Column] = &[
    (
        "DATE",
        "text",
        &[
            "'2024-02-29'",
            "'0044-03-15 BC'",
            "'12024-02-29'",
            "'infinity'",
        ],
    ),
    (
        "DATE",
        "",
        &["'2024-02-29'", "'0044-03-15 BC'", "'12024-02-29'"],
    ),
    ("TIME", "text", &["'10:11:12.5'", "'24:00:00'"]),
    (
        "TIMESTAMP",
        "text",
        &[
            "'2024-02-29 13:14:15.5'",
            "'0044-03-15 01:02:03 BC'",
            "'-infinity'",
        ],
    ),
    (
        "TIMESTAMPTZ",
        "text",
        &["'2024-02-29 13:14:15.5+02'", "'12024-02-29 00:00:00+00'"],
    ),
    (
        "TIMESTAMP",
        "",
        &[
            "'2024-02-29 13:14:15.5'",
            "'0044-03-15 01:02:03 BC'",
            "'12024-02-29 00:00:00'",
        ],
    ),
    ("INTEGER[]", "text", &["'{1,2}'", "'{1,NULL}'", "'{}'"]),
    ("INT2VECTOR", "", &["'1 -2 32767'", "''"]),
    ("INT2VECTOR", "text", &["'1 -2 32767'"]),
    ("OIDVECTOR", "", &["'4294967295 0'"]),
    ("TIMESTAMP[]", "text", &["'{\"2024-02-29 13:14:15.5\"}'"]),
];

const MYSQL: &[Column] = &[
    ("DATETIME(6)", "text", ZERO_DATES),
    ("DATETIME(6)", "", ZERO_DATES),
    (
        "DATE",
        "text",
        &["'0000-00-00'", "'2020-00-00'", "'2024-02-29'"],
    ),
    (
        "TIMESTAMP(6)",
        "text",
        &["'0000-00-00 00:00:00'", "'2024-02-29 13:14:15.5'"],
    ),
    ("BIT(1)", "text", &["b'1'", "b'0'"]),
    ("BIT(2)", "text", &["b'10'", "b'0'"]),
    ("BIT(16)", "binary", &["b'1111111100000001'"]),
    ("FLOAT", "text", &["0.1", "1e30", "1.5"]),
    (
        "JSON",
        "",
        &[
            "'[1e19, 18446744073709551616]'",
            "'[1e-7, 1e15, 1e14, 1.0]'",
            "'[1.7976931348623157e308]'",
            "JSON_ARRAY(CAST(1.50 AS DECIMAL(5,2)), CAST(x'00ff' AS BINARY))",
            "JSON_ARRAY(DATE'2024-02-29', TIME'10:11:12.5', TIMESTAMP'2024-02-29 13:14:15.5')",
        ],
    ),
    (
        "BIGINT",
        "float8",
        &["9007199254740992", "-9007199254740992"],
    ),
    ("INT", "float4", &["16777216", "-16777216"]),
    (
        "VARCHAR(20) CHARACTER SET latin1",
        "",
        &["'\u{e9}\u{20ac}'", "'plain'", "''"],
    ),
    (
        "CHAR(9) CHARACTER SET latin1",
        "text",
        &["'\u{e9}'", "x'81'"],
    ),
    (
        "TEXT CHARACTER SET cp1251",
        "",
        &["'\u{43f}\u{440} x'", "'\u{2116}'"],
    ),
    ("VARCHAR(9) CHARACTER SET swe7", "", &["'\u{c5}a'"]),
    (
        "VARCHAR(9) CHARACTER SET sjis",
        "",
        &["'\\\\ \u{ff71}\u{3042}\u{8868}'"],
    ),
    ("VARCHAR(9) CHARACTER SET gbk", "", &["'a\u{4e2d}\u{4e02}'"]),
    (
        "VARCHAR(9) CHARACTER SET ujis",
        "",
        &["'\u{2d8}\u{ff71}\u{3042}a'"],
    ),
    (
        "VARCHAR(9) CHARACTER SET eucjpms",
        "",
        &["'a\u{2d8}\u{4e2d}'"],
    ),
    (
        "VARCHAR(9) CHARACTER SET gb18030",
        "",
        &["'\u{80}\u{4e2d}a'", "'\u{1f600}\u{10ffff}'"],
    ),
    (
        "VARCHAR(9) CHARACTER SET utf16",
        "",
        &["'a\u{1f600}'", "''"],
    ),
    ("CHAR(5) CHARACTER SET ucs2", "", &["'a\u{4e2d}'"]),
    ("VARCHAR(9) CHARACTER SET utf16le", "", &["'a\u{1f600}'"]),
    ("VARCHAR(9) CHARACTER SET utf32", "", &["'a\u{1f600}'"]),
    ("ENUM('\u{e9}','b') CHARACTER SET latin1", "", &["'\u{e9}'"]),
    ("VARBINARY(4)", "", &["x'e9ff'"]),
];

const MSSQL: &[Column] = &[
    (
        "DATETIME2(7)",
        "text",
        &[
            "'2024-02-29 13:14:15.1234567'",
            "'0001-01-01'",
            "'9999-12-31 23:59:59.9999999'",
        ],
    ),
    (
        "DATETIMEOFFSET(7)",
        "text",
        &[
            "'2024-02-29 13:14:15.1234567 +02:00'",
            "'9999-12-31 23:59:59 +00:00'",
        ],
    ),
    (
        "DATETIME",
        "text",
        &["'2024-02-29 13:14:15.003'", "'1753-01-01'"],
    ),
    ("SMALLDATETIME", "text", &["'2024-02-29 13:14:00'"]),
];

const ORACLE: &[Column] = &[
    (
        "DATE",
        "text",
        &[
            "DATE '2024-02-29'",
            "TO_DATE('1500-02-29', 'YYYY-MM-DD')",
            "TO_DATE('-0044-03-15', 'SYYYY-MM-DD')",
        ],
    ),
    (
        "TIMESTAMP(9)",
        "text",
        &[
            "TIMESTAMP '2024-02-29 13:14:15.123456789'",
            "TO_TIMESTAMP('1500-02-29', 'YYYY-MM-DD')",
        ],
    ),
    (
        "TIMESTAMP(6) WITH TIME ZONE",
        "text",
        &[
            "TIMESTAMP '2024-02-29 13:14:15.5 +02:00'",
            "TO_TIMESTAMP_TZ('1500-03-01 00:30 +01:00', 'YYYY-MM-DD HH24:MI TZH:TZM')",
        ],
    ),
    ("RAW(8)", "text", &["HEXTORAW('00FF1a')"]),
    ("BINARY_FLOAT", "text", &["0.1f", "1.5f"]),
    ("BINARY_FLOAT", "float8", &["0.1f", "1.5f"]),
    (
        "NUMBER(18)",
        "float8",
        &["9007199254740992", "-9007199254740992"],
    ),
];

/// Values whose extended JSON is easy to spell two ways: the edges of each number type, dates past year 9999 and before 1970, and every BSON type a document holds.
fn bson_values() -> Vec<Bson> {
    use mongodb::bson::{Binary, DateTime, Decimal128, Regex, Timestamp, oid::ObjectId, spec};
    let date = |ms| Bson::DateTime(DateTime::from_millis(ms));
    let decimal = |t: &str| Bson::Decimal128(t.parse::<Decimal128>().expect("a decimal"));
    let mut all: Vec<Bson> = [0.0, -0.0, 0.1, 1e19, 5e-324, f64::MAX, f64::INFINITY]
        .into_iter()
        .chain([f64::NEG_INFINITY, f64::NAN, 9_007_199_254_740_992.0])
        .map(Bson::Double)
        .collect();
    all.extend([i64::MIN, i64::MAX, 9_007_199_254_740_993, 1].map(Bson::Int64));
    all.extend([i32::MIN, i32::MAX, 1].map(Bson::Int32));
    all.extend([0, -1, 253_402_300_800_000, -62_135_596_800_001, i64::MAX].map(date));
    all.extend(
        [
            "0.10",
            "1E+6144",
            "NaN",
            "-0",
            "1234567890.123456789012345678901234",
        ]
        .map(decimal),
    );
    all.extend([
        Bson::Null,
        Bson::Boolean(true),
        Bson::String("\u{0}\"\\\n\u{1F600}".into()),
        Bson::ObjectId(ObjectId::from_bytes([7; 12])),
        Bson::Binary(Binary {
            subtype: spec::BinarySubtype::Uuid,
            bytes: vec![1; 16],
        }),
        Bson::RegularExpression(Regex {
            pattern: "^a/b".into(),
            options: "im".into(),
        }),
        Bson::Timestamp(Timestamp {
            time: u32::MAX,
            increment: 1,
        }),
        Bson::JavaScriptCode("return 1".into()),
        Bson::MinKey,
        Bson::MaxKey,
        Bson::Array(vec![Bson::Int64(1), Bson::Double(1.0), Bson::Null]),
        Bson::Document(doc! { "b": 1_i64, "a": { "c": 2.5 } }),
    ]);
    all
}

/// Every document streams as the batch export of the same collection delivers it.
fn the_stream_delivers_the_batch_document() {
    let (port, db) = (mongo_rs_port(), unique_name("cdc_vs_batch"));
    let mongo = MongoTest::connect(port, &db);
    let _db = MongoDbGuard {
        port,
        db: db.clone(),
    };
    mongo.create_empty_collection("t");
    let rig = Rig::mongo_cdc("t").source_url(&MongoTest::url(port, &db));
    rig.run_ok();
    let values = bson_values();
    let rows = values.len();
    for (id, v) in (0_i64..).zip(values) {
        mongo.upsert_fields("t", id, doc! { "v": v });
    }
    rig.run_ok();
    let documents = |dir: &std::path::Path| -> BTreeMap<_, _> {
        dir_parquet_display(dir, "_id")
            .into_iter()
            .zip(dir_parquet_display(dir, "document"))
            .collect()
    };
    let streamed = documents(&rig.out_dir());
    assert_eq!(streamed.len(), rows, "every document is streamed");
    let out = tempfile::tempdir().unwrap();
    let batch = rig.into_full_batch().dest_path(out.path().to_path_buf());
    batch.run_ok();
    assert_eq!(streamed, documents(out.path()));
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_value_is_the_batch_value_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_stream_value_is_the_batch_value(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_value_is_the_batch_value_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_stream_value_is_the_batch_value(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_value_is_the_batch_value_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_stream_value_is_the_batch_value(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_value_is_the_batch_value_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_stream_value_is_the_batch_value(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_value_is_the_batch_value_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_stream_value_is_the_batch_value(SourceType::Mongo)
}

// @generated end

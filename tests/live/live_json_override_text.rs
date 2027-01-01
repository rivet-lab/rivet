//! A column declared `json` in `columns:` is delivered as the text it holds when that text is JSON, and refused by code (exit 5, nothing written) when it is not.

use crate::common::need::{Mongo, Mssql, Mysql, Postgres, needs};
use crate::common::*;
use crate::live_int_to_float_override::readback_only;

#[derive(Clone, Copy)]
enum Src {
    Varchar,
    Blob,
    Geometry,
    Jsonpath,
    Numrange,
    Tstzrange,
    Nummultirange,
}

/// The column type of `eng` that `s` names, or none.
fn ty(eng: SqlEngine, s: Src) -> Option<&'static str> {
    match (eng, s) {
        (SqlEngine::Mysql, Src::Varchar) => Some("VARCHAR(64)"),
        (SqlEngine::Mysql, Src::Blob) => Some("BLOB"),
        (SqlEngine::Mysql, Src::Geometry) => Some("GEOMETRY"),
        (SqlEngine::Pg, Src::Varchar) => Some("VARCHAR(64)"),
        (SqlEngine::Pg, Src::Jsonpath) => Some("JSONPATH"),
        (SqlEngine::Pg, Src::Numrange) => Some("NUMRANGE"),
        (SqlEngine::Pg, Src::Tstzrange) => Some("TSTZRANGE"),
        (SqlEngine::Pg, Src::Nummultirange) => Some("NUMMULTIRANGE"),
        (SqlEngine::Mssql, Src::Varchar) => Some("VARCHAR(64)"),
        #[cfg(feature = "oracle")]
        (SqlEngine::Oracle, Src::Varchar) => Some("VARCHAR2(64)"),
        _ => None,
    }
}

/// `text` as the SQL literal of a column of type `s`.
fn literal(eng: SqlEngine, s: Src, text: &str) -> String {
    match (eng, s) {
        (SqlEngine::Mysql, Src::Geometry) => {
            "ST_GeomFromText('GEOMETRYCOLLECTION(POINT(0 0))')".into()
        }
        (SqlEngine::Mysql, Src::Blob) => format!("X'{}'", hex_of(text)),
        _ => format!("'{}'", text.replace('\'', "''")),
    }
}

/// The delivered name of the column every table here declares as a bare `v`.
fn column(e: SqlEngine) -> &'static str {
    if e.folds_upper() { "V" } else { "v" }
}

/// A fresh table whose `v` holds `value` in row 1 and NULL in row 2, with its guard.
fn table_of(e: SqlEngine, ty: &str, value: &str) -> (String, Box<dyn std::any::Any>) {
    let (table, guard) = e.create("jot_x", &format!("id INT PRIMARY KEY, v {ty} NULL"));
    e.exec(&format!("INSERT INTO {table} (id, v) VALUES (1, {value})"));
    e.exec(&format!("INSERT INTO {table} (id, v) VALUES (2, NULL)"));
    (table, guard)
}

fn hex_of(text: &str) -> String {
    text.bytes().map(|b| format!("{b:02X}")).collect()
}

struct Case {
    label: &'static str,
    src: Src,
    text: &'static str,
}

const CASES: &[Case] = &[
    Case {
        label: "varchar word",
        src: Src::Varchar,
        text: "abc",
    },
    Case {
        label: "varchar object",
        src: Src::Varchar,
        text: r#"{"a":1}"#,
    },
    Case {
        label: "varchar string scalar",
        src: Src::Varchar,
        text: r#""x""#,
    },
    Case {
        label: "varchar number",
        src: Src::Varchar,
        text: "12.5",
    },
    Case {
        label: "varchar padded array",
        src: Src::Varchar,
        text: " [1, 2] ",
    },
    Case {
        label: "varchar trailing text",
        src: Src::Varchar,
        text: r#"{"a":1}x"#,
    },
    Case {
        label: "varchar single quoted",
        src: Src::Varchar,
        text: "{'a':1}",
    },
    Case {
        label: "blob control bytes",
        src: Src::Blob,
        text: "\u{1}\u{2}",
    },
    Case {
        label: "blob json bytes",
        src: Src::Blob,
        text: r#"{"a":1}"#,
    },
    Case {
        label: "geometrycollection",
        src: Src::Geometry,
        text: "",
    },
    Case {
        label: "jsonpath",
        src: Src::Jsonpath,
        text: "$.\"a\"",
    },
    Case {
        label: "numrange half open",
        src: Src::Numrange,
        text: "[1,5)",
    },
    Case {
        label: "numrange json shaped",
        src: Src::Numrange,
        text: "[1,5]",
    },
    Case {
        label: "tstzrange",
        src: Src::Tstzrange,
        text: "[\"2024-01-01 00:00:00+00\",\"2024-01-02 00:00:00+00\")",
    },
    Case {
        label: "nummultirange",
        src: Src::Nummultirange,
        text: "{[1,5)}",
    },
];

const D: &str = "delivered the text";
const U: &str = "refused RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5)";
const N: &str = "DELIVERED non-JSON text, exit 0";
const W: &str = "refused RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1)";
const NA: &str = "-";

/// Pinned outcome per case in `CASES` order: MySQL, PostgreSQL, SQL Server, Oracle.
const EXPECTED: [[&str; 4]; 15] = [
    [U, U, U, U],
    [D, D, D, D],
    [D, D, D, D],
    [D, D, D, D],
    [D, D, D, D],
    [U, U, U, U],
    [U, U, U, U],
    [W, NA, NA, NA],
    [W, NA, NA, NA],
    [W, NA, NA, NA],
    [NA, W, NA, NA],
    [NA, W, NA, NA],
    [NA, W, NA, NA],
    [NA, W, NA, NA],
    [NA, W, NA, NA],
];

/// What a run of `case` did, graded against the text inserted: delivered as it was, refused by code with no part written, or a delivery that is not the source.
fn outcome(eng: SqlEngine, case: &Case) -> Option<String> {
    let ty = ty(eng, case.src)?;
    let (table, _guard) = table_of(eng, ty, &literal(eng, case.src, case.text));
    let rig =
        readback_only(eng.rig(&table)).export_line(&format!("columns: {{{}: json}}", column(eng)));
    let out = rig.run();
    let parts = files_with_extension(&rig.out_dir(), "parquet").len();
    if !out.status.success() {
        let said = String::from_utf8_lossy(&out.stderr);
        let code = said
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .find(|w| w.starts_with("RIVET_"))
            .unwrap_or("uncoded");
        let left = if parts > 0 { " parts left" } else { "" };
        return Some(format!(
            "refused {code} (exit {}){left}",
            out.status.code().unwrap_or(-1)
        ));
    }
    let got = dir_parquet_display(&rig.out_dir(), column(eng));
    let held: Vec<&String> = got.iter().flatten().collect();
    if got.len() != 2 || held.len() != 1 {
        return Some(format!("WRONG {got:?}"));
    }
    Some(
        if serde_json::from_str::<serde_json::Value>(held[0]).is_err() {
            N.into()
        } else if held[0].as_str() == case.text {
            D.into()
        } else {
            format!("WRONG {:?}", held[0])
        },
    )
}

fn matrix(eng: SqlEngine) {
    let col = match eng {
        SqlEngine::Mysql => 0,
        SqlEngine::Pg => 1,
        SqlEngine::Mssql => 2,
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => 3,
    };
    assert_eq!(CASES.len(), EXPECTED.len(), "every case has a pin");
    let mut bad = Vec::new();
    for (case, pins) in CASES.iter().zip(EXPECTED) {
        let Some(got) = outcome(eng, case) else {
            continue;
        };
        eprintln!("MATRIX {eng:?} | {} | {got}", case.label);
        if got != pins[col] {
            bad.push(format!("{}: got {got}, pinned {}", case.label, pins[col]));
        }
    }
    assert!(
        bad.is_empty(),
        "{eng:?}: a column declared json must deliver JSON text or refuse by code, as pinned:\n{}",
        bad.join("\n")
    );
}

/// MySQL VARCHAR under `json` delivers JSON text as written and refuses any other text by code; BLOB and GEOMETRY are refused by type.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_delivers_json_text_or_refuses_by_code_mysql() {
    let _mysql = needs::<Mysql>();
    matrix(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_delivers_json_text_or_refuses_by_code_postgres() {
    let _pg = needs::<Postgres>();
    matrix(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_delivers_json_text_or_refuses_by_code_mssql() {
    let _mssql = needs::<Mssql>();
    matrix(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_delivers_json_text_or_refuses_by_code_oracle() {
    let _oracle = needs::<crate::common::need::Oracle>();
    matrix(SqlEngine::Oracle);
}

/// The refusal names the column, the declared type and the text remedy, and that remedy delivers the same value.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_remedy_of_the_json_refusal_delivers_the_text_mysql() {
    let _mysql = needs::<Mysql>();
    let eng = SqlEngine::Mysql;
    let (table, _guard) = table_of(eng, "VARCHAR(64)", "'abc'");
    let said = {
        let rig = readback_only(eng.rig(&table)).export_line("columns: {v: json}");
        String::from_utf8_lossy(&rig.run().stderr).into_owned()
    };
    for want in [
        "`v`",
        "declared `json`",
        "is not JSON",
        "Declare `v: text` under `columns:`",
    ] {
        assert!(said.contains(want), "the refusal says {want:?}: {said}");
    }
    let rig = readback_only(eng.rig(&table)).export_line("columns: {v: text}");
    rig.run_ok();
    assert_eq!(
        dir_parquet_display(&rig.out_dir(), "v"),
        vec![Some("abc".to_string()), None]
    );
}

const NESTED: usize = 90;

fn nested(depth: usize) -> String {
    format!("{}1{}", "[".repeat(depth), "]".repeat(depth))
}

/// The text PostgreSQL itself holds in `v` of `table`, by row id.
fn pg_json_text(table: &str) -> Vec<Option<String>> {
    pg_connect()
        .query(&format!("SELECT v::text FROM {table} ORDER BY id"), &[])
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
}

/// The text MySQL itself holds in `v` of `table`, by row id.
fn mysql_json_text(table: &str) -> Vec<Option<String>> {
    use mysql::prelude::Queryable;
    let rows: Vec<mysql::Row> = mysql_connect()
        .query(format!("SELECT CAST(v AS CHAR) FROM {table} ORDER BY id"))
        .unwrap();
    rows.into_iter()
        .map(|mut r| r.take::<Option<String>, _>(0).unwrap())
        .collect()
}

/// A native JSON column, undeclared and declared `json`, is delivered as the server's own text of it, whatever its depth or numbers.
fn native_json(eng: SqlEngine, held: fn(&str) -> Vec<Option<String>>, ty: &str, values: &[String]) {
    for declared in [false, true] {
        let (table, _guard) = eng.create("jot_n", &format!("id INT PRIMARY KEY, v {ty} NULL"));
        for (k, v) in values.iter().enumerate() {
            let text = eng.text_literal(Some(v));
            eng.exec(&format!(
                "INSERT INTO {table} (id, v) VALUES ({}, {text})",
                k + 1
            ));
        }
        eng.exec(&format!(
            "INSERT INTO {table} (id, v) VALUES ({}, NULL)",
            values.len() + 1
        ));
        let mut rig = readback_only(eng.rig(&table));
        if declared {
            rig = rig.export_line("columns: {v: json}");
        }
        let out = rig.run();
        assert!(
            out.status.success(),
            "{eng:?} {ty} declared={declared}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let mut got = dir_parquet_display(&rig.out_dir(), "v");
        let want = held(&table);
        let normal = |t: &Option<String>| {
            t.as_ref()
                .and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
        };
        got.sort();
        let mut sorted = want.clone();
        sorted.sort();
        assert_eq!(
            got.iter().map(normal).collect::<Vec<_>>(),
            sorted.iter().map(normal).collect::<Vec<_>>(),
            "{eng:?} {ty} declared={declared}: delivered vs the server's text"
        );
        eprintln!(
            "NEIGHBOUR {eng:?} {ty} declared={declared} ok {} rows",
            got.len()
        );
    }
}

/// PostgreSQL json and jsonb columns, undeclared and declared `json`, are delivered as the server holds them, a 200-deep document and a number past f64 included.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_native_json_column_is_delivered_whole_declared_or_not_postgres() {
    let _pg = needs::<Postgres>();
    let values = [
        r#"{"a": [1, 2.50, null], "b": "xé"}"#.to_string(),
        nested(200),
        "5".to_string(),
    ];
    native_json(SqlEngine::Pg, pg_json_text, "jsonb", &values);
    native_json(SqlEngine::Pg, pg_json_text, "json", &values);
}

/// MySQL JSON columns, undeclared and declared `json`, are delivered as the server holds them.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_native_json_column_is_delivered_whole_declared_or_not_mysql() {
    let _mysql = needs::<Mysql>();
    let values = [
        r#"{"a": [1, 2.50, null], "b": "xé"}"#.to_string(),
        nested(NESTED),
        "5".to_string(),
    ];
    native_json(SqlEngine::Mysql, mysql_json_text, "JSON", &values);
}

/// A MongoDB export holds no text column a `json` declaration could retype: `_id: json` is refused by its pair, and the `document` column, declared `json`, holds JSON on every row.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_on_a_mongo_export_refuses_a_pair_it_does_not_read_and_delivers_json_mongo() {
    let _mongo = needs::<Mongo>();
    let db = unique_name("jot_m");
    let m = MongoTest::connect(27017, &db);
    m.seed_int_id("bench", 3);
    let rig = |line: &str| {
        readback_only(Rig::mongo_batch("bench").source_url(&MongoTest::url(27017, &db)))
            .export_line(line)
    };
    let refused = rig("columns: {_id: json}").run();
    assert!(!refused.status.success(), "{:?}", refused.status);
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(
        said.contains("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH"),
        "{said}"
    );
    let ok = rig("columns: {document: json}");
    ok.run_ok();
    let docs = dir_parquet_display(&ok.out_dir(), "document");
    assert_eq!(docs.len(), 3);
    for d in docs.iter().flatten() {
        serde_json::from_str::<serde_json::Value>(d).unwrap_or_else(|e| panic!("{d}: {e}"));
    }
    m.drop_database();
}

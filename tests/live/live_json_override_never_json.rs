//! A column declared `json` over a source type whose text is never JSON is refused at `check` and `run` by code before any write, on every engine, and a type that can hold JSON is delivered as before.

use crate::common::need::{self, needs};
use crate::common::*;
use crate::live_int_to_float_override::readback_only;

#[derive(Clone, Copy, Debug, PartialEq)]
#[cfg_attr(not(feature = "oracle"), allow(dead_code))]
pub(crate) enum Eng {
    Postgres,
    Mysql,
    Mssql,
    Oracle,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Expect {
    NeverJson,
    NeverJsonThenTextDelivers(&'static str),
    Refused,
    RefusedByType,
    Json,
    ValueRefused,
}

pub(crate) struct Case {
    pub(crate) eng: Eng,
    pub(crate) label: &'static str,
    pub(crate) ty: &'static str,
    pub(crate) lit: &'static str,
    pub(crate) expect: Expect,
}

const fn c(
    eng: Eng,
    label: &'static str,
    ty: &'static str,
    lit: &'static str,
    expect: Expect,
) -> Case {
    Case {
        eng,
        label,
        ty,
        lit,
        expect,
    }
}

use Eng::*;
use Expect::*;

pub(crate) const CASES: &[Case] = &[
    c(
        Postgres,
        "uuid",
        "UUID",
        "'550e8400-e29b-41d4-a716-446655440000'",
        NeverJson,
    ),
    c(Postgres, "interval", "INTERVAL", "'1 day'", NeverJson),
    c(Postgres, "date", "DATE", "'1999-01-02'", NeverJson),
    c(
        Postgres,
        "timestamp",
        "TIMESTAMP",
        "'1999-01-02 03:04:05'",
        NeverJson,
    ),
    c(
        Postgres,
        "timestamptz",
        "TIMESTAMPTZ",
        "'1999-01-02 03:04:05+00'",
        NeverJson,
    ),
    c(Postgres, "time", "TIME", "'03:04:05'", NeverJson),
    c(Postgres, "inet", "INET", "'10.0.0.1'", NeverJson),
    c(Postgres, "cidr", "CIDR", "'10.0.0.0/8'", NeverJson),
    c(
        Postgres,
        "macaddr",
        "MACADDR",
        "'08:00:2b:01:02:03'",
        NeverJson,
    ),
    c(
        Postgres,
        "macaddr8",
        "MACADDR8",
        "'08:00:2b:01:02:03:04:05'",
        NeverJson,
    ),
    c(Postgres, "timetz", "TIMETZ", "'03:04:05+00'", NeverJson),
    c(Postgres, "point", "POINT", "'(1,2)'", NeverJson),
    c(Postgres, "line", "LINE", "'{1,2,3}'", NeverJson),
    c(Postgres, "lseg", "LSEG", "'[(1,2),(3,4)]'", NeverJson),
    c(Postgres, "box", "BOX", "'(3,4),(1,2)'", NeverJson),
    c(Postgres, "path", "PATH", "'[(1,2),(3,4)]'", NeverJson),
    c(
        Postgres,
        "polygon",
        "POLYGON",
        "'((1,2),(3,4),(5,0))'",
        NeverJson,
    ),
    c(Postgres, "circle", "CIRCLE", "'<(1,2),3>'", NeverJson),
    c(Postgres, "int4range", "INT4RANGE", "'[1,5)'", NeverJson),
    c(Postgres, "int8range", "INT8RANGE", "'[1,5)'", NeverJson),
    c(
        Postgres,
        "daterange",
        "DATERANGE",
        "'[1999-01-02,1999-02-03)'",
        NeverJson,
    ),
    c(Postgres, "tsvector", "TSVECTOR", "'a b'", NeverJson),
    c(Postgres, "tsquery", "TSQUERY", "'a & b'", NeverJson),
    c(Postgres, "pg_lsn", "PG_LSN", "'0/16B3748'", NeverJson),
    c(Postgres, "tid", "TID", "'(0,1)'", NeverJson),
    c(Postgres, "money", "MONEY", "'1.50'", NeverJson),
    c(Postgres, "jsonpath", "JSONPATH", "'1'::jsonpath", NeverJson),
    c(
        Postgres,
        "aclitem",
        "ACLITEM",
        "'rivet=r/rivet'::aclitem",
        NeverJson,
    ),
    c(
        Postgres,
        "pg_node_tree",
        "PG_NODE_TREE",
        "(SELECT ev_action FROM pg_rewrite LIMIT 1)",
        NeverJson,
    ),
    c(Postgres, "composite", "{T}", "ROW(1, 'x')::{T}", NeverJson),
    c(Postgres, "record", "INT", "1", NeverJson),
    c(
        Postgres,
        "txid_snapshot",
        "TXID_SNAPSHOT",
        "txid_current_snapshot()",
        NeverJson,
    ),
    c(
        Postgres,
        "pg_snapshot",
        "PG_SNAPSHOT",
        "pg_current_snapshot()",
        NeverJson,
    ),
    c(Postgres, "numrange", "NUMRANGE", "'[1,5]'", NeverJson),
    c(
        Postgres,
        "tstzrange",
        "TSTZRANGE",
        "'[2024-01-01,2024-02-01]'",
        NeverJson,
    ),
    c(
        Postgres,
        "nummultirange",
        "NUMMULTIRANGE",
        "'{}'",
        NeverJson,
    ),
    c(Postgres, "bit", "BIT(3)", "B'101'", NeverJson),
    c(Postgres, "varbit", "VARBIT(8)", "B'0'", NeverJson),
    c(Postgres, "regclass", "REGCLASS", "'16777215'", NeverJson),
    c(Postgres, "money[]", "MONEY[]", "'{}'", NeverJson),
    c(Postgres, "int[]", "INT[]", "'{}'", NeverJson),
    c(Postgres, "xid", "XID", "'7'", Json),
    c(Postgres, "numeric bare", "NUMERIC", "12.50", Json),
    c(Postgres, "int4", "INT", "7", Refused),
    c(Postgres, "bool", "BOOLEAN", "true", Refused),
    c(Postgres, "bytea", "BYTEA", "'\\x0102'", RefusedByType),
    c(Postgres, "xml", "XML", "'<a>1</a>'", NeverJson),
    c(Postgres, "numeric", "NUMERIC(10,2)", "12.50", Json),
    c(Postgres, "text json", "TEXT", "'{\"a\":1}'", Json),
    c(Mysql, "date", "DATE", "'1999-01-02'", NeverJson),
    c(
        Mysql,
        "datetime",
        "DATETIME",
        "'1999-01-02 03:04:05'",
        NeverJson,
    ),
    c(
        Mysql,
        "timestamp",
        "TIMESTAMP NULL",
        "'1999-01-02 03:04:05'",
        NeverJson,
    ),
    c(Mysql, "time", "TIME", "'03:04:05'", Refused),
    c(Mysql, "enum", "ENUM('a','b')", "'a'", ValueRefused),
    c(Mysql, "set", "SET('a','b')", "'a,b'", ValueRefused),
    c(Mysql, "char", "CHAR(8)", "'abc'", ValueRefused),
    c(Mysql, "char json", "CHAR(8)", "'[1]'", Json),
    c(Mysql, "year", "YEAR", "1999", Json),
    c(Mysql, "bit1", "BIT(1)", "b'1'", NeverJson),
    c(Mysql, "bit8", "BIT(8)", "b'00000101'", NeverJson),
    c(Mysql, "bit64", "BIT(64)", "b'101'", NeverJson),
    c(Mysql, "binary", "BINARY(4)", "X'01020304'", NeverJson),
    c(Mysql, "varbinary", "VARBINARY(8)", "X'01020304'", NeverJson),
    c(Mysql, "tinyblob", "TINYBLOB", "X'01020304'", NeverJson),
    c(Mysql, "blob", "BLOB", "X'7B2261223A317D'", NeverJson),
    c(Mysql, "mediumblob", "MEDIUMBLOB", "X'01020304'", NeverJson),
    c(Mysql, "longblob", "LONGBLOB", "X'01020304'", NeverJson),
    c(Mysql, "varchar json", "VARCHAR(64)", "'{\"a\":1}'", Json),
    c(Mysql, "text json", "TEXT", "'{\"a\":1}'", Json),
    c(Mysql, "longtext json", "LONGTEXT", "'{\"a\":1}'", Json),
    c(Mysql, "json", "JSON", "'{\"a\":1}'", Json),
    c(Mysql, "tinyint1", "TINYINT(1)", "1", Json),
    c(Mysql, "int", "INT", "7", Json),
    c(Mysql, "decimal", "DECIMAL(10,2)", "12.50", Json),
    c(Mysql, "double", "DOUBLE", "1.5", Json),
    c(
        Mssql,
        "uniqueidentifier",
        "UNIQUEIDENTIFIER",
        "'550e8400-e29b-41d4-a716-446655440000'",
        Refused,
    ),
    c(
        Mssql,
        "datetime2",
        "DATETIME2",
        "'1999-01-02 03:04:05'",
        NeverJson,
    ),
    c(Mssql, "date", "DATE", "'1999-01-02'", Refused),
    c(Mssql, "time", "TIME", "'03:04:05'", Refused),
    c(Mssql, "varbinary", "VARBINARY(8)", "0x01020304", Refused),
    c(Mssql, "numeric", "NUMERIC(10,2)", "12.50", Refused),
    c(Mssql, "bit", "BIT", "1", Refused),
    c(Mssql, "money", "MONEY", "12.5", Refused),
    c(Mssql, "int", "INT", "7", Refused),
    c(Mssql, "varchar json", "VARCHAR(64)", "'{\"a\":1}'", Json),
    c(Mssql, "xml", "XML", "'<a>1</a>'", NeverJson),
    c(
        Mssql,
        "geography",
        "GEOGRAPHY",
        "geography::STGeomFromText('POINT(1 2)', 4326)",
        NeverJson,
    ),
    c(
        Mssql,
        "geometry",
        "GEOMETRY",
        "geometry::STGeomFromText('POINT(1 2)', 0)",
        NeverJson,
    ),
    c(
        Mssql,
        "hierarchyid",
        "HIERARCHYID",
        "hierarchyid::Parse('/1/')",
        NeverJson,
    ),
    c(
        Mssql,
        "sql_variant int",
        "SQL_VARIANT",
        "CAST(5 AS SQL_VARIANT)",
        NeverJson,
    ),
    c(
        Mssql,
        "sql_variant nvarchar",
        "SQL_VARIANT",
        "CAST(N'{\"a\":1}' AS SQL_VARIANT)",
        NeverJson,
    ),
    c(
        Mssql,
        "sql_variant date",
        "SQL_VARIANT",
        "CAST('1999-01-02' AS DATE)",
        NeverJson,
    ),
    c(Mssql, "text", "TEXT", "'{\"a\":1}'", Json),
    c(Mssql, "ntext", "NTEXT", "N'{\"a\":1}'", Json),
    c(Mssql, "nvarchar", "NVARCHAR(64)", "N'{\"a\":1}'", Json),
    c(Mssql, "image", "IMAGE", "0x01020304", Refused),
    c(Mssql, "smallmoney", "SMALLMONEY", "1.5", Refused),
    c(
        Mssql,
        "datetimeoffset",
        "DATETIMEOFFSET",
        "'1999-01-02 03:04:05 +00:00'",
        NeverJson,
    ),
    c(
        Mssql,
        "datetime",
        "DATETIME",
        "'1999-01-02 03:04:05'",
        NeverJson,
    ),
    c(Mssql, "bigint", "BIGINT", "7", Refused),
    c(Mssql, "tinyint", "TINYINT", "7", Refused),
    c(Mssql, "float", "FLOAT", "1.5", Refused),
    c(Mssql, "decimal", "DECIMAL(10,2)", "12.50", Refused),
    c(Mssql, "binary", "BINARY(4)", "0x01020304", Refused),
    c(Oracle, "date", "DATE", "DATE '1999-01-02'", NeverJson),
    c(
        Oracle,
        "timestamp",
        "TIMESTAMP",
        "TIMESTAMP '1999-01-02 03:04:05'",
        NeverJson,
    ),
    c(
        Oracle,
        "timestamptz",
        "TIMESTAMP WITH TIME ZONE",
        "TIMESTAMP '1999-01-02 03:04:05 +00:00'",
        NeverJson,
    ),
    c(
        Oracle,
        "timestampltz",
        "TIMESTAMP WITH LOCAL TIME ZONE",
        "TIMESTAMP '1999-01-02 03:04:05 +00:00'",
        NeverJson,
    ),
    c(
        Oracle,
        "interval",
        "INTERVAL DAY TO SECOND",
        "INTERVAL '1 02:03:04' DAY TO SECOND",
        NeverJson,
    ),
    c(
        Oracle,
        "xmltype",
        "XMLTYPE",
        "XMLTYPE('<a>1</a>')",
        NeverJsonThenTextDelivers("<a>1</a>"),
    ),
    c(Oracle, "number", "NUMBER(10,2)", "12.5", Json),
    c(Oracle, "integer", "NUMBER(10)", "7", Json),
    c(Oracle, "binary_double", "BINARY_DOUBLE", "1.5", Json),
    c(Oracle, "raw", "RAW(8)", "HEXTORAW('0102')", NeverJson),
    c(
        Oracle,
        "blob",
        "BLOB",
        "TO_BLOB(HEXTORAW('0102'))",
        NeverJson,
    ),
    c(Oracle, "clob json", "CLOB", "'{\"a\":1}'", Json),
    c(Oracle, "varchar2 json", "VARCHAR2(64)", "'{\"a\":1}'", Json),
];

struct PgType(String);

impl Drop for PgType {
    fn drop(&mut self) {
        let _ = pg_connect().batch_execute(&format!("DROP TYPE IF EXISTS {} CASCADE", self.0));
    }
}

impl Eng {
    fn col(self) -> &'static str {
        if self == Eng::Oracle { "V" } else { "v" }
    }

    fn rig(self, table: &str) -> Rig {
        match self {
            Eng::Mysql => Rig::mysql_batch(table),
            Eng::Postgres => Rig::pg_batch(table),
            Eng::Mssql => Rig::mssql_batch(table),
            Eng::Oracle => Rig::oracle_batch(table),
        }
    }

    fn table(self, ty: &str, value: &str) -> Result<(String, Box<dyn std::any::Any>), String> {
        #[cfg(feature = "oracle")]
        if let Eng::Oracle = self {
            let t = OracleTable::create("jon_or", &format!("id INTEGER PRIMARY KEY, v {ty}"));
            ora_exec(&format!(
                "INSERT INTO {} (id, v) VALUES (1, {value})",
                t.name()
            ));
            ora_exec(&format!(
                "INSERT INTO {} (id, v) VALUES (2, NULL)",
                t.name()
            ));
            return Ok((t.name().to_string(), Box::new(t)));
        }
        let table = unique_name("jon_x");
        let pair = format!("{table}_t");
        let (ty, value) = (ty.replace("{T}", &pair), value.replace("{T}", &pair));
        let ddl = format!("CREATE TABLE {table} (id INT PRIMARY KEY, v {ty} NULL)");
        let dml = format!("INSERT INTO {table} (id, v) VALUES (1, {value}), (2, NULL)");
        let guard: Box<dyn std::any::Any> = match self {
            Eng::Mysql => {
                use mysql::prelude::Queryable;
                let mut c = mysql_connect();
                c.query_drop(ddl).map_err(|e| e.to_string())?;
                let g = MysqlTable::adopt(table.clone());
                c.query_drop(dml).map_err(|e| e.to_string())?;
                Box::new(g)
            }
            Eng::Postgres => {
                let mut c = pg_connect();
                let mut kept = Vec::new();
                if ty.contains(&pair) {
                    c.batch_execute(&format!("CREATE TYPE {pair} AS (a INT, b TEXT)"))
                        .map_err(|e| e.to_string())?;
                    kept.push(PgType(pair.clone()));
                }
                c.batch_execute(&ddl).map_err(|e| e.to_string())?;
                let g = PgTable::adopt(table.clone());
                c.batch_execute(&dml).map_err(|e| e.to_string())?;
                Box::new((g, kept))
            }
            Eng::Mssql | Eng::Oracle => {
                mssql_exec_once(&ddl)?;
                let g = MssqlTable::adopt(table.clone());
                mssql_exec_once(&dml)?;
                Box::new(g)
            }
        };
        Ok((table, guard))
    }
}

fn said_code(out: &std::process::Output) -> String {
    let stderr = String::from_utf8_lossy(&out.stderr);
    let code = stderr
        .lines()
        .find_map(|l| l.strip_prefix("Error: ["))
        .and_then(|rest| rest.split_once(']'))
        .map(|(code, _)| code)
        .filter(|c| {
            c.starts_with("RIVET_")
                && c.chars()
                    .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
        })
        .unwrap_or("uncoded");
    format!("{code} (exit {})", out.status.code().unwrap_or(-1))
}

/// What `check` and `run` of `case` declared `json` did, graded by parsing the delivered text, with the text `check` said.
pub(crate) fn outcome(case: &Case) -> (String, String) {
    let eng = case.eng;
    let (table, _guard) = match eng.table(case.ty, case.lit) {
        Ok(t) => t,
        Err(e) => {
            return (
                format!("SETUP {}", e.lines().next().unwrap_or("")),
                String::new(),
            );
        }
    };
    let base = eng.rig(&table);
    let base = if case.label == "record" {
        base.query(&format!(
            "SELECT id, CASE WHEN id = 1 THEN ROW(1, 'x') END AS v FROM {table}"
        ))
    } else {
        base
    };
    let rig = readback_only(base).export_line(&format!("columns: {{{}: json}}", eng.col()));
    let checked = rig.cli(&["check"]);
    let said = String::from_utf8_lossy(&checked.stderr).replace('\n', " ");
    let ran = rig.run();
    let line = delivered_line(eng, &rig, &checked, &ran);
    (line, said)
}

fn delivered_line(
    eng: Eng,
    rig: &Rig,
    checked: &std::process::Output,
    out: &std::process::Output,
) -> String {
    let check = if checked.status.success() {
        "check ok".to_string()
    } else {
        format!("check refused {}", said_code(checked))
    };
    let parts = files_with_extension(&rig.out_dir(), "parquet").len();
    if !out.status.success() {
        let left = if parts > 0 { " parts left" } else { "" };
        return format!("{check}; run refused {}{left}", said_code(out));
    }
    let got = dir_parquet_display(&rig.out_dir(), eng.col());
    let held: Vec<&String> = got.iter().flatten().collect();
    if got.len() != 2 || held.len() != 1 {
        return format!("{check}; WRONG {got:?}");
    }
    let verdict = if serde_json::from_str::<serde_json::Value>(held[0]).is_ok() {
        "delivered JSON".to_string()
    } else {
        format!("DELIVERED non-JSON {:?}", held[0])
    };
    let ty = parquet_column_type(&rig.out_dir(), eng.col());
    format!("{check}; run exit 0 {verdict} as {ty:?}")
}

const WIRE_REFUSED: &str = "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1)";
const REFUSED: &str = "check refused RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1); run refused RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1)";
const DELIVERED: &str = "check ok; run exit 0 delivered JSON as Utf8";

const VALUE_REFUSED: &str = "check ok; run refused RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5)";

/// Every pair of `eng` against its expectation: the lines that differ from it.
pub(crate) fn matrix(eng: Eng) -> Vec<String> {
    let mut bad = Vec::new();
    for case in CASES.iter().filter(|c| c.eng == eng) {
        let (line, said) = outcome(case);
        eprintln!("MATRIX {eng:?} | {} | {line}", case.label);
        let remedy = format!(
            "declare `{}: text` to deliver the column as text",
            eng.col()
        );
        let want = match case.expect {
            Json => DELIVERED.to_string(),
            ValueRefused => VALUE_REFUSED.to_string(),
            NeverJson | NeverJsonThenTextDelivers(_) | Refused | RefusedByType => {
                REFUSED.to_string()
            }
        };
        let remedy_ok = match case.expect {
            NeverJson | NeverJsonThenTextDelivers(_) => {
                said.contains(&remedy) && said.contains("its text is never JSON")
            }
            Refused | RefusedByType => !said.contains(&remedy),
            Json | ValueRefused => true,
        };
        let undelivered = match case.expect {
            NeverJsonThenTextDelivers(doc) => the_text_remedy_delivers(case, doc).err(),
            NeverJson | Refused | RefusedByType | Json | ValueRefused => None,
        };
        if line != want || !remedy_ok || undelivered.is_some() {
            bad.push(format!(
                "{} | {:?}: {line} | check said: {said} | {undelivered:?}",
                case.label, case.expect
            ));
        }
    }
    bad
}

/// `check --type-report` and the run refuse the json declaration of `rig` by code, the run's own text names the cause and the remedy, and no part is left.
fn the_json_declaration_is_refused_on_every_spelling(rig: &Rig, eng: Eng) -> Vec<String> {
    let name = rig.export_name().to_string();
    let mut bad = Vec::new();
    let reported = rig.cli(&["check", "--export", &name, "--type-report"]);
    let ran = rig.run_args(&["--export", &name]);
    for (spelling, out) in [("check --type-report", &reported), ("run", &ran)] {
        if said_code(out) != WIRE_REFUSED {
            bad.push(format!("{spelling} ended {}", said_code(out)));
        }
    }
    let said = String::from_utf8_lossy(&ran.stderr).replace('\n', " ");
    let remedy = format!(
        "declare `{}: text` to deliver the column as text",
        eng.col()
    );
    for want in ["its text is never JSON", remedy.as_str()] {
        if !said.contains(want) {
            bad.push(format!("the run's stderr lacks {want:?}: {said}"));
        }
    }
    if !files_with_extension(&rig.out_dir(), "parquet").is_empty() {
        bad.push("the refused run left a part".to_string());
    }
    bad
}

/// `case` declared `json` is refused on every spelling, and declared `text` it delivers the document `doc` once, beside the source's NULL row.
fn the_text_remedy_delivers(case: &Case, doc: &str) -> Result<(), String> {
    let eng = case.eng;
    let (table, _guard) = eng.table(case.ty, case.lit)?;
    let declared = |ty: &str| {
        readback_only(eng.rig(&table)).export_line(&format!("columns: {{{}: {ty}}}", eng.col()))
    };
    let mut bad = the_json_declaration_is_refused_on_every_spelling(&declared("json"), eng);
    let rig = declared("text");
    let ran = rig.run();
    if ran.status.success() {
        let got = dir_parquet_display(&rig.out_dir(), eng.col());
        let held: Vec<&String> = got.iter().flatten().collect();
        if got.len() != 2 || held.len() != 1 || !held[0].contains(doc) {
            bad.push(format!(
                "the text remedy delivered {got:?}, not one {doc} and one NULL"
            ));
        }
    } else {
        bad.push(format!("the text remedy was refused {}", said_code(&ran)));
    }
    if bad.is_empty() {
        Ok(())
    } else {
        Err(bad.join(" | "))
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_postgres() {
    let _pg = needs::<need::Postgres>();
    assert_eq!(matrix(Eng::Postgres), Vec::<String>::new());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_mysql() {
    let _mysql = needs::<need::Mysql>();
    assert_eq!(matrix(Eng::Mysql), Vec::<String>::new());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_mssql() {
    let _mssql = needs::<need::Mssql>();
    assert_eq!(matrix(Eng::Mssql), Vec::<String>::new());
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_oracle() {
    let _oracle = needs::<need::Oracle>();
    assert_eq!(matrix(Eng::Oracle), Vec::<String>::new());
}

struct CdcMysqlTable(String);

impl Drop for CdcMysqlTable {
    fn drop(&mut self) {
        use mysql::prelude::Queryable;
        if let Ok(pool) = mysql::Pool::new(mysql_cdc_url())
            && let Ok(mut c) = pool.get_conn()
        {
            let _ = c.query_drop(format!("DROP TABLE IF EXISTS {}", self.0));
        }
    }
}

/// What a stream export of `case` declared `json` did on the CDC stand: `check`, then the stream run over the inserted rows.
fn stream_outcome(case: &Case) -> (String, String) {
    use mysql::prelude::Queryable;
    let table = unique_name("jon_cdc");
    let ddl = format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, v {} NULL)",
        case.ty
    );
    let dml = format!(
        "INSERT INTO {table} (id, v) VALUES (1, {}), (2, NULL)",
        case.lit
    );
    let over = format!("columns: {{{}: json}}", case.eng.col());
    match case.eng {
        Eng::Postgres => {
            let slot = unique_name("jon_slot");
            let mut pg = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
                .expect("connect the cdc stand");
            pg.batch_execute(&ddl).expect("create");
            let _table = PgTable::adopt_on(postgres_cdc_url(), table.clone());
            let _slot = Slot::new(slot.clone());
            let mut rig = readback_only(Rig::pg_cdc(&table, &slot));
            rig.run_ok();
            pg.batch_execute(&dml).expect("insert");
            rig.amend_export_lines(&["columns:", &format!("  {}: \"json\"", case.eng.col())]);
            stream_line(case.eng, &rig)
        }
        Eng::Mysql | Eng::Mssql | Eng::Oracle => {
            let mut c = mysql::Pool::new(mysql_cdc_url())
                .unwrap()
                .get_conn()
                .unwrap();
            c.query_drop(ddl).expect("create");
            let _table = CdcMysqlTable(table.clone());
            let rig = readback_only(Rig::mysql_cdc(&table)).export_line(&over);
            rig.pin_binlog_here();
            c.query_drop(dml).expect("insert");
            stream_line(case.eng, &rig)
        }
    }
}

fn stream_line(eng: Eng, rig: &Rig) -> (String, String) {
    let checked = rig.cli(&["check"]);
    let said = String::from_utf8_lossy(&checked.stderr).replace('\n', " ");
    let ran = rig.run();
    (delivered_line(eng, rig, &checked, &ran), said)
}

/// Every pair of `eng` the stream grades like the batch does, against its expectation: the lines that differ from it.
fn stream_matrix(eng: Eng) -> Vec<String> {
    let mut bad = Vec::new();
    for case in CASES
        .iter()
        .filter(|c| c.eng == eng && !c.ty.contains("{T}") && c.label != "record")
    {
        let (line, said) = stream_outcome(case);
        eprintln!("STREAM {eng:?} | {} | {line}", case.label);
        let (want, remedy_ok) = match case.expect {
            Json => (DELIVERED.to_string(), true),
            ValueRefused => (VALUE_REFUSED.to_string(), true),
            RefusedByType => (REFUSED.to_string(), !said.contains("never JSON")),
            NeverJson | NeverJsonThenTextDelivers(_) => {
                (REFUSED.to_string(), said.contains("its text is never JSON"))
            }
            Refused if eng == Eng::Mysql => (
                REFUSED.to_string(),
                !said.contains(&format!("declare `{}: text`", eng.col())),
            ),
            Refused => continue,
        };
        if line != want || !remedy_ok {
            bad.push(format!("{} | {line} | check said: {said}", case.label));
        }
    }
    bad
}

#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_by_the_stream_postgres() {
    let _stand = needs::<(need::Postgres, need::PostgresCdc)>();
    assert_eq!(stream_matrix(Eng::Postgres), Vec::<String>::new());
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_by_the_stream_mysql() {
    let _stand = needs::<(need::Mysql, need::MysqlCdc)>();
    assert_eq!(stream_matrix(Eng::Mysql), Vec::<String>::new());
}

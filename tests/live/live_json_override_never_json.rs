//! A column declared `json` over a source type whose text is never JSON is refused at `check` and `run` by code before any write, on every engine, and a type that can hold JSON is delivered as before.

use crate::common::need::{self, needs};
use crate::common::*;
use crate::live_int_to_float_override::readback_only;

#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(feature = "oracle"), allow(dead_code))]
enum Expect {
    NeverJson,
    NeverJsonThenTextDelivers(&'static str),
    Refused,
    RefusedByType,
    Json,
    ValueRefused,
}

struct Case {
    label: &'static str,
    ty: &'static str,
    lit: &'static str,
    expect: Expect,
}

const fn c(label: &'static str, ty: &'static str, lit: &'static str, expect: Expect) -> Case {
    Case {
        label,
        ty,
        lit,
        expect,
    }
}

use Expect::*;

const POSTGRES: &[Case] = &[
    c(
        "uuid",
        "UUID",
        "'550e8400-e29b-41d4-a716-446655440000'",
        NeverJson,
    ),
    c("interval", "INTERVAL", "'1 day'", NeverJson),
    c("date", "DATE", "'1999-01-02'", NeverJson),
    c("timestamp", "TIMESTAMP", "'1999-01-02 03:04:05'", NeverJson),
    c(
        "timestamptz",
        "TIMESTAMPTZ",
        "'1999-01-02 03:04:05+00'",
        NeverJson,
    ),
    c("time", "TIME", "'03:04:05'", NeverJson),
    c("inet", "INET", "'10.0.0.1'", NeverJson),
    c("cidr", "CIDR", "'10.0.0.0/8'", NeverJson),
    c("macaddr", "MACADDR", "'08:00:2b:01:02:03'", NeverJson),
    c(
        "macaddr8",
        "MACADDR8",
        "'08:00:2b:01:02:03:04:05'",
        NeverJson,
    ),
    c("timetz", "TIMETZ", "'03:04:05+00'", NeverJson),
    c("point", "POINT", "'(1,2)'", NeverJson),
    c("line", "LINE", "'{1,2,3}'", NeverJson),
    c("lseg", "LSEG", "'[(1,2),(3,4)]'", NeverJson),
    c("box", "BOX", "'(3,4),(1,2)'", NeverJson),
    c("path", "PATH", "'[(1,2),(3,4)]'", NeverJson),
    c("polygon", "POLYGON", "'((1,2),(3,4),(5,0))'", NeverJson),
    c("circle", "CIRCLE", "'<(1,2),3>'", NeverJson),
    c("int4range", "INT4RANGE", "'[1,5)'", NeverJson),
    c("int8range", "INT8RANGE", "'[1,5)'", NeverJson),
    c(
        "daterange",
        "DATERANGE",
        "'[1999-01-02,1999-02-03)'",
        NeverJson,
    ),
    c("tsvector", "TSVECTOR", "'a b'", NeverJson),
    c("tsquery", "TSQUERY", "'a & b'", NeverJson),
    c("pg_lsn", "PG_LSN", "'0/16B3748'", NeverJson),
    c("tid", "TID", "'(0,1)'", NeverJson),
    c("money", "MONEY", "'1.50'", NeverJson),
    c("jsonpath", "JSONPATH", "'1'::jsonpath", NeverJson),
    c("aclitem", "ACLITEM", "'rivet=r/rivet'::aclitem", NeverJson),
    c(
        "pg_node_tree",
        "PG_NODE_TREE",
        "(SELECT ev_action FROM pg_rewrite LIMIT 1)",
        NeverJson,
    ),
    c("composite", "{T}", "ROW(1, 'x')::{T}", NeverJson),
    c("record", "INT", "1", NeverJson),
    c(
        "txid_snapshot",
        "TXID_SNAPSHOT",
        "txid_current_snapshot()",
        NeverJson,
    ),
    c(
        "pg_snapshot",
        "PG_SNAPSHOT",
        "pg_current_snapshot()",
        NeverJson,
    ),
    c("numrange", "NUMRANGE", "'[1,5]'", NeverJson),
    c(
        "tstzrange",
        "TSTZRANGE",
        "'[2024-01-01,2024-02-01]'",
        NeverJson,
    ),
    c("nummultirange", "NUMMULTIRANGE", "'{}'", NeverJson),
    c("bit", "BIT(3)", "B'101'", NeverJson),
    c("varbit", "VARBIT(8)", "B'0'", NeverJson),
    c("regclass", "REGCLASS", "'16777215'", NeverJson),
    c("money[]", "MONEY[]", "'{}'", NeverJson),
    c("int[]", "INT[]", "'{}'", NeverJson),
    c("xid", "XID", "'7'", Json),
    c("numeric bare", "NUMERIC", "12.50", Json),
    c("int4", "INT", "7", Refused),
    c("bool", "BOOLEAN", "true", Refused),
    c("bytea", "BYTEA", "'\\x0102'", RefusedByType),
    c("xml", "XML", "'<a>1</a>'", NeverJson),
    c("numeric", "NUMERIC(10,2)", "12.50", Json),
    c("text json", "TEXT", "'{\"a\":1}'", Json),
];

const MYSQL: &[Case] = &[
    c("date", "DATE", "'1999-01-02'", NeverJson),
    c("datetime", "DATETIME", "'1999-01-02 03:04:05'", NeverJson),
    c(
        "timestamp",
        "TIMESTAMP NULL",
        "'1999-01-02 03:04:05'",
        NeverJson,
    ),
    c("time", "TIME", "'03:04:05'", Refused),
    c("enum", "ENUM('a','b')", "'a'", ValueRefused),
    c("set", "SET('a','b')", "'a,b'", ValueRefused),
    c("char", "CHAR(8)", "'abc'", ValueRefused),
    c("char json", "CHAR(8)", "'[1]'", Json),
    c("year", "YEAR", "1999", Json),
    c("bit1", "BIT(1)", "b'1'", NeverJson),
    c("bit8", "BIT(8)", "b'00000101'", NeverJson),
    c("bit64", "BIT(64)", "b'101'", NeverJson),
    c("binary", "BINARY(4)", "X'01020304'", NeverJson),
    c("varbinary", "VARBINARY(8)", "X'01020304'", NeverJson),
    c("tinyblob", "TINYBLOB", "X'01020304'", NeverJson),
    c("blob", "BLOB", "X'7B2261223A317D'", NeverJson),
    c("mediumblob", "MEDIUMBLOB", "X'01020304'", NeverJson),
    c("longblob", "LONGBLOB", "X'01020304'", NeverJson),
    c("varchar json", "VARCHAR(64)", "'{\"a\":1}'", Json),
    c("text json", "TEXT", "'{\"a\":1}'", Json),
    c("longtext json", "LONGTEXT", "'{\"a\":1}'", Json),
    c("json", "JSON", "'{\"a\":1}'", Json),
    c("tinyint1", "TINYINT(1)", "1", Json),
    c("int", "INT", "7", Json),
    c("decimal", "DECIMAL(10,2)", "12.50", Json),
    c("double", "DOUBLE", "1.5", Json),
];

const MSSQL: &[Case] = &[
    c(
        "uniqueidentifier",
        "UNIQUEIDENTIFIER",
        "'550e8400-e29b-41d4-a716-446655440000'",
        Refused,
    ),
    c("datetime2", "DATETIME2", "'1999-01-02 03:04:05'", NeverJson),
    c("date", "DATE", "'1999-01-02'", Refused),
    c("time", "TIME", "'03:04:05'", Refused),
    c("varbinary", "VARBINARY(8)", "0x01020304", Refused),
    c("numeric", "NUMERIC(10,2)", "12.50", Refused),
    c("bit", "BIT", "1", Refused),
    c("money", "MONEY", "12.5", Refused),
    c("int", "INT", "7", Refused),
    c("varchar json", "VARCHAR(64)", "'{\"a\":1}'", Json),
    c("xml", "XML", "'<a>1</a>'", NeverJson),
    c(
        "geography",
        "GEOGRAPHY",
        "geography::STGeomFromText('POINT(1 2)', 4326)",
        NeverJson,
    ),
    c(
        "geometry",
        "GEOMETRY",
        "geometry::STGeomFromText('POINT(1 2)', 0)",
        NeverJson,
    ),
    c(
        "hierarchyid",
        "HIERARCHYID",
        "hierarchyid::Parse('/1/')",
        NeverJson,
    ),
    c(
        "sql_variant int",
        "SQL_VARIANT",
        "CAST(5 AS SQL_VARIANT)",
        NeverJson,
    ),
    c(
        "sql_variant nvarchar",
        "SQL_VARIANT",
        "CAST(N'{\"a\":1}' AS SQL_VARIANT)",
        NeverJson,
    ),
    c(
        "sql_variant date",
        "SQL_VARIANT",
        "CAST('1999-01-02' AS DATE)",
        NeverJson,
    ),
    c("text", "TEXT", "'{\"a\":1}'", Json),
    c("ntext", "NTEXT", "N'{\"a\":1}'", Json),
    c("nvarchar", "NVARCHAR(64)", "N'{\"a\":1}'", Json),
    c("image", "IMAGE", "0x01020304", Refused),
    c("smallmoney", "SMALLMONEY", "1.5", Refused),
    c(
        "datetimeoffset",
        "DATETIMEOFFSET",
        "'1999-01-02 03:04:05 +00:00'",
        NeverJson,
    ),
    c("datetime", "DATETIME", "'1999-01-02 03:04:05'", NeverJson),
    c("bigint", "BIGINT", "7", Refused),
    c("tinyint", "TINYINT", "7", Refused),
    c("float", "FLOAT", "1.5", Refused),
    c("decimal", "DECIMAL(10,2)", "12.50", Refused),
    c("binary", "BINARY(4)", "0x01020304", Refused),
];

#[cfg(feature = "oracle")]
const ORACLE: &[Case] = &[
    c("date", "DATE", "DATE '1999-01-02'", NeverJson),
    c(
        "timestamp",
        "TIMESTAMP",
        "TIMESTAMP '1999-01-02 03:04:05'",
        NeverJson,
    ),
    c(
        "timestamptz",
        "TIMESTAMP WITH TIME ZONE",
        "TIMESTAMP '1999-01-02 03:04:05 +00:00'",
        NeverJson,
    ),
    c(
        "timestampltz",
        "TIMESTAMP WITH LOCAL TIME ZONE",
        "TIMESTAMP '1999-01-02 03:04:05 +00:00'",
        NeverJson,
    ),
    c(
        "interval",
        "INTERVAL DAY TO SECOND",
        "INTERVAL '1 02:03:04' DAY TO SECOND",
        NeverJson,
    ),
    c(
        "xmltype",
        "XMLTYPE",
        "XMLTYPE('<a>1</a>')",
        NeverJsonThenTextDelivers("<a>1</a>"),
    ),
    c("number", "NUMBER(10,2)", "12.5", Json),
    c("integer", "NUMBER(10)", "7", Json),
    c("binary_double", "BINARY_DOUBLE", "1.5", Json),
    c("raw", "RAW(8)", "HEXTORAW('0102')", NeverJson),
    c("blob", "BLOB", "TO_BLOB(HEXTORAW('0102'))", NeverJson),
    c("clob json", "CLOB", "'{\"a\":1}'", Json),
    c("varchar2 json", "VARCHAR2(64)", "'{\"a\":1}'", Json),
];

/// The pairs graded on `e`.
fn cases(e: SqlEngine) -> &'static [Case] {
    match e {
        SqlEngine::Pg => POSTGRES,
        SqlEngine::Mysql => MYSQL,
        SqlEngine::Mssql => MSSQL,
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => ORACLE,
    }
}

struct PgType(String);

impl Drop for PgType {
    fn drop(&mut self) {
        let _ = pg_connect().batch_execute(&format!("DROP TYPE IF EXISTS {} CASCADE", self.0));
    }
}

/// The delivered name of the column every table here declares as a bare `v`.
fn column(e: SqlEngine) -> &'static str {
    if e.folds_upper() { "V" } else { "v" }
}

/// A fresh table of `case` holding its value in row 1 and NULL in row 2, with its guards.
fn table_of(e: SqlEngine, case: &Case) -> (String, impl Sized) {
    let pair = unique_name("jon_t");
    let named_type = case.ty.contains("{T}").then(|| {
        e.exec(&format!("CREATE TYPE {pair} AS (a INT, b TEXT)"));
        PgType(pair.clone())
    });
    let (ty, value) = (
        case.ty.replace("{T}", &pair),
        case.lit.replace("{T}", &pair),
    );
    let (table, guard) = e.create("jon_x", &format!("id INT PRIMARY KEY, v {ty} NULL"));
    e.exec(&format!("INSERT INTO {table} (id, v) VALUES (1, {value})"));
    e.exec(&format!("INSERT INTO {table} (id, v) VALUES (2, NULL)"));
    (table, (guard, named_type))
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
fn outcome(eng: SqlEngine, case: &Case) -> (String, String) {
    let (table, _guards) = table_of(eng, case);
    let base = eng.rig(&table);
    let base = if case.label == "record" {
        base.query(&format!(
            "SELECT id, CASE WHEN id = 1 THEN ROW(1, 'x') END AS v FROM {table}"
        ))
    } else {
        base
    };
    let rig = readback_only(base).export_line(&format!("columns: {{{}: json}}", column(eng)));
    let checked = rig.cli(&["check"]);
    let said = String::from_utf8_lossy(&checked.stderr).replace('\n', " ");
    let ran = rig.run();
    let line = delivered_line(eng, &rig, &checked, &ran);
    (line, said)
}

fn delivered_line(
    eng: SqlEngine,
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
    let got = dir_parquet_display(&rig.out_dir(), column(eng));
    let held: Vec<&String> = got.iter().flatten().collect();
    if got.len() != 2 || held.len() != 1 {
        return format!("{check}; WRONG {got:?}");
    }
    let verdict = if serde_json::from_str::<serde_json::Value>(held[0]).is_ok() {
        "delivered JSON".to_string()
    } else {
        format!("DELIVERED non-JSON {:?}", held[0])
    };
    let ty = parquet_column_type(&rig.out_dir(), column(eng));
    format!("{check}; run exit 0 {verdict} as {ty:?}")
}

const WIRE_REFUSED: &str = "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1)";
const REFUSED: &str = "check refused RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1); run refused RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH (exit 1)";
const DELIVERED: &str = "check ok; run exit 0 delivered JSON as Utf8";

const VALUE_REFUSED: &str = "check ok; run refused RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5)";

/// Every pair of `eng` against its expectation: the lines that differ from it.
fn matrix(eng: SqlEngine) -> Vec<String> {
    let mut bad = Vec::new();
    for case in cases(eng) {
        let (line, said) = outcome(eng, case);
        eprintln!("MATRIX {eng:?} | {} | {line}", case.label);
        let remedy = format!(
            "declare `{}: text` to deliver the column as text",
            column(eng)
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
            NeverJsonThenTextDelivers(doc) => the_text_remedy_delivers(eng, case, doc).err(),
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
fn the_json_declaration_is_refused_on_every_spelling(rig: &Rig, eng: SqlEngine) -> Vec<String> {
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
        column(eng)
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
fn the_text_remedy_delivers(eng: SqlEngine, case: &Case, doc: &str) -> Result<(), String> {
    let (table, _guards) = table_of(eng, case);
    let declared = |ty: &str| {
        readback_only(eng.rig(&table)).export_line(&format!("columns: {{{}: {ty}}}", column(eng)))
    };
    let mut bad = the_json_declaration_is_refused_on_every_spelling(&declared("json"), eng);
    let rig = declared("text");
    let ran = rig.run();
    if ran.status.success() {
        let got = dir_parquet_display(&rig.out_dir(), column(eng));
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
    assert_eq!(matrix(SqlEngine::Pg), Vec::<String>::new());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_mysql() {
    let _mysql = needs::<need::Mysql>();
    assert_eq!(matrix(SqlEngine::Mysql), Vec::<String>::new());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_mssql() {
    let _mssql = needs::<need::Mssql>();
    assert_eq!(matrix(SqlEngine::Mssql), Vec::<String>::new());
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_and_the_rest_is_delivered_oracle() {
    let _oracle = needs::<need::Oracle>();
    assert_eq!(matrix(SqlEngine::Oracle), Vec::<String>::new());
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

/// What one stream export did: its line and the text `check` said.
type StreamRun = fn(&str, &str, &str) -> (String, String);

/// The stream run of PostgreSQL over `table`, made by `ddl` and filled by `dml` after the slot stands.
fn pg_stream(table: &str, ddl: &str, dml: &str) -> (String, String) {
    let slot = unique_name("jon_slot");
    let mut pg = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls)
        .expect("connect the cdc stand");
    pg.batch_execute(ddl).expect("create");
    let _table = PgTable::adopt_on(postgres_cdc_url(), table.to_string());
    let _slot = Slot::new(slot.clone());
    let mut rig = readback_only(Rig::pg_cdc(table, &slot));
    rig.run_ok();
    pg.batch_execute(dml).expect("insert");
    rig.amend_export_lines(&["columns:", "  v: \"json\""]);
    stream_line(SqlEngine::Pg, &rig)
}

/// The stream run of MySQL over `table`, made by `ddl` and filled by `dml` after the binlog position is pinned.
fn mysql_stream(table: &str, ddl: &str, dml: &str) -> (String, String) {
    use mysql::prelude::Queryable;
    let mut c = mysql::Pool::new(mysql_cdc_url())
        .unwrap()
        .get_conn()
        .unwrap();
    c.query_drop(ddl).expect("create");
    let _table = CdcMysqlTable(table.to_string());
    let rig = readback_only(Rig::mysql_cdc(table)).export_line("columns: {v: json}");
    rig.pin_binlog_here();
    c.query_drop(dml).expect("insert");
    stream_line(SqlEngine::Mysql, &rig)
}

/// What a stream export of `case` declared `json` did on the CDC stand: `check`, then the stream run over the inserted rows.
fn stream_outcome(run: StreamRun, case: &Case) -> (String, String) {
    let table = unique_name("jon_cdc");
    let ddl = format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, v {} NULL)",
        case.ty
    );
    let dml = format!(
        "INSERT INTO {table} (id, v) VALUES (1, {}), (2, NULL)",
        case.lit
    );
    run(&table, &ddl, &dml)
}

fn stream_line(eng: SqlEngine, rig: &Rig) -> (String, String) {
    let checked = rig.cli(&["check"]);
    let said = String::from_utf8_lossy(&checked.stderr).replace('\n', " ");
    let ran = rig.run();
    (delivered_line(eng, rig, &checked, &ran), said)
}

/// Every pair of `eng` the stream grades like the batch does, against its expectation: the lines that differ from it.
fn stream_matrix(eng: SqlEngine, run: StreamRun) -> Vec<String> {
    let mut bad = Vec::new();
    for case in cases(eng)
        .iter()
        .filter(|c| !c.ty.contains("{T}") && c.label != "record")
    {
        let (line, said) = stream_outcome(run, case);
        eprintln!("STREAM {eng:?} | {} | {line}", case.label);
        let (want, remedy_ok) = match case.expect {
            Json => (DELIVERED.to_string(), true),
            ValueRefused => (VALUE_REFUSED.to_string(), true),
            RefusedByType => (REFUSED.to_string(), !said.contains("never JSON")),
            NeverJson | NeverJsonThenTextDelivers(_) => {
                (REFUSED.to_string(), said.contains("its text is never JSON"))
            }
            Refused if matches!(eng, SqlEngine::Mysql) => (
                REFUSED.to_string(),
                !said.contains(&format!("declare `{}: text`", column(eng))),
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
    assert_eq!(
        stream_matrix(SqlEngine::Pg, pg_stream),
        Vec::<String>::new()
    );
}

#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn a_json_override_over_a_type_that_is_never_json_is_refused_by_the_stream_mysql() {
    let _stand = needs::<(need::Mysql, need::MysqlCdc)>();
    assert_eq!(
        stream_matrix(SqlEngine::Mysql, mysql_stream),
        Vec::<String>::new()
    );
}

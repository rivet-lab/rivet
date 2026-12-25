//! A source connection cut in the middle of a row on SQL Server and Oracle: the retry the type of the driver's error decides, through a forwarder that closes the socket.

use crate::common::need::{DuckDb, Mssql, Oracle, needs};
use crate::common::*;

/// Rows of the cut table.
const ROWS: i64 = 100;

/// Exports `query` over `rig` through a forwarder in front of `url` that closes the socket a few rows in, and requires a retry and every row once, its `pad` whole.
fn cut_in_a_row_is_retried(rig: Rig, url: &str, query: &str, pad: usize) {
    let (forward, through) = respelled_source(url);
    let (out, in_container) = duckdb_shared_workdir("cut_midrow");
    let rig = rig
        .source_url(&through)
        .query(query)
        .mode("full")
        .export_line("tuning: { max_retries: 3, retry_backoff_ms: 3000 }")
        .dest_path(out);
    let export = rig.export_name().to_string();
    let cut_after = u64::try_from(pad * 11 / 2).expect("a byte budget");
    assert_midrow_cut_retried_and_delivered_exactly_once(
        &rig,
        &export,
        &forward,
        cut_after,
        ROWS,
        pad,
        &in_container,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_export_retries_a_connection_cut_in_the_middle_of_a_row_and_delivers_exactly_once() {
    let _stand = needs::<(Mssql, DuckDb)>();
    let table = MssqlTable::adopt(unique_name("rivet_qa_cut"));
    mssql_exec(&format!(
        "CREATE TABLE {0} (id BIGINT PRIMARY KEY, pad VARCHAR(MAX) NOT NULL);\n\
         INSERT INTO {0} SELECT TOP {ROWS} ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), \
         REPLICATE(CAST('x' AS VARCHAR(MAX)), 60000) FROM sys.all_objects;",
        table.name()
    ));
    let query = format!("SELECT id, pad FROM {}", table.name());
    cut_in_a_row_is_retried(Rig::mssql_batch("ms_cut"), MSSQL_URL, &query, 60_000);
}

/// Each row's text differs, because the server sends a value equal to the row before only once.
#[test]
#[ignore = "live: requires docker compose stand"]
fn oracle_export_retries_a_connection_cut_in_the_middle_of_a_row_and_delivers_exactly_once() {
    let _stand = needs::<(Oracle, DuckDb)>();
    let table = OracleTable::create("ora_cut", "id NUMBER(18) PRIMARY KEY, pad VARCHAR2(4000)");
    let name = table.name();
    ora_exec(&format!(
        "INSERT INTO {name} SELECT LEVEL, RPAD(LEVEL, 4000, 'x') FROM dual CONNECT BY LEVEL <= {ROWS}"
    ));
    let query = format!("SELECT id AS \"id\", pad AS \"pad\" FROM {name}");
    cut_in_a_row_is_retried(Rig::oracle_batch("ora_cut"), ORACLE_URL, &query, 4_000);
}

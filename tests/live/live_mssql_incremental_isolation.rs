//! SQL Server incremental reads against a transaction that commits mid-scan.

use crate::common::need::*;
use crate::common::*;
use std::collections::BTreeSet;

/// A database of the caller's own with ALLOW_SNAPSHOT_ISOLATION on, dropped with the value.
fn snapshot_db() -> SecondDatabase {
    let db = SqlEngine::Mssql.scratch_database("rivet_si");
    let name = &db.name;
    mssql_exec(&format!(
        "ALTER DATABASE {name} SET ALLOW_SNAPSHOT_ISOLATION ON;"
    ));
    assert_eq!(
        mssql_query_i64(&format!(
            "SELECT CAST(snapshot_isolation_state AS INT) FROM sys.databases WHERE name = '{name}'"
        )),
        1,
        "fixture: {name} must have ALLOW_SNAPSHOT_ISOLATION ON"
    );
    db
}

/// T-SQL that loops until `cond` holds, or THROWs `what` after `secs` (needs `DECLARE @deadline DATETIME2`).
pub(crate) fn server_wait(cond: &str, secs: u32, what: &str) -> String {
    format!(
        "SET @deadline = DATEADD(SECOND, {secs}, SYSDATETIME());\n\
         WHILE NOT ({cond})\nBEGIN\n\
         IF SYSDATETIME() > @deadline THROW 50000, N'{} within {secs} s', 1;\n\
         WAITFOR DELAY '00:00:00.010';\nEND;\n",
        what.replace('\'', "''")
    )
}

/// T-SQL condition: a read naming `table` waits for a lock this session holds; a neighbour's wait on it does not count.
pub(crate) fn read_blocked_here(table: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t \
         WHERE r.blocking_session_id = @@SPID AND r.wait_type LIKE 'LCK%' AND CHARINDEX(N'{table}', t.text) > 0)"
    )
}

/// Poll (NOLOCK) until `sql` counts a row, panicking with the elapsed time after 60 s.
pub(crate) fn wait_visible(sql: &str, what: &str) {
    let t0 = std::time::Instant::now();
    while mssql_query_i64(sql) == 0 {
        assert!(
            t0.elapsed().as_secs() < 60,
            "fixture: {what} not visible after {:?}",
            t0.elapsed()
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Run 2 overlaps a transaction that inserts id 100, then updates id 1 to v2 once the server shows run 2's scan.
fn run_across_a_mid_scan_commit(db: &str) -> (Rig, MssqlTable, String) {
    let table = format!("{db}.dbo.{}", unique_name("inc_iso"));
    mssql_exec(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, version BIGINT NOT NULL, updated_at DATETIME2(6) NOT NULL);\n\
         INSERT INTO {table} VALUES (1,1,'2026-01-01'),(2,1,'2026-01-01');"
    ));
    let guard = MssqlTable::adopt(table.clone());
    let rig = Rig::mssql_batch("inc_iso")
        .source_url(&MSSQL_URL.replace("/rivet", &format!("/{db}")))
        .query(&format!("SELECT id, version, updated_at FROM {table}"))
        .mode("incremental")
        .export_line("cursor_column: updated_at")
        .duckdb_oracle()
        .no_oracle("a writer commits mid-run by design, and the query export names no key to fold versions by");
    rig.run_ok();

    // Run 2's scan text, split so this batch's own text never contains it.
    let scan = format!("N'{table}) AS _rivet WHERE [upd' + N'ated_at] >'");
    let started = "EXISTS (SELECT 1 FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t \
         WHERE r.session_id <> @@SPID AND CHARINDEX(@scan, t.text) > 0) \
         OR EXISTS (SELECT 1 FROM sys.dm_exec_query_stats q CROSS APPLY sys.dm_exec_sql_text(q.sql_handle) t \
         WHERE q.last_execution_time >= @t0 AND CHARINDEX(@scan, t.text) > 0)";
    let tx = format!(
        "SET XACT_ABORT ON; DECLARE @deadline DATETIME2; DECLARE @scan NVARCHAR(400) = {scan};\n\
         BEGIN TRAN; INSERT INTO {table} VALUES (100,1,'2026-01-02');\n\
         DECLARE @t0 DATETIME2 = DATEADD(SECOND, -1, SYSDATETIME());\n{}\
         UPDATE {table} SET version = 2, updated_at = '2026-01-02' WHERE id = 1;\nCOMMIT;",
        server_wait(
            started,
            60,
            "fixture: run 2's scan never reached the server"
        )
    );
    let writer = std::thread::spawn(move || mssql_exec_once(&tx));
    wait_visible(
        &format!("SELECT COUNT(*) FROM {table} WITH (NOLOCK) WHERE id = 100"),
        "the writer's uncommitted id 100",
    );
    let said = rig.run_ok_capture();
    if let Err(e) = writer.join().expect("writer thread") {
        panic!("the writer did not commit after run 2's scan started: {e}");
    }
    rig.run_ok();
    (rig, guard, said)
}

/// `id:version` pairs the source holds now.
fn source_state(table: &str) -> BTreeSet<String> {
    mssql_query_strings(&format!("SELECT CONCAT(id, ':', version) FROM {table}"))
        .into_iter()
        .collect()
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_incremental_never_skips_an_update_committed_mid_scan() {
    let (_mssql, _duckdb) = needs::<(Mssql, DuckDb)>();
    let db = snapshot_db();
    let (rig, guard, said) = run_across_a_mid_scan_commit(&db.name);
    let source = source_state(guard.name());
    assert_eq!(
        source,
        BTreeSet::from(["1:2".into(), "2:1".into(), "100:1".into()])
    );
    let exported = duckdb_declared_distinct_set(
        rig.duckdb_dir(),
        "CAST(id AS VARCHAR) || ':' || CAST(version AS VARCHAR)",
    );
    let missing: Vec<_> = source.difference(&exported).collect();
    assert!(
        missing.is_empty(),
        "the source's final rows {missing:?} never reached the declared parts {exported:?}"
    );
    assert!(
        !said.contains("READ_COMMITTED_SNAPSHOT"),
        "no locking warning on a snapshot database: {said}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_incremental_on_a_locking_database_warns_with_the_fix() {
    let _mssql = needs::<Mssql>();
    assert_eq!(
        mssql_query_i64(
            "SELECT CAST(snapshot_isolation_state AS INT) + CAST(is_read_committed_snapshot_on AS INT) \
             FROM sys.databases WHERE name = 'rivet'"
        ),
        0,
        "fixture: the shared rivet database must run locking READ COMMITTED"
    );
    let (rig, _guard, said) = run_across_a_mid_scan_commit("rivet");
    assert!(
        said.contains(
            "mssql: database 'rivet' has neither READ_COMMITTED_SNAPSHOT nor ALLOW_SNAPSHOT_ISOLATION on"
        ) && said.contains("`ALTER DATABASE [rivet] SET ALLOW_SNAPSHOT_ISOLATION ON`"),
        "{said}"
    );
    let idle = rig.run_ok_capture();
    assert_eq!(
        idle.matches("nor ALLOW_SNAPSHOT_ISOLATION on").count(),
        1,
        "a run that found nothing new warns once: {idle}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_lock_timeout_cuts_a_blocked_read_fast_and_the_retry_delivers_once_the_lock_clears() {
    let _mssql = needs::<Mssql>();
    let table = format!("rivet.dbo.{}", unique_name("lock_to"));
    mssql_exec(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL);\nINSERT INTO {table} VALUES (1,1);"
    ));
    let _guard = MssqlTable::adopt(table.clone());
    let rig = Rig::mssql_batch("lock_to")
        .query(&format!("SELECT id, v FROM {table}"))
        .source_line("tuning:")
        .source_line("  lock_timeout_s: 1");
    let blocked = read_blocked_here(&table);
    let tx = format!(
        "SET XACT_ABORT ON; DECLARE @deadline DATETIME2;\n\
         BEGIN TRAN; UPDATE {table} SET v = 2 WHERE id = 1;\n{}{}COMMIT;",
        server_wait(
            &blocked,
            60,
            "fixture: rivet's read never blocked on the held row lock"
        ),
        server_wait(
            &format!("NOT {blocked}"),
            5,
            "rivet's read stayed blocked over 5 s on a 1 s lock_timeout"
        )
    );
    let writer = std::thread::spawn(move || mssql_exec_once(&tx));
    wait_visible(
        &format!("SELECT COUNT(*) FROM {table} WITH (NOLOCK) WHERE v = 2"),
        "the writer's row lock",
    );
    let out = rig.run();
    let said = String::from_utf8_lossy(&out.stderr).to_string();
    let held = writer.join().expect("writer thread");
    held.unwrap_or_else(|e| panic!("{e}"));
    assert!(
        said.contains("Lock request time out period exceeded") && said.contains("retry 1/"),
        "{said}"
    );
    assert!(
        out.status.success(),
        "the retry after the lock cleared must deliver\n{said}"
    );
}

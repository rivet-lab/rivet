//! SQL Server reads each relation's catalog hints once per connection, not once per chunk or page.

use crate::common::*;

const PORT: u16 = 1433;
const ROWS: i64 = 2_000;

/// A table with a decimal, a datetime2(7), a time(7) and a datetimeoffset(7) column, seeded with `ROWS` rows.
fn seed_typed_table() -> MssqlTable {
    let name = format!("dbo.{}", unique_name("hints_once"));
    mssql_exec_on(
        PORT,
        &format!(
            "CREATE TABLE {name} (id INT NOT NULL PRIMARY KEY, amount DECIMAL(12,2) NULL, \
             ts DATETIME2(7) NULL, t TIME(7) NULL, tz DATETIMEOFFSET(7) NULL);\n\
             WITH n AS (SELECT TOP {ROWS} ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i \
             FROM sys.all_objects a CROSS JOIN sys.all_objects b)\n\
             INSERT {name} SELECT i, i * 1.25, DATEADD(NANOSECOND, i * 100, CAST('2026-01-01' AS DATETIME2(7))), \
             DATEADD(NANOSECOND, i * 100, CAST('12:00:00' AS TIME(7))), \
             DATEADD(NANOSECOND, i * 100, CAST('2026-01-01 00:00:00 +00:00' AS DATETIMEOFFSET(7))) FROM n;"
        ),
    );
    MssqlTable::adopt_at(PORT, name)
}

/// The catalog-hint statements the server ran over `table`: decimal, finer timestamp and finer time lookups.
fn hint_statements(table: &str) -> i64 {
    let bare = table.trim_start_matches("dbo.");
    mssql_query_i64_on(
        PORT,
        &format!(
            "SELECT CAST(COALESCE(SUM(q.execution_count), 0) AS BIGINT) \
             FROM sys.dm_exec_query_stats q CROSS APPLY sys.dm_exec_sql_text(q.sql_handle) t \
             WHERE t.text LIKE N'%o.name = N''{bare}''%' AND t.text NOT LIKE N'%dm_exec_query_stats%' \
             AND (t.text LIKE N'%t.name IN (''decimal'', ''numeric'')%' \
               OR t.text LIKE N'%IN (''datetime2'', ''datetimeoffset'')%' \
               OR t.text LIKE N'%= ''time'' AND c.scale%')"
        ),
    )
}

/// Run an export of `table` as the login of `url` with `lines` and return the hint statements the server received.
fn run_and_count(table: &MssqlTable, url: &str, name: &str, mode: &str, lines: &[&str]) -> i64 {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let mut rig = Rig::mssql_batch(table.name())
        .source_url(url)
        .export_named(name)
        .mode(mode)
        .dest_path(out_dir.clone());
    for l in lines {
        rig = rig.export_line(l);
    }
    rig.run_ok();
    let rows: usize = read_all_parts(&out_dir).iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows as i64, ROWS, "{name}: every row is delivered");
    hint_statements(table.name())
}

/// The one `datetime2` scale read the chunk planner adds to a run, over what a whole read sends.
const PLAN_READS: i64 = 1;

/// The hint statements a whole read of a fresh table sends, then a 2-piece and a 10-piece split of another, as `url`'s login.
fn whole_and_split_counts(url: &str, mode_lines: &[&str]) -> (i64, [i64; 2]) {
    let whole = run_and_count(&seed_typed_table(), url, "hints_whole", "full", &[]);
    let mut counts = [0; 2];
    for (slot, pieces) in counts.iter_mut().zip([2, 10]) {
        let size = format!("chunk_size: {}", ROWS / pieces);
        let mut lines = mode_lines.to_vec();
        lines.push(&size);
        *slot = run_and_count(&seed_typed_table(), url, "hints_split", "chunked", &lines);
    }
    (whole, counts)
}

/// The URL of the stand's administrator.
fn admin_url() -> String {
    MSSQL_URL.replace(":1433/", &format!(":{PORT}/"))
}

/// A table read in 2 and in 10 chunks or pages sends no more hint statements than a whole read plus the plan's.
fn assert_flat(mode_lines: &[&str], what: &str) {
    let (whole, counts) = whole_and_split_counts(&admin_url(), mode_lines);
    assert!(
        counts[1] <= counts[0],
        "catalog-hint statements must not grow with the {what} count: 2 {what}s ran {}, 10 ran {}",
        counts[0],
        counts[1]
    );
    assert!(
        counts[1] <= whole + PLAN_READS,
        "a whole read ran {whole} hint statements, 10 {what}s ran {}",
        counts[1]
    );
}

/// A login that reads every table of `rivet` but is denied `sys.types`, dropped with the guard.
struct DeniedTypesLogin {
    login: String,
}

impl DeniedTypesLogin {
    fn create() -> Self {
        let login = unique_name("hints_denied");
        mssql_exec_on(
            PORT,
            &format!(
                "CREATE LOGIN {login} WITH PASSWORD = 'Rivet_Passw0rd!', CHECK_POLICY = OFF; \
                 CREATE USER {login} FOR LOGIN {login}; \
                 ALTER ROLE db_datareader ADD MEMBER {login}; \
                 DENY SELECT ON sys.types TO {login};"
            ),
        );
        Self { login }
    }

    /// The `sqlserver://` URL that authenticates as this login.
    fn url(&self) -> String {
        admin_url().replace("sa:", &format!("{}:", self.login))
    }
}

impl Drop for DeniedTypesLogin {
    /// Drop the user and the login without panicking during an unwind.
    fn drop(&mut self) {
        let login = &self.login;
        let _ = mssql_exec_once(&format!(
            "IF EXISTS (SELECT 1 FROM sys.database_principals WHERE name = '{login}') DROP USER {login};"
        ));
        let _ = mssql_exec_once(&format!(
            "IF EXISTS (SELECT 1 FROM sys.server_principals WHERE name = '{login}') DROP LOGIN {login};"
        ));
    }
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn mssql_catalog_hints_are_read_once_however_many_chunks() {
    require_alive(LiveService::Mssql);
    assert_flat(&["chunk_column: id"], "chunk");
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn mssql_catalog_hints_are_read_once_however_many_keyset_pages() {
    require_alive(LiveService::Mssql);
    assert_flat(&["chunk_by_key: id"], "page");
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn mssql_a_failed_catalog_lookup_is_retried_by_every_chunk() {
    require_alive(LiveService::Mssql);
    let login = DeniedTypesLogin::create();
    let (_, counts) = whole_and_split_counts(&login.url(), &["chunk_column: id"]);
    assert!(
        counts[1] > counts[0],
        "a lookup the server refused must be retried by each chunk: 2 chunks ran {}, 10 ran {}",
        counts[0],
        counts[1]
    );
}

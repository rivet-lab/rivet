//! SQL Server reads each relation's catalog hints once per connection, not once per chunk or page.

use crate::common::*;

const PORT: u16 = 1433;
const ROWS: i64 = 2_000;
const MARKER: &str = "xe_marker";
const MARKER_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
const SPLITS: [i64; 2] = [2, 10];

/// The text of a catalog-hint lookup, quotes removed: decimal, finer timestamp and finer time.
const HINT_PATTERNS: [&str; 3] = [
    "t.name IN (decimal, numeric)",
    "IN (datetime2, datetimeoffset)",
    "= time AND c.scale",
];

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

/// Run `statements` as cleanup and report every failure: a panic, or a line when the test is already unwinding.
fn run_cleanup(what: &str, statements: &[String]) {
    let failures: Vec<String> = statements
        .iter()
        .filter_map(|s| mssql_exec_once(s).err().map(|e| format!("{s}: {e}")))
        .collect();
    if failures.is_empty() {
        return;
    }
    let report = format!("cleanup of {what} failed and leaks server objects: {failures:?}");
    if std::thread::panicking() {
        eprintln!("{report}");
    } else {
        panic!("{report}");
    }
}

/// A server-side Extended Events session recording every request that names one table, read through its ring buffer.
struct StatementLog {
    session: String,
    bare: String,
}

impl StatementLog {
    /// Start a session that keeps the statements and batches naming `table`.
    fn start(table: &str) -> Self {
        let log = Self {
            session: unique_name("hints_xe"),
            bare: table.trim_start_matches("dbo.").to_string(),
        };
        let (session, named) = (&log.session, log.named());
        mssql_exec_on(
            PORT,
            &format!(
                "CREATE EVENT SESSION {session} ON SERVER \
                 ADD EVENT sqlserver.rpc_completed (SET collect_statement = 1 \
                   WHERE ([sqlserver].[like_i_sql_unicode_string]([statement], N'{named}'))), \
                 ADD EVENT sqlserver.sql_batch_completed \
                   (WHERE ([sqlserver].[like_i_sql_unicode_string]([batch_text], N'{named}'))) \
                 ADD TARGET package0.ring_buffer (SET max_memory = 4096) \
                 WITH (MAX_DISPATCH_LATENCY = 1 SECONDS, MEMORY_PARTITION_MODE = NONE, \
                       EVENT_RETENTION_MODE = NO_EVENT_LOSS, STARTUP_STATE = OFF);\n\
                 ALTER EVENT SESSION {session} ON SERVER STATE = START;"
            ),
        );
        log
    }

    /// The LIKE pattern of a request that names this table, whether its quotes are doubled or not.
    fn named(&self) -> String {
        format!("%{}''%", self.bare)
    }

    /// How many times the ring buffer holds any of `patterns`, read from its text with the quotes removed.
    fn occurrences(&self, patterns: &[&str]) -> i64 {
        let values = patterns
            .iter()
            .map(|p| format!("(N'{p}')"))
            .collect::<Vec<_>>()
            .join(", ");
        mssql_query_i64_on(
            PORT,
            &format!(
                "SELECT CAST(COALESCE(SUM((DATALENGTH(d.x) - DATALENGTH(REPLACE(d.x, p.pat, N''))) \
                 / DATALENGTH(p.pat)), 0) AS BIGINT) \
                 FROM (SELECT REPLACE(t.target_data, N'''', N'') AS x FROM sys.dm_xe_session_targets t \
                 JOIN sys.dm_xe_sessions s ON s.address = t.event_session_address \
                 WHERE s.name = N'{}' AND t.target_name = N'ring_buffer') d \
                 CROSS APPLY (VALUES {values}) p(pat)",
                self.session
            ),
        )
    }

    /// The catalog-hint statements the server ran over the table, read once the session holds a marker sent after them.
    fn hint_statements(&self) -> i64 {
        mssql_exec_on(
            PORT,
            &format!("SELECT 1 /* o.name = N'{}' {MARKER} */", self.bare),
        );
        let deadline = std::time::Instant::now() + MARKER_WAIT;
        while self.occurrences(&[MARKER]) == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the event session {} never recorded its marker",
                self.session
            );
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        self.occurrences(&HINT_PATTERNS)
    }
}

impl Drop for StatementLog {
    /// Drop the event session, reporting a failure instead of leaving it on the server.
    fn drop(&mut self) {
        let session = &self.session;
        run_cleanup(
            "the event session",
            &[format!(
                "IF EXISTS (SELECT 1 FROM sys.server_event_sessions WHERE name = '{session}') \
                 DROP EVENT SESSION {session} ON SERVER;"
            )],
        );
    }
}

/// Run an export of `table` as the login of `url` with `lines` and return the hint statements the server received.
fn run_and_count(table: &MssqlTable, url: &str, name: &str, mode: &str, lines: &[&str]) -> i64 {
    let log = StatementLog::start(table.name());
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
    log.hint_statements()
}

/// The one `datetime2` scale read the chunk planner adds to a run, over what a whole read sends.
const PLAN_READS: i64 = 1;

/// The hint statements a whole read of a fresh table sends, then a 2-piece and a 10-piece split of another, as `url`'s login.
fn whole_and_split_counts(url: &str, mode_lines: &[&str]) -> (i64, [i64; 2]) {
    let whole = run_and_count(&seed_typed_table(), url, "hints_whole", "full", &[]);
    let mut counts = [0; 2];
    for (slot, pieces) in counts.iter_mut().zip(SPLITS) {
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

/// A table read in 2 and in 10 chunks or pages sends exactly the hint statements of a whole read plus the plan's.
fn assert_flat(mode_lines: &[&str], what: &str) {
    let (whole, counts) = whole_and_split_counts(&admin_url(), mode_lines);
    assert_eq!(
        counts[0], counts[1],
        "catalog-hint statements must not grow with the {what} count: 2 {what}s ran {}, 10 ran {}",
        counts[0], counts[1]
    );
    assert_eq!(
        counts[1],
        whole + PLAN_READS,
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
    /// Drop the user and the login, reporting a failure instead of leaving them on the server.
    fn drop(&mut self) {
        let login = &self.login;
        run_cleanup(
            "the denied login",
            &[
                format!(
                    "IF EXISTS (SELECT 1 FROM sys.database_principals WHERE name = '{login}') DROP USER {login};"
                ),
                format!(
                    "IF EXISTS (SELECT 1 FROM sys.server_principals WHERE name = '{login}') DROP LOGIN {login};"
                ),
            ],
        );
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
        counts[1] - counts[0] >= SPLITS[1] - SPLITS[0],
        "a lookup the server refused must be retried by each chunk: 2 chunks ran {}, 10 ran {}",
        counts[0],
        counts[1]
    );
}

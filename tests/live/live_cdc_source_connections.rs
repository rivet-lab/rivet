//! What a run — a bounded CDC run, and a batch run — costs the source in CONNECTIONS, read from the server's own
//! cumulative counter around one steady-state run (checkpoint present, one change).
//!
//! Every connection is a server session to set up — on PostgreSQL a backend that warms its
//! relcache from `pg_class`/`pg_attribute`, which is exactly the catalog churn the perf gate
//! caught. Measured before the fix: PostgreSQL 10, MySQL 12, SQL Server 6 per run, most of
//! them probes of facts another connection of the same run already held. The ceilings below
//! are what the run needs: one metadata connection plus the change stream, on every engine.
//!
//! `live+exclusive`: the counters are server-wide, so a concurrent test's sessions would count.
//! Each stand's healthcheck also opens a session every 5-10 s; it only ever ADDS, so each
//! test takes the minimum over three runs.

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;

/// Every run here is measured, and the default oracle's own read of the source would be counted with it.
const COUNTED: &str = "the test counts source connections; the oracle's own read would be counted";

/// True (and a skip is recorded) unless the stand is ours alone for this test.
fn not_exclusive() -> bool {
    let shared = std::env::var("RIVET_TEST_EXCLUSIVE").is_err();
    if shared {
        skip_live(
            "counts server-wide connections — run with RIVET_TEST_EXCLUSIVE=1 and --test-threads=1",
        );
    }
    shared
}

/// The fewest connections any of three runs opened: `opened` measures one run.
fn fewest(mut opened: impl FnMut() -> i64) -> i64 {
    (0..3).map(|_| opened()).min().unwrap()
}

/// New sessions the server has seen, read on a connection the probe already holds.
fn pg_sessions(c: &mut postgres::Client) -> i64 {
    c.query_one(
        "SELECT sessions FROM pg_stat_database WHERE datname = current_database()",
        &[],
    )
    .unwrap()
    .get(0)
}

#[test]
#[ignore = "live+exclusive: requires postgres-cdc; counts server-wide sessions"]
fn a_postgres_cdc_run_opens_at_most_two_source_connections() {
    if not_exclusive() {
        return;
    }
    let _postgres_cdc = needs::<PostgresCdc>();
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).unwrap();
    let tbl = unique_name("rivet_cdc_conns");
    let slot = unique_name("rivet_conns_slot");
    let _slot = Slot::new(slot.clone());
    c.batch_execute(&format!(
        "CREATE TABLE {tbl} (id INT PRIMARY KEY, v INT); ALTER TABLE {tbl} REPLICA IDENTITY FULL"
    ))
    .unwrap();
    let _tbl = PgTable::adopt_on(postgres_cdc_url(), tbl.clone());
    let rig = Rig::pg_cdc(&tbl, &slot).no_oracle(COUNTED);
    rig.run_ok();
    c.execute(&format!("INSERT INTO {tbl} VALUES (1, 10)"), &[])
        .unwrap();
    let before = pg_sessions(&mut c);
    let out = rig.run_and_read();
    let first = pg_sessions(&mut c) - before;
    let opened = first.min(fewest(|| {
        let before = pg_sessions(&mut c);
        rig.run_ok();
        pg_sessions(&mut c) - before
    }));
    c.execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .ok();
    assert_eq!(
        out.iter().map(|b| b.num_rows()).sum::<usize>(),
        1,
        "fixture: the run captured the change"
    );
    assert!(
        opened <= 2,
        "a bounded CDC run opened {opened} PostgreSQL sessions; it needs two (metadata + slot)"
    );
}

/// An empty `(id, v)` table on the CDC stand, dropped with the guard.
fn mysql_cdc_table(c: &mut mysql::Conn, column: &str) -> MysqlCdcTable {
    let table = MysqlCdcTable(unique_name("rivet_cdc_conns"));
    mysql::prelude::Queryable::query_drop(
        c,
        format!(
            "CREATE TABLE {} (id INT PRIMARY KEY AUTO_INCREMENT, v {column})",
            table.0
        ),
    )
    .unwrap();
    table
}

/// One change of a table of [`mysql_cdc_table`].
fn mysql_cdc_change(c: &mut mysql::Conn, table: &str) {
    let change = format!("INSERT INTO {table} (v) VALUES (10)");
    mysql::prelude::Queryable::query_drop(c, change).unwrap();
}

/// The connections of a continuous run that meets the first change of a BLOB table after its open.
fn opened_by_a_continuous_mysql_run(
    c: &mut mysql::Conn,
    connections: impl Fn(&mut mysql::Conn) -> i64,
) -> i64 {
    use mysql::prelude::Queryable;
    let table = mysql_cdc_table(c, "BLOB");
    let rig = Rig::mysql_cdc(&table.0).no_oracle(COUNTED);
    rig.run_ok();
    let rig = rig.cdc("max_events: 1").continuous();
    let opened = fewest(|| {
        let before = connections(c);
        let dumps = format!(
            "SELECT COUNT(*) FROM information_schema.PROCESSLIST \
             WHERE COMMAND LIKE 'Binlog Dump%' AND ID > {before}"
        );
        let watch = std::cell::RefCell::new(&mut *c);
        let mut live = rig.spawn_mid_run(&[], |_| {
            watch.borrow_mut().query_first(&dumps).unwrap() == Some(1)
        });
        mysql_cdc_change(c, &table.0);
        assert!(live.wait().unwrap().success(), "{}", live.stderr_so_far());
        connections(c) - before
    });
    let read = read_all_parts(&rig.out_dir());
    let rows: usize = read.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 3, "fixture: every run captured its change");
    opened
}

#[test]
#[ignore = "live+exclusive: requires mysql-cdc; counts server-wide connections"]
fn a_mysql_cdc_run_opens_a_fixed_number_of_source_connections() {
    if not_exclusive() {
        return;
    }
    let _mysql_cdc = needs::<MysqlCdc>();
    use mysql::prelude::Queryable;
    let mut c = mysql::Conn::new(mysql::Opts::from_url(mysql_cdc_url()).unwrap()).unwrap();
    let connections = |c: &mut mysql::Conn| -> i64 {
        let row: (String, String) = c
            .query_first("SHOW GLOBAL STATUS LIKE 'Connections'")
            .unwrap()
            .unwrap();
        row.1.parse().unwrap()
    };
    for (tables, column, needed) in [(1, "INT", 2), (4, "BLOB", 2)] {
        let own: Vec<_> = (0..tables)
            .map(|_| mysql_cdc_table(&mut c, column))
            .collect();
        let names: Vec<&str> = own.iter().map(|t| t.0.as_str()).collect();
        let rig = Rig::mysql_cdc(names[0]).no_oracle(COUNTED);
        let rig = if tables == 1 { rig } else { rig.tables(&names) };
        rig.run_ok();
        let opened = fewest(|| {
            for tbl in &names {
                mysql_cdc_change(&mut c, tbl);
            }
            let before = connections(&mut c);
            rig.run_ok();
            connections(&mut c) - before
        });
        let captured = |dir: std::path::PathBuf| -> usize {
            read_all_parts(&dir).iter().map(|b| b.num_rows()).sum()
        };
        assert_eq!(
            match tables {
                1 => captured(rig.out_dir()),
                _ => names.iter().map(|t| captured(rig.out_dir().join(t))).sum(),
            },
            3 * tables,
            "fixture: every run captured its changes"
        );
        assert!(
            opened <= needed,
            "a bounded CDC run over {tables} tables of {column} opened {opened} MySQL connections; it needs {needed}: metadata and binlog"
        );
    }
    let opened = opened_by_a_continuous_mysql_run(&mut c, connections);
    assert!(
        opened <= 2,
        "a continuous CDC run opened {opened} MySQL connections; it needs 2: metadata and binlog"
    );
}

/// Three SQL Server streams that run in turn, their first run with baselines and the run after it, open two connections: the metadata one and the one that asks and reads.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sql_server_cdc_run_opens_at_most_two_source_connections() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let held = ["turn_a", "turn_b", "turn_c"].map(|name| {
        let table = unique_name(name);
        let ci = format!("dbo_{table}");
        mssql_cdc_exec(&format!(
            "SELECT * INTO dbo.{table} FROM (VALUES (1, 10), (2, 20)) s(id, v)"
        ));
        enable_cdc(&table, &ci);
        MssqlCdcTable { table, ci }
    });
    let (rig, forward) = held[1..]
        .iter()
        .fold(
            Rig::mssql_cdc(&held[0].table, &held[0].ci).cdc_line("initial: snapshot"),
            |rig, t| {
                let instance = format!("capture_instance: {}", t.ci);
                rig.also_cdc_export(&t.table, &t.table, &["initial: snapshot", &instance])
            },
        )
        .census_key("id")
        .behind_a_forward();
    rig.run_ok();
    assert_eq!(forward.accepted(), 2, "the first run with its baselines");
    for t in &held {
        mssql_cdc_exec(&insert_into(&format!("dbo.{}", t.table), "id, v", "3, 30"));
        wait_for_capture(&t.ci, 1);
    }
    rig.run_ok();
    assert_eq!(forward.accepted(), 4, "the run after it");
    for (t, dir) in held.iter().zip([
        rig.out_dir(),
        rig.out_dir_for(&held[1].table),
        rig.out_dir_for(&held[2].table),
    ]) {
        assert_eq!(dir_parquet_ids(&dir.join("snapshot")), [1, 2]);
        assert_eq!(cdc_id_ops(&dir), [(3, "insert".to_string())], "{}", t.table);
    }
}

/// The keyset export `rivet init --mode chunked` writes: its planner probe must reuse the metadata connection.
const KEYSET: &[&str] = &["chunk_by_key: id", "chunk_checkpoint: true"];

/// Connections one steady-state BATCH run opens, per engine: the fewest of three runs.
/// `lines` restages the export as `chunked` with those lines (e.g. keyset); empty keeps `full`.
fn batch_run_opens(engine: SqlEngine, lines: &[&str]) -> i64 {
    engine.alive();
    let (t, _guard) = engine.create("rivet_batch_conns", "id INT PRIMARY KEY, v INT");
    engine.exec(&format!("INSERT INTO {t} VALUES (1, 10), (2, 20)"));
    let rig = engine.rig(&t).no_oracle(COUNTED);
    let rig = if lines.is_empty() {
        rig
    } else {
        rig.restage("chunked", lines)
    };
    rig.run_ok();
    match engine {
        SqlEngine::Pg => {
            let mut c = postgres::Client::connect(POSTGRES_URL, postgres::NoTls).unwrap();
            fewest(|| {
                let before = pg_sessions(&mut c);
                rig.run_ok();
                std::thread::sleep(std::time::Duration::from_millis(1100));
                pg_sessions(&mut c) - before
            })
        }
        SqlEngine::Mysql => {
            use mysql::prelude::Queryable;
            let mut c = mysql::Conn::new(mysql::Opts::from_url(MYSQL_URL).unwrap()).unwrap();
            let mut connections = move || -> i64 {
                let row: (String, String) = c
                    .query_first("SHOW GLOBAL STATUS LIKE 'Connections'")
                    .unwrap()
                    .unwrap();
                row.1.parse().unwrap()
            };
            fewest(|| {
                let before = connections();
                rig.run_ok();
                connections() - before
            })
        }
        SqlEngine::Mssql => {
            let logins = || {
                mssql_query_bigints(
                    "SELECT CAST(cntr_value AS BIGINT) FROM sys.dm_os_performance_counters \
                     WHERE counter_name = 'Logins/sec'",
                    1,
                )[0]
            };
            // Each probe logs in once itself: measure that, then subtract it.
            let probe = {
                let a = logins();
                logins() - a
            };
            fewest(|| {
                let before = logins();
                rig.run_ok();
                logins() - before - probe
            })
        }
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => {
            unreachable!("this connection census runs on PG, MySQL and SQL Server")
        }
    }
}

#[test]
#[ignore = "live+exclusive: requires postgres; counts server-wide sessions"]
fn a_postgres_batch_run_opens_one_source_connection() {
    if not_exclusive() {
        return;
    }
    for lines in [&[][..], KEYSET] {
        let opened = batch_run_opens(SqlEngine::Pg, lines);
        assert!(
            opened <= 1,
            "a batch run {lines:?} opened {opened} PostgreSQL sessions; its questions and its rows share one"
        );
    }
}

#[test]
#[ignore = "live+exclusive: requires mysql; counts server-wide connections"]
fn a_mysql_batch_run_opens_one_source_connection() {
    if not_exclusive() {
        return;
    }
    for lines in [&[][..], KEYSET] {
        let opened = batch_run_opens(SqlEngine::Mysql, lines);
        assert!(
            opened <= 1,
            "a batch run {lines:?} opened {opened} MySQL connections; its questions and its rows share one"
        );
    }
}

#[test]
#[ignore = "live+exclusive: requires mssql; counts server-wide logins"]
fn a_sql_server_batch_run_opens_one_source_connection() {
    if not_exclusive() {
        return;
    }
    for lines in [&[][..], KEYSET] {
        let opened = batch_run_opens(SqlEngine::Mssql, lines);
        assert!(
            opened <= 1,
            "a batch run {lines:?} opened {opened} SQL Server logins; its questions and its rows share one"
        );
    }
}

/// Three full exports that run in turn open no more connections than one export does, and deliver what the source holds.
fn exports_in_turn_open_no_connection_of_their_own(kind: SourceType) {
    let source = seeded_full(kind, 500);
    let (forward, _) = respelled_source(source.rig.cdc_source_url());
    let (table, most) = match LiveSource::of(kind) {
        LiveSource::Sql(_) => (source.rig.export_name().to_string(), 1),
        LiveSource::Mongo => ("t".to_string(), 3),
    };
    let rig = ["second", "third"]
        .into_iter()
        .fold(source.rig.source_url_through(&forward), |rig, name| {
            rig.also_batch_export(name, &table, "full")
        });
    rig.run_ok();
    let opened = forward.accepted();
    assert!(
        (1..=most).contains(&opened),
        "three exports in turn opened {opened} connections; one opens {most}"
    );
}

/// A check of three exports with its type report asks everything over one connection, which on MongoDB is three: its client watches its server over two of its own. Fix cell of #2076.
fn a_check_opens_no_connection_for_each_export(kind: SourceType) {
    let source = seeded_full(kind, 5);
    let (forward, _) = respelled_source(source.rig.cdc_source_url());
    let (table, most) = match LiveSource::of(kind) {
        LiveSource::Sql(_) => (source.rig.export_name().to_string(), 1),
        LiveSource::Mongo => ("t".to_string(), 3),
    };
    let rig = ["second", "third"]
        .into_iter()
        .fold(source.rig.source_url_through(&forward), |rig, name| {
            rig.also_batch_export(name, &table, "full")
        });
    let out = rig.cli(&["check", "--type-report"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let opened = forward.accepted();
    assert!(
        (1..=most).contains(&opened),
        "a check of three exports opened {opened} connections; it needs {most}"
    );
    rig.run_ok();
}

/// The first run of a PostgreSQL stream over three tables asks what it needs before its anchor over one connection, which its baselines then share.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_baselines_of_a_postgres_stream_share_their_connections() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let (forward, via) = respelled_source(postgres_cdc_url());
    let slot = unique_name("base_slot");
    let _slot = Slot::new(slot.clone());
    let tables = ["base_a", "base_b", "base_c"].map(unique_name);
    let _held = tables
        .each_ref()
        .map(|t| pg_table_on(postgres_cdc_url(), t, "id INT PRIMARY KEY, v INT"));
    let rig = Rig::pg_cdc(&tables[0], &slot)
        .tables(&tables.each_ref().map(String::as_str))
        .cdc_line("initial: snapshot")
        .source_url(&via);
    let mut c = postgres::Client::connect(postgres_cdc_url(), postgres::NoTls).unwrap();
    let ended_to_be_counted = match server_version(&mut c) {
        ..150_000 => 2 * (tables.len() + 1),
        _ => 0,
    };
    let opened = connections_opened_by_run(&forward, &rig.config_path());
    assert!(
        (1..=4 + ended_to_be_counted).contains(&opened),
        "a first run over three tables opened {opened} connections; it needs 4"
    );
}

/// The first run of a MySQL stream asks its prerequisites, its start and its anchor over one connection.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_first_run_of_a_mysql_stream_asks_over_one_connection() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let (forward, via) = respelled_source(mysql_cdc_url());
    let mut c = mysql::Conn::new(mysql::Opts::from_url(mysql_cdc_url()).unwrap()).unwrap();
    let table = mysql_cdc_table(&mut c, "INT");
    let rig = Rig::mysql_cdc(&table.0)
        .cdc_line("initial: snapshot")
        .source_url(&via);
    let opened = connections_opened_by_run(&forward, &rig.config_path());
    assert!(
        (1..=4).contains(&opened),
        "a first run opened {opened} connections; it needs 4"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn exports_in_turn_open_no_connection_of_their_own_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    exports_in_turn_open_no_connection_of_their_own(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn exports_in_turn_open_no_connection_of_their_own_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    exports_in_turn_open_no_connection_of_their_own(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn exports_in_turn_open_no_connection_of_their_own_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    exports_in_turn_open_no_connection_of_their_own(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn exports_in_turn_open_no_connection_of_their_own_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    exports_in_turn_open_no_connection_of_their_own(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn exports_in_turn_open_no_connection_of_their_own_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    exports_in_turn_open_no_connection_of_their_own(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_check_opens_no_connection_for_each_export_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_check_opens_no_connection_for_each_export(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_check_opens_no_connection_for_each_export_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_check_opens_no_connection_for_each_export(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_check_opens_no_connection_for_each_export_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_check_opens_no_connection_for_each_export(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_check_opens_no_connection_for_each_export_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_check_opens_no_connection_for_each_export(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_check_opens_no_connection_for_each_export_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_check_opens_no_connection_for_each_export(SourceType::Mongo)
}

// @generated end

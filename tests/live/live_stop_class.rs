//! The exit class of a stop (docs/operator-contract-matrix.yaml, seam stop-class): a coded stop exits by its
//! code and by the typed verdict of its cause, never by a word in a table or column name the operator chose.
//! A cell asserts the correct behaviour.
//!
//! Oracles: the exit and `Error:` line of the real binary; the relation names are the operator's.

use crate::common::need::*;
use crate::common::*;
use crate::live_mssql_incremental_isolation::{read_blocked_here, server_wait, wait_visible};
use rivet::config::SourceType;

const MONGO_PORT: u16 = 27017;
const NAMED_FOR_A_FAILURE: [&str; 3] = ["login_timeouts", "dns_zones", "deadlock_log"];
const NAMED_PLAINLY: [&str; 2] = ["users", "orders_archive"];
const COLUMNS_NAMED_FOR_A_FAILURE: [&str; 3] = ["login_timeout", "dns_cache", "deadlock_flag"];
const COLUMNS_NAMED_PLAINLY: [&str; 2] = ["amount", "region_code"];
const FUNCTIONS_NAMED_FOR_A_RESOLVER: [&str; 3] = ["dns_log", "addns", "dnsrecords"];
const CLICKHOUSE_REFUSED_EXIT: i32 = 2;
const CLICKHOUSE_TLS_EXIT: i32 = 1;
const CLICKHOUSE_BUSY_EXIT: i32 = 2;
const UNRESOLVABLE_HOST: &str = "rivet-no-such-host.invalid";
const RESOLVER_PHRASES_AS_NAMES: [&str; 3] = [
    "no such host",
    "failed to lookup address information",
    "name or service not known",
];
const RESOLVER_PHRASES_AS_DATA: [&str; 2] = [
    "dial tcp: lookup db.internal: no such host",
    "failed to lookup address information",
];

/// Run `check`; a panic in it is recorded in `gaps` under `label`, its first line only.
fn probe(gaps: &mut Vec<String>, label: &str, check: impl FnOnce()) {
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(check)) {
        let said = panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default();
        gaps.push(format!("{label}: {}", said.lines().next().unwrap_or("")));
    }
}

/// Panic with the count of failed probes on the first line and each failure under it.
fn no_gaps(gaps: Vec<String>, probes: usize, what: &str) {
    assert!(
        gaps.is_empty(),
        "{} of {probes} {what} exit by the words of the name\n{}",
        gaps.len(),
        gaps.join("\n")
    );
}

/// A relation name that holds no table: the word, a counter and nothing else.
fn absent_name(word: &str) -> String {
    unique_name(word)
}

/// The history files the last run of `rig` under a missing relation, whatever words its name holds.
fn filed_as_a_missing_relation(rig: &Rig) {
    let ran = recorded_run_outcome(&rig.config_path(), rig.export_name()).expect("a metrics row");
    assert_eq!(
        ran.error_class.as_deref(),
        Some("relation_not_found"),
        "{ran:?}"
    );
}

/// Every name of `names` that no table holds is refused by `code` with exit 1, whatever words it holds.
fn missing_relation_exits_by_its_code(engine: SqlEngine, names: &[&str]) {
    engine.alive();
    let mut gaps = Vec::new();
    for word in names {
        let name = absent_name(word);
        probe(&mut gaps, word, || {
            let rig = engine.rig(&name);
            let out = rig.run();
            assert_refused(&out, Refused::by_code("RIVET_SOURCE_TABLE_NOT_FOUND", 1));
            filed_as_a_missing_relation(&rig);
        });
    }
    no_gaps(gaps, names.len(), "absent relation names");
}

/// Every column of `words` that the table does not hold fails the read by `RIVET_SOURCE_QUERY_FAILED` with exit 1 whatever words it holds, under `--strict` too, and `check`, `doctor` and `plan` say so before it.
fn missing_column_exits_by_its_code(engine: SqlEngine, words: &[&str]) {
    engine.alive();
    let (table, _guard) = engine.table("sc_col");
    let mut gaps = Vec::new();
    for word in words {
        probe(&mut gaps, word, || {
            let column = engine.col(word);
            let rig = engine
                .rig("sc_col")
                .query(&format!("SELECT {column} FROM {table}"));
            let want = Refused::by_code("RIVET_SOURCE_QUERY_FAILED", 1);
            rig.refused_before_the_run(true, &[], want);
            for out in [rig.run(), rig.run_args(&["--strict"])] {
                assert_refused(&out, want);
            }
        });
    }
    no_gaps(gaps, words.len(), "absent column names");
}

/// [`missing_relation_exits_by_its_code`] over a MongoDB collection.
fn missing_collection_exits_by_its_code(names: &[&str]) {
    let _mongo = needs::<Mongo>();
    let db = unique_name("sc_absent");
    let _guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(MONGO_PORT, &db);
    m.seed_int_id("t", 1);
    let mut gaps = Vec::new();
    for word in names {
        probe(&mut gaps, word, || {
            let rig = Rig::mongo_batch(word).source_url(&MongoTest::url(MONGO_PORT, &db));
            let out = rig.run();
            assert_refused(
                &out,
                Refused::by_code("RIVET_SOURCE_COLLECTION_NOT_FOUND", 1),
            );
            filed_as_a_missing_relation(&rig);
        });
    }
    no_gaps(gaps, names.len(), "absent collection names");
}

/// A function no catalog holds, named for a resolver, fails the read with exit 1 and no retry.
fn an_unknown_function_is_not_retried(engine: SqlEngine, names: &[&str]) {
    engine.alive();
    let (table, _guard) = engine.table("sc_fn");
    let id = engine.col("id");
    let mut gaps = Vec::new();
    for word in names {
        probe(&mut gaps, word, || {
            let function = absent_name(word);
            let out = engine
                .rig("sc_fn")
                .query(&format!("SELECT {function}({id}) AS x FROM {table}"))
                .run();
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(!said.contains("retry 1/"), "{function} was retried\n{said}");
            assert_eq!(out.status.code(), Some(1), "{function}\n{said}");
        });
    }
    no_gaps(gaps, names.len(), "unknown function names");
}

/// MongoDB refuses `query:` itself: each `(words, sql)` of `statements` is refused by code with exit 1 and no retry before a server sees it, the message quoting `words` back.
fn mongo_refuses_each_query(statements: &[(String, String)], what: &str) {
    let _mongo = needs::<Mongo>();
    let mut gaps = Vec::new();
    for (words, sql) in statements {
        probe(&mut gaps, words, || {
            let out = Rig::mongo_batch("sc_query")
                .source_url(&MongoTest::url(MONGO_PORT, "rivet"))
                .query(sql)
                .run();
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(!said.contains("retry 1/"), "{sql} was retried\n{said}");
            assert!(
                said.contains(words.as_str()),
                "{sql} is not quoted back\n{said}"
            );
            assert_refused(
                &out,
                Refused::by_code("RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED", 1),
            );
        });
    }
    no_gaps(gaps, statements.len(), what);
}

/// A statement of `engine` whose server error quotes `phrase` back as data, `table` being a table it holds; Oracle's ORA-01722 names no value.
fn statement_quoting_data(engine: SqlEngine, table: &str, phrase: &str) -> Option<String> {
    match engine {
        SqlEngine::Pg | SqlEngine::Mssql => {
            Some(format!("SELECT CAST('{phrase}' AS int) AS x FROM {table}"))
        }
        SqlEngine::Mysql => Some(format!("SELECT id FROM {table} PARTITION (`{phrase}`)")),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => None,
    }
}

/// A server error that quotes a resolver's phrase as an operator name or as data fails the read with exit 1 and no retry.
fn an_error_quoting_a_resolver_phrase_is_not_retried(kind: SourceType) {
    let engine = match LiveSource::of(kind) {
        LiveSource::Sql(engine) => engine,
        LiveSource::Mongo => {
            let statements: Vec<_> = RESOLVER_PHRASES_AS_NAMES
                .iter()
                .chain(&RESOLVER_PHRASES_AS_DATA)
                .map(|p| (p.to_string(), format!("SELECT '{p}' AS x FROM t")))
                .collect();
            return mongo_refuses_each_query(&statements, "queries quoting a resolver phrase");
        }
    };
    engine.alive();
    let (table, _guard) = engine.table("sc_quote");
    let id = engine.col("id");
    let mut statements = Vec::new();
    for phrase in RESOLVER_PHRASES_AS_NAMES {
        let function = engine.quoted(&absent_name(phrase));
        statements.push((
            format!("function {phrase}"),
            format!("SELECT {function}({id}) AS x FROM {table}"),
        ));
    }
    for phrase in RESOLVER_PHRASES_AS_DATA {
        if let Some(sql) = statement_quoting_data(engine, &table, phrase) {
            statements.push((format!("data {phrase}"), sql));
        }
    }
    let mut gaps = Vec::new();
    for (label, sql) in &statements {
        probe(&mut gaps, label, || {
            let out = engine.rig("sc_quote").query(sql).run();
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(!said.contains("retry 1/"), "{sql} was retried\n{said}");
            assert_eq!(out.status.code(), Some(1), "{sql}\n{said}");
        });
    }
    no_gaps(
        gaps,
        statements.len(),
        "statements quoting a resolver phrase",
    );
}

/// What the refusal of a database named `phrase` says on `kind`: the phrase in full from a server, the driver's own reason on MongoDB, the service name cut at its first space on Oracle.
fn own_words_of_a_refused_database(kind: SourceType, phrase: &str) -> String {
    match LiveSource::of(kind) {
        #[cfg(feature = "oracle")]
        LiveSource::Sql(SqlEngine::Oracle) => {
            let sent = phrase.split(' ').next().expect("a first word");
            format!("service \"{sent}\" is not registered")
        }
        LiveSource::Mongo => "illegal character in database name".to_string(),
        LiveSource::Sql(_) => phrase.to_string(),
    }
}

/// A server that answers the connect with a refusal naming a resolver's phrase is no host that failed to resolve: exit 1.
fn a_server_refusal_quoting_a_resolver_phrase_exits_final(kind: SourceType) {
    needs_source::<()>(kind);
    let (rig, url): (Box<dyn Fn() -> Rig>, String) = match LiveSource::of(kind) {
        LiveSource::Sql(engine) => (
            Box::new(move || engine.rig("sc_reply")),
            engine.url().to_string(),
        ),
        LiveSource::Mongo => (
            Box::new(|| Rig::mongo_batch("sc_reply")),
            MongoTest::url(MONGO_PORT, "rivet"),
        ),
    };
    let (server, _) = url.rsplit_once('/').expect("a database path");
    let mut gaps = Vec::new();
    for phrase in RESOLVER_PHRASES_AS_NAMES {
        probe(&mut gaps, phrase, || {
            let rig = rig().source_url(&format!("{server}/{}", phrase.replace(' ', "%20")));
            let out = rig.run();
            let said = String::from_utf8_lossy(&out.stderr);
            let named = own_words_of_a_refused_database(kind, phrase);
            assert!(said.contains(&named), "{phrase}: no `{named}`\n{said}");
            assert!(!said.contains("cannot resolve host"), "{phrase}\n{said}");
            assert_eq!(out.status.code(), Some(1), "{phrase}\n{said}");
        });
    }
    no_gaps(
        gaps,
        RESOLVER_PHRASES_AS_NAMES.len(),
        "databases named for a resolver phrase",
    );
}

/// A SQL source whose host does not resolve ends the run retryable.
fn an_unresolvable_sql_host_exits_retryable(engine: SqlEngine) {
    engine.alive();
    let rig = engine
        .rig("sc_dns")
        .source_url(&engine.url().replace("127.0.0.1", UNRESOLVABLE_HOST));
    let rig = if matches!(engine, SqlEngine::Mssql) {
        rig
    } else {
        rig.source_line("tls: { mode: disable }")
    };
    an_unresolvable_host_exits_retryable(rig);
}

/// A source host that does not resolve ends the run retryable, by its code, naming the host.
fn an_unresolvable_host_exits_retryable(rig: Rig) {
    let out = rig.run();
    let said = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{said}");
    assert!(said.contains("RIVET_SOURCE_CONNECT_FAILED"), "{said}");
    assert!(
        said.contains(&format!("cannot resolve host `{UNRESOLVABLE_HOST}`")),
        "{said}"
    );
}

/// The operator-contract row `missing_relation_exits_by_its_code` on the source `kind`.
fn a_missing_relation_exits_by_its_code_whatever_its_name_holds(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            missing_relation_exits_by_its_code(engine, &NAMED_FOR_A_FAILURE);
        }
        LiveSource::Mongo => {
            missing_collection_exits_by_its_code(&NAMED_FOR_A_FAILURE);
        }
    }
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_missing_relation_named_plainly_exits_by_its_code_postgres() {
    missing_relation_exits_by_its_code(SqlEngine::Pg, &NAMED_PLAINLY);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_missing_relation_named_plainly_exits_by_its_code_mysql() {
    missing_relation_exits_by_its_code(SqlEngine::Mysql, &NAMED_PLAINLY);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_missing_relation_named_plainly_exits_by_its_code_mssql() {
    missing_relation_exits_by_its_code(SqlEngine::Mssql, &NAMED_PLAINLY);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_missing_relation_named_plainly_exits_by_its_code_oracle() {
    missing_relation_exits_by_its_code(SqlEngine::Oracle, &NAMED_PLAINLY);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_collection_named_plainly_exits_by_its_code_mongo() {
    missing_collection_exits_by_its_code(&NAMED_PLAINLY);
}

/// The operator-contract row `missing_column_exits_by_its_code` on the source `kind`. Fix cell of #1796 (postgres, mysql).
fn a_missing_column_exits_by_its_code_whatever_its_name_holds(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            missing_column_exits_by_its_code(engine, &COLUMNS_NAMED_FOR_A_FAILURE);
        }
        LiveSource::Mongo => {
            let statements = COLUMNS_NAMED_FOR_A_FAILURE
                .map(|word| (word.to_string(), format!("SELECT {word} FROM t")));
            mongo_refuses_each_query(&statements, "queries over absent column names");
        }
    }
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_missing_column_named_plainly_exits_by_its_code_postgres() {
    missing_column_exits_by_its_code(SqlEngine::Pg, &COLUMNS_NAMED_PLAINLY);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_missing_column_named_plainly_exits_by_its_code_mysql() {
    missing_column_exits_by_its_code(SqlEngine::Mysql, &COLUMNS_NAMED_PLAINLY);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_missing_column_named_plainly_exits_by_its_code_mssql() {
    missing_column_exits_by_its_code(SqlEngine::Mssql, &COLUMNS_NAMED_PLAINLY);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_missing_column_named_plainly_exits_by_its_code_oracle() {
    missing_column_exits_by_its_code(SqlEngine::Oracle, &COLUMNS_NAMED_PLAINLY);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_mssql_read_blocked_past_its_lock_timeout_exits_retryable() {
    let _mssql = needs::<Mssql>();
    let table = format!("rivet.dbo.{}", unique_name("sc_lock"));
    mssql_exec(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL);\nINSERT INTO {table} VALUES (1,1);"
    ));
    let _guard = MssqlTable::adopt(table.clone());
    let release = format!("rivet.dbo.{}", unique_name("sc_lock_go"));
    mssql_exec(&format!("CREATE TABLE {release} (id BIGINT);"));
    let _release_guard = MssqlTable::adopt(release.clone());
    let rig = Rig::mssql_batch("sc_lock")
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
            &format!("EXISTS (SELECT 1 FROM {release} WITH (NOLOCK))"),
            120,
            "fixture: the run never ended while the lock was held"
        ),
    );
    let writer = std::thread::spawn(move || mssql_exec_once(&tx));
    wait_visible(
        &format!("SELECT COUNT(*) FROM {table} WITH (NOLOCK) WHERE v = 2"),
        "the writer's row lock",
    );
    let out = rig.run();
    mssql_exec(&format!("INSERT INTO {release} VALUES (1);"));
    let said = String::from_utf8_lossy(&out.stderr).to_string();
    let held = writer.join().expect("writer thread");
    held.unwrap_or_else(|e| panic!("{e}"));
    assert!(
        said.contains("Lock request time out period exceeded"),
        "{said}"
    );
    assert_eq!(
        out.status.code(),
        Some(2),
        "a lock wait that timed out clears when the lock does: retryable\n{said}"
    );
}

/// Another session holding `table` against every reader; dropping it lets go. `None` on Oracle, whose reads wait for no lock.
pub(super) fn locked_against_readers(
    engine: SqlEngine,
    table: &str,
) -> Option<Box<dyn std::any::Any>> {
    match engine {
        SqlEngine::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
            ))
            .expect("lock the table");
            Some(Box::new(c))
        }
        SqlEngine::Mysql => {
            use mysql::prelude::Queryable as _;
            let mut c = mysql_connect();
            c.query_drop(format!("LOCK TABLES {table} WRITE"))
                .expect("lock the table");
            Some(Box::new(c))
        }
        SqlEngine::Mssql => Some(Box::new(MssqlOpenTransaction::holding(&format!(
            "UPDATE {table} WITH (TABLOCKX) SET payload = 0 WHERE id = 1"
        )))),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => None,
    }
}

/// Creates the view `slow` of the collection `t` of `db`, each document of which takes the server 100 ms.
pub(crate) fn slow_view(m: &MongoTest, db: &str) {
    let busy = "function() { var t = Date.now(); while (Date.now() - t < 100) {} return true; }";
    let slow = mongodb::bson::doc! { "$function": { "body": busy, "args": [], "lang": "js" } };
    let view = mongodb::bson::doc! { "create": "slow", "viewOn": "t", "pipeline": [{ "$match": { "$expr": slow } }] };
    m.run_command_on(db, view).expect("the slow view");
}

/// A view whose documents take the server five seconds together is read whole without a written limit, and stops at one of a second.
fn a_collection_read_keeps_its_time_limit() {
    let db = unique_name("sc_limit");
    let _guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    let m = MongoTest::connect(MONGO_PORT, &db);
    m.seed_int_id("t", 50);
    slow_view(&m, &db);
    let rig = Rig::mongo_batch("slow").source_url(&MongoTest::url(MONGO_PORT, &db));
    rig.run_ok();
    let out = rig
        .export_line("tuning: {statement_timeout_s: 1, max_retries: 0}")
        .run();
    assert_refused(&out, Refused::by_code("RIVET_SOURCE_STATEMENT_TIMEOUT", 1));
}

/// The operator-contract row `time_limits_hold_for_every_statement` on the source `kind`; a run still going after 15 s is killed and fails the cell.
fn every_statement_of_a_run_keeps_the_time_limits(kind: SourceType) {
    needs_source::<()>(kind);
    let LiveSource::Sql(e) = LiveSource::of(kind) else {
        return a_collection_read_keeps_its_time_limit();
    };
    let columns = format!("id {} PRIMARY KEY, payload INT NOT NULL", e.range_int());
    let (table, _guard) = e.create("limits", &columns);
    e.insert_rows(&table, "id, payload", 1..=20_000, |i| format!("({i}, {i})"));
    let bound = std::time::Duration::from_secs(15);
    let stops_as = |command: &str, rig: Rig, exit: i32, code: Option<&str>, what: &str| {
        let out = rig
            .cli_bounded(&[command], &[], bound)
            .unwrap_or_else(|| panic!("{what}: the run outlived its 1 s limit by far"));
        assert_eq!(
            out.status.code(),
            Some(exit),
            "{what}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            code.is_none_or(|c| said.contains(&format!("[{c}]"))),
            "{what}: the stop must name {code:?}\n{said}"
        );
    };
    let stops = |rig: Rig, exit: i32, code: Option<&str>, what: &str| {
        stops_as("run", rig, exit, code, what);
    };
    let silent = format!(
        "SELECT COUNT(*) AS id FROM {table} a CROSS JOIN {table} b WHERE a.payload + b.payload > a.id"
    );
    let limit = ["tuning: {statement_timeout_s: 1, max_retries: 0}"];
    stops(
        e.staged(e.rig(&table).query(&silent), "full", &limit),
        1,
        Some("RIVET_SOURCE_STATEMENT_TIMEOUT"),
        "a query that sends no row",
    );
    for command in ["run", "check"] {
        let cut = [limit[0], "chunk_column: id", "chunk_size: 1000"];
        stops_as(
            command,
            e.staged(e.rig(&table).query(&silent), "chunked", &cut),
            1,
            Some("RIVET_SOURCE_STATEMENT_TIMEOUT"),
            &format!("{command}: the bounds of a chunk key no index answers"),
        );
    }
    let Some(held) = locked_against_readers(e, &table) else {
        return;
    };
    let waits = "tuning: {lock_timeout_s: 1, max_retries: 0}";
    for (mode, lines) in [
        ("full", vec![waits]),
        ("chunked", vec![waits, "chunk_by_key: id"]),
    ] {
        stops(e.staged(e.rig(&table), mode, &lines), 2, None, mode);
    }
    outwaits_a_lock_no_limit_is_written_for(e, &table, held);
}

/// The days of a `partition_by` wait for the lock `held` past the default limit of 30 s, and the run delivers.
fn outwaits_a_lock_no_limit_is_written_for(
    e: SqlEngine,
    table: &str,
    held: Box<dyn std::any::Any>,
) {
    let out = tempfile::tempdir().expect("a folder for the partitions");
    let dated = format!("SELECT id, CAST('2026-01-01' AS DATE) AS d FROM {table}");
    let lines = ["partition_by: d", "tuning: {max_retries: 0}"];
    let rig = e.staged(e.rig(table).query(&dated), "full", &lines);
    let rig = rig.dest_path(out.path().join("{partition}"));
    let run = rig.spawn_mid_run(&[], |_| true);
    std::thread::sleep(std::time::Duration::from_secs(33));
    drop(held);
    let out = run.wait_with_output().expect("the run ends");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "a config without a limit waits:\n{said}"
    );
}

/// The operator-contract row `unknown_function_named_for_a_resolver_is_not_retried` on the source `kind`.
fn an_unknown_function_named_for_a_resolver_is_not_retried(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            an_unknown_function_is_not_retried(engine, &FUNCTIONS_NAMED_FOR_A_RESOLVER);
        }
        LiveSource::Mongo => {
            let statements = FUNCTIONS_NAMED_FOR_A_RESOLVER
                .map(|word| (word.to_string(), format!("SELECT {word}(id) AS x FROM t")));
            mongo_refuses_each_query(&statements, "queries over unknown function names");
        }
    }
}

/// The port of a server that accepts every connection and never speaks, until it closes them all after `held`.
fn silent_server(held: std::time::Duration) -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
    let port = listener.local_addr().expect("its address").port();
    listener.set_nonblocking(true).expect("a polled listener");
    std::thread::spawn(move || {
        let until = std::time::Instant::now() + held;
        let mut clients = Vec::new();
        while std::time::Instant::now() < until {
            clients.extend(listener.accept().ok());
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    });
    port
}

/// `doctor` gives up a source that accepts the connection and never speaks within its login limit, and says that nothing answered. Fix cell of #1959 (postgres, mysql, oracle).
fn a_silent_server_is_given_up(kind: SourceType) {
    needs_source::<()>(kind);
    let (rig, scheme, login) = match LiveSource::of(kind) {
        LiveSource::Sql(e) => {
            let scheme = e.url().split_once("://").expect("a URL").0;
            (e.rig("sc_silent"), scheme.to_string(), "u:p@")
        }
        LiveSource::Mongo => (Rig::mongo_batch("sc_silent"), "mongodb".to_string(), ""),
    };
    let port = silent_server(std::time::Duration::from_secs(90));
    let server = format!("{login}127.0.0.1:{port}");
    let rig = rig
        .source_url(&format!("{scheme}://{server}/db"))
        .export_line("tuning: {max_retries: 0}");
    let asked = std::time::Instant::now();
    let out = rig.cli(&["doctor"]);
    let waited = asked.elapsed().as_secs();
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!out.status.success(), "{said}");
    assert!(waited < 75, "waited {waited} s\n{said}");
    assert!(
        said.contains(&format!("no answer from 127.0.0.1:{port}")),
        "{said}"
    );
    let run = rig.run();
    let ran = String::from_utf8_lossy(&run.stderr);
    assert!(!run.status.success(), "{ran}");
}

/// A run longer than rivet waits before it asks keeps to its one connection, whether the source answers page after page or rivet itself is at work between two batches.
fn a_busy_source_is_not_asked_aside(kind: SourceType) {
    const PAGES: i64 = 40;
    let LiveSource::Sql(engine) = LiveSource::of(kind) else {
        return;
    };
    let (table, _guard) = engine.range_table("busy");
    engine.insert(&table, 1..=PAGES * 10, 5, Some(7));
    let (small, _small) = engine.range_table("pausing");
    engine.insert(&small, 1..=15, 5, Some(7));
    let pages = [
        "chunk_by_key: id",
        "chunk_size: 10",
        "tuning: {batch_size: 10, throttle_ms: 1000, max_retries: 0}",
    ];
    let pause = ["tuning: {batch_size: 10, throttle_ms: 33000, max_retries: 0}"];
    std::thread::scope(|runs| {
        for rig in [
            engine.staged(engine.rig(&table), "chunked", &pages),
            engine.staged(engine.rig(&small), "full", &pause),
        ] {
            runs.spawn(move || {
                let (rig, forward) = rig.behind_a_forward();
                let began = std::time::Instant::now();
                rig.run_ok();
                let took = began.elapsed().as_secs();
                assert!(
                    took > 32,
                    "the run took {took} s, too short to be asked about"
                );
                assert_eq!(forward.accepted(), 1, "connections in {took} s");
            });
        }
    });
}

/// A read whose server says nothing for longer than rivet waits before it asks delivers every row while the server still answers a login; once the server is gone the run ends retryable within two minutes, and a rerun delivers. Fix cell of #2135 (postgres, mysql, mssql, oracle).
fn a_silent_read_ends_only_with_its_server(kind: SourceType) {
    const ROWS: i64 = 5000;
    const HELD_AFTER: usize = 48 * 1024;
    let seeded = seeded_full(kind, ROWS);
    let direct = seeded.rig.export_line("tuning: {max_retries: 0}");
    let (rig, slow) = direct.behind_a_forward();
    slow.hold_answers_after(HELD_AFTER);
    let (run, ()) = rig
        .beside_a_live_run(
            &[],
            |_| slow.holds_an_answer(),
            |_| {
                let held = std::time::Instant::now();
                a_busy_source_is_not_asked_aside(kind);
                let left = std::time::Duration::from_secs(45).saturating_sub(held.elapsed());
                std::thread::sleep(left);
                slow.let_answers_through();
            },
        )
        .answered_while_alive();
    let said = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "a slow server is waited for: {said}");

    let (rig, lost) = rig.behind_a_forward();
    lost.hold_answers_after(HELD_AFTER);
    let mut run = rig.spawn_mid_run(&[], |_| lost.holds_an_answer());
    lost.refuse_new_connections();
    lost.hold_answers_after(0);
    let gone = std::time::Instant::now();
    while std::process::Child::try_wait(&mut run)
        .expect("try_wait")
        .is_none()
    {
        if gone.elapsed().as_secs() >= 120 {
            run.kill().expect("end the run");
            panic!("still waits for a lost server after 120 s");
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let waited = gone.elapsed().as_secs();
    let run = run.wait_with_output().expect("reap the run");
    let said = String::from_utf8_lossy(&run.stderr);
    assert_eq!(run.status.code(), Some(2), "waited {waited} s\n{said}");

    rig.source_url_through(&slow).run_ok();
}

/// A small read that splits a SQL Server table by key and meets a lock is stopped by the setting's code; the run after the lock delivers every row once. Fix cell of #1848.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_split_read_stopped_at_its_budget_names_the_setting() {
    let (_mssql, _duckdb) = needs::<(Mssql, DuckDb)>();
    let e = SqlEngine::Mssql;
    let (table, _guard) = e.create("split_limit", "id BIGINT PRIMARY KEY, payload INT NOT NULL");
    e.insert_rows(&table, "id, payload", 1..=100, |i| format!("({i}, {i})"));
    let lines = [
        "chunk_by_key: id",
        "keyset_incremental: true",
        "chunk_checkpoint: true",
        "chunk_size: 10",
        "parallel: 2",
        "tuning: {statement_timeout_s: 1, max_retries: 0}",
    ];
    let rig = e.staged(e.rig(&table), "chunked", &lines);
    rig.run_ok();
    e.insert_rows(&table, "id, payload", 101..=200, |i| format!("({i}, {i})"));
    let held = locked_against_readers(e, &table);
    let out = rig
        .run_with_envs_bounded(&[], std::time::Duration::from_secs(30))
        .expect("the split read waits for the lock past its limit of 1 s");
    assert_refused(&out, Refused::by_code("RIVET_SOURCE_STATEMENT_TIMEOUT", 1));
    drop(held);
    rig.run_ok();
    assert_eq!(total_parquet_rows(&rig.out_dir()), 200);
}

/// A PostgreSQL query whose start alone outlasts `statement_timeout_s` is stopped by the setting's code. Fix cell of #1970.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_limit_that_expires_before_the_first_row_names_the_setting() {
    let _pg = needs::<Postgres>();
    let slow = [32_177, 32_176, 32_175].map(|n| format!("factorial({n}) > 0"));
    let out = Rig::pg_batch("sc_slow_start")
        .query(&format!("SELECT {} AS id", slow.join(" AND ")))
        .source_line("tuning: {statement_timeout_s: 1, max_retries: 0}")
        .run();
    assert_refused(&out, Refused::by_code("RIVET_SOURCE_STATEMENT_TIMEOUT", 1));
}

/// A `max_file_size` rivet cannot read is refused with what is wrong with it, not only with its text. Fix cell of #1936.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_refused_file_size_says_what_is_wrong_with_it() {
    let _pg = needs::<Postgres>();
    for (size, why) in [("10XB", "KB/MB/GB"), ("-5MB", "at least 1 byte")] {
        let out = Rig::pg_batch("orders")
            .export_line(&format!("max_file_size: {size}"))
            .run();
        assert_refused(&out, Refused::by_code("RIVET_CONFIG_VALUE_OUT_OF_RANGE", 1));
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(said.contains(why), "{said}");
    }
}

/// `doctor` over a store nobody listens at blames the connection, whatever words the operator's prefix holds, and the same prefix at a live store delivers. Fix cell of #1786.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_prefix_named_for_a_failure_is_not_the_stores_answer() {
    let _stand = needs::<((Postgres, DuckDb), (Minio, FakeGcs, Azurite))>();
    let (table, _guard) = SqlEngine::Pg.table("sc_prefix");
    let (host, _) = MINIO_ENDPOINT.rsplit_once(':').expect("a port");
    let nobody = format!("{host}:{}", rivet_core::facade::test_stub::CLOSED_PORT);
    ensure_minio_bucket("sc-prefix");
    ensure_gcs_bucket("sc-prefix");
    ensure_azure_container("sc-prefix");
    type Store = (&'static str, &'static str, fn(Rig, &str, &str) -> Rig);
    let stores: [Store; 3] = [
        ("S3", MINIO_ENDPOINT, |r, p, at| {
            r.dest_s3("sc-prefix", p, at)
        }),
        ("GCS", FAKE_GCS_ENDPOINT, |r, p, at| {
            r.dest_gcs("sc-prefix", p, at)
        }),
        ("Azure", AZURITE_ENDPOINT, |r, p, at| {
            r.dest_azure_at("sc-prefix", p, at)
        }),
    ];
    let keys = [
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
        ("RIVET_TEST_AZURITE_KEY", AZURITE_KEY),
    ];
    for (store, live, at) in stores {
        for prefix in ["token_events", "day403", "n404"] {
            let rig = at(SqlEngine::Pg.rig(&table), prefix, &nobody);
            let out = rig.cli_env(&["doctor"], &keys);
            let said = String::from_utf8_lossy(&out.stdout);
            assert!(!out.status.success(), "{store} {prefix}\n{said}");
            assert!(
                said.contains("connectivity error"),
                "{store} under {prefix}/ is unreachable\n{said}"
            );
            let reached = at(SqlEngine::Pg.rig(&table), prefix, live);
            let both = reached.run_after_env(&["doctor"], &[], &keys, Pairing::SameRefusal);
            assert!(both.green, "{store} under {prefix}/ is reachable");
        }
    }
}

/// The operator-contract row `unresolvable_host_is_retryable` on the source `kind`.
fn an_unresolvable_source_host_exits_retryable(kind: SourceType) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            an_unresolvable_sql_host_exits_retryable(engine);
        }
        LiveSource::Mongo => {
            let _mongo = needs::<Mongo>();
            an_unresolvable_host_exits_retryable(
                Rig::mongo_batch("sc_dns")
                    .source_url(&format!(
                        "mongodb://{UNRESOLVABLE_HOST}:27017/rivet?serverSelectionTimeoutMS=2000"
                    ))
                    .source_line("tls: { mode: disable }"),
            );
        }
    }
}

/// A good ClickHouse load of one Postgres row, then the `load:` url swapped for `url`: the exit and text of the next `rivet load`.
fn clickhouse_load_after_swapping_url(label: &str, url: &str) -> (Option<i32>, String) {
    let e = SqlEngine::Pg;
    WarehouseKind::ClickHouse.needs_source::<()>(e.source_type());
    let w = Warehouse::of(WarehouseKind::ClickHouse, label).expect("the stand's ClickHouse");
    let (table, _guard) = e.create(label, "id INT PRIMARY KEY, v INT NOT NULL");
    e.exec(&format!("INSERT INTO {table} VALUES (1, 1)"));
    let mut rig = w.shape(e.rig(&table), "id");
    rig.run_ok();
    w.load(&rig);
    w.repoint_clickhouse_url(&mut rig, "id", url);
    let out = rig.load_args_env(&[], &w.load_envs());
    (
        out.status.code(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_clickhouse_load_to_an_unresolvable_host_exits_retryable() {
    let (_pg, _clickhouse, _gcs) = needs::<(Postgres, ClickHouse, FakeGcs)>();
    let url = format!("https://{UNRESOLVABLE_HOST}:8443");
    let (code, said) = clickhouse_load_after_swapping_url("chdns", &url);
    assert_eq!(code, Some(2), "{said}");
    assert!(
        said.contains(&format!("cannot resolve host `{UNRESOLVABLE_HOST}`")),
        "{said}"
    );
    assert!(said.contains("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"), "{said}");
    assert!(!said.contains("RIVET_SOURCE_CONNECT_FAILED"), "{said}");
}

/// The URL of a loopback server that answers every request with the HTTP status `status`.
fn answering_http_url(status: u16) -> String {
    use std::io::{Read as _, Write as _};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    std::thread::spawn(move || {
        for mut conn in listener.incoming().flatten() {
            let _read = conn.read(&mut [0_u8; 4096]);
            let _sent = write!(
                conn,
                "HTTP/1.1 {status} x\r\nConnection: close\r\nContent-Length: 2\r\n\r\nno"
            );
        }
    });
    url
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_clickhouse_load_that_reaches_no_server_keeps_its_exit() {
    let (_pg, clickhouse, _gcs) = needs::<(Postgres, ClickHouse, FakeGcs)>();
    let (code, said) = clickhouse_load_after_swapping_url("chneigh", "http://127.0.0.1:1");
    assert_eq!(code, Some(CLICKHOUSE_REFUSED_EXIT), "refused\n{said}");
    assert!(
        said.contains("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"),
        "refused\n{said}"
    );
    assert!(
        !said.contains("RIVET_SOURCE_CONNECT_FAILED"),
        "refused\n{said}"
    );
    let (code, said) = clickhouse_load_after_swapping_url(
        "chtls",
        &clickhouse.url().replacen("http://", "https://", 1),
    );
    assert_eq!(code, Some(CLICKHOUSE_TLS_EXIT), "tls\n{said}");
    assert!(!said.contains("RIVET_SOURCE_CONNECT_FAILED"), "tls\n{said}");
    for status in [429, 502, 503, 504] {
        let (code, said) =
            clickhouse_load_after_swapping_url("chbusy", &answering_http_url(status));
        assert_eq!(code, Some(CLICKHOUSE_BUSY_EXIT), "{status}\n{said}");
        assert!(
            said.contains("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"),
            "{status}\n{said}"
        );
    }
    let (code, said) = clickhouse_load_after_swapping_url("chgood", &clickhouse.url());
    assert_eq!(code, Some(0), "good\n{said}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_clickhouse_load_to_an_untrusted_certificate_names_its_own_keys() {
    let (_pg, _clickhouse, _gcs) = needs::<(Postgres, ClickHouse, FakeGcs)>();
    let (code, said) = clickhouse_load_after_swapping_url("chcert", &self_signed_https_url());
    assert_eq!(code, Some(CLICKHOUSE_TLS_EXIT), "{said}");
    assert!(said.contains("RIVET_LOAD_WAREHOUSE_REJECTED"), "{said}");
    assert!(!said.contains("RIVET_SOURCE_CONNECT_FAILED"), "{said}");
    assert!(said.contains("`load.ca_file`"), "{said}");
    assert!(said.contains("`load.allow_plaintext: true`"), "{said}");
    assert!(!said.contains("`tls."), "{said}");
    assert!(!said.contains("retrying will not help"), "{said}");
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn an_unresolvable_state_host_exits_as_an_unresolvable_source_host_does() {
    let e = SqlEngine::Pg;
    e.alive();
    let (table, _guard) = e.create("sc_state_dns", "id INT PRIMARY KEY");
    e.exec(&format!("INSERT INTO {table} VALUES (1)"));
    let source = e
        .rig(&table)
        .source_url(&e.url().replace("127.0.0.1", UNRESOLVABLE_HOST))
        .source_line("tls: { mode: disable }")
        .run();
    let state_url =
        format!("postgresql://rivet:rivet@{UNRESOLVABLE_HOST}:5432/rivet?sslmode=disable");
    let state = e
        .rig(&table)
        .run_args_env(&[], &[("RIVET_STATE_URL", state_url.as_str())]);
    let said = String::from_utf8_lossy(&state.stderr);
    assert_eq!(
        state.status.code(),
        source.status.code(),
        "state host vs source host\n{said}"
    );
    assert_eq!(state.status.code(), Some(2), "{said}");
    assert!(said.contains("RIVET_STATE_BACKEND_FAILED"), "{said}");
    assert!(
        said.contains(&format!("cannot resolve host `{UNRESOLVABLE_HOST}`")),
        "{said}"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_relation_exits_by_its_code_whatever_its_name_holds_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_missing_relation_exits_by_its_code_whatever_its_name_holds(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_relation_exits_by_its_code_whatever_its_name_holds_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_missing_relation_exits_by_its_code_whatever_its_name_holds(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_relation_exits_by_its_code_whatever_its_name_holds_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_missing_relation_exits_by_its_code_whatever_its_name_holds(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_relation_exits_by_its_code_whatever_its_name_holds_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_missing_relation_exits_by_its_code_whatever_its_name_holds(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_relation_exits_by_its_code_whatever_its_name_holds_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_missing_relation_exits_by_its_code_whatever_its_name_holds(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_column_exits_by_its_code_whatever_its_name_holds_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_missing_column_exits_by_its_code_whatever_its_name_holds(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_column_exits_by_its_code_whatever_its_name_holds_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_missing_column_exits_by_its_code_whatever_its_name_holds(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_column_exits_by_its_code_whatever_its_name_holds_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_missing_column_exits_by_its_code_whatever_its_name_holds(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_column_exits_by_its_code_whatever_its_name_holds_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_missing_column_exits_by_its_code_whatever_its_name_holds(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_missing_column_exits_by_its_code_whatever_its_name_holds_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_missing_column_exits_by_its_code_whatever_its_name_holds(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unknown_function_named_for_a_resolver_is_not_retried_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unknown_function_named_for_a_resolver_is_not_retried(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unknown_function_named_for_a_resolver_is_not_retried_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unknown_function_named_for_a_resolver_is_not_retried(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unknown_function_named_for_a_resolver_is_not_retried_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unknown_function_named_for_a_resolver_is_not_retried(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unknown_function_named_for_a_resolver_is_not_retried_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unknown_function_named_for_a_resolver_is_not_retried(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unknown_function_named_for_a_resolver_is_not_retried_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_unknown_function_named_for_a_resolver_is_not_retried(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_error_quoting_a_resolver_phrase_is_not_retried_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_error_quoting_a_resolver_phrase_is_not_retried(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_error_quoting_a_resolver_phrase_is_not_retried_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_error_quoting_a_resolver_phrase_is_not_retried(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_error_quoting_a_resolver_phrase_is_not_retried_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_error_quoting_a_resolver_phrase_is_not_retried(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_error_quoting_a_resolver_phrase_is_not_retried_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_error_quoting_a_resolver_phrase_is_not_retried(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_error_quoting_a_resolver_phrase_is_not_retried_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_error_quoting_a_resolver_phrase_is_not_retried(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_server_refusal_quoting_a_resolver_phrase_exits_final_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_server_refusal_quoting_a_resolver_phrase_exits_final(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_server_refusal_quoting_a_resolver_phrase_exits_final_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_server_refusal_quoting_a_resolver_phrase_exits_final(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_server_refusal_quoting_a_resolver_phrase_exits_final_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_server_refusal_quoting_a_resolver_phrase_exits_final(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_server_refusal_quoting_a_resolver_phrase_exits_final_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_server_refusal_quoting_a_resolver_phrase_exits_final(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_server_refusal_quoting_a_resolver_phrase_exits_final_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_server_refusal_quoting_a_resolver_phrase_exits_final(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unresolvable_source_host_exits_retryable_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    an_unresolvable_source_host_exits_retryable(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unresolvable_source_host_exits_retryable_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    an_unresolvable_source_host_exits_retryable(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unresolvable_source_host_exits_retryable_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    an_unresolvable_source_host_exits_retryable(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unresolvable_source_host_exits_retryable_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    an_unresolvable_source_host_exits_retryable(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_unresolvable_source_host_exits_retryable_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    an_unresolvable_source_host_exits_retryable(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_server_is_given_up_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_silent_server_is_given_up(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_server_is_given_up_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_silent_server_is_given_up(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_server_is_given_up_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_silent_server_is_given_up(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_server_is_given_up_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_silent_server_is_given_up(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_server_is_given_up_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_silent_server_is_given_up(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_read_ends_only_with_its_server_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_silent_read_ends_only_with_its_server(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_read_ends_only_with_its_server_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_silent_read_ends_only_with_its_server(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_read_ends_only_with_its_server_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_silent_read_ends_only_with_its_server(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_read_ends_only_with_its_server_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_silent_read_ends_only_with_its_server(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_silent_read_ends_only_with_its_server_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_silent_read_ends_only_with_its_server(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn time_limits_hold_for_every_statement_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_statement_of_a_run_keeps_the_time_limits(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn time_limits_hold_for_every_statement_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_statement_of_a_run_keeps_the_time_limits(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn time_limits_hold_for_every_statement_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_statement_of_a_run_keeps_the_time_limits(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn time_limits_hold_for_every_statement_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_statement_of_a_run_keeps_the_time_limits(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn time_limits_hold_for_every_statement_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    every_statement_of_a_run_keeps_the_time_limits(SourceType::Mongo)
}

// @generated end

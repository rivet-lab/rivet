//! Cells for guarantees the docs state in so many words and no test held: one generator per
//! sentence, one cell per engine the sentence covers. A cell asserts what the sentence says; one
//! that fails today is an `open_defect_*` cell acknowledged in dev/release_oracle/known_red.py.
//!
//! Oracles: the destination re-read file by file, the plan artifact as written, and a TCP
//! listener standing where the source would be.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::common::need::*;
use crate::common::*;

const ROWS: i64 = 12;
const MONGO_PORT: u16 = 27017;

/// Every file under `dir` whose name satisfies `keep`, sorted.
fn files_under(dir: &Path, keep: &dyn Fn(&str) -> bool) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if keep(&p.file_name().unwrap_or_default().to_string_lossy()) {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

/// The `(status, declared parts)` of every run-unique manifest under `dir`.
fn run_unique_manifests(dir: &Path) -> Vec<(String, usize)> {
    files_under(dir, &|n| n.starts_with("manifest-") && n.ends_with(".json"))
        .iter()
        .map(|p| {
            let m: serde_json::Value = serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap();
            (
                m["status"].as_str().unwrap().to_string(),
                m["parts"].as_array().unwrap().len(),
            )
        })
        .collect()
}

/// The schema and the sorted rows of every part in `parts`, each cell as Arrow renders it.
fn events(parts: &[PathBuf]) -> (Vec<String>, Vec<Vec<String>>) {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let (mut schema, mut rows) = (Vec::new(), Vec::new());
    for part in parts {
        let file = std::fs::File::open(part).unwrap();
        for batch in ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap()
        {
            let b = batch.unwrap();
            schema = b
                .schema()
                .fields()
                .iter()
                .map(|f| format!("{}: {:?}", f.name(), f.data_type()))
                .collect();
            for r in 0..b.num_rows() {
                rows.push(
                    b.columns()
                        .iter()
                        .map(|c| arrow::util::display::array_value_to_string(c, r).unwrap())
                        .collect::<Vec<_>>(),
                );
            }
        }
    }
    rows.sort();
    (schema, rows)
}

/// A CDC run over two new rows killed at `hook`: the scenario, and the directory the killed run wrote into.
fn killed_cdc_run(mut s: CdcScenario, hook: &str) -> (CdcScenario, PathBuf) {
    s.rig.run_ok();
    let failed_dir = s.rig.resume_into_fresh_dest();
    s.insert(1);
    s.insert(2);
    s.settle();
    let failed = s.rig.run_with_envs(&[("RIVET_TEST_PANIC_AT", hook)]);
    assert!(!failed.status.success(), "fixture: the run dies at {hook}");
    (s, failed_dir)
}

/// docs/reference/cdc.md: a failed CDC run leaves its parts and no `manifest.json` / `_SUCCESS`,
/// and the event it wrote is re-delivered byte-identical by the next run.
fn a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike(s: CdcScenario) {
    let (mut s, failed_dir) = killed_cdc_run(s, "cdc_after_flush_before_ack");
    let parts = files_under(&failed_dir, &|n| n.ends_with(".parquet"));
    let (schema, written) = events(&parts);
    assert_eq!(
        written.len(),
        2,
        "a failed CDC run leaves its durable parts in the destination: {parts:?}"
    );
    assert_eq!(
        files_under(&failed_dir, &|n| n == "manifest.json" || n == "_SUCCESS"),
        Vec::<PathBuf>::new(),
        "a failed CDC run leaves no manifest.json and no _SUCCESS"
    );
    assert_eq!(
        run_unique_manifests(&failed_dir),
        vec![("running".to_string(), 0)],
        "a run killed before its first manifest leaves the running marker it wrote before its first part"
    );

    let again_dir = s.rig.resume_into_fresh_dest();
    s.rig.run_ok();
    let again = files_under(&again_dir, &|n| n.ends_with(".parquet"));
    assert_eq!(
        events(&again),
        (schema, written),
        "the re-delivered events are byte-identical to the ones the failed run wrote"
    );
}

/// The same sentence one step later: a run killed after its checkpoint and before the acknowledgement is a failed run too.
fn a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker(s: CdcScenario) {
    let (_s, failed_dir) = killed_cdc_run(s, "cdc_after_checkpoint_before_ack");
    assert_eq!(
        files_under(&failed_dir, &|n| n.ends_with(".parquet")).len(),
        1,
        "fixture: the killed run wrote its part"
    );
    assert_eq!(
        files_under(&failed_dir, &|n| n == "manifest.json" || n == "_SUCCESS"),
        Vec::<PathBuf>::new(),
        "a failed CDC run leaves no manifest.json and no _SUCCESS"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker(CdcScenario::pg_with(
        "guar_ack",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| r,
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker(CdcScenario::mysql_with(
        "guar_ack",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, _| r,
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker(CdcScenario::mssql_with(
        "guar_ack",
        "id BIGINT PRIMARY KEY, v BIGINT",
        |r, t| r.repoint(&format!("dbo.{t}")),
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker_mongo() {
    let _mongo_rs = needs::<MongoRs>();
    a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker(CdcScenario::mongo_with(
        "guar_ack",
        |r, _| r,
    ));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    a_cdc_run_killed_after_its_checkpoint_leaves_no_manifest_or_marker(CdcScenario::oracle_with(
        "guar_ack",
        |r, _| r,
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike(
        CdcScenario::pg_with("guar_fail", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| r),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike(
        CdcScenario::mysql_with("guar_fail", "id BIGINT PRIMARY KEY, v BIGINT", |r, _| r),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike(
        CdcScenario::mssql_with("guar_fail", "id BIGINT PRIMARY KEY, v BIGINT", |r, t| {
            r.repoint(&format!("dbo.{t}"))
        }),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike_mongo() {
    let _mongo_rs = needs::<MongoRs>();
    a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike(
        CdcScenario::mongo_with("guar_fail", |r, _| r),
    );
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike_oracle() {
    let _oracle = needs::<InTurn<Oracle>>();
    a_failed_cdc_run_leaves_parts_without_a_manifest_and_redelivers_them_alike(
        CdcScenario::oracle_with("guar_fail", |r, _| r),
    );
}

/// `url` with its host and port replaced by `127.0.0.1:<port>`.
fn at_port(url: &str, port: u16) -> String {
    let start = url
        .rfind('@')
        .map_or_else(|| url.find("://").expect("a URL") + 3, |at| at + 1);
    let rest = &url[start..];
    let end = rest.find(['/', '?', ';']).unwrap_or(rest.len());
    format!("{}127.0.0.1:{port}{}", &url[..start], &rest[end..])
}

/// A listener on a free local port that counts the connections it accepts and closes each at once.
fn recording_listener() -> (u16, Arc<AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(AtomicUsize::new(0));
    let count = seen.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            count.fetch_add(1, Ordering::SeqCst);
            drop(conn);
        }
    });
    (port, seen)
}

/// docs/cloud-destinations.md: `rivet validate` never queries the source. The verdict over a
/// complete export is the same with the source unreachable, and a listener standing where the
/// source would be records no connection from it.
fn validate_never_queries_the_source(mut rig: Rig, url: &str) {
    rig.run_ok();
    let verdict = |o: &std::process::Output| {
        (
            o.status.code(),
            String::from_utf8_lossy(&o.stdout).into_owned(),
        )
    };
    let honest = rig.cli(&["validate"]);
    assert_eq!(
        honest.status.code(),
        Some(0),
        "fixture: validate passes over the complete export\n{}",
        String::from_utf8_lossy(&honest.stderr)
    );

    let dead = at_port(url, rivet_core::facade::test_stub::CLOSED_PORT);
    rig.rebuilt(|r| r.source_url(&dead));
    assert_eq!(
        verdict(&rig.cli(&["validate"])),
        verdict(&honest),
        "validate gives the same verdict with the source unreachable"
    );

    let (port, seen) = recording_listener();
    let watched = at_port(url, port);
    rig.rebuilt(|r| r.source_url(&watched));
    let blind = rig.cli(&["validate"]);
    let during_validate = seen.load(Ordering::SeqCst);
    assert_eq!(
        verdict(&blind),
        verdict(&honest),
        "validate gives the same verdict with a listener in the source's place"
    );
    assert_eq!(
        during_validate, 0,
        "validate opened {during_validate} connection(s) to the source"
    );
    let check = rig.cli(&["check"]);
    assert!(
        seen.load(Ordering::SeqCst) > 0 && !check.status.success(),
        "fixture: a command that does read the source reaches the listener, so the zero above \
         is a measurement"
    );
}

/// A complete chunked export of a fresh `(id, v)` table on `engine`, unrun.
fn sql_export(engine: SqlEngine, tag: &str) -> (Rig, Box<dyn std::any::Any>) {
    engine.alive();
    let (table, guard) = engine.table(tag);
    engine.insert(&table, 1..=ROWS, 180, Some(10));
    (engine.rig(&table), guard)
}

/// A fresh database on the standalone MongoDB with `ROWS` documents in `t`: its URL and drop guard.
fn mongo_db(tag: &str) -> (String, MongoDbGuard) {
    let _mongo = needs::<Mongo>();
    let db = unique_name(tag);
    let guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    MongoTest::connect(MONGO_PORT, &db).seed_int_id("t", ROWS);
    (MongoTest::url(MONGO_PORT, &db), guard)
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn validate_never_queries_the_source_postgres() {
    let (rig, _guard) = sql_export(SqlEngine::Pg, "guar_val");
    validate_never_queries_the_source(rig, SqlEngine::Pg.url());
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn validate_never_queries_the_source_mysql() {
    let (rig, _guard) = sql_export(SqlEngine::Mysql, "guar_val");
    validate_never_queries_the_source(rig, SqlEngine::Mysql.url());
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn validate_never_queries_the_source_mssql() {
    let (rig, _guard) = sql_export(SqlEngine::Mssql, "guar_val");
    validate_never_queries_the_source(rig, SqlEngine::Mssql.url());
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn validate_never_queries_the_source_oracle() {
    let (rig, _guard) = sql_export(SqlEngine::Oracle, "guar_val");
    validate_never_queries_the_source(rig, SqlEngine::Oracle.url());
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_never_queries_the_source_mongo() {
    let (url, _guard) = mongo_db("guar_val");
    validate_never_queries_the_source(Rig::mongo_batch("t").source_url(&url), &url);
}

/// docs/reference/cli.md: the `RIVET_STATE_URL` value is not embedded in plan artifacts or config
/// files. A plan sealed under a state URL carries none of its database, its marker or its address.
fn a_sealed_plan_carries_no_state_url(rig: Rig) {
    let state = ScratchStateDb::new("guar_plan");
    let marker = unique_name("guar_state_marker");
    let url = format!("{}?application_name={marker}", state.url());
    let dir = tempfile::tempdir().unwrap();
    let plan = dir.path().join("plan.json");
    let out = rig.plan_json_env(&plan, &[], &[("RIVET_STATE_URL", &url)]);
    assert!(
        out.status.success(),
        "fixture: the plan seals\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let written: Vec<PathBuf> = files_under(rig.config_path().parent().unwrap(), &|n| {
        n.ends_with(".yaml") || n.ends_with(".json")
    })
    .into_iter()
    .chain([plan.clone()])
    .collect();
    let leaks: Vec<String> = written
        .iter()
        .flat_map(|f| {
            let text = std::fs::read_to_string(f).unwrap_or_default();
            [marker.as_str(), state.name.as_str(), "127.0.0.1:5433"]
                .into_iter()
                .filter(move |needle| text.contains(needle))
                .map(move |needle| format!("{}: {needle}", f.display()))
        })
        .collect();
    assert_eq!(
        leaks,
        Vec::<String>::new(),
        "the state URL reached a plan artifact or a config file"
    );
    assert!(
        std::fs::metadata(&plan).is_ok_and(|m| m.len() > 0),
        "fixture: the plan artifact was written and read"
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_sealed_plan_carries_no_state_url_postgres() {
    needs::<(Postgres, PostgresState)>();
    let (rig, _guard) = sql_export(SqlEngine::Pg, "guar_plan");
    a_sealed_plan_carries_no_state_url(rig);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_sealed_plan_carries_no_state_url_mysql() {
    needs::<(Mysql, PostgresState)>();
    let (rig, _guard) = sql_export(SqlEngine::Mysql, "guar_plan");
    a_sealed_plan_carries_no_state_url(rig);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_sealed_plan_carries_no_state_url_mssql() {
    needs::<(Mssql, PostgresState)>();
    let (rig, _guard) = sql_export(SqlEngine::Mssql, "guar_plan");
    a_sealed_plan_carries_no_state_url(rig);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_sealed_plan_carries_no_state_url_oracle() {
    needs::<(Oracle, PostgresState)>();
    let (rig, _guard) = sql_export(SqlEngine::Oracle, "guar_plan");
    a_sealed_plan_carries_no_state_url(rig);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sealed_plan_carries_no_state_url_mongo() {
    needs::<(Mongo, PostgresState)>();
    let (url, _guard) = mongo_db("guar_plan");
    a_sealed_plan_carries_no_state_url(Rig::mongo_batch("t").source_url(&url));
}

const WIRE_ROWS: u64 = 4000;
const WIRE_PAGE: u64 = 200;
const WIRE_PAGES: u64 = WIRE_ROWS / WIRE_PAGE;

/// The bytes of each answer the source gave to one request, over every connection through a [`wire_to`] forwarder.
type Answers = Arc<std::sync::Mutex<Vec<u64>>>;

/// Every byte the clients sent through a [`wire_to`] forwarder, in the order it read them.
type Asked = Arc<std::sync::Mutex<Vec<u8>>>;

/// Copy `from` to `to` on a thread, reporting each read to `seen` before it is passed on (a request closes the answer before the source can start the next one) and the end of the stream as an empty read.
fn pipe(
    mut from: std::net::TcpStream,
    mut to: std::net::TcpStream,
    mut seen: impl FnMut(&[u8]) + Send + 'static,
) {
    use std::io::{Read, Write};
    std::thread::spawn(move || {
        let mut buf = vec![0u8; 65536];
        while let Ok(n) = from.read(&mut buf) {
            if n == 0 {
                break;
            }
            seen(&buf[..n]);
            if to.write_all(&buf[..n]).is_err() {
                break;
            }
        }
        let _ = to.shutdown(std::net::Shutdown::Both);
        let _ = from.shutdown(std::net::Shutdown::Both);
        seen(&[]);
    });
}

/// A loopback forwarder to local `port`: its own port, the size of each answer the source gives through it, and what the clients sent.
fn wire_to(port: u16) -> (u16, Answers, Asked) {
    // DuckDB's MySQL reader, which the rig's oracle attaches with, refuses a port above 65353.
    let listener = std::iter::repeat_with(|| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .find(|l| l.local_addr().unwrap().port() <= 65353)
        .unwrap();
    let via = listener.local_addr().unwrap().port();
    let (answers, asked) = (Answers::default(), Asked::default());
    let (all, sent) = (answers.clone(), asked.clone());
    std::thread::spawn(move || {
        for down in listener.incoming().flatten() {
            let Ok(up) = std::net::TcpStream::connect(("127.0.0.1", port)) else {
                continue;
            };
            let open = Arc::new(AtomicUsize::new(0));
            let close = |all: &Answers, open: &AtomicUsize| {
                let answer = u64::try_from(open.swap(0, Ordering::SeqCst)).unwrap();
                if answer > 0 {
                    all.lock().unwrap().push(answer);
                }
            };
            let (asking, answered) = ((all.clone(), open.clone()), (all.clone(), open));
            let sent = sent.clone();
            pipe(
                down.try_clone().unwrap(),
                up.try_clone().unwrap(),
                move |read| {
                    if !read.is_empty() {
                        sent.lock().unwrap().extend_from_slice(read);
                        close(&asking.0, &asking.1);
                    }
                },
            );
            pipe(up, down, move |read| {
                if read.is_empty() {
                    close(&answered.0, &answered.1);
                } else {
                    answered.1.fetch_add(read.len(), Ordering::SeqCst);
                }
            });
        }
    });
    (via, answers, asked)
}

/// The portions a PostgreSQL client asked of each named portal: the Execute messages for `p<digits>`, a portal of one transaction.
fn portions_per_portal(asked: &[u8]) -> Vec<usize> {
    let mut runs = std::collections::BTreeMap::new();
    for at in asked
        .windows(6)
        .enumerate()
        .filter(|(_, w)| w[..4] == *b"E\0\0\0" && w[5] == b'p')
        .map(|(at, _)| at)
    {
        let name: Vec<u8> = asked[at + 6..]
            .iter()
            .copied()
            .take_while(u8::is_ascii_digit)
            .collect();
        let frame = 4 + 1 + name.len() + 1 + 4;
        if !name.is_empty() && usize::from(asked[at + 4]) == frame {
            *runs.entry(name).or_insert(0) += 1;
        }
    }
    runs.into_values().collect()
}

/// The longest single answer and the bytes of all of them.
fn longest_and_total(answers: &[u64]) -> (u64, u64) {
    (
        answers.iter().copied().max().unwrap_or(0),
        answers.iter().sum(),
    )
}

/// Whether the longest answer is one page of a `pages`-page read: at most half again over an even share of every byte the source sent.
fn is_one_page(longest: u64, total: u64, pages: u64) -> bool {
    longest * pages * 2 <= total * 3
}

/// What `mode: full` holds on the source in one statement: a `batch_size` page, a fetch array the driver sizes (measured at 4.5% and 7.5% of the table on two servers), or the table.
#[derive(Clone, Copy)]
enum Holds {
    OnePage,
    #[cfg(feature = "oracle")]
    LessThanHalf,
    TheTable,
}

/// Whether the longest answer carried more than half of every byte the source sent: the table in one statement, not a fetch at a time.
fn is_most_of_the_table(longest: u64, total: u64) -> bool {
    longest * 2 > total
}

/// Run `rig` with its source behind a forwarder to `port`: the size of each answer the source gave the rivet process and every byte the process sent, once the run delivered `WIRE_ROWS` rows.
fn a_run_on_the_wire(rig: Rig, url: &str, port: u16) -> (Vec<u64>, Vec<u8>) {
    let (via, answers, asked) = wire_to(port);
    let rig = rig.source_url(&at_port(url, via));
    let mut run = rig.spawn_args_env(&[], &[]);
    // The rig's oracle reads the source through the same URL before and after the process.
    answers.lock().unwrap().clear();
    std::process::Child::wait(&mut run).expect("rivet ran");
    let seen = (
        answers.lock().unwrap().clone(),
        asked.lock().unwrap().clone(),
    );
    assert!(
        run.wait().expect("rivet ran").success(),
        "fixture: the run succeeds"
    );
    let rows = events(&files_with_extension(&rig.out_dir(), "parquet"))
        .1
        .len();
    assert_eq!(
        rows,
        usize::try_from(WIRE_ROWS).unwrap(),
        "fixture: the run read the table"
    );
    seen
}

/// The longest answer the source gave a run of `rig` behind a forwarder to `port`, and the bytes of all of them.
fn longest_answer_of_a_run(rig: Rig, url: &str, port: u16) -> (u64, u64) {
    let (longest, total) = longest_and_total(&a_run_on_the_wire(rig, url, port).0);
    eprintln!("longest answer {longest} of {total} bytes");
    assert!(
        total > WIRE_ROWS * 8,
        "fixture: the forwarder carried the table ({total} bytes)"
    );
    (longest, total)
}

/// A fresh `WIRE_ROWS`-row table on `engine`, every row the same width on the wire.
fn wire_table(engine: SqlEngine) -> (String, Box<dyn std::any::Any>) {
    engine.alive();
    let (table, guard) = engine.range_table("guar_page");
    for lo in (1000..1000 + i64::try_from(WIRE_ROWS).unwrap()).step_by(500) {
        engine.insert(&table, lo..=lo + 499, 180, Some(10));
    }
    (table, guard)
}

/// docs/why/source-safe-under-load.md: the longest query rivet holds open on the source is a
/// single page. Each paged shape reads a 20-page table through a forwarder; no single answer of
/// the source may be longer than one page's share of the bytes it sent.
fn the_longest_statement_of_a_paged_export_is_one_page(engine: SqlEngine) {
    let (table, _guard) = wire_table(engine);
    let size = format!("chunk_size: {WIRE_PAGE}");
    for key in ["chunk_by_key: id", "chunk_column: id"] {
        let rig = engine.staged(engine.rig(&table), "chunked", &[key, &size]);
        let (longest, total) = longest_answer_of_a_run(rig, engine.url(), engine.default_port());
        assert!(
            is_one_page(longest, total, WIRE_PAGES),
            "{key}: the longest statement held on the source answered {longest} of {total} \
             bytes, more than one page of {WIRE_PAGES}"
        );
    }
}

/// docs/partitioning.md against the same sentence: what `mode: full` holds on the source. An
/// engine read through a portal answers one portion at a time; the others answer the whole table
/// to a single statement.
fn mode_full_documents_the_longest_statement_it_holds(engine: SqlEngine, holds: Holds) {
    let (table, _guard) = wire_table(engine);
    let rig = engine
        .rig(&table)
        .export_line(&format!("tuning: {{batch_size: {WIRE_PAGE}}}"));
    let (longest, total) = longest_answer_of_a_run(rig, engine.url(), engine.default_port());
    let held = match holds {
        Holds::OnePage => is_one_page(longest, total, WIRE_PAGES),
        #[cfg(feature = "oracle")]
        Holds::LessThanHalf => !is_most_of_the_table(longest, total),
        Holds::TheTable => is_most_of_the_table(longest, total),
    };
    assert!(
        held,
        "mode: full answered {longest} of {total} bytes to its longest statement"
    );
}

/// docs/why/source-safe-under-load.md: on PostgreSQL `mode: full` reads the whole table inside
/// one transaction, and a chunked export opens one per page. Counted in what the rivet process
/// sent: its portals, each alive in one transaction only, and the portions asked of each.
#[test]
#[ignore = "live: requires docker compose postgres"]
fn mode_full_reads_in_one_transaction_and_chunked_in_one_per_page_postgres() {
    let engine = SqlEngine::Pg;
    let (table, _guard) = wire_table(engine);
    let full = engine
        .rig(&table)
        .export_line(&format!("tuning: {{batch_size: {WIRE_PAGE}}}"));
    let asked = a_run_on_the_wire(full, engine.url(), engine.default_port()).1;
    let per = portions_per_portal(&asked);
    assert!(
        per.len() == 1 && u64::try_from(per[0]).unwrap() >= WIRE_PAGES,
        "mode: full read the table in {} transactions of {per:?} portions, \
         not in one holding all {WIRE_PAGES} pages",
        per.len()
    );
    let size = format!("chunk_size: {WIRE_PAGE}");
    for key in ["chunk_by_key: id", "chunk_column: id"] {
        let rig = engine.staged(engine.rig(&table), "chunked", &[key, &size]);
        let asked = a_run_on_the_wire(rig, engine.url(), engine.default_port()).1;
        let per = portions_per_portal(&asked);
        assert!(
            u64::try_from(per.len()).unwrap() >= WIRE_PAGES,
            "{key}: {} transactions for {WIRE_PAGES} pages, not one per page ({per:?})",
            per.len()
        );
    }
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn the_longest_statement_of_a_paged_export_is_one_page_postgres() {
    the_longest_statement_of_a_paged_export_is_one_page(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn the_longest_statement_of_a_paged_export_is_one_page_mysql() {
    the_longest_statement_of_a_paged_export_is_one_page(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn the_longest_statement_of_a_paged_export_is_one_page_mssql() {
    the_longest_statement_of_a_paged_export_is_one_page(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn the_longest_statement_of_a_paged_export_is_one_page_oracle() {
    the_longest_statement_of_a_paged_export_is_one_page(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn mode_full_documents_the_longest_statement_it_holds_postgres() {
    mode_full_documents_the_longest_statement_it_holds(SqlEngine::Pg, Holds::OnePage);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn mode_full_documents_the_longest_statement_it_holds_mysql() {
    mode_full_documents_the_longest_statement_it_holds(SqlEngine::Mysql, Holds::TheTable);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn mode_full_documents_the_longest_statement_it_holds_mssql() {
    mode_full_documents_the_longest_statement_it_holds(SqlEngine::Mssql, Holds::TheTable);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn mode_full_documents_the_longest_statement_it_holds_oracle() {
    mode_full_documents_the_longest_statement_it_holds(SqlEngine::Oracle, Holds::LessThanHalf);
}

/// A fresh database on the standalone MongoDB with `WIRE_ROWS` documents of `pad` bytes in `t`: its URL and drop guard.
fn wire_collection(pad: usize) -> (String, MongoDbGuard) {
    let _mongo = needs::<Mongo>();
    let db = unique_name("guar_page");
    let guard = MongoDbGuard {
        port: MONGO_PORT,
        db: db.clone(),
    };
    MongoTest::connect(MONGO_PORT, &db).append_padded(
        "t",
        1..=usize::try_from(WIRE_ROWS).unwrap(),
        pad,
    );
    (MongoTest::url(MONGO_PORT, &db), guard)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_longest_statement_of_a_paged_export_is_one_page_mongo() {
    // 2 kB documents: a page outweighs the server's status answers.
    let (url, _guard) = wire_collection(2000);
    let rig = Rig::mongo_batch("t").mongo(&format!("page_size: {WIRE_PAGE}"));
    let (longest, total) = longest_answer_of_a_run(rig, &url, MONGO_PORT);
    assert!(
        is_one_page(longest, total, WIRE_PAGES),
        "page_size: the longest statement held on the source answered {longest} of {total} \
         bytes, more than one page of {WIRE_PAGES}"
    );
}

/// The most a MongoDB server puts in one reply (16 MiB of documents and its envelope).
const MONGO_REPLY: u64 = 16 * 1024 * 1024 + 64 * 1024;

/// MongoDB sets no cursor batch size: `mode: full` holds one server reply of up to 16 MiB per statement, neither a `batch_size` page nor the collection.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mode_full_documents_the_longest_statement_it_holds_mongo() {
    let (url, _guard) = wire_collection(10_000);
    let rig = Rig::mongo_batch("t").export_line(&format!("tuning: {{batch_size: {WIRE_PAGE}}}"));
    let (longest, total) = longest_answer_of_a_run(rig, &url, MONGO_PORT);
    assert!(
        total > 2 * MONGO_REPLY
            && longest <= MONGO_REPLY
            && !is_one_page(longest, total, WIRE_PAGES),
        "mode: full answered {longest} of {total} bytes to its longest statement"
    );
}

/// docs/concepts.md: Postgres session state is never leaked into the pool. Each batch shape, `check` and
/// `doctor` run twice through a transaction-mode pooler with one server connection, and leave every
/// setting of that connection, and where it was set, as they found it.
#[test]
#[ignore = "live: requires docker compose --profile pool up -d pgbouncer (transaction mode, pool_size=1)"]
fn every_batch_shape_through_a_transaction_pooler_leaves_its_session_as_it_was_postgres() {
    let alone = pgbouncer_alone();
    let engine = SqlEngine::Pg;
    let (table, _guard) = engine.range_table("guar_pool");
    engine.insert(&table, 1..=ROWS, 180, Some(10));
    let before = pooled_session_without_set_formats(&alone);
    let shapes: [(&str, &[&str]); 4] = [
        ("full", &[]),
        ("chunked", &["chunk_by_key: id", "chunk_size: 5"]),
        ("chunked", &["chunk_column: id", "chunk_size: 5"]),
        ("incremental", &["cursor_column: id"]),
    ];
    for (mode, lines) in shapes {
        let dest = tempfile::tempdir().unwrap();
        let export = unique_name("guar_pool_exp");
        let rig = engine
            .staged(engine.rig(&table).export_named(&export), mode, lines)
            .source_url(&alone.url())
            .export_line("tuning: {statement_timeout_s: 300, lock_timeout_s: 30}")
            .dest_path(dest.path().to_path_buf());
        for cycle in 1..=2 {
            rig.run_ok();
            if cycle == 1 {
                assert_eq!(
                    read_ids(&rig.out_dir()),
                    (1..=ROWS).collect::<Vec<_>>(),
                    "{mode} {lines:?}: every row arrives through the pooler"
                );
            }
            assert_eq!(
                pooled_session(&alone),
                before,
                "{mode} {lines:?}, run {cycle}: the run changed the session of the pooled connection"
            );
            for command in ["check", "doctor"] {
                let out = rig.cli(&[command]);
                assert!(
                    out.status.success(),
                    "{command}: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                assert_eq!(
                    pooled_session(&alone),
                    before,
                    "{mode} {lines:?}, run {cycle}: `{command}` changed the session of the pooled connection"
                );
            }
        }
    }
}

/// Drops its PostgreSQL role on the main stand when the cell ends.
struct ScratchRole(String);

impl Drop for ScratchRole {
    fn drop(&mut self) {
        let _ = pg_connect().batch_execute(&format!("DROP ROLE IF EXISTS {}", self.0));
    }
}

/// docs/reference/compatibility.md: rivet's connection prints UTC, ISO dates, postgres intervals and hex bytea,
/// whatever the role defaults are. A role whose own session prints none of the four exports the text its query casts.
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_text_a_query_casts_is_utc_iso_and_hex_whatever_the_role_defaults_postgres() {
    let _pg = needs::<Postgres>();
    let table = unique_name("guar_fmt");
    let role = unique_name("rivet_fmt");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'rivet';
         ALTER ROLE {role} SET TimeZone = 'Asia/Tokyo';
         ALTER ROLE {role} SET DateStyle = 'German, DMY';
         ALTER ROLE {role} SET IntervalStyle = 'sql_standard';
         ALTER ROLE {role} SET bytea_output = 'escape';"
    ))
    .unwrap();
    let _role = ScratchRole(role.clone());
    c.batch_execute(&format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, ts TIMESTAMPTZ, d DATE, iv INTERVAL, b BYTEA);
         INSERT INTO {table} VALUES (1, '2026-01-02 03:04:05+00', '2026-01-02', '1 day 02:03:04', '\\x0001ff');
         GRANT SELECT ON {table} TO {role};"
    ))
    .unwrap();
    let _tbl = PgTable::adopt(table.clone());
    let url = format!("postgresql://{role}:rivet@127.0.0.1:5432/rivet");
    let casts = "ts::text AS ts_text, d::text AS d_text, iv::text AS iv_text, b::text AS b_text";
    let own: String = postgres::Client::connect(&url, postgres::NoTls)
        .expect("connect as the role")
        .query_one(
            &format!("SELECT concat_ws('|', ts::text, d::text, iv::text, b::text) FROM {table}"),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        own, "02.01.2026 12:04:05 JST|02.01.2026|1 2:03:04|\\000\\001\\377",
        "fixture: the role's own session prints none of the pinned formats"
    );

    let rig = Rig::pg_batch(&format!("public.{table}"))
        .source_url(&url)
        .query(&format!("SELECT id, {casts} FROM {table}"));
    rig.run_ok();
    let (_, rows) = events(&files_with_extension(&rig.out_dir(), "parquet"));
    assert_eq!(
        rows,
        vec![vec![
            "1",
            "2026-01-02 03:04:05+00",
            "2026-01-02",
            "1 day 02:03:04",
            "\\x0001ff"
        ]],
        "the text the query casts follows the role's defaults, not UTC, ISO, postgres and hex"
    );
}

/// The forwarder closes an answer at the next request, and one page is told from two.
#[test]
fn an_answer_ends_at_the_next_request_and_two_pages_are_not_one() {
    use std::io::{Read, Write};
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = server.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (mut conn, _) = server.accept().unwrap();
        let mut ask = [0u8; 1];
        for answer in [300usize, 7] {
            conn.read_exact(&mut ask).unwrap();
            conn.write_all(&vec![0u8; answer]).unwrap();
        }
    });
    let (via, answers, asked) = wire_to(port);
    let mut client = std::net::TcpStream::connect(("127.0.0.1", via)).unwrap();
    for answer in [300usize, 7] {
        client.write_all(b"?").unwrap();
        client.read_exact(&mut vec![0u8; answer]).unwrap();
    }
    client.write_all(b"?").unwrap();
    drop(client);
    for _ in 0..200 {
        if answers.lock().unwrap().len() == 2 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(*answers.lock().unwrap(), vec![300, 7]);
    assert!(asked.lock().unwrap().starts_with(b"??"));
    let one = b"B\0\0\0\x10p7\0s2\0 E\0\0\0\x0bp7\0\0\0\0\x02 E\0\0\0\x0bp7\0\0\0\0\x02";
    assert_eq!(portions_per_portal(one), vec![2]);
    let two = [&one[..], b" E\0\0\0\x0cp12\0\0\0\0\x02"].concat();
    assert_eq!(portions_per_portal(&two), vec![1, 2]);
    assert!(
        portions_per_portal(b"Q SELECT 1\0 E\0\0\0\x09\0\0\0\0\0 E\0\0\0\x0dpage\0").is_empty(),
        "an Execute of the unnamed portal is not a portion"
    );
    assert_eq!(longest_and_total(&[300, 7]), (300, 307));
    assert!(is_one_page(1000, 20_000, 20) && is_one_page(1500, 20_000, 20));
    assert!(!is_one_page(2000, 20_000, 20), "two pages are not one");
    assert!(
        !is_one_page(20_000, 20_000, 20),
        "the whole table is not one page"
    );
}

/// `at_port` swaps the authority of each URL shape the stand uses and nothing else.
#[test]
fn at_port_replaces_only_the_host_and_port() {
    assert_eq!(
        at_port("sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1433/rivet", 9),
        "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:9/rivet"
    );
    assert_eq!(
        at_port(
            "mongodb://127.0.0.1:27017/db?directConnection=true&serverSelectionTimeoutMS=300",
            9
        ),
        "mongodb://127.0.0.1:9/db?directConnection=true&serverSelectionTimeoutMS=300"
    );
    assert_eq!(
        at_port("postgresql://u:p@db.internal:5432/x", 9),
        "postgresql://u:p@127.0.0.1:9/x"
    );
}

/// Every file a capture run delivers, and its checkpoint, is on the disk before its final name is, and the name before the run goes on: what a power loss leaves whole. Fix cell of #1935.
#[test]
#[ignore = "live: requires docker compose stand"]
fn every_delivered_file_is_synced_before_and_after_its_rename() {
    let (_mysql, _duckdb) = needs::<(MysqlCdc, DuckDb)>();
    if !std::path::Path::new("/usr/bin/strace").exists() {
        return skip_live("no /usr/bin/strace: the syncs of a run cannot be read here");
    }
    let traced = tempfile::tempdir().expect("a trace dir");
    let log = traced.path().join("trace");
    let mut s = CdcScenario::mysql("synced", "id BIGINT PRIMARY KEY, v BIGINT");
    s.insert(1);
    let calls = "trace=fsync,fdatasync,rename,renameat,renameat2";
    let strace = ["/usr/bin/strace", "-f", "-y", "-e", calls, "-o"];
    s.rig
        .twin()
        .under(&[&strace[..], &[log.to_str().unwrap()]].concat())
        .run_ok();
    let trace = std::fs::read_to_string(&log).expect("the trace");
    let calls: Vec<&str> = trace.lines().filter(|l| !l.contains("resumed>")).collect();
    let synced = |calls: &[&str], path: &std::path::Path| {
        let at = format!("<{}>", path.display());
        calls.iter().any(|c| c.contains("sync(") && c.contains(&at))
    };
    let mut published = Vec::new();
    for (i, call) in calls
        .iter()
        .enumerate()
        .filter(|(_, c)| c.contains("rename"))
    {
        let names: Vec<&std::path::Path> = call
            .split('"')
            .skip(1)
            .step_by(2)
            .map(std::path::Path::new)
            .collect();
        let [staged, name] = names[..] else {
            panic!("a rename names two files: {call}");
        };
        assert!(
            synced(&calls[..i], staged),
            "{call}: renamed before its sync"
        );
        let dir = name.parent().expect("a directory");
        assert!(synced(&calls[i..], dir), "{call}: its name is never synced");
        published.push(name.display().to_string());
    }
    for kind in [".parquet", "manifest.json", "_SUCCESS", "ckpt"] {
        assert!(
            published.iter().any(|name| name.contains(kind)),
            "no {kind} among {published:?}"
        );
    }
}

/// An export whose one part is over 2 MB, sent to a store through `forward`, is cut after 1 MB: the run fails and `listed` shows no part; through a healed connection the next run delivers every row.
fn an_upload_cut_mid_part_leaves_no_object(
    table: &str,
    rig: Rig,
    forward: &TcpForward,
    env: &[(&str, &str)],
    listed: impl Fn() -> Vec<String>,
) {
    let engine = SqlEngine::Pg;
    engine.insert_rows(table, "id, body", 1..=3000, |id| {
        let word = |w: u8| xxhash_rust::xxh3::xxh3_64_with_seed(&[w], id.unsigned_abs());
        let body: String = (0..64).map(|w| format!("{:016x}", word(w))).collect();
        format!("({id}, '{body}')")
    });
    let rig = rig.query(&format!("SELECT id, body FROM {table}"));
    let cut = forward.sent_bytes() + (1 << 20);
    forward.cut_requests_after(cut);
    let stopped = rig.run_args_env(&[], env);
    assert_eq!(
        (stopped.status.code(), forward.sent_bytes()),
        (Some(1), cut),
        "the cut inside the part fails the run:\n{}",
        String::from_utf8_lossy(&stopped.stderr)
    );
    let parts = || {
        let mut names = listed();
        names.retain(|n| n.ends_with(".parquet"));
        names
    };
    assert_eq!(
        parts(),
        Vec::<String>::new(),
        "a part whose upload was cut must not be at the destination"
    );
    forward.heal();
    let healed = rig.run_args_env(&[], env);
    assert!(
        healed.status.success(),
        "{}",
        String::from_utf8_lossy(&healed.stderr)
    );
    assert_eq!(parts().len(), 1, "the next run delivers the part whole");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_upload_cut_mid_part_leaves_no_object_s3() {
    let (_pg, minio, _duckdb) = needs::<(Postgres, Minio, DuckDb)>();
    let bucket = "rivet-qa-cut";
    ensure_minio_bucket(bucket);
    let (table, _guard) = SqlEngine::Pg.create("cut_s3", "id BIGINT PRIMARY KEY, body TEXT");
    let (forward, through) = respelled_source(&minio.url());
    let rig = SqlEngine::Pg.rig(&table).dest_s3(bucket, &table, &through);
    let env = [
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];
    an_upload_cut_mid_part_leaves_no_object(&table, rig, &forward, &env, || {
        minio_object_names(bucket, &table)
    });
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn an_upload_cut_mid_part_leaves_no_object_azure() {
    let (_pg, _azurite, _duckdb) = needs::<(Postgres, Azurite, DuckDb)>();
    let (table, _guard) = SqlEngine::Pg.create("cut_az", "id BIGINT PRIMARY KEY, body TEXT");
    let container = table.replace('_', "-");
    ensure_azure_container(&container);
    let (forward, through) = respelled_source(AZURITE_ENDPOINT);
    let rig = SqlEngine::Pg
        .rig(&table)
        .dest_azure_at(&container, &table, &through);
    let env = [("RIVET_TEST_AZURITE_KEY", AZURITE_KEY)];
    an_upload_cut_mid_part_leaves_no_object(&table, rig, &forward, &env, || {
        azure_blob_names(&container, &table)
    });
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_part_damaged_before_a_resume_is_moved_to_quarantine_and_never_deleted() {
    let _stand = needs::<(Postgres, DuckDb)>();
    let (table, _guard) = SqlEngine::Pg.numeric_table(150);
    let rig = SqlEngine::Pg.staged(
        SqlEngine::Pg.rig(&table),
        "chunked",
        &[
            "chunk_column: id",
            "chunk_size: 50",
            "chunk_checkpoint: true",
        ],
    );
    let stopped = rig.run_with_env("RIVET_TEST_PANIC_AT", "after_chunk_complete:0");
    assert!(!stopped.status.success(), "fixture: stopped after chunk 0");
    let out = rig.out_dir();
    let parquet = |n: &str| n.ends_with(".parquet");
    let [part] = &files_under(&out, &parquet)[..] else {
        panic!("fixture: one part after chunk 0");
    };
    std::fs::write(part, b"half a part").unwrap();

    let resumed = rig.run_args(&["--resume"]);
    assert!(
        resumed.status.success(),
        "{}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    let moved = files_under(&out.join("_quarantine"), &parquet);
    let moved: Vec<_> = moved
        .iter()
        .map(|p| (p.file_name(), std::fs::read(p).unwrap()))
        .collect();
    assert_eq!(
        moved,
        [(part.file_name(), b"half a part".to_vec())],
        "the damaged part must be moved under _quarantine/ with its bytes"
    );
    assert!(!part.exists(), "and be gone from the prefix");
}

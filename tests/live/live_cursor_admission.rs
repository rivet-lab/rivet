//! Incremental cursor admission (docs/modes/incremental.md): a `cursor_column` that can hold NULL, or
//! whose type the cursor cannot render, is refused by code before any read, on every command.
//!
//! Oracles: the exit and `Error:` line of the real binary, the parts under the destination, and the
//! ids the destination holds against the ids the source holds.

use crate::common::*;
use arrow::array::AsArray;
use arrow::datatypes::{DataType, Decimal128Type, Int32Type, Int64Type};
use rivet::config::SourceType;

const NULLABLE: Refused<'_> = Refused::by_code("RIVET_PLAN_CURSOR_NULLABLE", 5);
const UNSUPPORTED: Refused<'_> = Refused::by_code("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", 5);
const COMMANDS: [&str; 4] = ["check", "doctor", "plan", "run"];

/// The cursor column and the fallback column, spelt as the engine folds them.
fn names(engine: SqlEngine) -> (&'static str, &'static str) {
    match engine.folds_upper() {
        true => ("C", "D"),
        false => ("c", "d"),
    }
}

/// The microsecond timestamp column type of the engine.
fn timestamp(engine: SqlEngine) -> &'static str {
    match engine {
        SqlEngine::Pg => "TIMESTAMP",
        SqlEngine::Mysql => "DATETIME(6)",
        SqlEngine::Mssql => "DATETIME2(6)",
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => "TIMESTAMP(6)",
    }
}

/// A column type the cursor cannot render: a time of day on PostgreSQL and SQL Server, VARBINARY on MySQL (whose TIME lands as text), RAW on Oracle.
fn unrenderable(engine: SqlEngine) -> &'static str {
    match engine {
        SqlEngine::Mysql => "VARBINARY(16)",
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => "RAW(8)",
        _ => "TIME",
    }
}

/// The literal of timestamp row `i`, or NULL for `None`.
fn ts_literal(engine: SqlEngine, i: Option<i64>) -> String {
    let Some(i) = i else { return "NULL".into() };
    match engine {
        SqlEngine::Pg => format!("TIMESTAMP '2026-01-01 00:00:0{i}'"),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => format!("TIMESTAMP '2026-01-01 00:00:0{i}'"),
        _ => format!("'2026-01-01 00:00:0{i}'"),
    }
}

/// The literal of an unrenderable-type row `i`.
fn unrenderable_literal(engine: SqlEngine, i: i64) -> String {
    match engine {
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => format!("HEXTORAW('{i:016X}')"),
        _ => format!("'10:00:0{i}'"),
    }
}

/// A fresh `(id, c, d)` table: `c` of `c_type` with `c_null`, `d` a NOT NULL timestamp; rows 1..=3, row 3 NULL in `c` when `null_row`.
fn seeded(
    engine: SqlEngine,
    c_type: &str,
    c_null: &str,
    null_row: bool,
) -> (String, Box<dyn std::any::Any>) {
    engine.alive();
    let (c, d) = names(engine);
    let id = match engine.folds_upper() {
        true => "ID",
        false => "id",
    };
    let id_ddl = match engine.folds_upper() {
        true => "NUMBER(18)",
        false => engine.int64(),
    };
    let ts = timestamp(engine);
    let (table, guard) = engine.create(
        "cur_adm",
        &format!("{id} {id_ddl} NOT NULL PRIMARY KEY, {c} {c_type} {c_null}, {d} {ts} NOT NULL"),
    );
    for i in 1..=3_i64 {
        let value = match (c_type == ts, null_row && i == 3) {
            (_, true) => "NULL".to_string(),
            (true, false) => ts_literal(engine, Some(i)),
            (false, false) => unrenderable_literal(engine, i),
        };
        engine.exec(&format!(
            "INSERT INTO {table} ({id}, {c}, {d}) VALUES ({i}, {value}, {})",
            ts_literal(engine, Some(i))
        ));
    }
    engine.refresh_row_estimate(&table);
    (table, guard)
}

/// The sorted ids the parts under `dir` hold, the column named in either case.
fn delivered_ids(dir: &std::path::Path) -> Vec<i64> {
    let mut ids = Vec::new();
    for batch in read_all_parts(dir) {
        let schema = batch.schema();
        let at = schema
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case("id"))
            .expect("an id column");
        let column = batch.column(at);
        {
            let other = column.data_type();
            if let DataType::Int32 = other {
                ids.extend(
                    column
                        .as_primitive::<Int32Type>()
                        .iter()
                        .flatten()
                        .map(i64::from),
                )
            } else if let DataType::Int64 = other {
                ids.extend(column.as_primitive::<Int64Type>().iter().flatten())
            } else if let DataType::Decimal128(_, 0) = other {
                ids.extend(
                    column
                        .as_primitive::<Decimal128Type>()
                        .iter()
                        .flatten()
                        .map(|v| i64::try_from(v).unwrap()),
                )
            } else {
                panic!("the id column is {other:?}")
            }
        }
    }
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// An incremental rig on `table` with the export lines `lines`.
fn incremental(engine: SqlEngine, table: &str, lines: &[&str]) -> Rig {
    engine.rig(table).restage("incremental", lines)
}

/// `doctor` exits 0 on a config whose cursor the admission lets through.
fn assert_doctor_passes(rig: &Rig) {
    let out = rig.cli(&["doctor"]);
    assert!(
        out.status.success(),
        "doctor refused an admitted cursor: exit {:?}\n{}{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Every command refuses by `want`, and the run writes no part.
fn refused_on_every_command(rig: &Rig, want: Refused<'_>, what: &str) {
    let parts_before = files_with_extension(&rig.out_dir(), "parquet").len();
    let mut gaps = Vec::new();
    for command in COMMANDS {
        let out = match command {
            "run" => rig.run(),
            other => rig.cli(&[other]),
        };
        let said =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| assert_refused(&out, want)));
        if said.is_err() {
            gaps.push(format!(
                "{command}: exit {:?}, not refused as wanted",
                out.status.code()
            ));
        }
    }
    let parts = files_with_extension(&rig.out_dir(), "parquet").len();
    if parts > parts_before {
        gaps.push(format!(
            "run: {} part(s) written, ids {:?}",
            parts - parts_before,
            delivered_ids(&rig.out_dir())
        ));
    }
    assert!(
        gaps.is_empty(),
        "{what}: not refused on every command\n{}",
        gaps.join("\n")
    );
}

/// The refusal repeats, an unchanged re-run stays refused, and the sentence of its remedy leads out.
fn refusal_walks_out(mut rig: Rig, want: Refused<'_>, sentence: &str, fixed: Vec<String>) {
    rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        want,
        vec![
            Remedy::wrong("re-ran the export unchanged", Then::Refuses(want), |_| {}),
            Remedy::new(sentence, Then::DeliversTheSource, move |rig| {
                let lines: Vec<&str> = fixed.iter().map(String::as_str).collect();
                rig.set_export_lines(&lines);
            }),
        ],
    );
}

/// A nullable cursor column is refused by code on every command, and the coalesce remedy leads out.
fn nullable_cursor_is_refused(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, timestamp(engine), "NULL", true);
    let (c, d) = names(engine);
    let rig = incremental(engine, &table, &[&format!("cursor_column: {c}")]);
    refused_on_every_command(&rig, NULLABLE, &format!("nullable cursor {c} on {table}"));
    refusal_walks_out(
        rig,
        NULLABLE,
        "set `incremental_cursor_mode: coalesce` with a NOT NULL `cursor_fallback_column:`",
        vec![
            format!("cursor_column: {c}"),
            format!("cursor_fallback_column: {d}"),
            "incremental_cursor_mode: coalesce".to_string(),
        ],
    );
}

/// A query's nullable cursor is traced to its column by Oracle's own folding: a bare name in upper case, a quoted one as spelled.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_nullable_cursor_of_an_oracle_query_is_refused_bare_and_quoted() {
    let _oracle = need::needs::<need::Oracle>();
    let t = OracleTable::create(
        "cur_fold",
        "id NUMBER(9), c TIMESTAMP(6), \"mIx\" TIMESTAMP(6)",
    );
    for (select, cursor) in [("c", "C"), ("\"mIx\"", "mIx")] {
        let rig = Rig::oracle_batch(t.name())
            .query(&format!("SELECT id, {select} FROM {}", t.name()))
            .restage("incremental", &[&format!("cursor_column: {cursor}")]);
        refused_on_every_command(&rig, NULLABLE, &format!("nullable cursor {select}"));
    }
}

/// The fewest requests that three runs of a new `rig` send, each delivering the ids 1 to 3.
fn fewest_requests(rig: impl Fn() -> Rig) -> usize {
    let sent = (0..3).map(|_| {
        let (rig, forward) = rig().behind_a_forward();
        rig.run_ok();
        assert_eq!(delivered_ids(&rig.out_dir()), [1, 2, 3]);
        forward.requests()
    });
    sent.min().expect("three runs")
}

/// The fewest requests three runs of `rig`, each refused for its nullable cursor, send its source, and how many times each of them sends `read`, the statement every description of its relation is.
fn questions_of_a_refusal(rig: impl Fn() -> Rig, read: &str) -> (usize, usize) {
    let sent = (0..3).map(|_| {
        let (rig, forward) = rig().behind_a_forward();
        assert_refused(&rig.run(), NULLABLE);
        (forward.requests(), forward.sent_count(read))
    });
    sent.min().expect("three runs")
}

/// A NOT NULL cursor column delivers every row once and nothing the second time, for at most `more` requests beyond a full export of the table.
fn not_null_cursor_delivers_once(engine: SqlEngine, more: usize) {
    let (table, _guard) = seeded(engine, timestamp(engine), "NOT NULL", false);
    let (c, _) = names(engine);
    let rig = incremental(engine, &table, &[&format!("cursor_column: {c}")]);
    assert_doctor_passes(&rig);
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3]);
    let parts = files_with_extension(&rig.out_dir(), "parquet").len();
    rig.run_ok();
    assert_eq!(
        files_with_extension(&rig.out_dir(), "parquet").len(),
        parts,
        "second run wrote a part"
    );
    let whole = fewest_requests(|| engine.rig(&table));
    let asked = fewest_requests(|| incremental(engine, &table, &[&format!("cursor_column: {c}")]));
    assert!(whole > 0, "the read went past the forwarder");
    assert!(
        asked <= whole + more,
        "a full export takes {whole} requests, one with a cursor {asked}"
    );
}

/// A nullable primary under `coalesce` with a NOT NULL fallback still delivers every row, NULL one included.
fn coalesce_over_a_nullable_cursor_delivers(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, timestamp(engine), "NULL", true);
    let (c, d) = names(engine);
    let rig = incremental(
        engine,
        &table,
        &[
            &format!("cursor_column: {c}"),
            &format!("cursor_fallback_column: {d}"),
            "incremental_cursor_mode: coalesce",
        ],
    );
    assert_doctor_passes(&rig);
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3]);
    coalesce_stops_while_both_columns_are_null(engine);
}

/// Under `coalesce` with a nullable fallback a run stops while a row holds NULL in both columns, and delivers once the query leaves such rows out.
fn coalesce_stops_while_both_columns_are_null(engine: SqlEngine) {
    let ts = timestamp(engine);
    let (table, _guard) = engine.create(
        "cur_both",
        &format!("id INT NOT NULL PRIMARY KEY, c {ts}, d {ts}"),
    );
    let (c, d) = names(engine);
    let at = |i| ts_literal(engine, Some(i));
    engine.insert_rows(&table, "id, c, d", 1..=2, |id| {
        format!("({id}, {}, NULL)", at(id))
    });
    engine.insert_rows(&table, "id, c, d", 3..=3, |id| {
        format!("({id}, NULL, {})", at(id))
    });
    let lines = [
        format!("cursor_column: {c}"),
        format!("cursor_fallback_column: {d}"),
        "incremental_cursor_mode: coalesce".to_string(),
    ];
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    let rig = incremental(engine, &table, &lines);
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), [1, 2, 3]);
    engine.insert_rows(&table, "id, c, d", 4..=4, |id| {
        format!("({id}, NULL, NULL)")
    });
    refused_on_every_command(&rig, NULLABLE, &format!("{c} and {d} NULL in {table}"));
    let query = format!("SELECT * FROM {table}");
    rows_without_a_cursor_are_left_out(rig, &query);
}

/// The filter the refusal prints, followed word for word, goes on from where the last run stopped.
fn rows_without_a_cursor_are_left_out(rig: Rig, query: &str) {
    let refused = rig.run();
    let said = String::from_utf8_lossy(&refused.stderr);
    let printed = said.split_once("read SELECT * FROM (<query>) q WHERE ");
    let printed = printed.and_then(|(_, rest)| rest.split_once(" IS NOT NULL and,"));
    let (cursor, _) = printed.unwrap_or_else(|| panic!("no filter in: {said}"));
    let before = files_with_extension(&rig.out_dir(), "parquet").len();
    let kept = format!("SELECT * FROM ({query}) q WHERE {cursor} IS NOT NULL");
    let rig = rig.query(&kept);
    let export = rig.export_name().to_string();
    let accepted = rig.cli(&["state", "accept", "--export", &export]);
    assert!(accepted.status.success(), "{accepted:?}");
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), [1, 2, 3]);
    let after = files_with_extension(&rig.out_dir(), "parquet").len();
    assert_eq!(after, before, "a row was delivered again");
}

/// A cursor column of a type the cursor cannot render is refused by code on every command.
fn unrenderable_cursor_is_refused(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, unrenderable(engine), "NOT NULL", false);
    let (c, d) = names(engine);
    let rig = incremental(engine, &table, &[&format!("cursor_column: {c}")]);
    refused_on_every_command(
        &rig,
        UNSUPPORTED,
        &format!("unrenderable cursor {c} on {table}"),
    );
    refusal_walks_out(
        rig,
        UNSUPPORTED,
        "Use an integer, decimal, text, date, timestamp or uuid `cursor_column:`",
        vec![format!("cursor_column: {d}")],
    );
}

/// A MySQL TIME cursor, which lands as text the server orders as a duration, is admitted and delivers each row once, a value past a day included.
fn a_mysql_time_cursor_delivers_each_row_once() {
    let engine = SqlEngine::Mysql;
    let (table, _guard) = seeded(engine, "TIME", "NOT NULL", false);
    let rig = incremental(engine, &table, &["cursor_column: c"]);
    assert_doctor_passes(&rig);
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3]);
    let parts = files_with_extension(&rig.out_dir(), "parquet").len();
    rig.run_ok();
    assert_eq!(
        files_with_extension(&rig.out_dir(), "parquet").len(),
        parts,
        "second run wrote a part"
    );
    engine.exec(&format!(
        "INSERT INTO {table} (id, c, d) VALUES (4, '100:00:00', '2026-01-01 00:00:04')"
    ));
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3, 4]);
}

/// Drops the view it names when the cell ends.
struct DropView(SqlEngine, String);

impl Drop for DropView {
    /// Drop the view, ignoring a failure so a cell that already failed reports its own cause.
    fn drop(&mut self) {
        let sql = format!("DROP VIEW {}", self.1);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.0.exec(&sql)));
    }
}

/// A view over a table whose cursor column is NOT NULL is admitted and delivers every row once.
fn a_view_over_a_not_null_cursor_delivers_once(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, timestamp(engine), "NOT NULL", false);
    let view = format!("{table}_v");
    engine.exec(&format!("CREATE VIEW {view} AS SELECT * FROM {table}"));
    let _view = DropView(engine, view.clone());
    let (c, _) = names(engine);
    let rig = incremental(engine, &view, &[&format!("cursor_column: {c}")]);
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3]);
}

/// The integer cast of a NOT NULL id, the cursor column of a query export, is admitted and delivers every row once.
fn an_expression_over_a_not_null_cursor_delivers_once(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, timestamp(engine), "NOT NULL", false);
    let (id, cast) = match engine {
        SqlEngine::Pg | SqlEngine::Mssql => ("id", "BIGINT"),
        SqlEngine::Mysql => ("id", "SIGNED"),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => ("ID", "NUMBER(18)"),
    };
    let rig = engine
        .rig(&table)
        .query(&format!(
            "SELECT CAST({id} AS {cast}) AS {id}, {id} AS other FROM {table}"
        ))
        .mode("incremental")
        .export_line(&format!("cursor_column: {id}"));
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3]);
    let parts = files_with_extension(&rig.out_dir(), "parquet").len();
    rig.run_ok();
    assert_eq!(
        files_with_extension(&rig.out_dir(), "parquet").len(),
        parts,
        "second run wrote a part"
    );
}

/// An expression that coalesces a nullable column away, aliased to that column's name, is admitted and delivers every row once.
fn an_aliased_expression_over_a_nullable_column_delivers(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, timestamp(engine), "NULL", true);
    let (c, d) = names(engine);
    let id = if engine.folds_upper() { "ID" } else { "id" };
    let rig = engine
        .rig(&table)
        .query(&format!(
            "SELECT {id}, COALESCE({c}, {d}) AS {c} FROM {table}"
        ))
        .mode("incremental")
        .export_line(&format!("cursor_column: {c}"));
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3]);
}

/// How a prior run's stored cursor stops matching the config.
#[derive(Clone, Copy)]
enum Drift {
    Column,
    Destination,
}

/// A cursor stored for another column, or for another destination, is refused by code on every command, and the config that wrote it passes on every command.
fn a_stored_cursor_the_config_no_longer_matches_is_refused(engine: SqlEngine, drift: Drift) {
    let (table, _guard) = seeded(engine, timestamp(engine), "NOT NULL", false);
    let (c, d) = names(engine);
    let kept = [format!("cursor_column: {c}")];
    let kept: Vec<&str> = kept.iter().map(String::as_str).collect();
    let mut rig = incremental(engine, &table, &kept);
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3]);
    let home = rig.out_dir();
    let (want, rig) = match drift {
        Drift::Column => {
            rig.set_export_lines(&[&format!("cursor_column: {d}")]);
            (
                Refused::by_code("RIVET_STATE_CURSOR_OWNER_MISMATCH", 5),
                rig,
            )
        }
        Drift::Destination => (
            Refused::by_code("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", 5),
            rig.dest_path(home.with_file_name("moved")),
        ),
    };
    refused_on_every_command(&rig, want, &format!("a stored cursor drifted on {table}"));
    let rig = match drift {
        Drift::Column => {
            let mut rig = rig;
            rig.set_export_lines(&kept);
            rig
        }
        Drift::Destination => rig.dest_path(home),
    };
    for command in ["check", "doctor", "plan"] {
        let out = rig.cli(&[command]);
        assert!(
            out.status.success(),
            "{command} refused the config that wrote the cursor: exit {:?}\n{}{}",
            out.status.code(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    rig.run_ok();
    assert_eq!(delivered_ids(&rig.out_dir()), vec![1, 2, 3]);
}

/// A view over a nullable column that holds no NULL yet is refused by code on every command, as the table itself is: it is described no more often than the table, and takes at most `more` requests beyond it, `None` on Oracle, where two requests may reach the forwarder as one piece.
fn a_view_over_a_nullable_cursor_is_refused(engine: SqlEngine, more: Option<usize>) {
    let (table, _guard) = seeded(engine, timestamp(engine), "NULL", false);
    let view = format!("{table}_v");
    engine.exec(&format!("CREATE VIEW {view} AS SELECT * FROM {table}"));
    let _view = DropView(engine, view.clone());
    let (c, _) = names(engine);
    let rig = incremental(engine, &view, &[&format!("cursor_column: {c}")]);
    refused_on_every_command(
        &rig,
        NULLABLE,
        &format!("nullable cursor {c} on view {view}"),
    );
    let [(whole, described), (viewed, view_described)] = [&table, &view].map(|of| {
        questions_of_a_refusal(
            || incremental(engine, of, &[&format!("cursor_column: {c}")]),
            &format!("SELECT * FROM {of}"),
        )
    });
    let counted = more.map_or(described, |_| whole);
    assert!(counted > 0, "the questions went past the forwarder");
    assert!(
        view_described <= described,
        "the refusal of a table sends its read {described} times, of its view {view_described}"
    );
    assert!(
        more.is_none_or(|more| viewed <= whole + more),
        "the refusal of a table takes {whole} requests, of its view {viewed}"
    );
}

/// A query that makes NULL of a NOT NULL cursor column, sent as it is or read from a view, delivers every row while it holds none and is refused by code once it does; MySQL, whose description tells, refuses it from the start, and so may a view whose catalog does.
fn a_null_the_query_makes_is_refused(engine: SqlEngine) {
    let (c, d) = names(engine);
    let mut at_once = Vec::new();
    for [whole, viewed] in MadeQuery::one_for_each_null() {
        let (table, _guard) = seeded(engine, timestamp(engine), "NOT NULL", false);
        let (query, _) = whole.sql(engine, &table).expect("every engine reads it");
        let (select, create) = viewed.sql(engine, &table).expect("every engine reads it");
        engine.exec(&create.expect("a view"));
        let _view = DropView(engine, format!("{table}_v"));
        let rig = |query: &str| {
            engine
                .rig(&table)
                .query(query)
                .restage("incremental", &[&format!("cursor_column: {c}")])
        };
        let rigs = [(rig(&query), true), (rig(&select), false)];
        for (rig, is_whole) in &rigs {
            let out = rig.run();
            if out.status.success() {
                assert_eq!(delivered_ids(&rig.out_dir()), [1, 2, 3], "{whole:?}");
            } else {
                assert_refused(&out, NULLABLE);
                at_once.extend(is_whole.then_some(whole));
            }
        }
        let ts = ts_literal(engine, Some(4));
        engine.insert_rows(&table, "id, c, d", 4..=4, |id| {
            format!("({id}, {ts}, {ts})")
        });
        for (rig, _) in &rigs {
            refused_on_every_command(rig, NULLABLE, &format!("{whole:?} over {table}"));
        }
        let [(ran, _), _] = rigs;
        if whole.from == QueryFrom::Left {
            if !at_once.contains(&whole) {
                rows_without_a_cursor_are_left_out(ran, &query);
            }
            refusal_walks_out(
                rig(&query),
                NULLABLE,
                "set `incremental_cursor_mode: coalesce` with a NOT NULL `cursor_fallback_column:`",
                vec![
                    format!("cursor_column: {c}"),
                    format!("cursor_fallback_column: {d}"),
                    "incremental_cursor_mode: coalesce".to_string(),
                ],
            );
        }
    }
    let want: Vec<_> = match engine.source_type() == SourceType::Mysql {
        true => MadeQuery::one_for_each_null()
            .iter()
            .map(|q| q[0])
            .collect(),
        false => Vec::new(),
    };
    assert_eq!(at_once, want, "refused while the query holds no NULL");
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_mysql_time_cursor_delivers_each_row_once_mysql() {
    a_mysql_time_cursor_delivers_each_row_once();
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn not_null_cursor_delivers_once_postgres() {
    not_null_cursor_delivers_once(SqlEngine::Pg, 7);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn not_null_cursor_delivers_once_mysql() {
    not_null_cursor_delivers_once(SqlEngine::Mysql, 4);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn not_null_cursor_delivers_once_mssql() {
    not_null_cursor_delivers_once(SqlEngine::Mssql, 4);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn not_null_cursor_delivers_once_oracle() {
    not_null_cursor_delivers_once(SqlEngine::Oracle, 3);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn coalesce_over_a_nullable_cursor_delivers_postgres() {
    coalesce_over_a_nullable_cursor_delivers(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn coalesce_over_a_nullable_cursor_delivers_mysql() {
    coalesce_over_a_nullable_cursor_delivers(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn coalesce_over_a_nullable_cursor_delivers_mssql() {
    coalesce_over_a_nullable_cursor_delivers(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn coalesce_over_a_nullable_cursor_delivers_oracle() {
    coalesce_over_a_nullable_cursor_delivers(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_view_over_a_not_null_cursor_delivers_once_postgres() {
    a_view_over_a_not_null_cursor_delivers_once(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_view_over_a_not_null_cursor_delivers_once_mysql() {
    a_view_over_a_not_null_cursor_delivers_once(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_view_over_a_not_null_cursor_delivers_once_mssql() {
    a_view_over_a_not_null_cursor_delivers_once(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_view_over_a_not_null_cursor_delivers_once_oracle() {
    a_view_over_a_not_null_cursor_delivers_once(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn an_expression_over_a_not_null_cursor_delivers_once_postgres() {
    an_expression_over_a_not_null_cursor_delivers_once(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn an_expression_over_a_not_null_cursor_delivers_once_mysql() {
    an_expression_over_a_not_null_cursor_delivers_once(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn an_expression_over_a_not_null_cursor_delivers_once_mssql() {
    an_expression_over_a_not_null_cursor_delivers_once(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn an_expression_over_a_not_null_cursor_delivers_once_oracle() {
    an_expression_over_a_not_null_cursor_delivers_once(SqlEngine::Oracle);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn an_aliased_expression_over_a_nullable_column_delivers_postgres() {
    an_aliased_expression_over_a_nullable_column_delivers(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_view_over_a_nullable_cursor_is_refused_postgres() {
    a_view_over_a_nullable_cursor_is_refused(SqlEngine::Pg, Some(25));
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn an_aliased_expression_over_a_nullable_column_delivers_mysql() {
    an_aliased_expression_over_a_nullable_column_delivers(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_view_over_a_nullable_cursor_is_refused_mysql() {
    a_view_over_a_nullable_cursor_is_refused(SqlEngine::Mysql, Some(2));
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn an_aliased_expression_over_a_nullable_column_delivers_mssql() {
    an_aliased_expression_over_a_nullable_column_delivers(SqlEngine::Mssql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_view_over_a_nullable_cursor_is_refused_mssql() {
    a_view_over_a_nullable_cursor_is_refused(SqlEngine::Mssql, Some(5));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn an_aliased_expression_over_a_nullable_column_delivers_oracle() {
    an_aliased_expression_over_a_nullable_column_delivers(SqlEngine::Oracle);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_view_over_a_nullable_cursor_is_refused_oracle() {
    a_view_over_a_nullable_cursor_is_refused(SqlEngine::Oracle, None);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_stored_cursor_on_another_column_is_refused_postgres() {
    a_stored_cursor_the_config_no_longer_matches_is_refused(SqlEngine::Pg, Drift::Column);
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_stored_cursor_on_another_destination_is_refused_postgres() {
    a_stored_cursor_the_config_no_longer_matches_is_refused(SqlEngine::Pg, Drift::Destination);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_stored_cursor_on_another_column_is_refused_mysql() {
    a_stored_cursor_the_config_no_longer_matches_is_refused(SqlEngine::Mysql, Drift::Column);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_stored_cursor_on_another_destination_is_refused_mysql() {
    a_stored_cursor_the_config_no_longer_matches_is_refused(SqlEngine::Mysql, Drift::Destination);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_stored_cursor_on_another_column_is_refused_mssql() {
    a_stored_cursor_the_config_no_longer_matches_is_refused(SqlEngine::Mssql, Drift::Column);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_stored_cursor_on_another_destination_is_refused_mssql() {
    a_stored_cursor_the_config_no_longer_matches_is_refused(SqlEngine::Mssql, Drift::Destination);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_stored_cursor_on_another_column_is_refused_oracle() {
    a_stored_cursor_the_config_no_longer_matches_is_refused(SqlEngine::Oracle, Drift::Column);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_stored_cursor_on_another_destination_is_refused_oracle() {
    a_stored_cursor_the_config_no_longer_matches_is_refused(SqlEngine::Oracle, Drift::Destination);
}

/// A PostgreSQL export with a cursor describes its table once a run, before its cursor is admitted, and delivers a row added later with its NUMERIC digits.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_incremental_export_describes_its_table_once() {
    let engine = sql(SourceType::Postgres);
    engine.alive();
    let (table, _guard) = engine.create("described_once", "id INT PRIMARY KEY, n NUMERIC(9,3)");
    engine.insert_rows(&table, "id, n", 1..=1, |i| format!("({i}, 1.125)"));
    let (rig, forward) = incremental(engine, &table, &["cursor_column: id"]).behind_a_forward();
    for run in 1..=2 {
        rig.run_ok();
        assert_eq!(forward.sent_count("_rivet_type_probe"), run, "run {run}");
        let next = i64::try_from(run + 1).unwrap();
        engine.insert_rows(&table, "id, n", next..=next, |i| format!("({i}, 2.5)"));
    }
    assert_eq!(forward.sent_count("information_schema.columns"), 0);
    assert_eq!(delivered_ids(&rig.out_dir()), [1, 2]);
    for batch in read_all_parts(&rig.out_dir()) {
        let field = batch.schema().field_with_name("n").unwrap().clone();
        assert_eq!(field.data_type(), &DataType::Decimal128(9, 3));
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn nullable_cursor_is_refused_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    nullable_cursor_is_refused(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn nullable_cursor_is_refused_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    nullable_cursor_is_refused(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn nullable_cursor_is_refused_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    nullable_cursor_is_refused(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn nullable_cursor_is_refused_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    nullable_cursor_is_refused(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_null_the_query_makes_is_refused_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_null_the_query_makes_is_refused(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_null_the_query_makes_is_refused_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_null_the_query_makes_is_refused(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_null_the_query_makes_is_refused_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_null_the_query_makes_is_refused(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_null_the_query_makes_is_refused_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_null_the_query_makes_is_refused(sql(SourceType::Oracle))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn unrenderable_cursor_is_refused_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    unrenderable_cursor_is_refused(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn unrenderable_cursor_is_refused_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    unrenderable_cursor_is_refused(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn unrenderable_cursor_is_refused_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    unrenderable_cursor_is_refused(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn unrenderable_cursor_is_refused_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    unrenderable_cursor_is_refused(sql(SourceType::Oracle))
}

// @generated end

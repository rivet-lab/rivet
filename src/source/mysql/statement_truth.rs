//! Replays the MySQL statement-truth corpus through the QUERY-event readers of the binlog reader, with and without the grants policy.

use super::cdc::{
    QueryRefusal, QueryText, RenameRule, captured_databases, catalog_deferral, defers_to_catalog,
    query_refusal, statement_frame,
};
use super::statement::SqlMode;
use crate::source::statement_truth::{Class, Direction, Known, Row, corpora, ledger_failures};

/// The refusal the event loop gives one logged statement.
fn refusal(row: &Row, policy: bool, fold: bool, configured: &[String]) -> Option<QueryRefusal> {
    let raw = row.bytes();
    let mode = SqlMode::from_bits(row.mode);
    let text = QueryText {
        raw: &raw,
        db: row.db.as_bytes(),
        collation: Some(row.cs),
    };
    let databases = captured_databases(configured, &std::collections::HashMap::new(), "");
    query_refusal(
        policy,
        fold,
        RenameRule::Read,
        &text,
        mode,
        configured,
        &databases,
    )
}

/// The class of a refusal.
fn class_of(refusal: &QueryRefusal) -> Class {
    match refusal {
        QueryRefusal::Truncate(_) => Class::Truncate,
        QueryRefusal::ColumnRename(_) => Class::RenameColumn,
        QueryRefusal::TableRename(_) | QueryRefusal::TableReplaced(_) => Class::RenameTable,
        QueryRefusal::Drop(_) | QueryRefusal::DropDatabase(_) => Class::Drop,
        QueryRefusal::PartitionRows(_) | QueryRefusal::ColumnChange(_) => Class::DataChange,
        QueryRefusal::StatementWrite(_) | QueryRefusal::Mention(_) => Class::StatementWrite,
    }
}

/// Whether the reader ever sees the statement: the server logged it; one it acted on is always logged.
fn reaches_reader(row: &Row) -> bool {
    assert!(
        row.src == "event" || row.owed() == Class::None,
        "{}: the server acted on a statement it did not log",
        row.describe()
    );
    row.src == "event"
}

/// The class a run without `columns_from: grants` gives a statement.
fn read_without_policy(row: &Row, fold: bool, configured: &[String]) -> Class {
    if !reaches_reader(row) {
        return Class::None;
    }
    match refusal(row, false, fold, configured).as_ref().map(class_of) {
        Some(class) => class,
        None if matches!(
            row.owed(),
            Class::RenameTable | Class::RenameColumn | Class::Privilege
        ) =>
        {
            row.owed()
        }
        None => Class::None,
    }
}

/// Whether a run under `columns_from: grants` stops on the statement or marks a grants re-read for a privilege change.
fn caught_with_policy(row: &Row, fold: bool, configured: &[String]) -> bool {
    refusal(row, true, fold, configured).is_some()
        || (row.owed() == Class::Privilege && statement_frame(false, &row.bytes()).1)
}

/// The class a run under `columns_from: grants` gives a statement.
fn read_with_policy(row: &Row, fold: bool, configured: &[String]) -> Class {
    if !reaches_reader(row) {
        return Class::None;
    }
    match (caught_with_policy(row, fold, configured), row.owed()) {
        (false, _) => Class::None,
        (true, Class::None) => Class::StatementWrite,
        (true, owed) => owed,
    }
}

macro_rules! unreachable_name {
    () => {
        "2026-10-31: touches a non-ASCII table name; validate_table_ident (src/source/cdc/mod.rs) allows only [A-Za-z0-9_.] and refuses it when the stream opens, so rivet cannot capture it and the row is unreachable today"
    };
}

macro_rules! follow_up {
    () => {
        "the statement text is read through a lossy view for NUL, lone lead bytes and 6-digit version comments (the fold and the spellings are closed by the exact server fold of 2026-11-01)"
    };
}

macro_rules! benign {
    () => {
        "accepted: the seam refuses any statement that names a captured table as a mention; the reader continues past it only when the checkpoint holds a catalog record of every table it names and the catalog shows each table and its readable columns unchanged, and stops otherwise"
    };
}

const fn missed(
    server: Option<&'static str>,
    case: &'static str,
    rows: usize,
    reason: &'static str,
) -> Known {
    Known {
        direction: Direction::Missed,
        server,
        case,
        rows,
        reason,
    }
}

const fn over(
    server: Option<&'static str>,
    case: &'static str,
    rows: usize,
    reason: &'static str,
) -> Known {
    Known {
        direction: Direction::Over,
        server,
        case,
        rows,
        reason,
    }
}

const LEDGER_WITHOUT_POLICY: &[Known] = &[
    missed(None, "coll.dml_native", 73, unreachable_name!()),
    missed(None, "coll.drop_native", 73, unreachable_name!()),
    missed(None, "coll.trunc_comment_native", 73, unreachable_name!()),
    missed(None, "coll.trunc_native_bare", 73, unreachable_name!()),
    missed(None, "coll.trunc_native", 73, unreachable_name!()),
    missed(
        None,
        "sweep.after_name",
        971,
        concat!(
            "2026-10-31: a NUL or a lone lead byte after the name breaks the lossy text read; open, follow-up ",
            follow_up!()
        ),
    ),
    missed(
        None,
        "sweep.between",
        13,
        concat!(
            "2026-10-31: 0xA0 or 0xFF between keywords is a space to the server in some charsets only; open, follow-up ",
            follow_up!()
        ),
    ),
    missed(
        Some("8.4-lctn0"),
        "pos.",
        12,
        concat!(
            "2026-10-31: the 6-digit version comment /*!080000 */ runs on 8.4 and reads as a plain comment; open, follow-up ",
            follow_up!()
        ),
    ),
    missed(
        Some("8.4-lctn1"),
        "pos.",
        12,
        concat!(
            "2026-10-31: the 6-digit version comment /*!080000 */ runs on 8.4 and reads as a plain comment; open, follow-up ",
            follow_up!()
        ),
    ),
];

const LEDGER_WITH_POLICY: &[Known] = &[
    missed(None, "coll.alter_rename_native", 73, unreachable_name!()),
    missed(None, "coll.col_change_native", 73, unreachable_name!()),
    missed(None, "coll.col_native", 73, unreachable_name!()),
    missed(None, "coll.dml_native", 73, unreachable_name!()),
    missed(None, "coll.drop_native", 73, unreachable_name!()),
    missed(None, "coll.rename_native", 73, unreachable_name!()),
    missed(None, "coll.trunc_comment_native", 73, unreachable_name!()),
    missed(None, "coll.trunc_native_bare", 73, unreachable_name!()),
    missed(None, "coll.trunc_native", 73, unreachable_name!()),
    over(None, "coll.ddl_literal_native", 118, unreachable_name!()),
    over(None, "coll.dml_literal_native", 118, unreachable_name!()),
    over(
        None,
        "gadget.",
        40,
        concat!(
            "2026-10-31: a near-name or a no-op column swap whose bytes hold the captured name; ",
            benign!()
        ),
    ),
    over(
        None,
        "op.",
        49,
        concat!(
            "2026-10-31: a no-op change, a read or a literal that names a captured table; ",
            benign!()
        ),
    ),
    over(
        None,
        "otherdb.",
        49,
        concat!(
            "2026-10-31: a no-op change, a read or a literal that names a captured table; ",
            benign!()
        ),
    ),
    over(
        None,
        "otherdb_bare.",
        16,
        concat!(
            "2026-10-31: a no-op change or a drop of a missing table whose bare name is captured; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "pos.",
        180,
        concat!(
            "2026-10-31: a no-op change or a literal at 18 positions that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "pos.",
        192,
        concat!(
            "2026-10-31: a no-op change or a literal at 18 positions that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "pos.",
        192,
        concat!(
            "2026-10-31: a no-op change or a literal at 18 positions that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "spell.",
        84,
        concat!(
            "2026-10-31: a no-op change or a literal in a spelling that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "spell.",
        84,
        concat!(
            "2026-10-31: a no-op change or a literal in a spelling that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "spell.",
        108,
        concat!(
            "2026-10-31: a no-op change or a literal in a spelling that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "part_analyze",
        8,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "part_analyze",
        8,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "part_analyze",
        8,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "part_lit_trunc_part",
        6,
        concat!(
            "2026-11-01: a literal that spells a partition statement and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "part_lit_trunc_part",
        6,
        concat!(
            "2026-11-01: a literal that spells a partition statement and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "part_lit_trunc_part",
        8,
        concat!(
            "2026-11-01: a literal that spells a partition statement and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "part_optimize",
        8,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "part_optimize",
        8,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "part_optimize",
        8,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "part_rebuild",
        6,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "part_rebuild",
        6,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "part_rebuild",
        8,
        concat!(
            "2026-11-01: a partition maintenance statement that changes no row and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "part_reorganize",
        6,
        concat!(
            "2026-11-01: a partition maintenance statement that moves rows between partitions and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "part_reorganize",
        6,
        concat!(
            "2026-11-01: a partition maintenance statement that moves rows between partitions and names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "part_reorganize",
        8,
        concat!(
            "2026-11-01: a partition maintenance statement that moves rows between partitions and names a captured table; ",
            benign!()
        ),
    ),
    over(
        None,
        "uncaptured.",
        10,
        concat!(
            "2026-10-31: a literal that names a captured table; ",
            benign!()
        ),
    ),
];

#[test]
fn every_server_fixture_agrees_with_the_reader_without_the_policy() {
    let failures = ledger_failures(
        &corpora("mysql"),
        |c, row| read_without_policy(row, c.header.fold, &c.header.captured),
        LEDGER_WITHOUT_POLICY,
    );
    assert_eq!(failures, Vec::<String>::new(), "{}", failures.join("\n"));
}

#[test]
fn every_server_fixture_agrees_with_the_reader_under_the_policy() {
    let failures = ledger_failures(
        &corpora("mysql"),
        |c, row| read_with_policy(row, c.header.fold, &c.header.captured),
        LEDGER_WITH_POLICY,
    );
    assert_eq!(failures, Vec::<String>::new(), "{}", failures.join("\n"));
}

#[test]
fn every_server_fixture_has_no_ascii_statement_that_passes_under_the_policy() {
    for c in corpora("mysql") {
        let passed: Vec<String> = c
            .rows
            .iter()
            .filter(|r| r.owed() != Class::None && r.bytes().is_ascii())
            .filter(|r| read_with_policy(r, c.header.fold, &c.header.captured) == Class::None)
            .map(Row::describe)
            .collect();
        assert_eq!(
            passed,
            Vec::<String>::new(),
            "{}: ASCII statements owed a stop that pass under the policy",
            c.header.server
        );
    }
}

#[test]
fn only_a_mention_in_any_server_fixture_waits_for_the_catalog_and_every_other_refusal_stops() {
    for c in corpora("mysql") {
        for row in c.rows.iter().filter(|r| reaches_reader(r)) {
            for policy in [false, true] {
                let Some(r) = refusal(row, policy, c.header.fold, &c.header.captured) else {
                    continue;
                };
                assert_eq!(
                    defers_to_catalog(&r, true),
                    matches!(r, QueryRefusal::Mention(_)),
                    "{}: {r:?}",
                    row.describe()
                );
                assert!(!defers_to_catalog(&r, false), "{}", row.describe());
                assert!(
                    policy || !matches!(r, QueryRefusal::Mention(_)),
                    "{}: a mention without the policy",
                    row.describe()
                );
            }
        }
    }
}

/// 2026-12-06: `ALTER TABLE` statements on the captured `shop.kinds` that erase or rewrite stored values with no row event (`true`: the reader under the grants policy stops at once) and ones that keep them (`false`: they wait for the catalog compare).
const COLUMN_VALUE_LEDGER: &[(&str, bool)] = &[
    (
        "ALTER TABLE kinds DROP COLUMN name, ADD COLUMN name VARCHAR(20) AFTER id, ALGORITHM=INSTANT",
        true,
    ),
    (
        "ALTER TABLE kinds DROP COLUMN name, ALGORITHM=INSTANT",
        true,
    ),
    (
        "ALTER TABLE kinds ADD COLUMN name VARCHAR(20) AFTER id, ALGORITHM=INSTANT",
        false,
    ),
    ("ALTER TABLE shop.kinds DROP name", true),
    ("ALTER TABLE kinds DROP `index`", true),
    ("ALTER TABLE kinds MODIFY name VARCHAR(5)", true),
    ("ALTER TABLE kinds CHANGE name name VARCHAR(5)", true),
    ("ALTER TABLE kinds CONVERT TO CHARACTER SET latin1", true),
    ("ALTER TABLE kinds DISCARD TABLESPACE", true),
    ("ALTER TABLE kinds IMPORT TABLESPACE", true),
    ("ALTER TABLE kinds ENGINE = InnoDB", true),
    ("ALTER TABLE kinds", true),
    (
        "ALTER TABLE kinds ADD COLUMN x INT /*!080000 , DROP COLUMN name*/",
        true,
    ),
    (
        "ALTER TABLE kinds /*!080000 DROP COLUMN name, */ ADD COLUMN name VARCHAR(20) AFTER id",
        true,
    ),
    (
        "ALTER TABLE kinds COMMENT = 'x' /*!080000 , DROP COLUMN name, ADD COLUMN name INT*/",
        true,
    ),
    (
        "ALTER TABLE kinds /*!80029 DROP COLUMN name, */ FORCE",
        true,
    ),
    (
        "ALTER TABLE kinds ADD COLUMN x VARCHAR(5) DEFAULT 'it''s",
        true,
    ),
    ("ALTER TABLE kinds ADD INDEX ix (name)", false),
    (
        "ALTER TABLE kinds DROP INDEX ix, DROP KEY k, DROP PRIMARY KEY",
        false,
    ),
    (
        "ALTER TABLE kinds DROP FOREIGN KEY f, DROP CHECK c, DROP CONSTRAINT d",
        false,
    ),
    (
        "ALTER TABLE kinds RENAME INDEX a TO b, RENAME KEY c TO d",
        false,
    ),
    ("ALTER TABLE kinds ALTER COLUMN name SET DEFAULT 'x'", false),
    (
        "ALTER TABLE kinds ALTER name DROP DEFAULT, ALTER INDEX ix INVISIBLE",
        false,
    ),
    ("ALTER TABLE kinds COMMENT = 'drop column name'", false),
    (
        "ALTER TABLE kinds ADD COLUMN nick INT, ALGORITHM=INSTANT, LOCK=DEFAULT",
        false,
    ),
    ("ALTER TABLE kinds FORCE", false),
    (
        "ALTER TABLE kinds ADD COLUMN x INT, ALGORITHM=INSTANT -- , DROP COLUMN name",
        false,
    ),
    (
        "ALTER TABLE kinds ADD COLUMN x VARCHAR(40) DEFAULT 'a, DROP COLUMN name'",
        false,
    ),
    (
        "ALTER TABLE kinds ADD COLUMN x INT /*!90000 , DROP COLUMN name*/",
        true,
    ),
    ("ALTER TABLE other DROP COLUMN kinds", false),
];

#[test]
fn every_alter_that_may_erase_or_rewrite_a_captured_value_stops_at_once_under_the_policy() {
    let configured = ["shop.kinds".to_string()];
    let record = std::collections::HashMap::from([(
        "shop.kinds".to_string(),
        super::table_print::TablePrint {
            table_id: 1,
            row_versions: 0,
            columns: Vec::new(),
        },
    )]);
    for (sql, stops) in COLUMN_VALUE_LEDGER {
        for (fold, spelled) in [
            (false, sql.to_string()),
            (true, sql.to_string()),
            (true, sql.replace("kinds", "KINDS")),
        ] {
            let text = QueryText {
                raw: spelled.as_bytes(),
                db: b"shop",
                collation: Some(45),
            };
            let refusal = query_refusal(
                true,
                fold,
                RenameRule::Read,
                &text,
                SqlMode::default(),
                &configured,
                &["shop".to_string()],
            )
            .unwrap_or_else(|| panic!("{spelled}: names the captured table"));
            let stopped = catalog_deferral(refusal, &record);
            assert_eq!(
                stopped.is_err(),
                *stops,
                "fold={fold} {spelled}: {stopped:?}"
            );
            if *stops {
                assert!(
                    matches!(stopped, Err(QueryRefusal::ColumnChange(_))),
                    "fold={fold} {spelled}: {stopped:?}"
                );
            }
        }
    }
}

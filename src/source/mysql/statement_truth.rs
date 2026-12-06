//! Replays the MySQL statement-truth corpus through the QUERY-event readers of the binlog reader, with and without the grants policy.

use super::cdc::{
    QueryRefusal, QueryText, RenameRule, captured_databases, catalog_deferral, defers_to_catalog,
    mention_may_wait, query_refusal, statement_frame,
};
use super::statement::SqlMode;
use crate::source::statement_truth::{Class, Direction, Known, Row, corpora, ledger_failures};

/// The QUERY-event text of one logged statement.
fn text_of<'a>(row: &'a Row, raw: &'a [u8]) -> QueryText<'a> {
    QueryText {
        raw,
        db: row.db.as_bytes(),
        collation: Some(row.cs),
    }
}

/// Whether a refusal of one logged statement waits for the catalog compare when the record holds every table it names.
fn waits(row: &Row, refusal: &QueryRefusal) -> bool {
    let raw = row.bytes();
    let may_wait = mention_may_wait(&text_of(row, &raw), SqlMode::from_bits(row.mode));
    defers_to_catalog(refusal, may_wait, true)
}

/// The refusal the event loop gives one logged statement.
fn refusal(row: &Row, policy: bool, fold: bool, configured: &[String]) -> Option<QueryRefusal> {
    let raw = row.bytes();
    let mode = SqlMode::from_bits(row.mode);
    let text = text_of(row, &raw);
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

/// Whether a run under `columns_from: grants` stops on the statement or marks a grants re-read for a privilege change; a row change answered only by a mention that waits for the catalog compare is not caught, since the compare sees the table unchanged.
fn caught_with_policy(row: &Row, fold: bool, configured: &[String]) -> bool {
    match refusal(row, true, fold, configured) {
        Some(r) => !(owes_a_row_change(row.owed()) && waits(row, &r)),
        None => row.owed() == Class::Privilege && statement_frame(false, &row.bytes()).1,
    }
}

/// Whether a class changes rows of the table it names, which the catalog compare cannot see.
fn owes_a_row_change(class: Class) -> bool {
    matches!(
        class,
        Class::StatementWrite | Class::DataChange | Class::Truncate
    )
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

/// The class a run under `on_table_rename: fail` with no grants policy gives a statement the server owes a table rename: any refusal stops it.
fn renamed_under_stop(row: &Row, fold: bool, configured: &[String]) -> Class {
    if row.owed() != Class::RenameTable {
        return row.owed();
    }
    let raw = row.bytes();
    let databases = captured_databases(configured, &std::collections::HashMap::new(), "");
    query_refusal(
        false,
        fold,
        RenameRule::Stop,
        &text_of(row, &raw),
        SqlMode::from_bits(row.mode),
        configured,
        &databases,
    )
    .map_or(Class::None, |_| Class::RenameTable)
}

const LEDGER_RENAMES_STOP: &[Known] = &[
    missed(None, "coll.alter_rename_native", 73, unreachable_name!()),
    missed(None, "coll.rename_native", 73, unreachable_name!()),
];

#[test]
fn every_table_rename_in_any_server_fixture_stops_under_the_stop_rule() {
    let failures = ledger_failures(
        &corpora("mysql"),
        |c, row| renamed_under_stop(row, c.header.fold, &c.header.captured),
        LEDGER_RENAMES_STOP,
    );
    assert_eq!(failures, Vec::<String>::new(), "{}", failures.join("\n"));
}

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
                let may_wait = waits(row, &QueryRefusal::Mention(Vec::new()));
                assert_eq!(
                    waits(row, &r),
                    may_wait && matches!(r, QueryRefusal::Mention(_)),
                    "{}: {r:?}",
                    row.describe()
                );
                assert!(
                    !defers_to_catalog(&r, may_wait, false),
                    "{}",
                    row.describe()
                );
                assert!(
                    !(policy && waits(row, &r) && owes_a_row_change(row.owed())),
                    "{}: a row change waits for the catalog compare",
                    row.describe()
                );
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
    (
        "ALTER TABLE kinds ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES other(id) ON DELETE CASCADE",
        true,
    ),
    (
        "ALTER TABLE kinds ADD FOREIGN KEY (id) REFERENCES other(id) ON UPDATE CASCADE",
        true,
    ),
    (
        "ALTER TABLE kinds ADD CONSTRAINT fk FOREIGN KEY (name) REFERENCES other(name) ON DELETE SET NULL",
        true,
    ),
    (
        "ALTER TABLE kinds ADD INDEX ix (id), ADD FOREIGN KEY (id) REFERENCES other(id)",
        true,
    ),
    (
        "ALTER TABLE kinds ADD COLUMN x INT REFERENCES other(id)",
        true,
    ),
    (
        "ALTER TABLE kinds ADD x INT REFERENCES other(id) ON DELETE CASCADE",
        true,
    ),
    ("ALTER TABLE kinds ADD CONSTRAINT c CHECK (id > 0)", true),
    ("ALTER TABLE kinds ADD CHECK (id > 0)", true),
    ("ALTER TABLE kinds ADD PRIMARY KEY (id)", true),
    ("ALTER TABLE kinds ADD CONSTRAINT pk PRIMARY KEY (id)", true),
    ("ALTER TABLE kinds ADD CONSTRAINT u UNIQUE (name)", true),
    (
        "ALTER TABLE kinds ADD PARTITION (PARTITION p1 VALUES LESS THAN (10))",
        true,
    ),
    ("ALTER TABLE kinds ADD (x INT, y INT)", true),
    ("ALTER TABLE kinds ADD whatever", true),
    ("ALTER TABLE kinds COMMENT = 'x' ENGINE = BLACKHOLE", true),
    ("ALTER TABLE kinds COMMENT 'x' COMMENT 'y'", true),
    (
        "ALTER TABLE kinds ADD KEY k (name), ADD UNIQUE (name), ADD UNIQUE INDEX u (name)",
        false,
    ),
    (
        "ALTER TABLE kinds ADD UNIQUE KEY u (name), ADD FULLTEXT (name), ADD FULLTEXT INDEX f (name)",
        false,
    ),
    (
        "ALTER TABLE kinds ADD FULLTEXT KEY f (name), ADD SPATIAL INDEX s (g), ADD SPATIAL KEY s2 (g)",
        false,
    ),
    (
        "ALTER TABLE kinds ADD x INT, ADD `references` INT, ADD COLUMN `foreign` INT",
        false,
    ),
    ("ALTER TABLE kinds ADD COLUMN x INT DEFAULT (id + 1)", false),
    (
        "ALTER TABLE kinds ADD COLUMN x INT GENERATED ALWAYS AS (id * 2) STORED",
        false,
    ),
    (
        "ALTER TABLE kinds ADD COLUMN x VARCHAR(40) COMMENT 'references other(id)'",
        false,
    ),
    (
        "ALTER TABLE kinds ALTER COLUMN name SET DEFAULT (UPPER('x')), ALTER name SET INVISIBLE",
        false,
    ),
    ("ALTER TABLE kinds COMMENT 'x'", false),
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
            let stopped = catalog_deferral(refusal, &text, SqlMode::default(), &record);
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

/// 2026-12-06: statements that name the captured `shop.kinds` (or `shop.vk`, a view of it) but that `query_refusal` reads only as a mention (`true`: the reader under the grants policy stops at once, as 0.34.0 did) and the index, privilege, account and statistics statements that write no row of it (`false`: they wait for the catalog compare); measured on 8.0.46 and 8.4.13 with `binlog_format=STATEMENT`, each `true` write changed the table's rows and logged only QUERY events.
const MENTION_LEDGER: &[(&str, bool)] = &[
    (
        "UPDATE other o JOIN kinds k ON o.id = k.id SET k.name = 'lost'",
        true,
    ),
    ("DELETE k FROM kinds k JOIN other o ON o.id = k.id", true),
    (
        "WITH c AS (SELECT 1 AS id) UPDATE kinds SET name = 'x' WHERE id IN (SELECT id FROM c)",
        true,
    ),
    (
        "WITH c AS (SELECT 2 AS id) DELETE FROM kinds WHERE id IN (SELECT id FROM c)",
        true,
    ),
    (
        "/*!080000 UPDATE kinds SET name = 'x' WHERE id = 1 */",
        true,
    ),
    ("/*!80000 UPDATE kinds SET name = 'x' WHERE id = 1 */", true),
    (
        "INSERT INTO vk SELECT id + 10, name FROM kinds WHERE id = 1",
        true,
    ),
    (
        "REPLACE INTO vk SELECT o.id + 20, 'r' FROM other o JOIN kinds k ON o.id <> k.id LIMIT 1",
        true,
    ),
    (
        "UPDATE other SET id = id + 1 WHERE id IN (SELECT id FROM kinds)",
        true,
    ),
    ("CALL refill_kinds()", true),
    ("DO (SELECT COUNT(*) FROM kinds)", true),
    ("SET @n = (SELECT name FROM kinds LIMIT 1)", true),
    ("HANDLER kinds OPEN", true),
    ("CREATE TABLE kinds_copy LIKE kinds", true),
    ("ALTER TABLE other DROP COLUMN kinds", true),
    ("/*!80000 GRANT SELECT ON shop.kinds TO 'u'@'%' */", true),
    ("ALTER TABLE kinds ADD INDEX ix (name) /*!80000 */", true),
    ("kinds", true),
    ("ALTER TABLE kinds ADD INDEX ix (name)", false),
    (
        "/* deploy */ ALTER IGNORE TABLE kinds ALGORITHM=INSTANT",
        false,
    ),
    ("CREATE INDEX ix ON kinds (name)", false),
    ("create unique index ix on kinds (name, id)", false),
    ("-- deploy\nDROP INDEX ix ON kinds", false),
    ("GRANT SELECT (id, name) ON shop.kinds TO 'u'@'%'", false),
    ("REVOKE SELECT (id, name) ON shop.kinds FROM 'u'@'%'", false),
    ("CREATE USER 'kinds_u'@'%' IDENTIFIED BY 'x'", false),
    ("ALTER USER 'kinds_u'@'%' IDENTIFIED BY 'y'", false),
    ("DROP USER 'kinds_u'@'%'", false),
    ("CREATE ROLE 'kinds_r'", false),
    ("DROP ROLE 'kinds_r'", false),
    ("ANALYZE TABLE kinds", false),
    ("ANALYZE NO_WRITE_TO_BINLOG TABLE kinds", false),
    ("OPTIMIZE TABLE kinds", false),
];

#[test]
fn only_an_index_privilege_account_or_statistics_mention_waits_for_the_catalog_under_the_policy() {
    let configured = ["shop.kinds".to_string()];
    let record = std::collections::HashMap::from([(
        "shop.kinds".to_string(),
        super::table_print::TablePrint {
            table_id: 1,
            row_versions: 0,
            columns: Vec::new(),
        },
    )]);
    for (sql, stops) in MENTION_LEDGER {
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
            let stopped = catalog_deferral(refusal, &text, SqlMode::default(), &record);
            assert_eq!(
                stopped.is_err(),
                *stops,
                "fold={fold} {spelled}: {stopped:?}"
            );
        }
    }
}

/// The reviewer's statement of 2026-12-06: under gbk the bytes E4 B8 AD 5C are two characters, so the server closes the first comment after AD 5C and adds the cascading foreign key, while a byte reading sees `\'` and one `ADD INDEX`.
const HIDDEN_FOREIGN_KEY: &[u8] = b"ALTER TABLE kinds ADD INDEX zz_i (name) COMMENT '\xe4\xb8\xad\\', ADD CONSTRAINT zz_fk FOREIGN KEY (id) REFERENCES other(id) ON DELETE CASCADE, ADD INDEX zz_j (name, id) COMMENT '#'";

/// 2026-12-06: a cascading foreign key whose spaces are 0xA0, a blank to the server under latin1, latin2, cp1250 and other single-byte sets, and an error under utf8mb3 and utf8mb4.
const LATIN_BLANK_FOREIGN_KEY: &[u8] = b"ALTER TABLE kinds ADD CONSTRAINT\xa0f FOREIGN\xa0KEY (id) REFERENCES\xa0other(id) ON DELETE CASCADE";

/// 2026-12-06: the same foreign key with 0xFF, a blank to the server under cp852, cp866 and keybcs2.
const CP852_BLANK_FOREIGN_KEY: &[u8] = b"ALTER TABLE kinds ADD CONSTRAINT\xfff FOREIGN\xffKEY (id) REFERENCES\xffother(id) ON DELETE CASCADE";

/// 2026-12-06: the same foreign key written all-ASCII, which stops for its `FOREIGN` word.
const ASCII_FOREIGN_KEY: &[u8] =
    b"ALTER TABLE kinds ADD CONSTRAINT f FOREIGN KEY (id) REFERENCES other(id) ON DELETE CASCADE";

/// 2026-12-06: statements naming the captured `shop.kinds` with the client collation id of their QUERY event, and whether the reader under the grants policy stops at once (`true`) or lets them wait for the catalog compare (`false`); a statement with a byte above 0x7F waits only under utf8mb3, utf8mb4 or ascii, since gbk, sjis, big5, cp932, gb18030 and euckr can hide an ASCII byte inside a multibyte character and latin1, latin2, cp1250 and other single-byte sets read 0xA0 or 0xFF as a blank, and an all-ASCII one waits under any known character set but swe7, where `[ ] ^ { } ~` are letters (measured on 8.0.46 and 8.4.13); under utf8mb4 every non-ASCII character, Unicode spaces included, is part of a name on both servers and to the reader, so an ALTER specification with such a character outside quotes stops, and the reviewer's bytes are one `ADD INDEX` with a long comment, which adds no foreign key.
const CHARSET_LEDGER: &[(Option<u16>, &[u8], bool)] = &[
    (Some(28), HIDDEN_FOREIGN_KEY, true),
    (Some(87), HIDDEN_FOREIGN_KEY, true),
    (Some(13), HIDDEN_FOREIGN_KEY, true),
    (Some(1), HIDDEN_FOREIGN_KEY, true),
    (Some(95), HIDDEN_FOREIGN_KEY, true),
    (Some(248), HIDDEN_FOREIGN_KEY, true),
    (Some(19), HIDDEN_FOREIGN_KEY, true),
    (None, HIDDEN_FOREIGN_KEY, true),
    (Some(251), HIDDEN_FOREIGN_KEY, true),
    (
        Some(28),
        b"ALTER TABLE kinds ADD INDEX i (name) COMMENT '\x81\\', DROP COLUMN name, ADD INDEX j (id) COMMENT '#'",
        true,
    ),
    (
        Some(13),
        b"ALTER TABLE kinds ADD INDEX i (name) COMMENT '\x95\\', DROP COLUMN name, ADD INDEX j (id) COMMENT '#'",
        true,
    ),
    (
        Some(1),
        b"ALTER TABLE kinds ADD INDEX i (name) COMMENT '\xa5\\', DROP COLUMN name, ADD INDEX j (id) COMMENT '#'",
        true,
    ),
    (
        Some(248),
        b"ALTER TABLE kinds ADD INDEX `i\x81` (name), DROP COLUMN name, ADD INDEX `j` (id)",
        true,
    ),
    (Some(28), b"CREATE INDEX \xd6\xd0 ON kinds (name)", true),
    (Some(255), HIDDEN_FOREIGN_KEY, false),
    (Some(45), HIDDEN_FOREIGN_KEY, false),
    (
        Some(45),
        b"ALTER TABLE kinds ADD INDEX zz_i (name) COMMENT '\xe4\xb8\xad', ADD CONSTRAINT zz_fk FOREIGN KEY (id) REFERENCES other(id) ON DELETE CASCADE",
        true,
    ),
    (
        Some(255),
        b"ALTER TABLE kinds ADD INDEX zz_i (name) COMMENT '\xe4\xb8\xad'",
        false,
    ),
    (
        Some(8),
        b"ALTER TABLE kinds ADD INDEX zz_i (name) COMMENT '\xe9\\''",
        true,
    ),
    (
        Some(12),
        b"ALTER TABLE kinds ADD INDEX zz_i (name) COMMENT '\xa4\xa2'",
        true,
    ),
    (Some(8), LATIN_BLANK_FOREIGN_KEY, true),
    (Some(9), LATIN_BLANK_FOREIGN_KEY, true),
    (Some(51), LATIN_BLANK_FOREIGN_KEY, true),
    (Some(40), CP852_BLANK_FOREIGN_KEY, true),
    (None, LATIN_BLANK_FOREIGN_KEY, true),
    (Some(8), b"ALTER TABLE kinds ADD\xa0INDEX ix (name)", true),
    (Some(8), ASCII_FOREIGN_KEY, true),
    (Some(9), ASCII_FOREIGN_KEY, true),
    (Some(40), ASCII_FOREIGN_KEY, true),
    (Some(51), ASCII_FOREIGN_KEY, true),
    (Some(8), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(9), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(40), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(51), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(255), LATIN_BLANK_FOREIGN_KEY, true),
    (Some(33), LATIN_BLANK_FOREIGN_KEY, true),
    (
        Some(255),
        b"ALTER TABLE kinds ADD CONSTRAINT\xc2\xa0f FOREIGN\xc2\xa0KEY (id) REFERENCES\xc2\xa0other(id) ON DELETE CASCADE",
        true,
    ),
    (
        Some(255),
        b"ALTER TABLE kinds ADD INDEX ix (name) COMMENT '\xe3\x80\x80\xc2\xa0'",
        false,
    ),
    (
        Some(28),
        b"ALTER TABLE kinds ADD INDEX zz_i (name) COMMENT 'a\\', DROP COLUMN name'",
        false,
    ),
    (Some(28), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(95), b"GRANT SELECT (id) ON shop.kinds TO 'u'@'%'", false),
    (None, b"ALTER TABLE kinds ADD INDEX ix (name)", true),
    (Some(10), b"ALTER TABLE kinds ADD INDEX ix (name)", true),
    (Some(82), b"ALTER TABLE kinds ADD INDEX ix (name)", true),
    (Some(255), b"ALTER TABLE kinds ADD COLUMN \xc3\xa9 INT", true),
    (Some(255), b"ALTER TABLE kinds RENAME INDEX\xc2\xa0x", true),
    (Some(255), b"ALTER TABLE kinds RENAME KEY\xe3\x80\x80x", true),
    (Some(10), b"ALTER TABLE kinds RENAME KEY[x", true),
    (None, b"ALTER TABLE kinds RENAME KEY[x", true),
    (Some(255), b"ALTER TABLE kinds RENAME INDEX i TO j junk", true),
    (Some(255), b"ALTER TABLE kinds RENAME INDEX i TO j x", true),
    (Some(255), b"ALTER TABLE kinds RENAME INDEX i TO 12", true),
    (Some(255), b"ALTER TABLE kinds RENAME COLUMN a TO b", true),
    (Some(10), b"ALTER TABLE kinds RENAME INDEX i TO j", true),
    (Some(255), b"ALTER TABLE kinds RENAME INDEX i TO j", false),
    (Some(8), b"ALTER TABLE kinds RENAME INDEX i TO j;", false),
    (Some(255), b"ALTER TABLE kinds RENAME KEY `i x` TO `j`", false),
    (
        Some(255),
        b"ALTER TABLE kinds RENAME INDEX i TO j, RENAME KEY k$1 TO `l`",
        false,
    ),
];

#[test]
fn a_statement_with_a_byte_above_0x7f_waits_for_the_catalog_only_under_utf8mb3_utf8mb4_or_ascii() {
    let configured = ["shop.kinds".to_string()];
    let record = std::collections::HashMap::from([(
        "shop.kinds".to_string(),
        super::table_print::TablePrint {
            table_id: 1,
            row_versions: 0,
            columns: Vec::new(),
        },
    )]);
    for &(collation, raw, stops) in CHARSET_LEDGER {
        let text = QueryText {
            raw,
            db: b"shop",
            collation,
        };
        let shown = String::from_utf8_lossy(raw);
        let refusal = query_refusal(
            true,
            false,
            RenameRule::Read,
            &text,
            SqlMode::default(),
            &configured,
            &["shop".to_string()],
        )
        .unwrap_or_else(|| panic!("{collation:?} {shown}: names the captured table"));
        let stopped = catalog_deferral(refusal, &text, SqlMode::default(), &record);
        assert_eq!(
            stopped.is_err(),
            stops,
            "{collation:?} {shown}: {stopped:?}"
        );
    }
}

/// 2026-12-06: renames under `on_table_rename: fail` with no grants policy, with the client collation id of their QUERY event, and whether the reader stops (`true`); an `ALTER`, or a statement holding the letters `rename`, naming the captured table with a byte above 0x7F stops unless its character set is utf8mb3, utf8mb4 or ascii, and all-ASCII under swe7 or no character set, since the lexer may miss a `RENAME` hidden by a multibyte character, a high byte the server reads as a blank or a swe7 letter; under utf8mb4 a Unicode space after `INDEX`, `KEY` or `COLUMN` makes one new table name, as `[` does under swe7 (measured on 8.0.46 and 8.4.13), so a `RENAME` spec stops unless it is exactly `RENAME INDEX|KEY|COLUMN <name> TO <name>` with plain or quoted names, and a Unicode space glued to `RENAME` makes a word the server rejects.
const RENAME_CHARSET_LEDGER: &[(Option<u16>, &[u8], bool)] = &[
    (
        Some(28),
        b"ALTER TABLE kinds COMMENT '\x81\\', RENAME TO kinds_old, COMMENT '#'",
        true,
    ),
    (
        Some(13),
        b"RENAME TABLE kinds TO _kinds_del, _kinds_gho TO kinds /* \x95\x5c */",
        true,
    ),
    (
        Some(45),
        b"ALTER TABLE kinds COMMENT '\xe4\xb8\xad\\', RENAME TO kinds_old, COMMENT '#'",
        false,
    ),
    (
        Some(45),
        b"RENAME TABLE kinds TO _kinds_del, _kinds_gho TO kinds /* \xe4\xb8\xad */",
        false,
    ),
    (
        Some(28),
        b"RENAME TABLE kinds TO _kinds_del, _kinds_gho TO kinds",
        false,
    ),
    (Some(28), b"ALTER TABLE other COMMENT '\x81\\'", false),
    (Some(8), b"RENAME\xa0TABLE kinds TO kinds_old", true),
    (Some(8), b"ALTER TABLE kinds RENAME\xa0TO kinds_old", true),
    (Some(8), b"ALTER TABLE kinds_new RENAME\xa0TO kinds", true),
    (Some(9), b"RENAME\xa0TABLE kinds TO kinds_old", true),
    (Some(9), b"ALTER TABLE kinds_new RENAME\xa0TO kinds", true),
    (Some(51), b"ALTER TABLE kinds RENAME\xa0TO kinds_old", true),
    (Some(40), b"RENAME\xffTABLE kinds TO kinds_old", true),
    (Some(40), b"ALTER TABLE kinds_new RENAME\xffTO kinds", true),
    (None, b"RENAME\xa0TABLE kinds TO kinds_old", true),
    (Some(8), b"ALTER TABLE kinds ADD\xa0INDEX ix (name)", true),
    (Some(8), b"\xa0RENAME TABLE kinds TO kinds_old", true),
    (Some(8), b"/* \xe9 */ RENAME TABLE kinds TO kinds_old", true),
    (Some(8), b"RENAME TABLE kinds TO kinds_old", true),
    (Some(40), b"ALTER TABLE kinds_new RENAME TO kinds", true),
    (Some(8), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(9), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(40), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(51), b"ALTER TABLE kinds ADD INDEX ix (name)", false),
    (Some(8), b"RENAME\xa0TABLE other TO other_old", false),
    (Some(255), b"RENAME\xa0TABLE kinds TO kinds_old", false),
    (
        Some(255),
        b"ALTER TABLE kinds_new RENAME\xa0TO kinds",
        false,
    ),
    (Some(255), b"RENAME\xc2\xa0TABLE kinds TO kinds_old", false),
    (Some(255), b"ALTER TABLE kinds RENAME INDEX\xc2\xa0x", true),
    (
        Some(255),
        b"ALTER TABLE kinds RENAME KEY\xe3\x80\x80x",
        true,
    ),
    (Some(45), b"ALTER TABLE kinds RENAME COLUMN\xc2\xa0x", true),
    (Some(10), b"ALTER TABLE kinds RENAME KEY[x", true),
    (Some(82), b"ALTER TABLE kinds RENAME KEY[x", true),
    (None, b"ALTER TABLE kinds RENAME KEY[x", true),
    (Some(10), b"ALTER TABLE kinds RENAME INDEX i TO j", true),
    (
        Some(255),
        b"ALTER TABLE kinds RENAME INDEX i TO j junk",
        true,
    ),
    (Some(255), b"ALTER TABLE kinds RENAME INDEX i TO 12", true),
    (Some(255), b"ALTER TABLE kinds RENAME KEY i", true),
    (
        Some(255),
        b"ALTER TABLE kinds ADD INDEX ix (name), RENAME COLUMN a TO b c",
        true,
    ),
    (Some(255), b"ALTER TABLE kinds RENAME INDEX i TO j", false),
    (Some(255), b"ALTER TABLE kinds RENAME COLUMN a TO b", false),
    (
        Some(255),
        b"ALTER TABLE kinds RENAME KEY `i x` TO `j`",
        false,
    ),
    (Some(8), b"ALTER TABLE kinds RENAME INDEX i TO j;", false),
    (Some(255), b"ALTER TABLE other RENAME INDEX\xc2\xa0x", false),
    (
        Some(255),
        b"ALTER TABLE other RENAME INDEX i TO j junk",
        false,
    ),
    (
        Some(255),
        b"ALTER TABLE other RENAME KEY\xe3\x80\x80x",
        false,
    ),
];

#[test]
fn a_rename_with_a_byte_above_0x7f_stops_under_the_stop_rule_unless_utf8mb3_utf8mb4_or_ascii() {
    let configured = ["shop.kinds".to_string()];
    for &(collation, raw, stops) in RENAME_CHARSET_LEDGER {
        let text = QueryText {
            raw,
            db: b"shop",
            collation,
        };
        let refusal = query_refusal(
            false,
            false,
            RenameRule::Stop,
            &text,
            SqlMode::default(),
            &configured,
            &["shop".to_string()],
        );
        assert_eq!(
            matches!(refusal, Some(QueryRefusal::TableReplaced(_))),
            stops,
            "{collation:?} {}: {refusal:?}",
            String::from_utf8_lossy(raw)
        );
    }
}

/// 2026-12-06: statements under `on_table_rename: fail` with no grants policy, sent under utf8mb4, and whether the reader stops (`true`); 8.4.13 runs `/*!080000 ... */` with a six-digit version and logs it verbatim while the lexer reads five digits, so any executable comment outside quotes and comments that names the captured table stops, and one naming only other tables reads on (measured on 8.4.13; 8.0.46 refuses the six-digit form).
const RENAME_VERSION_COMMENT_LEDGER: &[(&str, bool)] = &[
    ("ALTER TABLE /*!080000 kinds */ RENAME TO kinds_old", true),
    (
        "/*!080000 RENAME TABLE kinds TO kinds_old, other TO kinds */",
        true,
    ),
    ("/*!80000 RENAME TABLE kinds TO x */", true),
    ("ALTER TABLE kinds /*!80000 RENAME TO x */", true),
    ("ALTER TABLE kinds /*!080000 RENAME TO kinds_b */", true),
    ("ALTER TABLE other /*!080000 RENAME TO kinds */", true),
    ("RENAME TABLE other TO /*!080000 kinds */", true),
    ("/*!080000 ALTER TABLE kinds RENAME TO x */", true),
    ("/*!40000 ALTER TABLE kinds DISABLE KEYS */", true),
    ("ALTER TABLE /*!080000 other */ RENAME TO other_old", false),
    (
        "/*!080000 RENAME TABLE other TO other_old, swap TO other */",
        false,
    ),
    ("/*!80000 RENAME TABLE other TO x */", false),
    ("ALTER TABLE other /*!80000 RENAME TO x */", false),
    ("ALTER TABLE kinds RENAME INDEX i TO j", false),
    ("ALTER TABLE kinds COMMENT '/*!080000 x */'", false),
    ("ALTER TABLE kinds ADD INDEX i (v) /* /*!080000 */", false),
];

#[test]
fn a_statement_with_an_executable_comment_naming_a_captured_table_stops_under_the_stop_rule() {
    let configured = ["shop.kinds".to_string()];
    for &(sql, stops) in RENAME_VERSION_COMMENT_LEDGER {
        let text = QueryText {
            raw: sql.as_bytes(),
            db: b"shop",
            collation: Some(255),
        };
        let refusal = query_refusal(
            false,
            false,
            RenameRule::Stop,
            &text,
            SqlMode::default(),
            &configured,
            &["shop".to_string()],
        );
        assert_eq!(
            matches!(refusal, Some(QueryRefusal::TableReplaced(_))),
            stops,
            "{sql}: {refusal:?}"
        );
    }
}

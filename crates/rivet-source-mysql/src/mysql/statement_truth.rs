//! Replays the MySQL statement-truth corpus through the QUERY-event readers of the binlog reader, with and without the grants policy.

use crate::mysql::cdc::ddl::statement_frame;
use crate::mysql::cdc::query_refusal::{QueryRefusal, QueryText, query_refusal};
use crate::mysql::cdc::routing::captured_databases;
use crate::mysql::statement::SqlMode;
use crate::source::statement_truth::{
    Class, Corpus, Direction, Known, Row, corpora, ledger_failures, per_item,
};

/// One fixture's reader: its fold, its captured tables and the databases they name, read once.
struct Reader {
    fold: bool,
    configured: Vec<String>,
    databases: Vec<String>,
}

impl Reader {
    /// The reader of the corpus `c`.
    fn of(c: &Corpus) -> Self {
        let configured = c.header.captured.clone();
        let databases = captured_databases(&configured, &std::collections::HashMap::new(), "");
        Reader {
            fold: c.header.fold,
            configured,
            databases,
        }
    }

    /// The refusal the event loop gives one logged statement.
    fn refusal(&self, row: &Row, policy: bool) -> Option<QueryRefusal> {
        let raw = row.bytes();
        let mode = SqlMode::from_bits(row.mode);
        let text = QueryText {
            raw: &raw,
            db: row.db.as_bytes(),
            collation: Some(row.cs),
        };
        query_refusal(
            policy,
            self.fold,
            &text,
            mode,
            &self.configured,
            &self.databases,
        )
    }

    /// The class a run without `columns_from: grants` gives a statement.
    fn without_policy(&self, row: &Row) -> Class {
        if !reaches_reader(row) {
            return Class::None;
        }
        match self.refusal(row, false).as_ref().map(class_of) {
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
    fn caught_with_policy(&self, row: &Row) -> bool {
        self.refusal(row, true).is_some()
            || (row.owed() == Class::Privilege && statement_frame(false, &row.bytes()).1)
    }

    /// The class a run under `columns_from: grants` gives a statement.
    fn with_policy(&self, row: &Row) -> Class {
        if !reaches_reader(row) {
            return Class::None;
        }
        match (self.caught_with_policy(row), row.owed()) {
            (false, _) => Class::None,
            (true, Class::None) => Class::StatementWrite,
            (true, owed) => owed,
        }
    }
}

/// The class of a refusal.
fn class_of(refusal: &QueryRefusal) -> Class {
    match refusal {
        QueryRefusal::Truncate(_) => Class::Truncate,
        QueryRefusal::ColumnRename(_) => Class::RenameColumn,
        QueryRefusal::TableRename(_) | QueryRefusal::TableReplaced(_) => Class::RenameTable,
        QueryRefusal::Drop(_) | QueryRefusal::DropDatabase(_) => Class::Drop,
        QueryRefusal::PartitionRows(_) => Class::DataChange,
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
        "accepted: the policy stops on any statement that names a captured table, a benign one continues after .claude/handoff/2026-10-30/issue-grants-benign-ddl-continues.md"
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
        21,
        concat!(
            "2026-10-31: a no-op change, a read or a literal that names a captured table; ",
            benign!()
        ),
    ),
    over(
        None,
        "otherdb.",
        21,
        concat!(
            "2026-10-31: a no-op change, a read or a literal that names a captured table; ",
            benign!()
        ),
    ),
    over(
        None,
        "otherdb_bare.",
        8,
        concat!(
            "2026-10-31: a no-op change or a drop of a missing table whose bare name is captured; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "pos.",
        156,
        concat!(
            "2026-10-31: a no-op change or a literal at 18 positions that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "pos.",
        168,
        concat!(
            "2026-10-31: a no-op change or a literal at 18 positions that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "pos.",
        168,
        concat!(
            "2026-10-31: a no-op change or a literal at 18 positions that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.0-lctn0"),
        "spell.",
        60,
        concat!(
            "2026-10-31: a no-op change or a literal in a spelling that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn0"),
        "spell.",
        60,
        concat!(
            "2026-10-31: a no-op change or a literal in a spelling that names a captured table; ",
            benign!()
        ),
    ),
    over(
        Some("8.4-lctn1"),
        "spell.",
        76,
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
        2,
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
        |c| {
            let reader = Reader::of(c);
            move |row: &Row| reader.without_policy(row)
        },
        LEDGER_WITHOUT_POLICY,
    );
    assert_eq!(failures, Vec::<String>::new(), "{}", failures.join("\n"));
}

#[test]
fn every_server_fixture_agrees_with_the_reader_under_the_policy() {
    let failures = ledger_failures(
        &corpora("mysql"),
        |c| {
            let reader = Reader::of(c);
            move |row: &Row| reader.with_policy(row)
        },
        LEDGER_WITH_POLICY,
    );
    assert_eq!(failures, Vec::<String>::new(), "{}", failures.join("\n"));
}

#[test]
fn every_server_fixture_has_no_ascii_statement_that_passes_under_the_policy() {
    let all = corpora("mysql");
    let passed = per_item(&all, |c| {
        let reader = Reader::of(c);
        let passed: Vec<String> = c
            .rows
            .iter()
            .filter(|r| r.owed() != Class::None && r.bytes().is_ascii())
            .filter(|r| reader.with_policy(r) == Class::None)
            .map(Row::describe)
            .collect();
        passed
    });
    for (c, passed) in all.iter().zip(passed) {
        assert_eq!(
            passed,
            Vec::<String>::new(),
            "{}: ASCII statements owed a stop that pass under the policy",
            c.header.server
        );
    }
}

#[test]
fn the_mysql_corpus_is_not_empty() {
    assert!(
        !corpora("mysql").is_empty(),
        "no mysql statement corpus found"
    );
}

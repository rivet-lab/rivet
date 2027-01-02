//! The question asked of the mined log, and what one row of the answer is.

use crate::source::cdc::ChangeOp;
use crate::source::oracle::cdc::byte_text::{first_piece, functions, lengths_of, second_piece};
use crate::source::oracle::cdc::query::lit;
use crate::source::oracle::cdc::tables::Captured;

/// How an Oracle commit group buffer is named to the operator.
pub(crate) const TX_TERMS: crate::source::cdc::tx_buffer::TxTerms =
    crate::source::cdc::tx_buffer::TxTerms {
        tag: "oracle",
        subject: "one commit SCN (one or more transactions)",
        unit: "commit SCN",
        label: "oracle-scn",
        repeats: "",
        head: crate::source::cdc::PORTION,
    };

/// The select expression of a DDL's own text.
const DDL_TEXT: &str = "CASE WHEN OPERATION = 'DDL' THEN SQL_REDO END";

/// The contents query's columns ahead of the per-column slots, in select order.
const FIXED_COLUMNS: [&str; 12] = [
    "TO_CHAR(COMMIT_SCN)",
    "TO_CHAR(SEQUENCE#)",
    "RAWTOHEX(XID)",
    "OPERATION",
    "SEG_OWNER",
    "TABLE_NAME",
    "TO_CHAR(STATUS)",
    "INFO",
    DDL_TEXT,
    "ROW_ID",
    "TO_CHAR(SCN)",
    "USERNAME",
];

/// How a row change's column values are asked for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Ask {
    /// The SQL text of the change, printed by LogMiner once a row and read here.
    #[default]
    Text,
    /// The same text with a mark in the place of bytes that are no character, for a log the driver cannot read.
    Marked,
    /// Three function calls a column, for a text this reader cannot read.
    Calls,
}

/// Select-list index of the flag that says the SQL text goes on in the next row ([`Ask::Text`]).
pub(super) const GOES_ON: usize = FIXED_COLUMNS.len();

/// Select-list index of the second piece of the text ([`Ask::Marked`]).
pub(super) const SECOND_PIECE: usize = GOES_ON + 3;

/// Select-list index of the byte lengths `side` stores ([`Ask::Text`], [`Ask::Marked`]).
pub(super) fn length_slot(side: Side) -> usize {
    GOES_ON
        + match side {
            Side::Redo => 1,
            Side::Undo => 2,
        }
}

/// The operations LogMiner writes for a captured table that change no row of it.
const ROWLESS_OPERATIONS: &str = "'INTERNAL', 'SELECT_FOR_UPDATE'";

/// Select-list index of column `j`'s `COLUMN_PRESENT` bits.
pub(super) fn presence_slot(j: usize) -> usize {
    FIXED_COLUMNS.len() + 3 * j
}

/// Select-list index of column `j`'s mined value from `side`.
pub(super) fn value_slot(j: usize, side: Side) -> usize {
    presence_slot(j)
        + match side {
            Side::Redo => 1,
            Side::Undo => 2,
        }
}

/// The column name `DBMS_LOGMNR` takes, quoted so that it matches the catalog's own spelling.
pub(super) fn mined_column(owner: &str, table: &str, column: &str) -> String {
    if seeded!("logminer-folds-a-column-name", true, false) {
        return format!("{owner}.{table}.{column}");
    }
    format!("\"{owner}\".\"{table}\".\"{column}\"")
}

/// Whether a mined row is a change of `t`, as a predicate.
pub(super) fn is(t: &Captured) -> String {
    format!(
        "SEG_OWNER = {} AND TABLE_NAME = {}",
        lit(&t.owner),
        lit(&t.table)
    )
}

/// The contents query's select list: the fixed columns, then the text's flag or three slots per column.
fn contents_select(tables: &[Captured], ask: Ask) -> Vec<String> {
    if ask != Ask::Calls {
        return FIXED_COLUMNS
            .iter()
            .map(|c| match *c == DDL_TEXT {
                true => first_piece(ask),
                false => (*c).into(),
            })
            .chain(["TO_CHAR(CSF)".into()])
            .chain([Side::Redo, Side::Undo].map(|side| lengths_of(tables, side)))
            .chain((ask == Ask::Marked).then(second_piece))
            .collect();
    }
    let slots = tables.iter().map(|t| t.columns.len()).max().unwrap_or(0);
    let per_slot = |j: usize, f: &dyn Fn(&str) -> String| {
        let arms: String = tables
            .iter()
            .filter_map(|t| {
                let (c, _) = t.columns.get(j)?;
                let spec = lit(&mined_column(&t.owner, &t.table, c));
                Some(format!(" WHEN {} THEN {}", is(t), f(&spec)))
            })
            .collect();
        format!("CASE{arms} END")
    };
    let mut select: Vec<String> = FIXED_COLUMNS.map(String::from).into();
    for j in 0..slots {
        select.push(per_slot(j, &|s| {
            format!(
                "TO_CHAR(SYS.DBMS_LOGMNR.COLUMN_PRESENT(REDO_VALUE, {s}) * 2 \
                 + SYS.DBMS_LOGMNR.COLUMN_PRESENT(UNDO_VALUE, {s}))"
            )
        }));
        for side in ["REDO_VALUE", "UNDO_VALUE"] {
            select.push(per_slot(j, &|s| {
                format!("SYS.DBMS_LOGMNR.MINE_VALUE({side}, {s})")
            }));
        }
    }
    select
}

/// The contents query: one row per captured change of `tables` committed after `after_commit`.
pub(super) fn contents_sql(
    tables: &[Captured],
    con_name: &str,
    after_commit: u64,
    ask: Ask,
) -> String {
    let captured: Vec<String> = tables.iter().map(|t| format!("({})", is(t))).collect();
    let container = if con_name.is_empty() {
        String::new()
    } else {
        format!("SRC_CON_NAME = {} AND ", lit(con_name))
    };
    let rowless = seeded!(
        "oracle-direct-insert-skipped",
        format!("{ROWLESS_OPERATIONS}, 'DIRECT INSERT'"),
        ROWLESS_OPERATIONS.to_string()
    );
    let whole = match ask {
        Ask::Text | Ask::Marked => "",
        Ask::Calls => "CSF = 0 AND ",
    };
    let declared = match ask {
        Ask::Text | Ask::Marked => functions(tables),
        Ask::Calls => String::new(),
    };
    format!(
        "{declared}SELECT {} FROM V$LOGMNR_CONTENTS WHERE OPERATION = 'MISSING_SCN' OR ({container}\
         (COMMIT_SCN > {after_commit} OR (COMMIT_SCN IS NULL AND OPERATION = 'DDL')) AND (OPERATION = 'DDL' OR \
         (OPERATION NOT IN ({rowless}) AND {whole}({}))))",
        contents_select(tables, ask).join(", "),
        captured.join(" OR ")
    )
}

/// Whether a DDL mined at `scn` committed after `after`, or `None` when only its transaction's COMMIT can tell.
pub(super) fn ddl_is_after(commit: Option<u64>, scn: Option<u64>, after: u64) -> Option<bool> {
    commit
        .map(|commit| commit > after)
        .or_else(|| (scn > Some(after)).then_some(true))
}

/// Whether the commit SCN text a transaction's COMMIT gave is past `after`; no COMMIT in the window is not.
pub(super) fn commit_is_after(commit: Option<&str>, after: u64) -> bool {
    commit.and_then(|s| s.parse::<u64>().ok()) > Some(after)
}

/// The query for the commit SCN of transaction `xid`, its id in hex.
pub(super) fn commit_of_sql(xid: &str) -> String {
    format!(
        "SELECT TO_CHAR(MAX(SCN)) FROM V$LOGMNR_CONTENTS WHERE OPERATION = 'COMMIT' \
         AND XID = HEXTORAW({})",
        lit(xid)
    )
}

/// Whether LogMiner says it could not decode a row: by its operation, or by a non-zero status alone.
pub(super) fn not_decoded(operation: &str, status: &str) -> bool {
    operation == "UNSUPPORTED" || status != "0"
}

/// Whether a change is an UPDATE whose every column is the `same` before and after.
pub(super) fn changes_no_value(op: ChangeOp, same: &[bool]) -> bool {
    op == ChangeOp::Update && same.iter().all(|s| *s)
}

/// The row change an operation name stands for, or `None` for a name this reader does not know.
pub(super) fn row_operation(name: &str) -> Option<ChangeOp> {
    Some(match name {
        "INSERT" | "DIRECT INSERT" => ChangeOp::Insert,
        "UPDATE" => ChangeOp::Update,
        "DELETE" => ChangeOp::Delete,
        _ => return None,
    })
}

/// Which image a column value comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Side {
    Redo,
    Undo,
}

/// `(before, after)` sources for one column of `op`, from whether its redo and its undo carry the column.
pub(crate) fn image_sides(
    op: ChangeOp,
    (redo, undo): (bool, bool),
) -> Option<(Option<Side>, Option<Side>)> {
    let either = |first: Side| match (first, redo, undo) {
        (Side::Redo, true, _) | (Side::Undo, true, false) => Some(Side::Redo),
        (Side::Undo, _, true) | (Side::Redo, false, true) => Some(Side::Undo),
        _ => None,
    };
    match op {
        ChangeOp::Insert => redo.then_some((None, Some(Side::Redo))),
        ChangeOp::Delete => undo.then_some((Some(Side::Undo), None)),
        ChangeOp::Update => Some((Some(either(Side::Undo)?), Some(either(Side::Redo)?))),
    }
}

/// Refuse a DDL that moved a captured table's rows, naming why re-running cannot fix it and the recovery order.
pub(crate) fn row_move_refusal_message(
    owner: &str,
    table: &str,
    stmt: &str,
    truncate: bool,
) -> String {
    let stmt = stmt.trim().trim_end_matches(';');
    let what = if truncate {
        format!("was TRUNCATEd (`{stmt}`), and this reader cannot represent that as a change")
    } else {
        format!(
            "was dropped, renamed, or had rows taken out or swapped in by a DDL (`{stmt}`), and \
             this reader cannot represent that as a change"
        )
    };
    format!(
        "oracle cdc: `{owner}.{table}` {what}. Skipping it would leave every row the statement \
         removed sitting in the destination with no DELETE to retract it, permanently, and every \
         row it brought in would never be delivered, because those rows moved without events and \
         no later capture can reconcile them. Every re-run stops here again: the checkpoint sits \
         at the last commit before the statement. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Whether a row committed at `next` belongs to the group being read for commit SCN `commit`.
pub(crate) fn joins_commit_group(commit: u64, next: u64) -> bool {
    next == commit
}

/// Numbers the transactions of one commit SCN in the order they arrive.
#[derive(Default)]
pub(crate) struct Transactions {
    held: Option<String>,
    number: u64,
}

impl Transactions {
    /// The number of the transaction whose row arrives with `xid`.
    pub(crate) fn number(&mut self, xid: &str) -> u64 {
        match &self.held {
            Some(held) if held == xid => {}
            before => {
                self.number += u64::from(before.is_some());
                self.held = Some(xid.to_string());
            }
        }
        self.number
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::ChangeOp;
    use crate::source::oracle::cdc::statement::{
        Ask, FIXED_COLUMNS, GOES_ON, SECOND_PIECE, Side, TX_TERMS, Transactions, changes_no_value,
        commit_is_after, commit_of_sql, contents_select, contents_sql, ddl_is_after, image_sides,
        joins_commit_group, length_slot, not_decoded, presence_slot, row_move_refusal_message,
        row_operation, value_slot,
    };
    use crate::source::oracle::cdc::test_support::captured;

    #[test]
    fn the_slot_layout_is_three_per_column_after_the_fixed_columns() {
        assert_eq!(FIXED_COLUMNS.len(), 12);
        assert_eq!(
            [presence_slot(0), presence_slot(1), presence_slot(4)],
            [12, 15, 24]
        );
        assert_eq!(
            [value_slot(0, Side::Redo), value_slot(0, Side::Undo)],
            [13, 14]
        );
        assert_eq!(
            [value_slot(4, Side::Redo), value_slot(4, Side::Undo)],
            [25, 26]
        );
    }

    #[test]
    fn the_slot_the_query_fills_for_a_column_is_the_slot_the_reader_asks_for() {
        let tables = [
            captured("APP", "ORDERS", &["ID", "NOTE", "AT"]),
            captured("O'X", "T", &["K"]),
        ];
        let select = contents_select(&tables, Ask::Calls);
        assert_eq!(select.len(), 12 + 3 * 3, "the widest table sizes the list");
        assert_eq!(select[..12], FIXED_COLUMNS);
        for (j, col) in ["ID", "NOTE", "AT"].iter().enumerate() {
            let spec = format!("'\"APP\".\"ORDERS\".\"{col}\"'");
            let wide = "CASE WHEN SEG_OWNER = 'APP' AND TABLE_NAME = 'ORDERS' THEN";
            let narrow = if j == 0 {
                " WHEN SEG_OWNER = 'O''X' AND TABLE_NAME = 'T' THEN"
            } else {
                ""
            };
            let k = "'\"O''X\".\"T\".\"K\"'";
            let arm = |f: &dyn Fn(&str) -> String| {
                let tail = if j == 0 {
                    format!("{narrow} {}", f(k))
                } else {
                    String::new()
                };
                format!("{wide} {}{tail} END", f(&spec))
            };
            assert_eq!(
                select[presence_slot(j)],
                arm(&|s| format!(
                    "TO_CHAR(SYS.DBMS_LOGMNR.COLUMN_PRESENT(REDO_VALUE, {s}) * 2 + \
                     SYS.DBMS_LOGMNR.COLUMN_PRESENT(UNDO_VALUE, {s}))"
                ))
            );
            assert_eq!(
                select[value_slot(j, Side::Redo)],
                arm(&|s| format!("SYS.DBMS_LOGMNR.MINE_VALUE(REDO_VALUE, {s})"))
            );
            assert_eq!(
                select[value_slot(j, Side::Undo)],
                arm(&|s| format!("SYS.DBMS_LOGMNR.MINE_VALUE(UNDO_VALUE, {s})"))
            );
        }
    }

    #[test]
    fn the_contents_query_is_byte_identical_to_the_one_before_the_layout_was_named() {
        let tables = [
            captured("APP", "ORDERS", &["ID", "NOTE", "AT"]),
            captured("O'X", "T", &["K"]),
        ];
        assert_eq!(
            contents_sql(&tables, "PDB1", 42, Ask::Calls),
            include_str!("../fixtures/contents_two_tables.sql")
        );
    }

    /// The marked form reads the text in two pieces, and the lengths stand where the reader looks for them.
    #[test]
    fn the_marked_query_reads_two_pieces_and_the_lengths_of_each_image() {
        let mut t = captured("APP", "T", &["K", "V", "W"]);
        t.byte_texts = vec![0, 2];
        let tables = [captured("APP", "U", &["K"]), t];
        let select = contents_select(&tables, Ask::Marked);
        assert_eq!(select.len(), SECOND_PIECE + 1);
        assert_eq!(select[8], "TO_NCHAR(SUBSTR(SQL_REDO, 1, 2000))");
        assert_eq!(select[SECOND_PIECE], "TO_NCHAR(SUBSTR(SQL_REDO, 2001))");
        for (side, values, without) in [
            (Side::Redo, "REDO_VALUE", "DELETE"),
            (Side::Undo, "UNDO_VALUE", "INSERT"),
        ] {
            assert_eq!(
                select[length_slot(side)],
                format!(
                    "CASE WHEN CSF <> 0 OR OPERATION = '{without}' THEN NULL \
                     WHEN SEG_OWNER = 'APP' AND TABLE_NAME = 'T' THEN rivet_lengths_1({values}) END"
                )
            );
        }
        let of = |c: &str| {
            format!(
                "NCHR(1 + NVL(LENGTHB(SYS.DBMS_LOGMNR.MINE_VALUE(v, '\"APP\".\"T\".\"{c}\"')), 0))"
            )
        };
        let declared = format!(
            "WITH FUNCTION rivet_lengths_1(v NUMBER) RETURN NVARCHAR2 IS PRAGMA UDF; \
             BEGIN RETURN {} || {}; END; SELECT ",
            of("K"),
            of("W")
        );
        for ask in [Ask::Text, Ask::Marked] {
            assert!(contents_sql(&tables, "", 7, ask).starts_with(&declared));
        }
        assert!(contents_sql(&tables, "", 7, Ask::Calls).starts_with("SELECT "));
    }

    /// The query for the SQL text calls no LogMiner function and reads every row a long text is split over.
    #[test]
    fn the_text_query_reads_the_whole_text_and_calls_nothing_a_column() {
        let one = [captured("APP", "T", &["K", "V"])];
        let select = contents_select(&one, Ask::Text);
        assert_eq!((select.len(), GOES_ON), (15, 12));
        assert_eq!([&select[8], &select[12]], ["SQL_REDO", "TO_CHAR(CSF)"]);
        assert_eq!(select[13..], ["NULL", "NULL"]);
        let sql = contents_sql(&one, "", 7, Ask::Text);
        assert!(
            !sql.contains("DBMS_LOGMNR") && !sql.contains("CSF = 0"),
            "{sql}"
        );
        assert_eq!(
            sql.split_once(" FROM ").unwrap().1,
            contents_sql(&one, "", 7, Ask::Calls)
                .split_once(" FROM ")
                .unwrap()
                .1
                .replace("CSF = 0 AND ", "")
        );
    }

    #[test]
    fn the_contents_query_names_its_operations_container_and_floor() {
        let one = [captured("O'X", "T", &["K"])];
        let sql = contents_sql(&one, "", 7, Ask::Calls);
        assert!(
            sql.starts_with(&format!("SELECT {}, CASE WHEN ", FIXED_COLUMNS.join(", "))),
            "{sql}"
        );
        assert!(
            sql.ends_with(
                " FROM V$LOGMNR_CONTENTS WHERE OPERATION = 'MISSING_SCN' OR (\
                 (COMMIT_SCN > 7 OR (COMMIT_SCN IS NULL AND OPERATION = 'DDL')) AND \
                 (OPERATION = 'DDL' OR (OPERATION NOT IN ('INTERNAL', 'SELECT_FOR_UPDATE') AND \
                 CSF = 0 AND ((SEG_OWNER = 'O''X' AND TABLE_NAME = 'T')))))"
            ),
            "{sql}"
        );
        assert!(
            contents_sql(&one, "PDB1", 7, Ask::Calls)
                .contains(" OR (SRC_CON_NAME = 'PDB1' AND (COMMIT_SCN > 7 OR ")
        );
    }

    /// The words of the tx-buffer refusal, the spill lines and the spill file, which live tests and the soak parse.
    #[test]
    fn the_tx_buffer_is_named_in_the_engines_own_words() {
        let t = TX_TERMS;
        assert_eq!(
            [t.tag, t.subject, t.unit, t.label, t.repeats],
            [
                "oracle",
                "one commit SCN (one or more transactions)",
                "commit SCN",
                "oracle-scn",
                "",
            ]
        );
    }

    /// A DDL is placed by its commit, else by its own SCN when that is already past the start; otherwise its COMMIT is asked for.
    #[test]
    fn a_ddl_without_a_commit_scn_is_placed_by_its_own_scn_or_its_commit() {
        assert_eq!(ddl_is_after(Some(8), Some(5), 7), Some(true));
        assert_eq!(ddl_is_after(Some(7), Some(5), 7), Some(false));
        assert_eq!(ddl_is_after(None, Some(8), 7), Some(true));
        assert_eq!(ddl_is_after(None, Some(7), 7), None);
        assert_eq!(ddl_is_after(None, None, 7), None);
        assert_eq!(
            commit_of_sql("0600A1"),
            "SELECT TO_CHAR(MAX(SCN)) FROM V$LOGMNR_CONTENTS WHERE OPERATION = 'COMMIT' AND XID = HEXTORAW('0600A1')"
        );
    }

    #[test]
    fn an_operation_this_reader_does_not_know_is_no_row_change() {
        assert_eq!(row_operation("INSERT"), Some(ChangeOp::Insert));
        assert_eq!(row_operation("DIRECT INSERT"), Some(ChangeOp::Insert));
        assert_eq!(row_operation("UPDATE"), Some(ChangeOp::Update));
        assert_eq!(row_operation("DELETE"), Some(ChangeOp::Delete));
        assert_eq!(row_operation("LOB_WRITE"), None);
        assert_eq!(row_operation(""), None);
    }

    #[test]
    fn a_row_move_refusal_names_the_table_the_statement_and_the_remedy() {
        let truncated = row_move_refusal_message("RIVET", "T", " TRUNCATE TABLE t; ", true);
        assert!(
            truncated.starts_with("oracle cdc: `RIVET.T` was TRUNCATEd (`TRUNCATE TABLE t`)"),
            "{truncated}"
        );
        let dropped = row_move_refusal_message("RIVET", "T", "DROP TABLE t;", false);
        assert!(dropped.contains("by a DDL (`DROP TABLE t`)"), "{dropped}");
        for why in [truncated, dropped] {
            assert!(why.contains(crate::source::cdc::checkpoint_identity::RECOVER));
            assert_eq!(
                crate::error::error_code(&crate::source::cdc::checkpoint_identity::truncated(why)),
                Some("RIVET_SOURCE_CDC_TRUNCATED")
            );
        }
    }

    #[test]
    fn a_column_missing_from_the_image_its_op_carries_is_refused_not_nulled() {
        use ChangeOp::*;
        assert_eq!(
            image_sides(Insert, (true, false)),
            Some((None, Some(Side::Redo)))
        );
        assert_eq!(image_sides(Insert, (false, true)), None);
        assert_eq!(
            image_sides(Delete, (false, true)),
            Some((Some(Side::Undo), None))
        );
        assert_eq!(image_sides(Delete, (true, false)), None);
        assert_eq!(
            image_sides(Update, (true, true)),
            Some((Some(Side::Undo), Some(Side::Redo)))
        );
        assert_eq!(
            image_sides(Update, (false, true)),
            Some((Some(Side::Undo), Some(Side::Undo)))
        );
        assert_eq!(
            image_sides(Update, (true, false)),
            Some((Some(Side::Redo), Some(Side::Redo)))
        );
        assert_eq!(image_sides(Update, (false, false)), None);
    }

    #[test]
    fn a_commit_group_takes_only_its_own_scn() {
        assert!(joins_commit_group(7, 7));
        assert!(!joins_commit_group(7, 8));
    }

    #[test]
    fn the_transactions_of_one_commit_scn_are_numbered_as_they_arrive() {
        let mut seen = Transactions::default();
        let numbers = ["B", "B", "A", "A", "C", "B"].map(|xid| seen.number(xid));
        assert_eq!(numbers, [0, 0, 1, 1, 2, 3]);
    }

    /// A DDL whose transaction committed at the start or never in the window was not made after it.
    #[test]
    fn a_ddl_is_after_the_start_only_by_a_later_commit() {
        let of = [Some("9"), Some("10"), Some("11"), None].map(|c| commit_is_after(c, 10));
        assert_eq!(of, [false, false, true, false]);
    }

    /// One changed column makes an UPDATE a change; an insert or a delete always is one.
    #[test]
    fn only_an_update_of_equal_columns_changes_no_value() {
        let of = changes_no_value;
        assert!(of(ChangeOp::Update, &[true, true]));
        assert!(!of(ChangeOp::Update, &[true, false]));
        assert!(!of(ChangeOp::Update, &[false, true]));
        assert!(!of(ChangeOp::Insert, &[]));
        assert!(!of(ChangeOp::Delete, &[]));
    }

    /// Either sign alone, the operation or the status, means the row was not decoded.
    #[test]
    fn a_row_is_undecoded_by_its_operation_or_by_its_status() {
        let not = not_decoded;
        assert!(!not("INSERT", "0"));
        assert!(not("UNSUPPORTED", "0"));
        assert!(not("INSERT", "2"));
    }
}

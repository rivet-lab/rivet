//! The rows a transaction changed as the log names them: where an undecoded change lies, and the names in the records LogMiner leaves out of a committed transaction.

use crate::error::Result;
use crate::source::cdc::ChangeOp;
use crate::source::oracle::Ora;
use crate::source::oracle::cdc::MINED_ROWS;
use crate::source::oracle::cdc::history::{Version, WHOLE_BLOCK, as_bind, list_of};
use crate::source::oracle::cdc::logs::{Records, prove_not_reused, register_logs};
use crate::source::oracle::cdc::position::{OraIdentity, Scns};
use crate::source::oracle::cdc::root::{end_mining, enter_the_root};
use crate::source::oracle::cdc::statement::{
    LOCATOR, UNDECODED, filed_under, in_container, row_operation,
};
use crate::source::oracle::cdc::tables::{Captured, Values, names_a_row};
use oracledb::{Connection, ToDbValue};
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// The digits of a ROWID.
const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// The value of one character of a ROWID.
pub(super) fn rowid_digit(b: u8) -> Option<u64> {
    let at = DIGITS.iter().position(|digit| *digit == b)?;
    u64::try_from(at).ok()
}

/// `n` in `len` digits of a ROWID.
fn digits(n: u64, len: u32) -> String {
    let digit = |place: u32| DIGITS.get(usize::try_from((n >> (6 * place)) & 63).ok()?);
    (0..len)
        .rev()
        .filter_map(|place| digit(place).copied().map(char::from))
        .collect()
}

/// The start of every ROWID in the block `number` of the file `file` of the segment `segment`, or `None` when the log names no block.
pub(super) fn block_of(segment: u64, file: u64, number: u64) -> Option<String> {
    (number != 0).then(|| digits(segment, 6) + &digits(file, 3) + &digits(number, 6))
}

/// Where the log puts a change it does not decode.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Place {
    /// The ROWID printed: of the row, of a later piece of a row longer than a block, or of no row when one record holds many.
    pub(super) rowid: String,
    /// The start of the ROWIDs of the block changed.
    pub(super) block: String,
    /// Whether no nameless record came before this one, as one does before every row put in beside a large column.
    pub(super) alone: bool,
}

impl Place {
    /// Whether the ROWID printed lies in the block changed.
    pub(super) fn is_exact(&self) -> bool {
        self.rowid.starts_with(&self.block)
    }

    /// Whether the ROWID printed is that of a change without a new value: the segment and no row.
    pub(super) fn names_the_segment_alone(&self) -> bool {
        names_the_segment_alone(&self.rowid)
    }

    /// Whether a row that stood at this place has to have a version among `held`, and has none.
    pub(super) fn is_lost(&self, t: &Captured, held: &BTreeSet<String>) -> bool {
        self.is_exact()
            && !held.contains(&self.rowid)
            && (holds_large_values(t) || !self.is_held(held))
    }

    /// Whether the block has a row in `held`.
    fn is_held(&self, held: &BTreeSet<String>) -> bool {
        let from = held.range(self.block.clone()..).next();
        from.is_some_and(|row| row.starts_with(&self.block))
    }

    /// Whether every row this record of `t` changed in a transaction is among `held`, the rows of it with a version in the blocks read, or left none because the transaction took it out again.
    pub(super) fn is_settled(&self, t: &Captured, held: &BTreeSet<String>) -> bool {
        if t.values == (Values::History { fits_a_block: true }) || held.contains(&self.rowid) {
            return true;
        }
        if holds_large_values(t) {
            return self.is_exact() && self.alone;
        }
        let same_file = self.rowid.get(..9) == self.block.get(..9);
        !same_file && self.is_held(held)
    }
}

/// Whether the log of `t` holds a record for each row put in, which it does beside a large column.
fn holds_large_values(t: &Captured) -> bool {
    t.columns.iter().any(|(_, kind)| kind.is_large())
}

/// One record of the log as the search for names reads it.
#[derive(Debug)]
pub(super) struct Record {
    pub(super) xid: String,
    pub(super) operation: String,
    /// The number of the segment it changed.
    pub(super) object: String,
    /// The row it changed by [`row_or_block`].
    pub(super) rowid: String,
    /// Whether LogMiner files it under the table.
    pub(super) filed: bool,
}

/// Whether `rowid` holds the number of a segment and no row.
fn names_the_segment_alone(rowid: &str) -> bool {
    let segment = rowid.get(..6);
    segment.is_some_and(|s| s.bytes().any(|b| b != b'A')) && !names_a_row(rowid)
}

/// The ROWID printed when it names a row, or the whole of `block` when it names only the segment, as the log prints it beside the block of a changed row.
fn row_or_block(rowid: String, block: Option<String>) -> String {
    match block {
        Some(block) if names_the_segment_alone(&rowid) => block + WHOLE_BLOCK,
        _ => rowid,
    }
}

/// The transactions to name the rows of, each with its commit, and the SCN the first of them began at.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Sought {
    pub(super) transactions: BTreeMap<String, u64>,
    pub(super) from: u64,
}

/// Gives the records of the transactions sought that are filed under the table or under nothing.
pub(super) type Read = Box<dyn FnMut(&Captured, &Sought) -> Result<Vec<Record>> + Send>;

/// How far the names of one transaction account for its changes.
#[derive(Default)]
struct Account {
    /// Rows put in whose names are still to come.
    unnamed: usize,
    /// Whether a row that stood, or a large value in one, was changed and is still to be named.
    opened: bool,
    /// Whether another change came before that name.
    broken: bool,
    /// The rows named that the transaction has not taken out.
    standing: HashSet<String>,
    rows: HashSet<String>,
}

impl Account {
    /// The record of `operation` names `rowid`.
    fn name(&mut self, operation: &str, rowid: &str) {
        self.opened = false;
        self.rows.insert(rowid.to_string());
        if row_operation(operation) == Some(ChangeOp::Delete) {
            self.standing.remove(rowid);
        } else if self.standing.insert(rowid.to_string())
            && let Some(left) = self.unnamed.checked_sub(1)
        {
            self.unnamed = left;
        }
    }

    /// The record of `operation` changes a row and does not name it.
    fn leave_open(&mut self, operation: &str) {
        self.broken |= self.opened && !matches!(operation, LOCATOR | "DIRECT INSERT");
        match row_operation(operation) {
            Some(ChangeOp::Insert) => self.unnamed += 1,
            _ => self.opened = true,
        }
    }

    /// Whether every change has a name.
    fn is_settled(&self) -> bool {
        self.unnamed == 0 && !self.opened && !self.broken && !self.rows.is_empty()
    }
}

/// The rows the transactions of `sought` changed by the `records` of the log, in the order of their commits, or `None` when a change stays without a name.
pub(super) fn rows_named(records: &[Record], sought: &Sought) -> Option<Vec<Version>> {
    let changes = |r: &Record| {
        r.filed
            && (matches!(r.operation.as_str(), LOCATOR | UNDECODED)
                || row_operation(&r.operation).is_some())
    };
    let changed = records.iter().filter(|r| changes(r));
    let objects: HashSet<&str> = changed.map(|r| r.object.as_str()).collect();
    let mut accounts: BTreeMap<&str, Account> = BTreeMap::new();
    for r in records {
        let account = accounts.entry(&r.xid).or_default();
        match names_a_row(&r.rowid) {
            true if objects.contains(r.object.as_str()) => account.name(&r.operation, &r.rowid),
            false if changes(r) => account.leave_open(&r.operation),
            _ => {}
        }
    }
    let mut rows = Vec::new();
    for (xid, commit) in &sought.transactions {
        let account = accounts.remove(xid.as_str()).filter(Account::is_settled)?;
        let named = account.rows.into_iter();
        rows.extend(named.map(|row| Version::named(row, *commit, xid)));
    }
    rows.sort_by_key(|v| v.commit);
    Some(rows)
}

/// The query for the records of `transactions` transactions bound to it that LogMiner files under `t` or under nothing.
fn records_sql(t: &Captured, con_name: &str, transactions: usize) -> String {
    let filed = filed_under(t);
    let binds: Vec<String> = (1..=transactions)
        .map(|i| format!("HEXTORAW(:{i})"))
        .collect();
    format!(
        "SELECT RAWTOHEX(XID), OPERATION, TO_CHAR(DATA_OBJ#), ROW_ID, CASE WHEN {filed} THEN 'Y' END, \
         TO_CHAR(DATA_OBJD#), TO_CHAR(REL_FILE#), TO_CHAR(DATA_BLK#) \
         FROM V$LOGMNR_CONTENTS WHERE {}(OPERATION = 'INTERNAL' OR ({filed})) AND XID IN ({})",
        in_container(con_name),
        binds.join(", ")
    )
}

/// Reads records through a session `connect` opens when the first are asked for, of the log of `identity`.
pub(super) fn read_through(
    identity: OraIdentity,
    connect: impl Fn() -> Result<Connection> + Send + 'static,
) -> Read {
    let mut session: Option<Connection> = None;
    Box::new(move |t, sought| {
        let conn = match session.take() {
            Some(conn) => conn,
            None => {
                let conn = connect()?;
                enter_the_root(&conn, &identity.con_name)?;
                conn
            }
        };
        let read = records(&conn, &identity, t, sought);
        end_mining(&conn);
        session = Some(conn);
        read
    })
}

/// The records of the transactions of `sought` in the log of `identity`, mined through `conn`.
fn records(
    conn: &Connection,
    identity: &OraIdentity,
    t: &Captured,
    sought: &Sought,
) -> Result<Vec<Record>> {
    let at = |commit_scn| Scns {
        low_water: sought.from,
        commit_scn,
    };
    let last = sought.transactions.values().max().copied().unwrap_or(0);
    let online = register_logs(conn, identity, (at(0), at(last)), Records::All)?;
    let xids: Vec<&String> = sought.transactions.keys().collect();
    let size = list_of(xids.len());
    let listed: Vec<&dyn ToDbValue> = xids
        .iter()
        .chain(xids.last().into_iter().cycle())
        .take(size)
        .map(|xid| as_bind(xid))
        .collect();
    let rows = conn
        .statement(&records_sql(t, &identity.con_name, size))
        .ora()?
        .fetch_array_size(MINED_ROWS)
        .build()
        .ora()?
        .query(&listed)
        .ora()?;
    let mut found = Vec::new();
    for row in rows {
        let row = row.ora()?;
        let text = |i: usize| row.get::<Option<String>>(i).ora();
        let number =
            |i: usize| -> Result<u64> { Ok(text(i)?.and_then(|n| n.parse().ok()).unwrap_or(0)) };
        let block = block_of(number(5)?, number(6)?, number(7)?);
        found.push(Record {
            xid: text(0)?.unwrap_or_default(),
            operation: text(1)?.unwrap_or_default(),
            object: text(2)?.unwrap_or_default(),
            rowid: row_or_block(text(3)?.unwrap_or_default(), block),
            filed: text(4)?.is_some(),
        });
    }
    for file in online {
        prove_not_reused(conn, file)?;
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use crate::source::oracle::cdc::cell::ColKind;
    use crate::source::oracle::cdc::names::{
        Place, Record, Sought, block_of, records_sql, row_or_block, rowid_digit, rows_named,
    };
    use crate::source::oracle::cdc::tables::{Captured, Values};
    use crate::source::oracle::cdc::test_support::captured;
    use std::collections::{BTreeMap, BTreeSet};

    /// The block the tests put their rows in.
    const BLOCK: &str = "AAAR8+AAYAAAVbE";

    /// A table with a BOOLEAN, and with a CLOB when it holds `large` values.
    fn table(large: bool) -> Captured {
        let mut t = captured("O", "T", &["ID", "F", "C"]);
        t.columns[1].1 = ColKind::Bool;
        if large {
            t.columns[2].1 = ColKind::Clob;
        }
        t
    }

    /// The ROWIDs of `slots`, each the end of one.
    fn rows(slots: &[&str]) -> BTreeSet<String> {
        slots.iter().map(|slot| slot.to_string()).collect()
    }

    /// The block of a row is told by the numbers the log prints of it, as the server writes it.
    #[test]
    fn a_block_is_told_as_the_server_writes_it() {
        assert_eq!(block_of(73_534, 24, 87_748).as_deref(), Some(BLOCK));
        assert_eq!(block_of(73_486, 0, 782).as_deref(), Some("AAAR8OAAAAAAAMO"));
        assert_eq!(block_of(73_486, 24, 0), None);
        let digits = b"AZa9+/#".map(rowid_digit);
        assert_eq!(digits[..3], [Some(0), Some(25), Some(26)]);
        assert_eq!(digits[3..], [Some(61), Some(62), Some(63), None]);
    }

    /// A change without a readable row is settled by a version of its row, by the versions of its block when one record holds many rows, and never by a later piece of a longer row.
    #[test]
    fn a_change_is_settled_by_its_row_or_its_block() {
        let own = format!("{BLOCK}AAH");
        let mate = format!("{BLOCK}AAC");
        let after = "AAAR8+AAYAAAVbFAAA";
        let (many, zero) = ("AAAR8+ALWAAFgPAH+h", "AAAR8+AAAAAAAAAAAA");
        let piece = "AAAR8+AAYAAAVa5AAA";
        for (rowid, alone, held, row, block) in [
            (own.as_str(), true, vec![own.as_str()], true, true),
            (piece, false, vec![piece], true, true),
            (&own, true, vec![&mate], true, false),
            (&own, false, vec![&mate], false, false),
            (&own, true, vec![], true, false),
            (piece, true, vec![&mate], false, false),
            (many, true, vec![&mate], false, true),
            (zero, true, vec![&mate], false, true),
            (many, true, vec![after], false, false),
            (many, true, vec![], false, false),
        ] {
            let place = Place {
                rowid: rowid.into(),
                block: BLOCK.into(),
                alone,
            };
            let held = rows(&held);
            let told = format!("{place:?} {held:?}");
            assert_eq!(place.is_settled(&table(true), &held), row, "{told}");
            assert_eq!(place.is_settled(&table(false), &held), block, "{told}");
            let mut short = table(false);
            short.values = Values::History { fits_a_block: true };
            assert!(place.is_settled(&short, &held), "{told}");
        }
    }

    /// A row that stood has to have a version: beside a large column by itself, elsewhere when its block has none.
    #[test]
    fn a_row_without_a_version_is_lost_unless_its_record_may_hold_others() {
        let own = format!("{BLOCK}AAH");
        let mate = format!("{BLOCK}AAC");
        for (rowid, held, large, small) in [
            (own.as_str(), vec![own.as_str()], false, false),
            (&own, vec![&mate], true, false),
            (&own, vec![], true, true),
            ("AAAR8+AAYAAAVa5AAA", vec![], false, false),
        ] {
            let place = Place {
                rowid: rowid.into(),
                block: BLOCK.into(),
                alone: true,
            };
            let held = rows(&held);
            assert_eq!(place.is_lost(&table(true), &held), large, "{place:?}");
            assert_eq!(place.is_lost(&table(false), &held), small, "{place:?}");
        }
    }

    /// The names [`rows_named`] gives for the log `records` of the transaction `A`: operation, segment and the end of the ROWID.
    fn named(records: &[(&str, &str, &str)]) -> Option<Vec<String>> {
        let record = |(operation, object, slot): &(&str, &str, &str)| Record {
            xid: "A".into(),
            operation: operation.to_string(),
            object: object.to_string(),
            rowid: match *slot {
                "" => "A".repeat(18),
                slot => format!("{BLOCK}{slot}"),
            },
            filed: *operation != "INTERNAL",
        };
        let records: Vec<Record> = records.iter().map(record).collect();
        let sought = Sought {
            transactions: BTreeMap::from([("A".to_string(), 5)]),
            from: 1,
        };
        let rows = rows_named(&records, &sought)?;
        assert!(rows.iter().all(|v| v.commit == Some(5)));
        let mut slots: Vec<String> = rows.iter().map(|v| v.rowid[15..].into()).collect();
        slots.sort();
        Some(slots)
    }

    /// The names count when each change has one: a row put in by a name not seen before, another change by the next name.
    #[test]
    fn every_change_needs_a_name() {
        let (put, named_by) = (("INSERT", "7", ""), |slot| ("INTERNAL", "7", slot));
        let (opened, written) = (("SEL_LOB_LOCATOR", "7", ""), ("LOB_WRITE", "7", ""));
        let changed = ("UPDATE", "7", "");
        let direct = ("DIRECT INSERT", "7", "");
        let hidden = ("UNSUPPORTED", "7", "");
        for (records, want) in [
            (vec![put, named_by("AAB")], Some(vec!["AAB"])),
            (
                vec![put, opened, written, named_by("AAB")],
                Some(vec!["AAB"]),
            ),
            (
                vec![named_by("AAB"), changed, named_by("AAB")],
                Some(vec!["AAB"]),
            ),
            (
                vec![direct, opened, direct, named_by("AAB"), named_by("AAC")],
                Some(vec!["AAB", "AAC"]),
            ),
            (
                vec![
                    put,
                    named_by("AAB"),
                    ("DELETE", "7", "AAB"),
                    put,
                    named_by("AAB"),
                ],
                Some(vec!["AAB"]),
            ),
            (
                vec![
                    hidden,
                    ("UNSUPPORTED", "7", "AAB"),
                    ("UNSUPPORTED", "7", "AAB"),
                ],
                Some(vec!["AAB"]),
            ),
            (
                vec![named_by("AAB"), ("UPDATE", "7", "###")],
                Some(vec!["###", "AAB"]),
            ),
            (vec![changed, ("UPDATE", "7", "###")], Some(vec!["###"])),
            (
                vec![put, ("UPDATE", "7", "###"), put, ("UPDATE", "7", "###")],
                None,
            ),
            (vec![hidden, hidden, ("UNSUPPORTED", "7", "AAB")], None),
            (vec![put], None),
            (vec![], None),
            (vec![written], None),
            (vec![named_by("AAB"), put], None),
            (vec![put, named_by("AAB"), put, named_by("AAB")], None),
            (vec![named_by("AAB"), changed], None),
            (vec![named_by("AAB"), opened], None),
            (vec![changed, changed, named_by("AAB")], None),
            (vec![opened, put, named_by("AAB")], None),
            (vec![put, ("INTERNAL", "8", "AAB")], None),
        ] {
            let want = want.map(|slots| slots.into_iter().map(String::from).collect());
            assert_eq!(named(&records), want, "{records:?}");
        }
    }

    /// A ROWID with the segment alone stands for the block the log prints beside it, and no other ROWID does.
    #[test]
    fn a_rowid_of_the_segment_alone_stands_for_its_block() {
        let segment = "AAAR8+AAAAAAAAAAAA";
        let (row, none) = (format!("{BLOCK}AAB"), "A".repeat(18));
        for (rowid, block, read) in [
            (segment, Some(BLOCK), format!("{BLOCK}###")),
            (segment, None, segment.to_string()),
            (&row, Some(BLOCK), row.clone()),
            (&none, Some(BLOCK), none.clone()),
        ] {
            let block = block.map(str::to_string);
            assert_eq!(row_or_block(rowid.to_string(), block), read);
        }
    }

    /// The records are asked of the table, its container and the transactions alone.
    #[test]
    fn the_records_query_names_its_table_and_transactions() {
        assert_eq!(
            records_sql(&table(true), "PDB1", 2),
            "SELECT RAWTOHEX(XID), OPERATION, TO_CHAR(DATA_OBJ#), ROW_ID, \
             CASE WHEN SEG_OWNER = 'O' AND TABLE_NAME = 'T' THEN 'Y' END, \
             TO_CHAR(DATA_OBJD#), TO_CHAR(REL_FILE#), TO_CHAR(DATA_BLK#) FROM V$LOGMNR_CONTENTS \
             WHERE SRC_CON_NAME = 'PDB1' AND (OPERATION = 'INTERNAL' OR \
             (SEG_OWNER = 'O' AND TABLE_NAME = 'T')) AND XID IN (HEXTORAW(:1), HEXTORAW(:2))"
        );
    }
}

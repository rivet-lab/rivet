//! Changes of a table whose values LogMiner does not print, read from the row versions the server keeps in its undo.

use crate::error::Result;
use crate::source::cdc::value::RivetValue;
use crate::source::cdc::{ChangeEvent, ChangeOp, Position};
use crate::source::oracle::cdc::cell::{ColKind, mined_cell};
use crate::source::oracle::cdc::statement::{lookup_key, row_operation};
use crate::source::oracle::cdc::tables::{Captured, names_a_row};
use crate::source::oracle::cdc::{Change, MINED_ROWS, Mine, Mined};
use crate::source::oracle::{FIRST_ROWS, Ora, arrow_convert, server_said};
use oracledb::{Connection, ToDbValue};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

/// Rows of the log read ahead to ask for their versions in one query.
pub(super) const PORTION: usize = 1_000;

/// The sizes of the ROWID list, so the server parses few statements.
const LISTS: [usize; 4] = [1, 10, 100, PORTION];

/// Select-list entries ahead of the columns: the ROWID, the operation, the commit SCN and the transaction.
const AHEAD: usize = 4;

/// What one row of the log says of a table read from its history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Touch {
    /// The transaction changed the row with this ROWID.
    Row(String),
    /// The transaction changed the row with this primary key, and the log prints no ROWID.
    Key(Vec<String>),
    /// The transaction changed rows of the table the log does not name.
    Table,
    /// The transaction changed a row the next change in the log names, if none of it was rolled back.
    Next,
    /// The row tells of a value kept outside the row, whose own change the log names too.
    Nothing,
}

impl Touch {
    /// What the operation `op` on `t` with `rowid`, or with `key` in place of a ROWID, touched.
    pub(super) fn of(
        t: &Captured,
        op: &str,
        rowid: Option<&str>,
        key: Option<Vec<String>>,
    ) -> Self {
        let changes = op == "UNSUPPORTED" || row_operation(op).is_some();
        if changes && !names_its_rows(t) {
            return Self::Table;
        }
        match rowid.filter(|r| names_a_row(r)) {
            Some(r) => Self::Row(r.to_string()),
            None if op == "UNSUPPORTED" => Self::Next,
            None if changes => key.map_or(Self::Table, Self::Key),
            None => Self::Nothing,
        }
    }
}

/// Whether the log names every row changed in `t`: an INSERT of many rows is logged a row at a time only with a large column, and LogMiner prints a wrong ROWID for the whole of one it does not decode.
fn names_its_rows(t: &Captured) -> bool {
    t.columns.iter().any(|(_, kind)| kind.is_large())
}

/// The rows of one table a portion of the log touched, and the commits they lie between.
#[derive(Debug, Default, PartialEq, Eq)]
struct Asked {
    rowids: BTreeSet<String>,
    keys: BTreeSet<Vec<String>>,
    /// Whether the log left a changed row unnamed.
    unnamed: bool,
    first: u64,
    last: u64,
}

/// What a portion of the log touched, by the number of the table.
#[derive(Debug, Default)]
struct Touched {
    tables: BTreeMap<usize, Asked>,
    /// The table, the transaction and the commit of a [`Touch::Next`] whose row is not read yet.
    unpaired: Option<(usize, String, u64)>,
}

impl Touched {
    /// A change committed at `commit` by `xid` touched `touch` of the table number `table`.
    fn add(&mut self, table: usize, touch: &Touch, commit: u64, xid: &str) {
        if *touch == Touch::Nothing {
            return;
        }
        let paired = matches!(touch, Touch::Row(_));
        let of_this = |(t, x, _): &(usize, String, u64)| *t == table && x == xid;
        if !(paired && self.unpaired.as_ref().is_some_and(of_this)) {
            self.settle();
        }
        self.unpaired = None;
        if *touch == Touch::Next {
            self.unpaired = Some((table, xid.to_string(), commit));
            return;
        }
        let asked = self.asked(table, commit);
        match touch {
            Touch::Row(rowid) => {
                asked.rowids.insert(rowid.clone());
            }
            Touch::Key(key) => {
                asked.keys.insert(key.clone());
            }
            Touch::Table | Touch::Next | Touch::Nothing => asked.unnamed = true,
        }
    }

    /// Hold a [`Touch::Next`] that no named row followed for a change the log does not name.
    fn settle(&mut self) {
        if let Some((table, _, commit)) = self.unpaired.take() {
            self.asked(table, commit).unnamed = true;
        }
    }

    /// What is asked of the table number `table`, up to a change committed at `commit`.
    fn asked(&mut self, table: usize, commit: u64) -> &mut Asked {
        let asked = self.tables.entry(table).or_insert_with(|| Asked {
            first: commit,
            ..Asked::default()
        });
        asked.first = asked.first.min(commit);
        asked.last = asked.last.max(commit);
        asked
    }
}

/// The transactions of one commit SCN as the log named them.
#[derive(Debug, Default)]
struct CommitGroup {
    /// The number of each transaction.
    numbers: HashMap<String, u64>,
    /// The rows of the open portion the transactions touched, by the number of their table.
    rows: BTreeSet<(usize, String)>,
}

/// One question for the versions of a table.
struct Question {
    sql: String,
    binds: Vec<String>,
    /// The rows to fetch at a time.
    fetch: u32,
    /// Whether the columns are selected.
    values: bool,
}

/// The versions a question is answered with.
type Rows = Box<dyn Iterator<Item = Result<Version>> + Send>;

/// Puts a question for the versions of a table to the server.
type Ask = Box<dyn FnMut(&Captured, &Question) -> Result<Rows> + Send>;

/// The reader of the row history, which reads the log a portion ahead of the rows it hands on.
pub(super) struct History {
    tables: Vec<Captured>,
    ask: Ask,
    ahead: VecDeque<Result<Mine>>,
    /// The versions of the portion read last, a cursor a table.
    open: Vec<Versions>,
    group: CommitGroup,
    /// The transaction read last and the tables whose every change of it is asked for.
    whole: (String, BTreeSet<usize>),
}

/// The versions of one table in the order of their commits.
struct Versions {
    table: usize,
    rows: Rows,
    next: Option<Version>,
    /// The cells LogMiner could print of the row as it stands, by its ROWID.
    standing: HashMap<String, Vec<RivetValue>>,
    shape: Shape,
    /// The changes found in the table whose rows are still to be asked for.
    found: Option<Rows>,
}

/// One version of a row.
struct Version {
    rowid: String,
    deleted: bool,
    commit: Option<u64>,
    xid: String,
    cells: Vec<RivetValue>,
}

/// The captured columns as the history query selects them.
struct Shape {
    names: Arc<[String]>,
    kinds: Vec<ColKind>,
    /// The names of the columns an old image carries: every one whose value is part of the row.
    plain: Arc<[String]>,
}

impl Shape {
    fn of(t: &Captured) -> Self {
        let plain = t.columns.iter().filter(|(_, k)| !k.is_large());
        Self {
            names: Arc::clone(&t.names),
            kinds: t.columns.iter().map(|(_, k)| *k).collect(),
            plain: plain.map(|(n, _)| n.clone()).collect(),
        }
    }

    /// The cells an old image carries.
    fn standing(&self, cells: &[RivetValue]) -> Vec<RivetValue> {
        let plain = self.kinds.iter().zip(cells);
        plain
            .filter(|(k, _)| !k.is_large())
            .map(|(_, c)| c.clone())
            .collect()
    }
}

/// Where the changes go: each with its transaction, its turn there and the name of its row.
pub(super) type Push<'a> = &'a mut dyn FnMut((u64, u64, u64), ChangeEvent) -> Result<()>;

/// The query for what `columns` select of the versions of `t` that are `of` interest, committed between its two binds.
fn history_sql(t: &Captured, columns: &str, of: &str) -> String {
    format!(
        "SELECT ROWIDTOCHAR(ROWID), VERSIONS_OPERATION, TO_CHAR(VERSIONS_STARTSCN), \
         RAWTOHEX(VERSIONS_XID){columns} FROM \"{}\".\"{}\" \
         VERSIONS BETWEEN SCN TO_NUMBER(:1) - 1 AND TO_NUMBER(:2) WHERE {of} \
         ORDER BY VERSIONS_STARTSCN NULLS FIRST",
        t.owner, t.table
    )
}

/// The query for the versions of the rows of `t` with the `rowids` bound after the commits.
fn versions_sql(t: &Captured, rowids: usize) -> String {
    let columns: String = t
        .columns
        .iter()
        .flat_map(|(name, kind)| kind.read_through(&format!("\"{name}\"")))
        .map(|expression| format!(", {expression}"))
        .collect();
    let binds: Vec<String> = (0..rowids)
        .map(|i| format!("CHARTOROWID(:{})", i + 3))
        .collect();
    history_sql(t, &columns, &format!("ROWID IN ({})", binds.join(", ")))
}

/// The query for the ROWID of every row of `t` changed, or of those with one of the `keys` keys bound after the commits.
fn changed_sql(t: &Captured, keys: usize) -> String {
    let changed = "VERSIONS_STARTSCN IS NOT NULL";
    let Some(key) = lookup_key(t).filter(|_| keys > 0) else {
        return history_sql(t, "", changed);
    };
    let columns: Vec<String> = key.iter().map(|(name, _)| format!("\"{name}\"")).collect();
    let rows: Vec<String> = (0..keys)
        .map(|row| {
            let values = key.iter().enumerate().map(|(place, (_, kind))| {
                let bind = row * key.len() + place + 3;
                if *kind == ColKind::Number {
                    format!("TO_NUMBER(:{bind})")
                } else {
                    format!(":{bind}")
                }
            });
            format!("({})", values.collect::<Vec<_>>().join(", "))
        })
        .collect();
    let of = format!(
        "{changed} AND ({}) IN ({})",
        columns.join(", "),
        rows.join(", ")
    );
    history_sql(t, "", &of)
}

/// The `items` with the last repeated up to the next size of a list.
fn padded<T: Clone + Ord>(items: &BTreeSet<T>) -> Vec<T> {
    let last = items.last().into_iter().cycle();
    let size = list_of(items.len());
    items.iter().chain(last).take(size).cloned().collect()
}

/// A question of `sql` for the commits from `first` to `last` with `rest` bound after them.
fn question(
    sql: String,
    (first, last): (u64, u64),
    rest: impl IntoIterator<Item = String>,
    (fetch, values): (u32, bool),
) -> Question {
    let bounds = [first.to_string(), last.to_string()];
    Question {
        sql,
        binds: bounds.into_iter().chain(rest).collect(),
        fetch,
        values,
    }
}

/// The question for the versions of the rows `rowids` of `t`.
fn versions_of(t: &Captured, rowids: &BTreeSet<String>, bounds: (u64, u64)) -> Question {
    let large = t.columns.iter().any(|(_, k)| k.is_large());
    let listed = padded(rowids);
    let fetch = if large { FIRST_ROWS } else { MINED_ROWS };
    question(versions_sql(t, listed.len()), bounds, listed, (fetch, true))
}

/// The question for the changes of `t` between `bounds`, every one or those of `keys`.
fn changes_of(t: &Captured, keys: &BTreeSet<Vec<String>>, bounds: (u64, u64)) -> Question {
    let listed = padded(keys);
    let sql = changed_sql(t, listed.len());
    question(
        sql,
        bounds,
        listed.into_iter().flatten(),
        (MINED_ROWS, false),
    )
}

/// The smallest list `n` ROWIDs fit in.
fn list_of(n: usize) -> usize {
    LISTS.into_iter().find(|size| n <= *size).unwrap_or(n)
}

/// What a change of a row is, from whether it stood before the transaction and whether the transaction left it deleted.
fn change_of(stood: bool, deleted: bool) -> ChangeOp {
    match (stood, deleted) {
        (_, true) => ChangeOp::Delete,
        (true, false) => ChangeOp::Update,
        (false, false) => ChangeOp::Insert,
    }
}

/// The turn of a change of the row `rowid` in its transaction and the name of that row: a key is given up before another row takes it.
fn place_of(op: ChangeOp, rowid: &str) -> Result<(u64, u64)> {
    let turn: u64 = match op {
        ChangeOp::Delete => 0,
        ChangeOp::Update => 1,
        ChangeOp::Insert => 2,
    };
    let digits = |part: Option<&str>| {
        part.and_then(|text| {
            text.bytes()
                .try_fold(0u64, |n, b| Some(n * 64 + rowid_digit(b)?))
        })
    };
    let (segment, row) = (digits(rowid.get(..9)), digits(rowid.get(9..18)));
    match (segment, row) {
        (Some(segment), Some(row)) if rowid.len() == 18 => Ok((turn * (1 << 54) + row, segment)),
        _ => Err(crate::error::coded(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            format!("oracle cdc: `{rowid}` is no ROWID of 18 characters"),
        )),
    }
}

/// The value of one character of a ROWID.
fn rowid_digit(b: u8) -> Option<u64> {
    let at = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
        .iter()
        .position(|digit| *digit == b)?;
    u64::try_from(at).ok()
}

/// The query that reads nothing of the history of `t` and fails without the right to.
pub(super) fn rights_sql(t: &Captured) -> String {
    format!(
        "SELECT 1 FROM \"{}\".\"{}\" VERSIONS BETWEEN SCN MINVALUE AND MAXVALUE WHERE 1 = 0",
        t.owner, t.table
    )
}

/// The refusal for [`rights_sql`] of `t` answered with `e`.
pub(super) fn history_denied(t: &Captured, e: anyhow::Error) -> anyhow::Error {
    if !server_said(&e, &[1031, 41900]) {
        return e;
    }
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!(
            "oracle cdc: `{}.{}` has a CLOB, NCLOB, BLOB, JSON or BOOLEAN column, whose values \
             LogMiner does not print, so rivet reads them from the table's row history, and the \
             login may not. Run as the table's owner or a DBA: GRANT FLASHBACK ON \
             \"{}\".\"{}\" TO <the capture user>",
            t.owner, t.table, t.owner, t.table
        ),
    )
}

/// The refusal for a history read the server answered with `e`.
fn history_lost(t: &Captured, e: anyhow::Error) -> anyhow::Error {
    let why = if server_said(&e, &[1555, 8180, 8181, 22924, 30052]) {
        "the server no longer keeps the undo of a change not read yet. Run the export more often \
         than the undo is kept, or keep it longer (UNDO_RETENTION, in seconds, and an undo \
         tablespace that can hold it)"
    } else if server_said(&e, &[1466]) {
        "a DDL changed the table after a change not read yet, or within seconds before it, and the \
         server reads no row history across it. Run the export before such a DDL"
    } else {
        return e;
    };
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_UNDECODABLE,
        format!(
            "oracle cdc: the values of a CLOB, NCLOB, BLOB, JSON or BOOLEAN column come from the \
             row history, and that of `{}.{}` cannot be read: {why}. {} ({e:#})",
            t.owner,
            t.table,
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    )
}

/// Puts questions to the server through `conn`, a session in the container of the tables.
fn asked_through(conn: Connection) -> Ask {
    Box::new(move |t, q| {
        let binds: Vec<&dyn ToDbValue> = q.binds.iter().map(as_bind).collect();
        let rows = conn.statement(&q.sql).ora()?;
        let rows = rows
            .fetch_array_size(q.fetch)
            .prefetch_rows(1)
            .build()
            .ora()?;
        let mut t = t.clone();
        if !q.values {
            t.columns.clear();
        }
        let rows = rows.query(&binds).ora()?;
        Ok(Box::new(rows.map(move |row| {
            let row = row.ora()?;
            version(&t, &|i| row.get(i).ora(), &|i| row.get(i).ora())
        })))
    })
}

/// `text` as a bind.
fn as_bind(text: &String) -> &dyn ToDbValue {
    text
}

/// The next row of `stream`: `logged` itself, or through its `history` when it has one.
pub(super) fn next_row<S>(
    stream: &mut S,
    history: fn(&mut S) -> &mut Option<History>,
    logged: fn(&mut S) -> Result<Option<Mine>>,
) -> Result<Option<Mine>> {
    let Some(mut reader) = history(stream).take() else {
        return logged(stream);
    };
    let next = reader.next(&mut || logged(stream));
    *history(stream) = Some(reader);
    next
}

impl History {
    /// The reader `tables` need over the session `connect` opens, or none.
    pub(super) fn needed(
        tables: &[Captured],
        connect: impl FnOnce() -> Result<Connection>,
    ) -> Result<Option<Self>> {
        if !tables.iter().any(|t| t.from_history) {
            return Ok(None);
        }
        Ok(Some(Self::over(tables.to_vec(), asked_through(connect()?))))
    }

    /// A reader of `tables` that puts its questions to `ask`.
    fn over(tables: Vec<Captured>, ask: Ask) -> Self {
        Self {
            tables,
            ask,
            ahead: VecDeque::new(),
            open: Vec::new(),
            group: CommitGroup::default(),
            whole: Default::default(),
        }
    }

    /// This reader with its tables read as `tables` are.
    pub(super) fn reading(mut self, tables: &[Captured]) -> Self {
        self.tables = tables.to_vec();
        self
    }

    /// Forget what was read, for a window read again.
    pub(super) fn restart(&mut self) {
        self.ahead.clear();
        self.open.clear();
        self.group = CommitGroup::default();
        self.whole = Default::default();
    }

    /// The next row of `logged`, whose versions are asked for by then.
    fn next(&mut self, logged: &mut dyn FnMut() -> Result<Option<Mine>>) -> Result<Option<Mine>> {
        if self.ahead.is_empty() {
            self.read_ahead(logged)?;
        }
        self.ahead.pop_front().transpose()
    }

    /// Read a portion of the log and ask for the versions of the rows it touched.
    fn read_ahead(&mut self, logged: &mut dyn FnMut() -> Result<Option<Mine>>) -> Result<()> {
        let mut touched = Touched::default();
        while self.ahead.len() < PORTION || touched.unpaired.is_some() {
            let Some(read) = logged().transpose() else {
                break;
            };
            let ends = !matches!(read, Ok(Ok(_)));
            if let Ok(Ok(Mined {
                commit,
                xid,
                change: Change::Touched(table, touch),
                ..
            })) = &read
            {
                if self.is_asked_whole(*table, touch, xid) {
                    continue;
                }
                touched.add(*table, touch, *commit, xid);
            }
            self.ahead.push_back(read);
            if ends {
                break;
            }
        }
        touched.settle();
        self.open.clear();
        self.ask_for(&touched).map_err(|e| {
            let refused = self.ahead.drain(..).find_map(|read| read.ok()?.err());
            refused.map_or(e, crate::source::cdc::checkpoint_identity::truncated)
        })
    }

    /// Whether `touch` adds nothing to a question for every change `xid` made in the table number `table`.
    fn is_asked_whole(&mut self, table: usize, touch: &Touch, xid: &str) -> bool {
        if *touch != Touch::Table {
            return false;
        }
        if self.whole.0 != xid {
            self.whole = (xid.to_string(), BTreeSet::new());
        }
        !self.whole.1.insert(table)
    }

    /// Ask for the versions of the rows `touched` names, and find the rows it does not name.
    fn ask_for(&mut self, touched: &Touched) -> Result<()> {
        for (number, asked) in &touched.tables {
            let t = table_at(&self.tables, *number)?;
            let bounds = (asked.first, asked.last);
            let mut ask = |q: Question| (self.ask)(t, &q).map_err(|e| history_lost(t, e));
            let mut answers: Vec<(Rows, Option<Rows>)> = Vec::new();
            let none = || -> Rows { Box::new(std::iter::empty()) };
            if asked.unnamed {
                answers.push((none(), Some(ask(changes_of(t, &BTreeSet::new(), bounds))?)));
            } else {
                if !asked.rowids.is_empty() {
                    answers.push((ask(versions_of(t, &asked.rowids, bounds))?, None));
                }
                if !asked.keys.is_empty() {
                    answers.push((none(), Some(ask(changes_of(t, &asked.keys, bounds))?)));
                }
            }
            for (rows, found) in answers {
                let mut versions = Versions {
                    table: *number,
                    rows,
                    next: None,
                    standing: HashMap::new(),
                    shape: Shape::of(t),
                    found,
                };
                let read = versions.advance(t, &mut self.ask);
                read.map_err(|e| history_lost(t, e))?;
                self.open.push(versions);
            }
        }
        Ok(())
    }

    /// Keep that the transaction `xid`, the one numbered `number` of its commit, touched `touch` of the table `table`.
    pub(super) fn note(&mut self, table: usize, touch: Touch, (xid, number): (String, u64)) {
        if let Touch::Row(rowid) = touch {
            self.group.rows.insert((table, rowid));
        }
        self.group.numbers.entry(xid).or_insert(number);
    }

    /// Hand `push` what the open portion holds of the open commit group when the log is about to be read on.
    pub(super) fn hand_portion(&mut self, commit: u64, push: Push<'_>) -> Result<()> {
        match self.ahead.is_empty() {
            true => self.hand(commit, push),
            false => Ok(()),
        }
    }

    /// Hand `push` the rest of the commit group at `commit` and close it.
    pub(super) fn close_group(&mut self, commit: u64, push: Push<'_>) -> Result<()> {
        self.hand(commit, push)?;
        self.group = CommitGroup::default();
        Ok(())
    }

    /// Hand `push` the changes the open portion holds of the open commit group, committed at `commit`.
    fn hand(&mut self, commit: u64, push: Push<'_>) -> Result<()> {
        let mut rows = std::mem::take(&mut self.group.rows);
        for versions in &mut self.open {
            let number = versions.table;
            let t = table_at(&self.tables, number)?;
            let taken = &mut |rowid: &str| {
                rows.remove(&(number, rowid.to_string()));
            };
            let read =
                versions.take_group(t, &mut self.ask, (commit, &self.group.numbers), taken, push);
            read.map_err(|e| history_lost(t, e))?;
            let lost = rows
                .iter()
                .find(|(table, rowid)| *table == number && versions.standing.contains_key(rowid));
            if let Some((_, rowid)) = lost {
                crate::rivet_bail!(
                    crate::error::codes::SOURCE_CDC_UNDECODABLE,
                    "oracle cdc: the log names a change of the row {rowid} of `{}.{}` committed at \
                     SCN {commit}, and the row history holds no version of it. {}",
                    t.owner,
                    t.table,
                    crate::source::cdc::checkpoint_identity::RECOVER
                );
            }
        }
        Ok(())
    }
}

/// The captured table number `number`.
pub(super) fn table_at(tables: &[Captured], number: usize) -> Result<&Captured> {
    tables.get(number).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            format!("oracle cdc: no captured table number {number}"),
        )
    })
}

impl Versions {
    /// Read the next version, keeping the rows as they stood before the portion.
    fn advance(&mut self, t: &Captured, ask: &mut Ask) -> Result<()> {
        loop {
            self.next = self.rows.next().transpose()?;
            if let Some(stood) = self.next.take_if(|v| v.commit.is_none()) {
                let cells = self.shape.standing(&stood.cells);
                self.standing.insert(stood.rowid, cells);
            } else if self.next.is_some() || !self.ask_for_found(t, ask)? {
                return Ok(());
            }
        }
    }

    /// Ask for the versions of the next rows found, and tell whether there were any.
    fn ask_for_found(&mut self, t: &Captured, ask: &mut Ask) -> Result<bool> {
        let Some(found) = &mut self.found else {
            return Ok(false);
        };
        let mut rowids = BTreeSet::new();
        let mut commits = BTreeSet::new();
        while rowids.len() < PORTION
            && let Some(change) = found.next().transpose()?
        {
            commits.extend(change.commit);
            rowids.insert(change.rowid);
        }
        let (Some(first), Some(last)) = (commits.first(), commits.last()) else {
            return Ok(false);
        };
        self.standing.clear();
        self.rows = ask(t, &versions_of(t, &rowids, (*first, *last)))?;
        Ok(true)
    }

    /// Hand `push` the versions committed at `commit` by the transactions of `numbers`, past any committed before, and name the row of each to `taken`.
    fn take_group(
        &mut self,
        t: &Captured,
        ask: &mut Ask,
        (commit, numbers): (u64, &HashMap<String, u64>),
        taken: &mut dyn FnMut(&str),
        push: Push<'_>,
    ) -> Result<()> {
        while let Some(v) = self.next.take_if(|v| v.commit <= Some(commit)) {
            let before = self.standing.remove(&v.rowid);
            if !v.deleted {
                let stands = self.shape.standing(&v.cells);
                self.standing.insert(v.rowid.clone(), stands);
            }
            let number = numbers.get(&v.xid);
            if let Some(number) = number.filter(|_| v.commit == Some(commit)) {
                taken(&v.rowid);
                let op = change_of(before.is_some(), v.deleted);
                let (turn, name) = place_of(op, &v.rowid)?;
                push((*number, turn, name), event(t, &self.shape, op, before, v))?;
            }
            self.advance(t, ask)?;
        }
        Ok(())
    }
}

/// The change of `t` that left `v`, of the row that stood as `before`.
fn event(
    t: &Captured,
    shape: &Shape,
    op: ChangeOp,
    before: Option<Vec<RivetValue>>,
    v: Version,
) -> ChangeEvent {
    let (before, before_names, after) = match op {
        ChangeOp::Delete => (Some(v.cells), None, None),
        ChangeOp::Update => (before, Some(Arc::clone(&shape.plain)), Some(v.cells)),
        ChangeOp::Insert => (None, None, Some(v.cells)),
    };
    ChangeEvent {
        op,
        schema: t.ev_schema.clone(),
        table: t.ev_table.clone(),
        before,
        after,
        position: Position::new(serde_json::Value::Null),
        committed: false,
        image_names: Some(Arc::clone(&shape.names)),
        seq: 0,
        poison: None,
        row_id: Some(v.rowid),
        before_names,
        before_poison: None,
        image_labels: None,
        image_types: None,
    }
}

/// Reads the select-list entry of a row at a place.
type Get<'a, T> = &'a dyn Fn(usize) -> Result<Option<T>>;

/// One row of [`versions_sql`], read by its `text` and `bytes`.
fn version(t: &Captured, text: Get<'_, String>, bytes: Get<'_, Vec<u8>>) -> Result<Version> {
    let mut at = AHEAD;
    let mut cells = Vec::with_capacity(t.columns.len());
    for (name, kind) in &t.columns {
        cells.push(cell(text, bytes, at, *kind, (&t.owner, &t.table, name))?);
        at += kind.read_through(name).len();
    }
    Ok(Version {
        rowid: text(0)?.unwrap_or_default(),
        deleted: text(1)?.as_deref() == Some("D"),
        commit: text(2)?.and_then(|s| s.parse().ok()),
        xid: text(3)?.unwrap_or_default(),
        cells,
    })
}

/// The value selected through [`ColKind::read_through`] at `i`.
fn cell(
    text: Get<'_, String>,
    bytes: Get<'_, Vec<u8>>,
    i: usize,
    kind: ColKind,
    column: (&str, &str, &str),
) -> Result<RivetValue> {
    let null = RivetValue::Null;
    match kind {
        ColKind::Blob | ColKind::BlobText => {
            let value = match bytes(i)? {
                None => text(i + 1)?.map(|_zero_length| Vec::new()),
                read => read,
            };
            Ok(value.map_or(null, |b| {
                RivetValue::Bytes(if kind == ColKind::BlobText {
                    arrow_convert::upper_hex(&b).into_bytes()
                } else {
                    b
                })
            }))
        }
        ColKind::Clob => {
            let value = match text(i)? {
                None => text(i + 1)?.map(|_zero_length| String::new()),
                read => read,
            };
            Ok(value.map_or(null, |v| RivetValue::Bytes(v.into_bytes())))
        }
        ColKind::Rowid => Ok(text(i)?.map_or(null, |r| RivetValue::Bytes(r.into_bytes()))),
        ColKind::Number
        | ColKind::Float
        | ColKind::Single
        | ColKind::SingleText
        | ColKind::Date
        | ColKind::Timestamp
        | ColKind::TimestampTz
        | ColKind::IntervalYm
        | ColKind::IntervalDs
        | ColKind::Text
        | ColKind::Raw
        | ColKind::Json
        | ColKind::Bool
        | ColKind::BoolText
        | ColKind::StampText
        | ColKind::StampTzText
        | ColKind::RawText => mined_cell(text(i)?.as_deref(), kind, column),
    }
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeOp};
    use crate::source::oracle::cdc::cell::ColKind;
    use crate::source::oracle::cdc::history::{
        Ask, History, PORTION, Rows, Touch, Version, changed_sql, history_denied, history_lost,
        list_of, next_row, place_of, rights_sql, version, versions_sql,
    };
    use crate::source::oracle::cdc::tables::Captured;
    use crate::source::oracle::cdc::test_support::{captured, code_of};
    use crate::source::oracle::cdc::{Change, Mine, Mined};
    use crate::source::oracle::driver_failure;
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    /// The failure the server states as `number`.
    fn said_by_the_server(number: usize) -> anyhow::Error {
        driver_failure(format!("ORA-{number:05}: refused"), Some(number))
    }

    /// The ROWID of the row number `n`.
    fn rowid(n: usize) -> String {
        format!("AAASMz{n:012}")
    }

    /// `O.T` with a number, a CLOB and a BLOB, read from its history.
    fn table() -> Captured {
        let mut t = captured("O", "T", &["ID", "C", "B"]);
        for (column, kind) in
            t.columns
                .iter_mut()
                .zip([ColKind::Number, ColKind::Clob, ColKind::Blob])
        {
            column.1 = kind;
        }
        t.from_history = true;
        t
    }

    /// The cells of a row with key `id`.
    fn cells(id: i64) -> Vec<RivetValue> {
        let text = || RivetValue::Bytes(id.to_string().into_bytes());
        vec![RivetValue::Int(id), text(), text()]
    }

    /// The version of the row `n` with key `id` left by `xid` at `commit`.
    fn left(n: usize, id: i64, commit: u64, xid: &str) -> Version {
        Version {
            rowid: rowid(n),
            deleted: false,
            commit: Some(commit),
            xid: xid.into(),
            cells: cells(id),
        }
    }

    /// The row `n` with key `id` as it stood before the portion.
    fn stood(n: usize, id: i64) -> Version {
        Version {
            commit: None,
            ..left(n, id, 0, "")
        }
    }

    /// The version of the row `n` with key `id` deleted by `xid` at `commit`.
    fn deleted(n: usize, id: i64, commit: u64, xid: &str) -> Version {
        Version {
            deleted: true,
            ..left(n, id, commit, xid)
        }
    }

    /// The questions put to the server: each statement with its binds and its fetch size.
    type Asked = Arc<Mutex<Vec<(String, Vec<String>, u32)>>>;

    /// A reader of [`table`] that is answered with `answers` in turn.
    fn reader(answers: Vec<Vec<Version>>) -> (History, Asked) {
        let asked = Asked::default();
        let (kept, mut answers) = (Arc::clone(&asked), VecDeque::from(answers));
        let ask: Ask = Box::new(move |_, q| {
            kept.lock()
                .unwrap()
                .push((q.sql.clone(), q.binds.clone(), q.fetch));
            let rows = answers.pop_front().expect("one more answer");
            let rows: Rows = Box::new(rows.into_iter().map(Ok));
            Ok(rows)
        });
        (History::over(vec![table()], ask), asked)
    }

    /// A row of the log that touched `touch` in the transaction `xid` committed at `commit`.
    fn logged(touch: Touch, commit: u64, xid: &str) -> Result<Option<Mine>> {
        Ok(Some(Ok(Mined {
            commit,
            sequence: 1,
            xid: xid.into(),
            change: Change::Touched(0, touch),
        })))
    }

    /// Everything `history` hands out for the log `rows`, a line a change: commit, transaction, kind, key before and key after.
    fn delivered(history: &mut History, rows: Vec<(Touch, u64, &str)>) -> Result<Vec<String>> {
        let mut log = rows.into_iter();
        let mut read = move || match log.next() {
            Some((touch, commit, xid)) => logged(touch, commit, xid),
            None => Ok(None),
        };
        let mut out: Vec<String> = Vec::new();
        let mut open: Option<(u64, String, u64)> = None;
        loop {
            let next = history.next(&mut read)?;
            let row = next.map(|m| m.expect("no refusal in this log"));
            let commit = row.as_ref().map(|m| m.commit);
            if let Some((at, _, _)) = open.take_if(|(at, _, _)| Some(*at) != commit) {
                history.close_group(at, &mut |place, ev| told(&mut out, at, place, &ev))?;
            }
            let Some(m) = row else {
                return Ok(out);
            };
            let number = match &open {
                Some((_, xid, number)) => number + u64::from(*xid != m.xid),
                None => 0,
            };
            open = Some((m.commit, m.xid.clone(), number));
            let Change::Touched(table, touch) = m.change else {
                panic!("a row of this log touches a table");
            };
            history.note(table, touch, (m.xid, number));
            history.hand_portion(m.commit, &mut |place, ev| {
                told(&mut out, m.commit, place, &ev)
            })?;
        }
    }

    /// Keep one line on `ev` in `out`.
    fn told(
        out: &mut Vec<String>,
        commit: u64,
        (number, turn, _): (u64, u64, u64),
        ev: &ChangeEvent,
    ) -> Result<()> {
        let key = |image: &Option<Vec<RivetValue>>| match image.as_deref() {
            Some([RivetValue::Int(id), rest @ ..]) => format!("{id}+{}", rest.len()),
            other => format!("{}", other.map_or(0, <[RivetValue]>::len)),
        };
        assert_eq!(turn >> 54, place_of(ev.op, &rowid(1)).unwrap().0 >> 54);
        out.push(format!(
            "{commit}/{number} {:?} {} {} {}",
            ev.op,
            key(&ev.before),
            key(&ev.after),
            ev.row_id.as_deref().unwrap_or("-")
        ));
        Ok(())
    }

    /// The line [`told`] keeps.
    fn line(at: &str, op: ChangeOp, before: &str, after: &str, n: usize) -> String {
        format!("{at} {op:?} {before} {after} {}", rowid(n))
    }

    #[test]
    fn a_log_row_names_its_row_by_rowid_or_key_or_only_its_table() {
        let t = table();
        let row = "AAASMzAAMAAAADXAAB";
        let key = || Some(vec!["7".to_string()]);
        for unnamed in [Some("AAAAAAAAAAAAAAAAAA"), Some("AAASMzAAAAAAAAAAAA"), None] {
            for op in ["INSERT", "UPDATE", "DIRECT INSERT"] {
                let of = |key| Touch::of(&t, op, unnamed, key);
                assert_eq!(of(key()), Touch::Key(vec!["7".into()]), "{op}");
                assert_eq!(of(None), Touch::Table, "{op}");
                assert_eq!(Touch::of(&t, op, Some(row), None), Touch::Row(row.into()));
            }
            assert_eq!(Touch::of(&t, "UNSUPPORTED", unnamed, None), Touch::Next);
            assert_eq!(Touch::of(&t, "LOB_WRITE", unnamed, None), Touch::Nothing);
        }
        let mut small = table();
        small.columns.truncate(1);
        for op in ["UNSUPPORTED", "DIRECT INSERT", "DELETE"] {
            assert_eq!(Touch::of(&small, op, Some(row), None), Touch::Table, "{op}");
        }
        assert_eq!(Touch::of(&small, "LOB_TRIM", None, None), Touch::Nothing);
    }

    /// Each commit gives what it left: an insert, an update with the old image of every plain column, a delete with the whole row, and a slot used again.
    #[test]
    fn a_change_is_told_by_what_stood_and_what_was_left() {
        let (mut history, asked) = reader(vec![vec![
            stood(1, 10),
            stood(3, 30),
            left(1, 11, 5, "A"),
            left(2, 20, 5, "A"),
            deleted(3, 30, 6, "B"),
            left(3, 31, 7, "C"),
            left(1, 12, 7, "C"),
        ]]);
        let row = |n: usize| Touch::Row(rowid(n));
        let log = vec![
            (row(1), 5, "A"),
            (row(2), 5, "A"),
            (Touch::Nothing, 5, "A"),
            (row(3), 6, "B"),
            (row(3), 7, "C"),
            (row(1), 7, "C"),
        ];
        assert_eq!(
            delivered(&mut history, log).unwrap(),
            [
                line("5/0", ChangeOp::Update, "10+0", "11+2", 1),
                line("5/0", ChangeOp::Insert, "0", "20+2", 2),
                line("6/0", ChangeOp::Delete, "30+2", "0", 3),
                line("7/0", ChangeOp::Insert, "0", "31+2", 3),
                line("7/0", ChangeOp::Update, "11+0", "12+2", 1),
            ]
        );
        let asked = asked.lock().unwrap();
        let (sql, binds, fetch) = &asked[0];
        assert_eq!(asked.len(), 1);
        assert_eq!(*sql, versions_sql(&table(), 10));
        assert_eq!(binds[..5], ["5", "7", &rowid(1), &rowid(2), &rowid(3)]);
        assert_eq!((binds.len(), &binds[11]), (12, &rowid(3)));
        assert_eq!(*fetch, 16);
    }

    /// The old image of an update names the columns it carries.
    #[test]
    fn an_old_image_names_the_columns_it_carries() {
        let (mut history, _) = reader(vec![vec![stood(1, 10), left(1, 11, 5, "A")]]);
        let mut read = || logged(Touch::Row(rowid(1)), 5, "A");
        history.next(&mut read).unwrap();
        history.note(0, Touch::Row(rowid(1)), ("A".into(), 3));
        let mut seen = Vec::new();
        history
            .hand(5, &mut |place, ev| {
                seen.push((place, ev));
                Ok(())
            })
            .unwrap();
        let [(place, ev)] = &seen[..] else {
            panic!("one change, got {}", seen.len());
        };
        let (turn, name) = place_of(ChangeOp::Update, &rowid(1)).unwrap();
        assert_eq!(*place, (3, turn, name));
        assert_eq!(ev.before_names.as_deref(), Some(&["ID".to_string()][..]));
        assert_eq!(ev.image_names.as_deref().map(<[String]>::len), Some(3));
        assert_eq!((ev.schema.as_str(), ev.table.as_str()), ("O", "T"));
        assert_eq!(ev.after, Some(cells(11)));
    }

    /// Two transactions of one commit keep their numbers, and a version of a transaction the log does not name is passed over.
    #[test]
    fn a_version_belongs_to_its_transaction() {
        let (mut history, _) = reader(vec![vec![
            left(1, 1, 5, "A"),
            left(2, 2, 5, "B"),
            left(3, 3, 5, "X"),
            left(4, 4, 6, "A"),
        ]]);
        let log = vec![
            (Touch::Row(rowid(1)), 5, "A"),
            (Touch::Row(rowid(2)), 5, "B"),
        ];
        assert_eq!(
            delivered(&mut history, log).unwrap(),
            [
                line("5/0", ChangeOp::Insert, "0", "1+2", 1),
                line("5/1", ChangeOp::Insert, "0", "2+2", 2),
            ]
        );
    }

    /// A row made and removed in one transaction leaves no version and no change; a row that stood and has none is refused.
    #[test]
    fn a_row_without_a_version_is_refused_only_when_it_stood() {
        let log = || vec![(Touch::Row(rowid(1)), 5, "A")];
        let (mut history, _) = reader(vec![vec![]]);
        assert!(delivered(&mut history, log()).unwrap().is_empty());
        let (mut history, _) = reader(vec![vec![stood(1, 10), stood(2, 20)]]);
        let err = delivered(&mut history, log()).unwrap_err();
        assert_eq!(code_of(&err), Some("RIVET_SOURCE_CDC_UNDECODABLE"));
        assert!(err.to_string().contains(&rowid(1)), "{err}");
    }

    /// The change of the row `n` committed at `commit`, as the search for changes finds it.
    fn found(n: usize, commit: u64) -> Version {
        Version {
            cells: Vec::new(),
            ..left(n, 0, commit, "A")
        }
    }

    /// Rows the log does not name are found in the table once a transaction, and read as the named ones are.
    #[test]
    fn rows_the_log_does_not_name_are_found_in_the_table() {
        let (mut history, asked) = reader(vec![
            vec![found(7, 5), found(8, 5), found(7, 6)],
            vec![
                stood(8, 80),
                left(7, 7, 5, "A"),
                left(8, 8, 5, "A"),
                left(7, 9, 6, "B"),
            ],
        ]);
        let log = vec![
            (Touch::Table, 5, "A"),
            (Touch::Row(rowid(8)), 5, "A"),
            (Touch::Table, 5, "A"),
            (Touch::Table, 6, "B"),
        ];
        assert_eq!(
            delivered(&mut history, log).unwrap(),
            [
                line("5/0", ChangeOp::Insert, "0", "7+2", 7),
                line("5/0", ChangeOp::Update, "80+0", "8+2", 8),
                line("6/0", ChangeOp::Update, "7+0", "9+2", 7),
            ]
        );
        let asked = asked.lock().unwrap();
        let [(search, bounds, many), (versions, binds, _)] = &asked[..] else {
            panic!("two questions, got {}", asked.len());
        };
        assert_eq!((search, *many), (&changed_sql(&table(), 0), 1_000));
        assert_eq!(bounds[..], ["5", "6"]);
        assert_eq!(*versions, versions_sql(&table(), 10));
        assert_eq!(binds[..4], ["5", "6", &rowid(7), &rowid(8)]);
    }

    /// A transaction with more unnamed changes than a portion holds searches the table once.
    #[test]
    fn a_long_transaction_searches_a_table_once() {
        let (mut history, asked) =
            reader(vec![vec![found(7, 5)], vec![left(7, 7, 5, "A")], vec![]]);
        let mut log = vec![(Touch::Table, 5, "A"); 2 * PORTION];
        log.push((Touch::Table, 6, "B"));
        assert_eq!(
            delivered(&mut history, log).unwrap(),
            [line("5/0", ChangeOp::Insert, "0", "7+2", 7)]
        );
        let asked = asked.lock().unwrap();
        assert_eq!(asked.len(), 2);
        assert_eq!(asked[0].1[..], ["5", "6"]);
    }

    /// Rows named by their key are found by it beside the ones named by ROWID.
    #[test]
    fn rows_named_by_their_key_are_found_by_it() {
        let (history, asked) = reader(vec![
            vec![left(1, 1, 5, "A")],
            vec![found(2, 5)],
            vec![left(2, 2, 5, "A")],
        ]);
        let mut keyed = table();
        keyed.key = vec!["ID".into()];
        let mut history = history.reading(std::slice::from_ref(&keyed));
        let key = |id: &str| Touch::Key(vec![id.into()]);
        let log = vec![
            (key("2"), 5, "A"),
            (Touch::Row(rowid(1)), 5, "A"),
            (key("3"), 5, "A"),
        ];
        assert_eq!(
            delivered(&mut history, log).unwrap(),
            [
                line("5/0", ChangeOp::Insert, "0", "1+2", 1),
                line("5/0", ChangeOp::Insert, "0", "2+2", 2),
            ]
        );
        let asked = asked.lock().unwrap();
        assert_eq!(asked.len(), 3);
        assert_eq!(asked[1].0, changed_sql(&keyed, 10));
        assert_eq!(asked[1].1[..5], ["5", "5", "2", "3", "3"]);
    }

    /// An undecoded change names its row in the next one, and is looked for in the table when that one does not come.
    #[test]
    fn a_change_named_by_no_row_after_it_is_looked_for() {
        let row = || Touch::Row(rowid(1));
        for (log, searched) in [
            (vec![(Touch::Next, 5, "A"), (row(), 5, "A")], false),
            (
                vec![
                    (Touch::Next, 5, "A"),
                    (Touch::Nothing, 5, "A"),
                    (row(), 5, "A"),
                ],
                false,
            ),
            (vec![(row(), 5, "A"), (Touch::Next, 5, "A")], true),
            (vec![(Touch::Next, 5, "A"), (row(), 5, "B")], true),
            (
                vec![
                    (Touch::Next, 5, "A"),
                    (Touch::Next, 5, "A"),
                    (row(), 5, "A"),
                ],
                true,
            ),
        ] {
            let (mut history, asked) = reader(vec![vec![]]);
            let told = format!("{log:?}");
            assert!(delivered(&mut history, log).unwrap().is_empty());
            let asked = asked.lock().unwrap();
            let is_search = asked[0].0 == changed_sql(&table(), 0);
            assert_eq!((asked.len(), is_search), (1, searched), "{told}");
        }
    }

    /// A portion does not end between an undecoded change and the one that names its row.
    #[test]
    fn a_portion_keeps_an_undecoded_change_with_its_row() {
        let (mut history, asked) = reader(vec![vec![], vec![]]);
        let mut log: Vec<(Touch, u64, &str)> = (1..PORTION)
            .map(|n| (Touch::Row(rowid(n)), 5, "A"))
            .collect();
        log.push((Touch::Next, 5, "A"));
        log.push((Touch::Row(rowid(PORTION)), 5, "A"));
        log.push((Touch::Row(rowid(1)), 5, "A"));
        delivered(&mut history, log).unwrap();
        let asked = asked.lock().unwrap();
        let sizes: Vec<usize> = asked.iter().map(|(_, binds, _)| binds.len()).collect();
        assert_eq!(sizes, [PORTION + 2, 3]);
    }

    /// The rows found are asked for a portion at a time, each between its own commits, and what stood is told across them.
    #[test]
    fn found_rows_are_asked_for_in_portions() {
        let mut changes: Vec<Version> = (0..PORTION).map(|n| found(n, 5)).collect();
        changes.push(found(0, 6));
        let rows: Vec<Version> = (0..PORTION).map(|n| left(n, 1, 5, "A")).collect();
        let (mut history, asked) =
            reader(vec![changes, rows, vec![stood(0, 1), left(0, 2, 6, "B")]]);
        let log = vec![(Touch::Table, 5, "A"), (Touch::Table, 6, "B")];
        let told = delivered(&mut history, log).unwrap();
        assert_eq!(told.len(), PORTION + 1);
        assert_eq!(
            told[PORTION],
            line("6/0", ChangeOp::Update, "1+0", "2+2", 0)
        );
        let asked = asked.lock().unwrap();
        assert_eq!(asked[1].1[..2], ["5", "5"]);
        assert_eq!(asked[2].1[..], ["6", "6", &rowid(0)]);
    }

    /// A commit group longer than a portion is asked for in parts, each up to its own last commit.
    #[test]
    fn a_long_group_is_asked_for_in_portions() {
        let rows: Vec<Version> = (0..PORTION).map(|n| left(n, 1, 5, "A")).collect();
        let (mut history, asked) = reader(vec![rows, vec![left(PORTION, 2, 5, "A")]]);
        let log = (0..=PORTION)
            .map(|n| (Touch::Row(rowid(n)), 5, "A"))
            .collect();
        assert_eq!(delivered(&mut history, log).unwrap().len(), PORTION + 1);
        let asked = asked.lock().unwrap();
        let binds: Vec<usize> = asked.iter().map(|(_, binds, _)| binds.len()).collect();
        assert_eq!(binds, [PORTION + 2, 3]);
    }

    /// A portion ends at a refusal of the log, which also stands in for the error its own DDL makes of the question.
    #[test]
    fn a_refusal_in_the_log_ends_the_portion_and_explains_a_failed_question() {
        let log = || {
            let mut rows = vec![Ok(Some(Err("O.T was truncated".to_string())))];
            rows.push(logged(Touch::Row(rowid(1)), 5, "A"));
            move || rows.pop().expect("nothing is read past the refusal")
        };
        let (mut history, _) = reader(vec![vec![]]);
        let mut read = log();
        assert!(matches!(history.next(&mut read), Ok(Some(Ok(_)))));
        assert!(matches!(history.next(&mut read), Ok(Some(Err(_)))));
        for (rows, code, said) in [
            (2, "RIVET_SOURCE_CDC_TRUNCATED", "O.T was truncated"),
            (1, "RIVET_SOURCE_CDC_UNDECODABLE", "before such a DDL"),
        ] {
            let ask: Ask = Box::new(|_, _| Err(said_by_the_server(1466)));
            let mut history = History::over(vec![table()], ask);
            let mut read = log();
            let mut left = rows;
            let err = history
                .next(&mut || {
                    left -= 1;
                    if left < 0 { Ok(None) } else { read() }
                })
                .err()
                .expect("the question fails");
            assert_eq!(code_of(&err), Some(code), "{err:#}");
            assert!(err.to_string().contains(said), "{err:#}");
        }
    }

    /// A window read again starts with nothing of the old one.
    #[test]
    fn a_restart_forgets_what_was_read() {
        let (mut history, asked) = reader(vec![vec![left(1, 1, 5, "A")], vec![left(2, 2, 6, "B")]]);
        let mut twice = 0;
        history
            .next(&mut || {
                twice += 1;
                if twice > 2 {
                    Ok(None)
                } else {
                    logged(Touch::Row(rowid(1)), 5, "A")
                }
            })
            .unwrap();
        history.note(0, Touch::Row(rowid(9)), ("A".into(), 0));
        history.restart();
        assert_eq!(
            delivered(&mut history, vec![(Touch::Row(rowid(2)), 6, "B")]).unwrap(),
            [line("6/0", ChangeOp::Insert, "0", "2+2", 2)]
        );
        assert_eq!(asked.lock().unwrap().len(), 2);
    }

    /// Only a stream with a table to read from its history opens a session for it.
    #[test]
    fn a_reader_is_made_only_for_a_table_read_from_its_history() {
        let none = || -> Result<oracledb::Connection> { Err(said_by_the_server(1017)) };
        let plain = captured("O", "T", &["ID"]);
        assert!(
            History::needed(std::slice::from_ref(&plain), none)
                .unwrap()
                .is_none()
        );
        assert!(History::needed(&[plain, table()], none).is_err());
    }

    /// A stream without a reader gives the log's rows as they are, and one with a reader keeps it.
    #[test]
    fn the_next_row_comes_through_the_reader_when_there_is_one() {
        struct Stream(Option<History>, usize);
        let read = |s: &mut Stream| -> Result<Option<Mine>> {
            s.1 += 1;
            if s.1 > 3 {
                Ok(None)
            } else {
                logged(Touch::Nothing, 5, "A")
            }
        };
        for (reader, reads) in [(None, 1), (Some(reader(vec![]).0), 4)] {
            let kept = reader.is_some();
            let mut stream = Stream(reader, 0);
            let row = next_row(&mut stream, |s| &mut s.0, read).unwrap();
            assert!(matches!(row, Some(Ok(_))));
            assert_eq!((stream.1, stream.0.is_some()), (reads, kept));
        }
    }

    /// The reader takes over the kinds its tables are read as.
    #[test]
    fn a_reader_reads_its_tables_as_they_are_declared() {
        let (history, asked) = reader(vec![vec![]]);
        let mut declared = table();
        declared.table = "DECLARED".into();
        let mut history = history.reading(&[declared]);
        delivered(&mut history, vec![(Touch::Row(rowid(1)), 5, "A")]).unwrap();
        assert!(asked.lock().unwrap()[0].0.contains("\"O\".\"DECLARED\""));
    }

    #[test]
    fn the_query_names_the_bounds_the_rows_and_the_columns() {
        let mut t = table();
        assert_eq!(
            versions_sql(&t, 2),
            "SELECT ROWIDTOCHAR(ROWID), VERSIONS_OPERATION, TO_CHAR(VERSIONS_STARTSCN), \
             RAWTOHEX(VERSIONS_XID), TO_CHAR(\"ID\", 'TM9'), \
             CASE WHEN VERSIONS_STARTSCN IS NOT NULL THEN \"C\" END, \
             CASE WHEN VERSIONS_STARTSCN IS NOT NULL THEN DECODE(DBMS_LOB.GETLENGTH(\"C\"), 0, '0') END, \
             CASE WHEN VERSIONS_STARTSCN IS NOT NULL THEN \"B\" END, \
             CASE WHEN VERSIONS_STARTSCN IS NOT NULL THEN DECODE(DBMS_LOB.GETLENGTH(\"B\"), 0, '0') END \
             FROM \"O\".\"T\" VERSIONS BETWEEN SCN TO_NUMBER(:1) - 1 AND TO_NUMBER(:2) \
             WHERE ROWID IN (CHARTOROWID(:3), CHARTOROWID(:4)) ORDER BY VERSIONS_STARTSCN NULLS FIRST"
        );
        let ahead = "SELECT ROWIDTOCHAR(ROWID), VERSIONS_OPERATION, TO_CHAR(VERSIONS_STARTSCN), \
                     RAWTOHEX(VERSIONS_XID) FROM \"O\".\"T\" \
                     VERSIONS BETWEEN SCN TO_NUMBER(:1) - 1 AND TO_NUMBER(:2) \
                     WHERE VERSIONS_STARTSCN IS NOT NULL";
        let order = "ORDER BY VERSIONS_STARTSCN NULLS FIRST";
        assert_eq!(changed_sql(&t, 0), format!("{ahead} {order}"));
        t.key = vec!["ID".into()];
        assert_eq!(changed_sql(&t, 0), format!("{ahead} {order}"));
        assert_eq!(
            changed_sql(&t, 2),
            format!("{ahead} AND (\"ID\") IN ((TO_NUMBER(:3)), (TO_NUMBER(:4))) {order}")
        );
        t.columns[2].1 = ColKind::Text;
        t.key.push("B".into());
        assert_eq!(
            changed_sql(&t, 2),
            format!(
                "{ahead} AND (\"ID\", \"B\") IN ((TO_NUMBER(:3), :4), (TO_NUMBER(:5), :6)) {order}"
            )
        );
        assert!(rights_sql(&t).contains("FROM \"O\".\"T\" VERSIONS BETWEEN"));
    }

    /// A table of values kept in the row is fetched by the full portion.
    #[test]
    fn a_table_without_large_values_is_fetched_in_full_portions() {
        let (history, asked) = reader(vec![vec![]]);
        let mut small = table();
        small.columns.truncate(1);
        let mut history = history.reading(&[small]);
        delivered(&mut history, vec![(Touch::Row(rowid(1)), 5, "A")]).unwrap();
        assert_eq!(asked.lock().unwrap()[0].2, 1_000);
    }

    #[test]
    fn a_list_of_rowids_takes_few_sizes() {
        let sizes: Vec<usize> = [1, 2, 10, 11, 100, 101, 1_000, 1_001].map(list_of).into();
        assert_eq!(sizes, [1, 10, 10, 100, 100, 1_000, 1_000, 1_001]);
    }

    /// Every ROWID has a place of its own, and deletes come before updates before inserts.
    #[test]
    fn a_place_tells_the_turn_and_the_row() {
        let first = "AAASMzAAMAAAADXAAB";
        let (turn, name) = place_of(ChangeOp::Delete, first).unwrap();
        assert_eq!((turn, name), (215 * (1 << 18) + 1, 74_547 * (1 << 18) + 12));
        for other in [
            "AAASMzAAMAAAADXAAC",
            "AAASMzAANAAAADXAAB",
            "AAASM0AAMAAAADXAAB",
            "AAASMzAAMAAA+/XAAB",
        ] {
            assert_ne!(
                place_of(ChangeOp::Delete, other).unwrap(),
                (turn, name),
                "{other}"
            );
        }
        let top = "//////////////////";
        let highest = |op| place_of(op, top).unwrap().0;
        assert!(highest(ChangeOp::Delete) < place_of(ChangeOp::Update, first).unwrap().0);
        assert!(highest(ChangeOp::Update) < place_of(ChangeOp::Insert, first).unwrap().0);
        for bad in [
            "",
            "AAASMzAAMAAAADXAA",
            "AAASMzAAMAAAADXAABA",
            "AAASMzAAMAAAADXAA*",
        ] {
            assert!(place_of(ChangeOp::Delete, bad).is_err(), "{bad}");
        }
    }

    /// A lost history is told with its cause, another failure as it came.
    #[test]
    fn a_question_the_server_refuses_is_told_by_its_cause() {
        for (number, said) in [
            (1555, "UNDO_RETENTION"),
            (8180, "UNDO_RETENTION"),
            (8181, "UNDO_RETENTION"),
            (22924, "UNDO_RETENTION"),
            (30052, "UNDO_RETENTION"),
            (1466, "before such a DDL"),
        ] {
            let told = history_lost(&table(), said_by_the_server(number));
            assert_eq!(
                code_of(&told),
                Some("RIVET_SOURCE_CDC_UNDECODABLE"),
                "{number}"
            );
            assert!(told.to_string().contains(said), "{told}");
        }
        for number in [1031, 41900] {
            let told = history_denied(&table(), said_by_the_server(number));
            assert_eq!(
                code_of(&told),
                Some("RIVET_SOURCE_CDC_PREREQUISITE"),
                "{number}"
            );
            assert!(
                told.to_string()
                    .contains("GRANT FLASHBACK ON \"O\".\"T\" TO"),
                "{told}"
            );
        }
        for told in [
            history_lost(&table(), said_by_the_server(3113)),
            history_denied(&table(), said_by_the_server(3113)),
        ] {
            assert!(!told.to_string().contains("O.T"), "{told}");
        }
    }

    /// Every kind is read at its own place, and an empty large value is not NULL.
    #[test]
    fn a_row_is_read_by_the_places_of_its_columns() {
        let mut t = captured(
            "O",
            "T",
            &["C", "B", "H", "R", "F", "J", "E", "N", "Z", "G", "Y"],
        );
        for (column, kind) in t.columns.iter_mut().zip([
            ColKind::Clob,
            ColKind::Blob,
            ColKind::BlobText,
            ColKind::Rowid,
            ColKind::Bool,
            ColKind::Json,
            ColKind::Clob,
            ColKind::Blob,
            ColKind::Blob,
            ColKind::Bool,
            ColKind::Clob,
        ]) {
            column.1 = kind;
        }
        let texts = [
            "AAASMzAAMAAAADXAAB",
            "D",
            "77",
            "0A00",
            "clob",
            "",
            "",
            "",
            "",
            "",
            "a.b.c",
            "TRUE",
            "{}",
            "",
            "0",
            "",
            "",
            "",
            "0",
            "FALSE",
            "",
            "",
        ];
        let text = |i: usize| -> Result<Option<String>> {
            let cell = texts.get(i).unwrap_or_else(|| panic!("no entry {i}"));
            Ok((!cell.is_empty()).then(|| cell.to_string()))
        };
        let bytes = |i: usize| -> Result<Option<Vec<u8>>> {
            Ok(match i {
                6 | 8 => Some(vec![0xAB, 1]),
                15 | 17 => None,
                _ => panic!("no bytes at {i}"),
            })
        };
        let v = version(&t, &text, &bytes).unwrap();
        assert_eq!(
            (v.rowid.as_str(), v.deleted, v.commit, v.xid.as_str()),
            ("AAASMzAAMAAAADXAAB", true, Some(77), "0A00")
        );
        let of = |s: &str| RivetValue::Bytes(s.as_bytes().to_vec());
        assert_eq!(
            v.cells,
            [
                of("clob"),
                RivetValue::Bytes(vec![0xAB, 1]),
                of("AB01"),
                of("a.b.c"),
                RivetValue::Bool(true),
                of("{}"),
                of(""),
                RivetValue::Null,
                of(""),
                RivetValue::Bool(false),
                RivetValue::Null,
            ]
        );
    }
}

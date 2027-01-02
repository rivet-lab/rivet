//! Oracle change capture through LogMiner (ADR-0037).

mod byte_text;
pub(crate) mod cell;
pub(crate) mod ddl_log;
pub(crate) mod logs;
pub(crate) mod open_check;
pub(crate) mod position;
pub(crate) mod query;
mod redo_text;
pub(crate) mod root;
pub(crate) mod statement;
pub(crate) mod tables;

use crate::config::{SourceType, TlsConfig};
use crate::error::Result;
use crate::source::cdc::sorted_log::{SortedLog, SortedRows};
use crate::source::cdc::value::RivetValue;
use crate::source::cdc::{
    ChangeEvent, ChangeOp, ChangeStream, OpenedKeys, Position, ReadableColumns,
};
use crate::source::oracle::cdc::byte_text::{Stored, Unreadable, legible};
use crate::source::oracle::cdc::cell::{SIGNED_YEAR_PIN, mined_cell, no_utf8_form, read_as_text};
use crate::source::oracle::cdc::ddl_log::committed_after;
use crate::source::oracle::cdc::logs::{
    LogFile, missing_redo, prove_not_reused, read_past, register_logs, spend_remine,
};
use crate::source::oracle::cdc::position::{
    OraIdentity, Scns, frontier_is_due, resumed_from, with_identity,
};
use crate::source::oracle::cdc::query::container;
use crate::source::oracle::cdc::redo_text::{Printed, UnreadText, images};
use crate::source::oracle::cdc::root::{end_mining, low_water_here, pin_frontier, root_identity};
use crate::source::oracle::cdc::statement::{
    Ask, GOES_ON, SECOND_PIECE, Side, TX_TERMS, Transactions, changes_no_value, contents_sql,
    image_sides, joins_commit_group, not_decoded, presence_slot, row_move_refusal_message,
    row_operation, value_slot,
};
use crate::source::oracle::cdc::tables::{
    Captured, Grants, keys_of, moved_table, row_identity, vetted_tables,
};
use crate::source::oracle::ddl::DdlReader;
use crate::source::oracle::{Ora, connect};
use oracledb::{Connection, Cursor, Row};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A column's text in one image: `None` when the change does not carry it, `Some(None)` for NULL.
type Cell = Option<Option<String>>;

/// One mined row before it becomes an event.
struct Mined {
    commit: u64,
    sequence: u64,
    xid: String,
    event: ChangeEvent,
}

pub(crate) struct OracleChangeStream {
    conn: Connection,
    tables: Vec<Captured>,
    keys: OpenedKeys,
    miner: Miner,
    window: Window,
    anchor: Anchor,
    group: Group,
    owed: Owed,
    /// A captured table's TRUNCATE, raised on the pass after the changes before it are acked.
    truncated: Option<String>,
    /// The grants the run resolved before its anchor.
    grants: Option<Grants>,
}

/// The commit group the stream hands out.
#[derive(Default)]
struct Group {
    /// What is left of it, `None` between two groups.
    rows: Option<SortedRows>,
    /// Where one past the memory limits goes.
    spill_dir: Option<PathBuf>,
}

/// The LogMiner session of the stream.
#[derive(Default)]
struct Miner {
    /// `None` when the window is empty by construction (an anchor-only run): nothing is mined.
    cursor: Option<Cursor>,
    /// The row read past the last commit group, which opens the next one.
    carry: Option<Mine>,
    /// How the values of a change are asked for.
    ask: Ask,
    /// The DDL read so far in this window.
    ddl: DdlReader,
    /// Re-plans spent on a redo log set that changed under LogMiner.
    remines: u32,
    /// Online files of the current session not yet proven read whole.
    unverified: Vec<LogFile>,
}

/// The SCNs a run reads between, and how far it is.
struct Window {
    /// Where mining started and what it had already delivered.
    from: Scns,
    /// The open-time frontier the checkpoint moves to once the drain is fully acknowledged.
    frontier: Scns,
    /// The commit SCN of the last whole commit group read; a re-mine resumes after it.
    mined_through: u64,
    exhausted: bool,
}

/// Where the stream keeps its position, and the database that position belongs to.
struct Anchor {
    identity: OraIdentity,
    checkpoint: PathBuf,
}

/// What was handed out and is not acknowledged yet.
#[derive(Default)]
struct Owed {
    /// The last commit handed out.
    outstanding: Option<Position>,
    /// An event was handed out since the last ack, so a TRUNCATE must wait for it to be flushed.
    yielded: bool,
}

impl Owed {
    /// `ev` is handed out.
    fn note(&mut self, ev: &ChangeEvent) {
        if ev.committed {
            self.outstanding = Some(ev.position.clone());
        }
        self.yielded = true;
    }

    /// Everything up to `position` is stored; nothing is owed when it is the last commit handed out.
    fn ack(&mut self, position: &Position) {
        if self.outstanding.as_ref() == Some(position) {
            *self = Self::default();
        }
    }
}

/// One mined row that matters to the stream, or the refusal for a DDL that moved a captured table's rows.
type Mine = std::result::Result<Mined, String>;

impl OracleChangeStream {
    /// This stream with the columns of `declared` read as the text a batch export delivers.
    pub(crate) fn reading_declared_text(
        mut self,
        declared: &crate::source::cdc::DeclaredText,
    ) -> Self {
        for t in &mut self.tables {
            let Some(text) = declared.columns(&t.ev_table) else {
                continue;
            };
            read_as_text(&mut t.columns, text);
        }
        self
    }

    /// This stream with its large commit groups written under `dir`.
    pub(crate) fn spilling_to(mut self, dir: Option<PathBuf>) -> Self {
        self.group.spill_dir = seeded!("oracle-commit-group-held-in-memory", None, dir);
        self
    }

    /// Open a bounded drain of `tables` from the checkpoint to the SCN current at open.
    pub(crate) fn open(
        url: &str,
        tls: Option<&TlsConfig>,
        checkpoint: Option<&Path>,
        tables: &[String],
        grants: Option<Grants>,
    ) -> Result<Self> {
        let checkpoint = checkpoint.ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::CONFIG_MODE_SETTING_INVALID,
                "oracle cdc: a checkpoint is required — the anchor is client-side, so without \
                 one every run would start at the current SCN and capture nothing",
            )
        })?;
        if tables.is_empty() {
            crate::rivet_bail!(
                crate::error::codes::CONFIG_EXPORT_SOURCE_INVALID,
                "oracle cdc: name the tables to capture (`table:` / `tables:`, or `--table`)"
            )
        }
        let conn = connect(url, tls)?;
        for sql in SIGNED_YEAR_PIN {
            conn.execute(sql, &[]).ora()?;
        }
        let (_, con_name, con_dbid) = container(&conn)?;
        let captured_early = if seeded!("cdc-anchor-written-before-the-refusal", true, false) {
            None
        } else {
            Some(vetted_tables(&conn, tables, grants.as_deref())?)
        };
        let low_water = low_water_here(&conn)?;
        let identity = root_identity(&conn, con_name, con_dbid)?;
        let frontier = pin_frontier(&conn, low_water)?;
        let from = match Position::load(checkpoint)? {
            Some(pos) => resumed_from(&pos, checkpoint, &identity)?,
            None => {
                with_identity(&frontier.position(), &identity).save(checkpoint)?;
                frontier
            }
        };
        let captured = match captured_early {
            Some(captured) => captured,
            None => vetted_tables(&conn, tables, grants.as_deref())?,
        };
        let mut stream = Self {
            conn,
            keys: keys_of(tables, &captured),
            tables: captured,
            miner: Miner::default(),
            window: Window {
                from,
                frontier,
                mined_through: from.commit_scn,
                exhausted: from.commit_scn >= frontier.commit_scn,
            },
            anchor: Anchor {
                identity,
                checkpoint: checkpoint.to_path_buf(),
            },
            group: Group::default(),
            owed: Owed::default(),
            truncated: None,
            grants,
        };
        if !stream.window.exhausted {
            stream.mine()?;
        }
        Ok(stream)
    }

    /// (Re)start mining the same window after the last queued commit group, re-planning the logs with backoff while the log set changes under LogMiner.
    fn mine(&mut self) -> Result<()> {
        self.miner.cursor = None;
        self.miner.carry = None;
        let after = Scns {
            low_water: self.window.from.low_water,
            commit_scn: self.window.mined_through,
        };
        loop {
            end_mining(&self.conn);
            match start_mining(
                &self.conn,
                &self.anchor.identity,
                &self.tables,
                (after, self.window.frontier),
                self.miner.ask,
            ) {
                Ok((cursor, online)) => {
                    self.miner.cursor = Some(cursor);
                    self.miner.unverified = online;
                    return Ok(());
                }
                Err(e) if self.reads_marked(&e) => {}
                Err(e) => std::thread::sleep(spend_remine(&mut self.miner.remines, e)?),
            }
        }
    }

    /// Whether the log is to be read again with its broken characters marked, because `e` says the driver cannot read one.
    fn reads_marked(&mut self, e: &anyhow::Error) -> bool {
        let marks = e.is::<Unreadable>()
            && self.miner.ask == Ask::Text
            && self.tables.iter().any(|t| !t.byte_texts.is_empty());
        if marks {
            self.miner.ask = Ask::Marked;
        }
        marks
    }

    /// The next mined change or captured-table TRUNCATE, or `None` at the end of the window.
    fn next_mined(&mut self) -> Result<Option<Mine>> {
        loop {
            let Some(row) = self.miner.cursor.as_mut().and_then(Iterator::next) else {
                return Ok(None);
            };
            let row = legible(row)?;
            let text = |i: usize| row.get::<Option<String>>(i).ora();
            if text(3)?.as_deref() == Some("DDL") {
                let stmt = text(8)?.unwrap_or_default();
                let (owner, table) = (text(4)?.unwrap_or_default(), text(5)?.unwrap_or_default());
                let user = text(11)?.unwrap_or_default();
                let moved = self.miner.ddl.read(&stmt);
                let moved = seeded!(
                    "cdc-partition-data-change-not-refused",
                    moved.filter(|m| m.truncate),
                    moved
                );
                let moved =
                    moved.filter(|m| !m.truncate || seeded!("cdc-truncate-read-past", false, true));
                if let Some((moved, hit)) = moved.and_then(|m| {
                    moved_table(&self.tables, &m, (&owner, &table), &user).map(|t| (m, t))
                }) && self.committed_after_start(&row)?
                {
                    return Ok(Some(Err(row_move_refusal_message(
                        &hit.owner,
                        &hit.table,
                        &stmt,
                        moved.truncate,
                    ))));
                }
                continue;
            }
            let printed = match self.miner.ask {
                Ask::Text | Ask::Marked => Some(self.printed(&row)?),
                Ask::Calls => None,
            };
            return self.mined(&row, printed.as_ref()).map(|m| Some(Ok(m)));
        }
    }

    /// The whole SQL text of the change that starts at `row`.
    fn printed(&mut self, row: &Row) -> Result<SqlText> {
        let ask = self.miner.ask;
        let marked = ask == Ask::Marked;
        let part = |row: &Row| -> Result<(String, bool)> {
            let text = |i: usize| row.get::<Option<String>>(i).ora();
            let goes_on = seeded!(
                "oracle-redo-text-cut-at-its-first-row",
                false,
                text(GOES_ON)?.as_deref() == Some("1")
            );
            let mut piece = text(8)?.unwrap_or_default();
            if marked {
                piece.push_str(&text(SECOND_PIECE)?.unwrap_or_default());
            }
            Ok((piece, goes_on))
        };
        let (mut sql, mut goes_on) = part(row)?;
        let mut last = None;
        while goes_on {
            let Some(next) = self.miner.cursor.as_mut().and_then(Iterator::next) else {
                break;
            };
            let more;
            let next = legible(next)?;
            (more, goes_on) = part(&next)?;
            sql.push_str(&more);
            last = Some(next);
        }
        Ok(SqlText { sql, ask, last })
    }

    /// Whether a mined DDL committed after the position this run resumed from; Oracle 21c leaves its COMMIT_SCN empty.
    fn committed_after_start(&self, row: &Row) -> Result<bool> {
        let number = |i: usize| -> Result<Option<u64>> {
            Ok(row
                .get::<Option<String>>(i)
                .ora()?
                .and_then(|s| s.parse().ok()))
        };
        let xid = row.get::<Option<String>>(2).ora()?;
        committed_after(
            &self.conn,
            self.window.from.commit_scn,
            (number(0)?, number(10)?),
            xid.as_deref(),
        )
    }

    fn mined(&self, row: &Row, printed: Option<&SqlText>) -> Result<Mined> {
        let text = |i: usize| row.get::<Option<String>>(i).ora();
        let op = text(3)?.unwrap_or_default();
        let (owner, table) = (text(4)?.unwrap_or_default(), text(5)?.unwrap_or_default());
        if op == "MISSING_SCN" {
            return Err(missing_redo(&text(7)?.unwrap_or_default()));
        }
        let status = text(6)?.unwrap_or_default();
        if not_decoded(&op, &status) {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_UNDECODABLE,
                "oracle cdc: LogMiner cannot decode a change to `{owner}.{table}` ({op}, status \
                 {status}: {}). A DDL on the table since this redo was written is the usual \
                 cause: the online dictionary decodes only the table's current shape. {}",
                text(7)?.unwrap_or_default(),
                crate::source::cdc::checkpoint_identity::RECOVER
            );
        }
        let t = self
            .tables
            .iter()
            .find(|t| t.owner == owner && t.table == table)
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                    format!("oracle cdc: mined a row of unexpected `{owner}.{table}`"),
                )
            })?;
        let op = row_operation(&op).ok_or_else(|| {
            crate::source::cdc::checkpoint_identity::undecodable(format!(
                "oracle cdc: LogMiner wrote a change to `{owner}.{table}` as `{op}`, an operation \
                 this reader does not know, so it cannot tell which rows it changed. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ))
        })?;
        let Images {
            before,
            after,
            same,
            unread,
        } = row_values(t, op, row, printed)?;
        let commit: u64 = text(0)?.and_then(|s| s.parse().ok()).unwrap_or(0);
        let row_id = row_identity(
            text(9)?.as_deref(),
            t.rowid_stable,
            changes_no_value(op, &same),
            &owner,
            &table,
        )?;
        Ok(Mined {
            commit,
            sequence: text(1)?.and_then(|s| s.parse().ok()).unwrap_or(0),
            xid: text(2)?.unwrap_or_default(),
            event: ChangeEvent {
                op,
                schema: t.ev_schema.clone(),
                table: t.ev_table.clone(),
                before: (op != ChangeOp::Insert).then_some(before),
                after: (op != ChangeOp::Delete).then_some(after),
                position: Position::new(serde_json::Value::Null),
                committed: false,
                image_names: Some(Arc::clone(&t.names)),
                seq: 0,
                poison: None,
                row_id: seeded!("renumber-equal-images", row_id.filter(|_| false), row_id),
                before_names: None,
                before_poison: unread,
                image_labels: None,
                image_types: None,
            },
        })
    }

    /// Read every transaction of one commit SCN into one group: a checkpoint lands only after all of them.
    fn fill(&mut self) -> Result<bool> {
        let first = match self.miner.carry.take() {
            Some(m) => m,
            None => match self.next_mined()? {
                Some(m) => m,
                None => return self.prove_online_read(None).map(|()| false),
            },
        };
        let first = match first {
            Ok(m) => m,
            Err(why) if !self.owed.yielded => {
                return Err(crate::source::cdc::checkpoint_identity::truncated(why));
            }
            Err(why) => {
                self.truncated = Some(why);
                return Ok(false);
            }
        };
        let commit = first.commit;
        let mut group = SortedLog::new(&TX_TERMS, self.group.spill_dir.clone());
        let mut transactions = Transactions::default();
        let mut row = first;
        loop {
            let place = (transactions.number(&row.xid), row.sequence);
            group.push(place, row.event, &commit)?;
            match self.next_mined()? {
                Some(Ok(m)) if joins_commit_group(commit, m.commit) => row = m,
                Some(m) => {
                    self.miner.carry = Some(m);
                    break;
                }
                None => break,
            }
        }
        let pos = Scns {
            low_water: self.window.from.low_water,
            commit_scn: commit,
        }
        .position();
        let group = group.close(pos, &commit)?;
        self.prove_online_read(self.miner.carry.is_some().then_some(commit))?;
        self.group.rows = Some(group);
        self.window.mined_through = commit;
        Ok(true)
    }

    /// Prove every online file [`read_past`] `commit` still holds its sequence (a reuse would have cut its tail unseen), or fail with [`LogSetFault::Reused`] so the window is re-mined.
    fn prove_online_read(&mut self, commit: Option<u64>) -> Result<()> {
        while let Some(i) = self
            .miner
            .unverified
            .iter()
            .position(|f| read_past(f, commit))
        {
            let f = self.miner.unverified.remove(i);
            prove_not_reused(&self.conn, f)?;
        }
        Ok(())
    }

    fn save_frontier(&mut self) -> Result<()> {
        if self.truncated.is_none()
            && frontier_is_due(
                self.window.exhausted,
                self.owed.outstanding.is_some(),
                self.window.frontier,
                self.window.from,
            )
        {
            with_identity(&self.window.frontier.position(), &self.anchor.identity)
                .save(&self.anchor.checkpoint)?;
            self.window.from = self.window.frontier;
        }
        Ok(())
    }
}

/// The redo and undo values of column `j` the contents query called LogMiner for ([`Ask::Calls`]).
fn called(row: &Row, j: usize) -> Result<(Cell, Cell)> {
    let text = |i: usize| row.get::<Option<String>>(i).ora();
    let present: u8 = text(presence_slot(j))?
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let side = |bit: u8, side: Side| -> Result<Cell> {
        (present & bit != 0)
            .then(|| text(value_slot(j, side)))
            .transpose()
    };
    Ok((side(2, Side::Redo)?, side(1, Side::Undo)?))
}

/// The whole SQL text of one change.
struct SqlText {
    sql: String,
    ask: Ask,
    /// The row that ends the text, where it is not the one that starts it.
    last: Option<Row>,
}

/// The two images of one row change.
struct Images {
    before: Vec<RivetValue>,
    after: Vec<RivetValue>,
    /// Which columns of an update are equal in both.
    same: Vec<bool>,
    /// The refusal of a value an update replaced, raised only where the old image is written.
    unread: Option<String>,
}

/// The images of one row change of `t`.
fn row_values(t: &Captured, op: ChangeOp, row: &Row, printed: Option<&SqlText>) -> Result<Images> {
    let Some(SqlText { sql, ask, last }) = printed else {
        return images_of(t, op, |j| {
            let (redo, undo) = called(row, j)?;
            Ok((redo.map(Ok), undo.map(Ok)))
        });
    };
    let mut read = images(sql, &t.names).ok_or_else(|| UnreadText {
        owner: t.owner.clone(),
        table: t.table.clone(),
    })?;
    let last = last.as_ref().unwrap_or(row);
    let redo = Stored::of(t, last, Side::Redo, *ask)?;
    let undo = Stored::of(t, last, Side::Undo, *ask)?;
    images_of(t, op, |j| {
        Ok((
            redo.whole(j, read.take(j, Side::Redo)),
            undo.whole(j, read.take(j, Side::Undo)),
        ))
    })
}

/// The images of a change of `t` whose column `j` holds `cells(j)`, its redo and its undo.
fn images_of(
    t: &Captured,
    op: ChangeOp,
    mut cells: impl FnMut(usize) -> Result<(Option<Printed>, Option<Printed>)>,
) -> Result<Images> {
    let (owner, table) = (&t.owner, &t.table);
    let mut before = Vec::with_capacity(t.columns.len());
    let mut after = Vec::with_capacity(t.columns.len());
    let mut same = Vec::with_capacity(t.columns.len());
    let mut unread = None;
    for (j, (name, kind)) in t.columns.iter().enumerate() {
        let (redo, undo) = cells(j)?;
        let (b, a) = image_sides(op, (redo.is_some(), undo.is_some())).ok_or_else(|| {
            crate::source::cdc::checkpoint_identity::undecodable(format!(
                "oracle cdc: a {op:?} of `{owner}.{table}` carries no value for {name} — its \
                 redo was written without ALL COLUMNS supplemental logging (enabled later, \
                 or dropped since). Writing NULL would be a silent wrong value. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ))
        })?;
        let text = |side: Side| match side {
            Side::Redo => redo.as_ref(),
            Side::Undo => undo.as_ref(),
        };
        let value = |side: Side| match text(side) {
            Some(Err(why)) => Err(no_utf8_form(*why, (owner, table, name))),
            Some(Ok(Some(printed))) => mined_cell(Some(printed), *kind, (owner, table, name)),
            Some(Ok(None)) | None => mined_cell(None, *kind, (owner, table, name)),
        };
        if let (Some(old), Some(new)) = (b, a) {
            same.push(text(old) == text(new));
        }
        if let Some(side) = b {
            before.push(match text(side) {
                Some(Err(why)) if op == ChangeOp::Update => {
                    unread.get_or_insert(no_utf8_form(*why, (owner, table, name)).to_string());
                    RivetValue::Null
                }
                _ => value(side)?,
            });
        }
        if let Some(side) = a {
            after.push(value(side)?);
        }
    }
    Ok(Images {
        before,
        after,
        same,
        unread,
    })
}

/// Rows of the contents query a request brings.
const MINED_ROWS: u32 = 1_000;

/// Start LogMiner over `[from.low_water, frontier]` and open the contents query.
fn start_mining(
    conn: &Connection,
    identity: &OraIdentity,
    tables: &[Captured],
    (from, frontier): (Scns, Scns),
    ask: Ask,
) -> Result<(Cursor, Vec<LogFile>)> {
    let reusable = register_logs(conn, identity, from, frontier)?;
    let cursor = conn
        .statement(&contents_sql(
            tables,
            &identity.con_name,
            from.commit_scn,
            ask,
        ))
        .ora()?
        .fetch_array_size(MINED_ROWS)
        .build()
        .ora()?
        .query(&[]);
    Ok((legible(cursor)?, reusable))
}

impl Drop for OracleChangeStream {
    fn drop(&mut self) {
        end_mining(&self.conn);
    }
}

impl ChangeStream for OracleChangeStream {
    fn waiting(&mut self) -> Option<&mut dyn crate::source::cdc::Waiting> {
        None
    }
    fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
        if self.group.rows.is_none()
            && let Some(why) = &self.truncated
        {
            return Some(Err(crate::source::cdc::checkpoint_identity::truncated(
                why.clone(),
            )));
        }
        while self.group.rows.is_none() && !self.window.exhausted {
            match self.fill() {
                Ok(true) => {}
                Ok(false) => self.window.exhausted = true,
                Err(e) if self.reads_marked(&e) => {
                    if let Err(e) = self.mine() {
                        return Some(Err(e));
                    }
                }
                Err(e) if e.is::<UnreadText>() => {
                    log::warn!(target: "rivet::source::oracle::cdc", "{e:#}");
                    self.miner.ask = Ask::Calls;
                    if let Err(e) = self.mine() {
                        return Some(Err(e));
                    }
                }
                Err(e) => {
                    let remined = spend_remine(&mut self.miner.remines, e)
                        .map(std::thread::sleep)
                        .and_then(|()| self.mine());
                    if let Err(e) = remined {
                        return Some(Err(e));
                    }
                }
            }
        }
        let next = self.group.rows.as_mut().map(SortedRows::next_change);
        self.group.rows.take_if(|group| group.is_empty());
        match next.transpose().map(Option::flatten) {
            Err(e) => Some(Err(e)),
            Ok(Some(mut ev)) => {
                ev.committed = seeded!("committed-every-event", true, ev.committed);
                self.owed.note(&ev);
                Some(Ok(ev))
            }
            Ok(None) => self.save_frontier().err().map(Err),
        }
    }

    fn ack(&mut self, position: &Position) -> Result<()> {
        self.owed.ack(position);
        self.save_frontier()
    }

    fn checkpoint_of(&self, position: &Position) -> Position {
        with_identity(position, &self.anchor.identity)
    }

    fn engine(&self) -> SourceType {
        SourceType::Oracle
    }

    fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
        None
    }

    fn readable_columns(&self, configured: &str) -> Option<ReadableColumns> {
        self.grants.as_ref()?.get(configured).cloned()
    }

    fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
        Ok(crate::source::cdc::RowImage::Whole)
    }

    fn retention_warnings(&mut self) -> Vec<String> {
        vec![]
    }

    fn opened_keys(&self) -> &OpenedKeys {
        &self.keys
    }

    fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
        None
    }

    fn drained_frontier(&self) -> Option<Position> {
        None
    }
}

#[cfg(test)]
mod test_support;

#[cfg(test)]
mod tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{
        CdcConfig, CdcOpts, ChangeEvent, ChangeOp, DrainMode, PeekBound, Position,
        create_change_stream,
    };
    use crate::source::oracle::OracleEngine;
    use crate::source::oracle::cdc::Owed;
    use crate::source::oracle::cdc::statement::Side;

    /// A text with no UTF-8 form that an update replaced stops only a consumer of the old image; one that is delivered stops the change.
    #[test]
    fn a_replaced_text_with_no_utf8_form_is_refused_only_with_the_old_image() {
        use crate::source::oracle::cdc::redo_text::images;
        let t = crate::source::oracle::cdc::test_support::captured("O", "T", &["ID", "N"]);
        let of = |op, sql: &str| {
            let mut read = images(sql, &t.names).expect(sql);
            crate::source::oracle::cdc::images_of(&t, op, |j| {
                Ok((read.take(j, Side::Redo), read.take(j, Side::Undo)))
            })
        };
        let bytes = |text: &str| RivetValue::Bytes(text.as_bytes().to_vec());
        let corrected = of(
            ChangeOp::Update,
            r#"update "O"."T" set "N" = 'x' where "ID" = '1' and "N" = UNISTR('\D83D');"#,
        )
        .expect("the new value reads");
        assert_eq!(corrected.after, [bytes("1"), bytes("x")]);
        assert_eq!(corrected.before, [bytes("1"), RivetValue::Null]);
        assert_eq!(corrected.same, [true, false]);
        assert!(corrected.unread.is_some_and(|why| why.contains(".N holds")));
        for (op, sql) in [
            (
                ChangeOp::Insert,
                r#"insert into "O"."T"("ID","N") values ('1',UNISTR('\D83D'));"#,
            ),
            (
                ChangeOp::Update,
                r#"update "O"."T" set "N" = UNISTR('\D83D') where "ID" = '1' and "N" = 'x';"#,
            ),
            (
                ChangeOp::Update,
                r#"update "O"."T" set "ID" = '2' where "ID" = '1' and "N" = UNISTR('\D83D');"#,
            ),
            (
                ChangeOp::Delete,
                r#"delete from "O"."T" where "ID" = '1' and "N" = UNISTR('\D83D');"#,
            ),
        ] {
            let refused = of(op, sql).err().expect(sql);
            crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5);
        }
    }

    /// Something is owed from the first event handed out until the last commit handed out is acknowledged.
    #[test]
    fn an_ack_of_the_last_commit_clears_what_is_owed() {
        let at = |scn: u64| Position::new(serde_json::json!({ "commit_scn": scn }));
        let event = |scn: u64, committed: bool| ChangeEvent {
            op: ChangeOp::Insert,
            schema: "O".into(),
            table: "T".into(),
            before: None,
            after: Some(Vec::new()),
            position: at(scn),
            committed,
            image_names: None,
            image_labels: None,
            image_types: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
        };
        let mut owed = Owed::default();
        owed.note(&event(1, false));
        assert_eq!((owed.yielded, &owed.outstanding), (true, &None));
        owed.note(&event(1, true));
        owed.note(&event(2, true));
        owed.ack(&at(1));
        assert_eq!((owed.yielded, &owed.outstanding), (true, &Some(at(2))));
        owed.ack(&at(2));
        assert_eq!((owed.yielded, &owed.outstanding), (false, &None));
    }

    #[test]
    fn the_oracle_stream_refuses_only_the_continuous_drain() {
        let d = tempfile::tempdir().unwrap();
        let ckpt = d.path().join("ck.json");
        std::fs::write(&ckpt, b"{not valid json").unwrap();
        let open = |drain| {
            let cfg = CdcConfig {
                config_dir: std::path::PathBuf::from("."),
                url: "oracle://u:p@127.0.0.1:1/FREEPDB1".into(),
                checkpoint: Some(ckpt.clone()),
                drain,
                tls: None,
                opts: CdcOpts::of(crate::config::SourceType::Oracle, Vec::new()),
            };
            match create_change_stream(
                &OracleEngine,
                &cfg,
                &crate::source::engine_interface::NothingKept,
                PeekBound::Unbounded,
            ) {
                Ok(_) => panic!("a corrupt checkpoint never opens a stream"),
                Err(e) => format!("{e:#}"),
            }
        };
        assert!(
            open(DrainMode::Continuous).contains("Oracle CDC is always a bounded drain"),
            "the continuous drain is refused before anything is read"
        );
        let bounded = open(DrainMode::BoundedAtOpen);
        assert!(
            bounded.contains("corrupt or truncated"),
            "the bounded drain goes on to read the checkpoint: {bounded}"
        );
    }
}

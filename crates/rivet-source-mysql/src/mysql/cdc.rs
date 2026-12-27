//! MySQL CDC adapter — binlog ROW stream → canonical [`cdc::ChangeEvent`].

use crate::error::codes;
use crate::mysql::errors::{MYSQL, My as _};
use anyhow::OrCode as _;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::Path;

use mysql::binlog::EventType;
use mysql::binlog::events::{
    EventData, QueryEvent, RowsEventData, StatusVarVal, StatusVarsIterator, TableMapEvent,
};
use mysql::binlog::value::BinlogValue;
use mysql::prelude::Queryable;
use mysql::{BinlogDumpFlags, BinlogRequest, BinlogStream, Conn};
use serde_json::{Value as Json, json};

use crate::config::TlsConfig;
use crate::error::Result;
use crate::mysql::column_charset::{
    Charset, ColumnCharsets, HeldNow, foreign_collations, held_now, into_utf8, read_by,
};
use crate::mysql::column_grants::NAMES_MATCH;
use crate::mysql::folded_name;
use crate::mysql::harmless_ddl;
use crate::mysql::proxy;
use crate::mysql::statement::{SqlMode, Tok, tokens};
use crate::mysql::table_map_labels;
use crate::source::cdc::checkpoint_identity::IdentityVerdict;
use crate::source::cdc::identity::CapturedTable;
use crate::source::cdc::tx_buffer::Committed;
use crate::source::cdc::value::{RivetValue, WireLabels};
use crate::source::cdc::{ChangeEvent, ChangeOp, ChangeStream, DrainMode, Position, Waiting};
use crate::source::column_grants as grants;

/// What a MySQL change stream asks of the server and the login, put before a start-up error rivet did not raise itself.
pub(crate) const MYSQL_CDC_HINT: &str = "if this is a permissions/setup error: MySQL CDC needs binlog_format=ROW plus a REPLICATION SLAVE + REPLICATION CLIENT grant (and SELECT on the table) — see the 'MySQL — the binlog grants' section of docs/reference/cdc.md";

/// How a MySQL transaction buffer is named to the operator.
pub(crate) const TX_TERMS: crate::source::cdc::tx_buffer::TxTerms =
    crate::source::cdc::tx_buffer::TxTerms {
        tag: "mysql",
        subject: "a single transaction",
        unit: "transaction",
        label: "mysql-tx",
        repeats: "",
        head: crate::source::cdc::PORTION,
    };

/// What a MySQL change stream does to a captured cell: the wire fixes, and a date in a text column printed as the batch prints it.
pub(crate) const CELL_RULES: crate::source::cdc::value::CellRules =
    crate::source::cdc::value::CellRules {
        fix: crate::mysql::cell_fix::column_fix,
        reprints: is_date_type,
        text: batch_text,
        text_is_utf8: true,
    };

/// Whether the native type is a DATE or a DATETIME, which a text column takes without a cell fix.
fn is_date_type(native: &str) -> bool {
    let n = native.to_ascii_lowercase();
    n == "date" || n.starts_with("datetime")
}

/// A date or datetime as the batch export's text of it, every other cell untouched.
fn batch_text(v: crate::source::cdc::value::RivetValue) -> crate::source::cdc::value::RivetValue {
    use chrono::{Datelike, Timelike};
    match v {
        RivetValue::DateTime(d) => {
            seeded!(
                "cdc-timestamp-text-is-the-batch-text",
                RivetValue::DateTime(d),
                RivetValue::Bytes(
                    crate::types::mysql_datetime_text(
                        (d.year(), d.month(), d.day()),
                        (d.hour(), d.minute(), d.second()),
                        d.nanosecond() / 1_000,
                    )
                    .into_bytes()
                )
            )
        }
        v @ (RivetValue::Null
        | RivetValue::Bool(_)
        | RivetValue::Int(_)
        | RivetValue::UInt(_)
        | RivetValue::Float(_)
        | RivetValue::TimeMicros(_)
        | RivetValue::TimeNanos(_)
        | RivetValue::Bytes(_)
        | RivetValue::Array(_)) => v,
    }
}

/// One table map and what its optional metadata says of the columns, parsed once.
type CachedTableMap = (
    std::sync::Arc<TableMapEvent<'static>>,
    Option<std::sync::Arc<[String]>>,
    Option<std::sync::Arc<[WireLabels]>>,
    Option<std::sync::Arc<[String]>>,
);

/// What `tme` says of its columns, read once.
fn cached_table_map(
    tme: TableMapEvent<'static>,
    charsets: &HashMap<u16, std::sync::Arc<Charset>>,
    utc: bool,
) -> CachedTableMap {
    let names = table_map_labels::column_names(&tme);
    let labels = names
        .as_deref()
        .and_then(|n| table_map_labels::of(&tme, n, charsets));
    let types = names
        .as_deref()
        .map(|n| table_map_labels::types(&tme, n.len(), utc));
    (std::sync::Arc::new(tme), names, labels, types)
}

/// The column names of a row image and, when the table map tells them, the column types.
type NamesAndTypes = (std::sync::Arc<[String]>, Option<std::sync::Arc<[String]>>);

/// The `names` and the `types` at the positions `keep`; all of them when there is no projection.
fn kept_of(
    names: std::sync::Arc<[String]>,
    types: Option<std::sync::Arc<[String]>>,
    keep: Option<&[usize]>,
) -> Result<NamesAndTypes> {
    let Some(keep) = keep else {
        return Ok((names, types));
    };
    let types = types.map(|t| project_names(&t, keep)).transpose()?;
    Ok((project_names(&names, keep)?, types))
}

/// The checkpoint key holding the start time of a file named with no commit in it, which tells it from a later file of the same name.
const FILE_STARTED: &str = "file_started";

/// The offset of a binlog's first event, after its magic number.
const BINLOG_START: u64 = 4;

/// How often the server says that an idle dump is alive, which wakes a reader to count its silence.
const HEARTBEAT_NANOS: u64 = 5_000_000_000;

/// Moves the checkpoint of a source with no committed row changes off a binlog the server may purge.
#[derive(Default)]
struct QuietEnd {
    /// The bounded drain read everything up to the open-time ceiling.
    drained: bool,
    /// The file of the last position resumed from or handed out.
    held_file: String,
    /// When the server started the bound's file, read from the file's first event.
    bound_started: Option<u32>,
    /// The start time the checkpoint recorded for the file it resumes in.
    expected_started: Option<u32>,
}

impl QuietEnd {
    /// Take the start time of `file`, refusing a checkpoint whose file started at another time.
    fn note_started(
        &mut self,
        file: &str,
        started: u32,
        bound: Option<&(String, u64)>,
    ) -> Result<()> {
        if let Some(recorded) = self.expected_started.take()
            && seeded!(
                "mysql-cdc-quiet-checkpoint-in-a-renumbered-binlog",
                false,
                recorded != started
            )
        {
            CheckpointIdentity::FileReplaced {
                file: file.to_string(),
                recorded,
                found: started,
            }
            .verdict()
            .enforce()?;
        }
        if bound.is_none_or(|(f, _)| f == file) {
            self.bound_started = Some(started);
        }
        Ok(())
    }

    /// A transaction committed in `file`; one that hands out nothing leaves the held position where it was.
    fn hold(&mut self, file: &str, no_head: bool, no_tail: bool) {
        if !(no_head && no_tail) {
            self.held_file = file.to_string();
        }
    }

    /// The open-time end of the log, once a drain read up to it and the held position is in an older file.
    fn frontier(
        &self,
        bound: Option<&(String, u64)>,
        identity: &(String, String),
    ) -> Option<Position> {
        let (file, pos) = bound.filter(|_| self.drained)?;
        let started = self.bound_started?;
        let moved_on = seeded!(
            "quiet-source-leaves-the-checkpoint-behind",
            false,
            commit_past_bound(file, 0, Some(&(self.held_file.clone(), 0)))
        );
        moved_on.then(|| {
            Position::new(json!({
                "file": file,
                "pos": pos,
                "server_uuid": identity.0,
                "gtid_executed": identity.1,
                "commit": null,
                FILE_STARTED: started,
            }))
        })
    }
}

/// How long the server keeps the binlog dump open while rivet is busy flushing a roll to the store (the server default is 60 s).
const DUMP_WRITE_TIMEOUT_SECS: u32 = 3600;

#[cfg(feature = "seeded")]
static GRANTS_SESSION: std::sync::Mutex<Option<Conn>> = std::sync::Mutex::new(None);

pub(crate) struct MysqlChangeStream {
    stream: BinlogStream,
    place: LogPlace,
    scope: Scope,
    maps: TableMaps,
    grants: GrantWatch,
    tx: OpenTx,
    /// The committed changes still being handed out.
    committed: Committed,
    /// A failure while SEALING a spill, raised on the next `next()`.
    spill_error: Option<anyhow::Error>,
    /// `binlog_row_image`'s verdict, read at open on the connection that dumps.
    row_image: crate::source::cdc::RowImage,
    dial: Dial,
}

/// The source a question past the open is asked on: a re-read of the readable columns, the characters of a column's character set.
struct Dial(String, Option<TlsConfig>);

impl Dial {
    /// The source at `url`.
    fn of(url: &str, tls: Option<&TlsConfig>) -> Self {
        Self(url.into(), tls.cloned())
    }

    /// A new connection to the source.
    fn connect(&self) -> Result<Conn> {
        connect_conn(&self.0, self.1.as_ref())
    }

    /// The connection the questions about the table maps share, opened at the first and again once the server has closed it.
    fn question<'c>(&self, conn: &'c mut Option<mysql::Conn>) -> Result<&'c mut mysql::Conn> {
        if conn.as_mut().is_some_and(|open| open.ping().is_err()) {
            *conn = None;
        }
        match conn {
            Some(open) => Ok(open),
            None => Ok(conn.insert(self.connect()?)),
        }
    }
}

/// Where the stream reads in the binary log, and where it stops.
struct LogPlace {
    file: String,
    /// Open-time `(binlog_file, pos)` ceiling for a bounded run.
    bound: Option<(String, u64)>,
    /// Bound tripped — the stream ended at the open-time ceiling.
    past_bound: bool,
    /// The wait of a dump that stays up; `None` for a bounded one and one that has ended.
    follow: Option<Follow>,
    /// What moves the checkpoint off a binlog the drain read to its end.
    quiet: QuietEnd,
    /// The server's `(server_uuid, gtid_executed)` at open, written into EVERY position this stream persists.
    identity: (String, String),
}

/// How a dump that stays up waits for more log.
struct Follow {
    /// Where the log ended when the dump opened.
    opened_at: (String, u64),
    /// The dump has read the log up to there.
    caught_up: bool,
    /// The dump read an event since it last paused, and stands outside a transaction.
    woke: bool,
}

impl LogPlace {
    /// Note that a dump that stays up read an event that ends at `log_pos`.
    fn note_read(&mut self, log_pos: u64) {
        if let Some(follow) = self.follow.as_mut().filter(|f| !f.caught_up) {
            let (file, pos) = &follow.opened_at;
            follow.caught_up = !commit_past_bound(file, *pos, Some(&(self.file.clone(), log_pos)));
        }
    }

    /// Let a dump that stays up pause, once it handed out what it holds, unless a transaction is open.
    fn wake(&mut self, in_transaction: bool) {
        if let Some(follow) = &mut self.follow {
            follow.woke = !in_transaction;
        }
    }

    /// Whether the dump pauses here, once for each event read outside a transaction.
    fn pauses(&mut self) -> bool {
        self.follow
            .as_mut()
            .is_some_and(|follow| std::mem::take(&mut follow.woke))
    }

    /// A checkpoint position at `log_pos` in the current file, carrying the server identity.
    fn position_at(&self, log_pos: u64) -> Position {
        Position::new(json!({
            "file": self.file,
            "pos": log_pos,
            "server_uuid": self.identity.0,
            "gtid_executed": self.identity.1,
        }))
    }

    /// The commit position at `log_pos`, carrying the identity and the fingerprint of the commit event that ends there.
    fn commit_position_at(&self, log_pos: u64, commit: Json) -> Position {
        Position::new(json!({
            "file": self.file,
            "pos": log_pos,
            "server_uuid": self.identity.0,
            "gtid_executed": self.identity.1,
            "commit": commit,
        }))
    }

    /// Whether a commit at `log_pos` lies past the open-time ceiling, which ends the drain.
    fn ends_before(&mut self, log_pos: u64) -> bool {
        let past = commit_past_bound(&self.file, log_pos, self.bound.as_ref());
        if past {
            self.past_bound = true;
            self.quiet.drained = true;
        }
        past
    }
}

/// What the run captures, and what the names in its config mean on this server.
struct Scope {
    /// The `table:` values this run captures — the set an UNDECODABLE rows event is checked against before it is allowed to fail the run.
    tables: Vec<String>,
    /// The connection's own database — what a BARE configured name means.
    own_db: String,
    /// The database each bare configured name means ([`MysqlChangeStream::bare_name_database`]), read at open.
    bare_db: HashMap<String, String>,
    /// The databases the captured tables live in: what a statement dropping a database is compared with.
    databases: Vec<String>,
    /// Whether the server folds identifier case (`lower_case_table_names` other than 0).
    fold_names: bool,
}

impl Scope {
    /// The scope of `tables` on the server of `conn`.
    fn read(conn: &mut Conn, tables: Vec<String>) -> Result<Self> {
        let own_db = MysqlChangeStream::own_db_on(conn)?;
        let bare_db = MysqlChangeStream::bare_name_databases(conn, &own_db, &tables)?;
        let fold_names = MysqlChangeStream::folds_names_on(conn)?;
        let databases = captured_databases(&tables, &bare_db, &own_db);
        Ok(Self {
            tables,
            own_db,
            bare_db,
            databases,
            fold_names,
        })
    }

    /// Whether a rows event that cannot be read, of the table `named`, touches a captured one.
    fn owns(&self, named: Option<(&str, &str)>) -> bool {
        undecodable_event_is_ours(named, &self.tables)
    }

    /// Whether the rows of `schema`.`table` are read; refused when a bare name no catalog resolved may mean them.
    fn reads(&self, schema: &str, table: &str) -> Result<bool> {
        for cfg in &self.tables {
            if !bare_name_matches(cfg, schema, table) {
                continue;
            }
            match bare_event_route(self.bare_db.get(cfg).map(String::as_str), schema) {
                BareRoute::Captured => {}
                BareRoute::Elsewhere => return Ok(false),
                BareRoute::Unresolved => {
                    if let Some(why) =
                        MysqlChangeStream::bare_name_spans_databases(cfg, &self.own_db, schema)
                    {
                        crate::rivet_bail!(
                            crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                            "{why}"
                        );
                    }
                }
            }
        }
        Ok(true)
    }
}

/// The table maps of the dump and the character sets their text reads by.
struct TableMaps {
    /// TABLE_MAP cache: the event (Arc — rows-event decode borrows it) plus the column names parsed from its optional metadata ONCE.
    by_id: HashMap<u64, CachedTableMap>,
    /// The character sets read so far, by collation.
    charsets: HashMap<u16, std::sync::Arc<Charset>>,
    /// The captured tables with a column whose text is not UTF-8, by the id of the table map.
    foreign_text: HashMap<u64, ColumnCharsets>,
    /// What the text and binary columns of a captured table are now, by the id of the table map.
    held_now: HashMap<u64, HashMap<String, HeldNow>>,
    /// The server's time zone is UTC.
    utc: bool,
    /// The connection the questions about the table maps are asked on, kept for the run.
    asked_on: Option<mysql::Conn>,
}

impl TableMaps {
    /// No table map yet, on a server whose time zone is UTC when `utc`.
    fn new(utc: bool) -> Self {
        Self {
            by_id: HashMap::new(),
            charsets: HashMap::new(),
            foreign_text: HashMap::new(),
            held_now: HashMap::new(),
            utc,
            asked_on: None,
        }
    }

    /// Keeps `tme` for the rows that follow under its id, with the character sets they read by.
    fn keep(
        &mut self,
        tme: TableMapEvent<'static>,
        configured: &[String],
        dial: &Dial,
    ) -> Result<()> {
        self.note_foreign_text(&tme, configured, dial)?;
        let map = (
            tme.table_id(),
            cached_table_map(tme, &self.charsets, self.utc),
        );
        self.by_id.extend([map]);
        Ok(())
    }

    /// Keeps the character sets `tme`'s text and labels read by, when the table is captured.
    fn note_foreign_text(
        &mut self,
        tme: &TableMapEvent<'_>,
        configured: &[String],
        dial: &Dial,
    ) -> Result<()> {
        let id = tme.table_id();
        self.foreign_text.remove(&id);
        let (schema, table) = (tme.database_name(), tme.table_name());
        if !undecodable_event_is_ours(Some((&schema, &table)), configured) {
            return Ok(());
        }
        let names = table_map_labels::column_names(tme).unwrap_or_default();
        if seeded!("mysql-cdc-question-connection-per-table", true, false) {
            self.asked_on = None;
        }
        if !seeded!("mysql-cdc-foreign-label-from-the-catalog", true, false) {
            for collation in table_map_labels::foreign_label_collations(tme, &names) {
                self.charset(dial, collation)?;
            }
        }
        let foreign = foreign_collations(tme);
        let Some((last, _)) = foreign.last() else {
            return Ok(());
        };
        if seeded!("mysql-cdc-column-charset-unread", true, false) {
            return Ok(());
        }
        if let Entry::Vacant(unread) = self.held_now.entry(id) {
            unread.insert(held_now(
                dial.question(&mut self.asked_on)?,
                &schema,
                &table,
            )?);
        }
        let mut columns = vec![None; last + 1];
        for (at, written) in foreign {
            let held = self.held_now.get(&id);
            let now = names.get(at).and_then(|n| held?.get(n)).copied();
            if let Some(collation) = read_by(written, now) {
                let charset = self.charset(dial, collation)?;
                *columns.get_mut(at).ok_or_else(|| {
                    crate::error::coded(
                        crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                        format!(
                            "column {at} of `{schema}`.`{table}` stands after the last text column"
                        ),
                    )
                })? = Some(charset);
            }
        }
        if columns.iter().any(Option::is_some) {
            self.foreign_text.insert(id, columns.into());
        }
        Ok(())
    }

    /// The character set of `collation`, read from the server when it is met for the first time.
    fn charset(&mut self, dial: &Dial, collation: u16) -> Result<std::sync::Arc<Charset>> {
        if let Some(known) = self.charsets.get(&collation) {
            return Ok(known.clone());
        }
        let read = std::sync::Arc::new(Charset::read(
            dial.question(&mut self.asked_on)?,
            collation,
        )?);
        self.charsets.insert(collation, read.clone());
        Ok(read)
    }
}

/// The columns the run may read, and the statements that may have changed them.
#[derive(Default)]
struct GrantWatch {
    /// `columns_from: grants`: each configured table's readable columns; `None` = every column.
    readable: Option<HashMap<String, crate::source::cdc::ReadableColumns>>,
    /// `(file, position)` of the first privilege statement not yet answered by a re-read.
    pending: Option<(String, u64)>,
    /// Whether the binlog is between a `BEGIN` and the commit that closes it: no privilege statement can sit inside.
    in_transaction: bool,
}

impl GrantWatch {
    /// The positions of `names` the run may deliver of `schema`.`table`: `None` for every column, `Some(None)` for a table it does not capture; the columns it leaves out are said.
    fn kept(
        &mut self,
        configured: &[String],
        (schema, table): (&str, &str),
        names: &[String],
    ) -> Option<Option<Vec<usize>>> {
        let readable = self.readable.as_mut()?;
        let of = |cfg: &&String| {
            crate::source::cdc::sink::table_matches(
                crate::config::SourceType::Mysql,
                cfg,
                schema,
                table,
            )
        };
        let kept = configured
            .iter()
            .find(of)
            .and_then(|cfg| Some((cfg, readable.get_mut(cfg)?)))
            .map(|(cfg, r)| {
                say_left_out(r, cfg, names);
                grants::kept_positions(names, &r.columns, NAMES_MATCH)
            });
        Some(kept)
    }

    /// Track the transaction frame and mark a re-read for a statement that may change privileges.
    fn note_statement(&mut self, raw: &[u8], file: &str, log_pos: u64) {
        let (in_transaction, marks) = statement_frame(self.in_transaction, raw);
        self.in_transaction = in_transaction;
        if re_read_marked(
            self.readable.is_some(),
            seeded!("grant-change-not-seen-mid-run", false, marks),
        ) {
            self.pending
                .get_or_insert_with(|| (file.to_string(), log_pos));
        }
    }

    /// Re-read the grants for the privilege statements met since the last re-read.
    fn refuse_a_change(&mut self, configured: &[String], dial: &Dial) -> Result<()> {
        let Some((file, log_pos)) = self.pending.take() else {
            return Ok(());
        };
        let Some(before) = &self.readable else {
            return Ok(());
        };
        let mut conn = seeded!(
            "column-grants-reread-on-a-cached-session",
            match GRANTS_SESSION.lock().ok().and_then(|mut g| g.take()) {
                Some(cached) => cached,
                None => dial.connect()?,
            },
            dial.connect()?
        );
        let read = MysqlChangeStream::readable_on(&mut conn, configured, true)?;
        seeded!(
            "column-grants-reread-on-a-cached-session",
            {
                if let Ok(mut g) = GRANTS_SESSION.lock() {
                    *g = Some(conn);
                }
            },
            ()
        );
        let now = read.unwrap_or_default();
        let Some(table) = regranted(configured, before, &now) else {
            return Ok(());
        };
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
            "mysql cdc: {} at {}:{log_pos}; nothing past it was delivered. Re-run: the run then \
             reads the columns as they are now",
            grants_difference(
                table,
                before
                    .get(table)
                    .map(|c| c.columns.as_slice())
                    .unwrap_or(&[]),
                now.get(table).map(|c| c.columns.as_slice()).unwrap_or(&[]),
            ),
            file
        );
    }
}

/// The first `configured` table whose readable columns are not `now` what they were `before`.
fn regranted<'c>(
    configured: &'c [String],
    before: &HashMap<String, crate::source::cdc::ReadableColumns>,
    now: &HashMap<String, crate::source::cdc::ReadableColumns>,
) -> Option<&'c String> {
    configured
        .iter()
        .find(|t| before.get(*t).map(|c| &c.columns) != now.get(*t).map(|c| &c.columns))
}

/// The current transaction, held until its commit marker so it is released atomically with the commit position.
struct OpenTx {
    buffer: crate::source::cdc::tx_buffer::TxBuffer,
    /// The first captured table the open transaction changed.
    captured: Option<(String, String)>,
}

impl OpenTx {
    /// No open transaction; one past the memory caps goes to `spill_dir`.
    fn new(spill_dir: Option<std::path::PathBuf>) -> Self {
        Self {
            buffer: crate::source::cdc::tx_buffer::TxBuffer::new(&TX_TERMS, spill_dir),
            captured: None,
        }
    }
}

/// The most unread binary log a check reads through for a removed table.
const UNREAD_LOOK: u64 = 256 * 1024 * 1024;

/// The replica id a check reads the binary log under, apart from the one a running stream holds.
pub(super) fn look_id() -> u32 {
    look_id_of(std::process::id())
}

/// The replica id of a check that runs as process `pid`: 4,000,000,000 with the low bits of `pid` set.
fn look_id_of(pid: u32) -> u32 {
    0xEE6B_2800 | (pid & 0x00FF_FFFF)
}

/// Where an event of `size` bytes that ends at `end` begins; an end inside the event is no position in the file.
fn start_of(end: u64, size: u64) -> Result<u64> {
    end.checked_sub(size).ok_or_else(|| {
        crate::source::cdc::checkpoint_identity::undecodable(format!(
            "mysql cdc: a commit of {size} bytes ends at byte {end} of the binary log"
        ))
    })
}

/// How many bytes the `logs` of a server hold after `pos` of `file`.
fn unread_bytes(logs: &[(String, u64)], file: &str, pos: u64) -> u64 {
    let after = logs.iter().skip_while(|(name, _)| name != file);
    let held = after.map(|(_, size)| size).sum::<u64>();
    held - pos.min(held)
}

/// When the file the checkpoint `pos` names was started, for a checkpoint that recorded it.
fn file_started(pos: &Position) -> Option<u32> {
    let started = pos.0.get(FILE_STARTED).and_then(Json::as_u64)?;
    u32::try_from(started).ok()
}

/// Whether a refusal of this `code` is about the position the stream reads from, not about one change after it.
fn tells_of_the_position(code: Option<&str>) -> bool {
    let of_the_position = [
        codes::SOURCE_CDC_TRUNCATED,
        codes::SOURCE_CDC_LOG_GAP,
        codes::SOURCE_CDC_FOREIGN_CHECKPOINT,
    ];
    of_the_position.iter().any(|c| code == Some(c.id))
}

impl MysqlChangeStream {
    /// `binlog_row_image` decides the image: `FULL` keeps a whole row, `MINIMAL` and `NOBLOB` do not; rivet's change stream refuses those.
    pub(crate) fn row_image_verdict(image: Option<&str>) -> crate::source::cdc::RowImage {
        use crate::source::cdc::RowImage;
        let Some(image) = image else {
            return RowImage::Whole;
        };
        if image.eq_ignore_ascii_case("FULL") {
            return RowImage::Whole;
        }
        RowImage::Partial {
            why: format!(
                "the server has binlog_row_image = {image}, which writes only the key and the \
                 CHANGED columns per row event. Measured against a real server at MINIMAL, an \
                 UPDATE arrives with NULL for every column it did not touch — including the KEY, \
                 which makes the event impossible to apply. Set `binlog_row_image = FULL` (the \
                 server default) and re-run"
            ),
        }
    }

    /// Read a resume position out of a checkpoint that has already PARSED.
    pub(crate) fn checkpoint_identity_verdict(
        ckpt_uuid: Option<&str>,
        ckpt_gtid: Option<&str>,
        server_uuid: &str,
        server_gtid_executed: Option<&str>,
        gtid_contained: Option<bool>,
    ) -> CheckpointIdentity {
        let Some(ckpt_uuid) = ckpt_uuid else {
            return CheckpointIdentity::Unverifiable;
        };
        if ckpt_uuid != server_uuid {
            return CheckpointIdentity::ForeignServer {
                checkpoint: ckpt_uuid.to_string(),
                server: server_uuid.to_string(),
            };
        }
        match (ckpt_gtid, gtid_contained) {
            (Some(g), Some(false)) if !g.is_empty() => CheckpointIdentity::GtidNotContained {
                checkpoint: g.to_string(),
                server: server_gtid_executed.unwrap_or_default().to_string(),
            },
            (Some(g), None) if !g.is_empty() => CheckpointIdentity::GtidUnanswered,
            _ => CheckpointIdentity::Ok,
        }
    }

    pub(crate) fn resume_from_checkpoint(
        pos: Option<&crate::source::cdc::Position>,
        path: &str,
    ) -> Result<Option<(String, u64)>> {
        let Some(pos) = pos else {
            return Ok(None);
        };
        let file = pos
            .0
            .get("file")
            .and_then(Json::as_str)
            .ok_or_else(|| {
                crate::source::cdc::checkpoint_identity::checkpoint_invalid(format!(
                    "checkpoint '{path}' parses as JSON but carries no 'file' — refusing to \
                         treat it as absent, which would re-anchor at the CURRENT binlog \
                         position and silently skip every change since it was written. Restore \
                         the file, or: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                ))
            })?
            .to_string();
        let p = pos.0.get("pos").and_then(Json::as_u64).ok_or_else(|| {
            crate::source::cdc::checkpoint_identity::checkpoint_invalid(format!(
                "checkpoint '{path}' parses as JSON but carries no 'pos'. Restore the file, \
                     or: {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ))
        })?;
        Ok(Some((file, p)))
    }

    /// A BARE configured name has matched an event from a schema that is NOT the connection's own database.
    pub(crate) fn bare_name_spans_databases(
        configured: &str,
        own_db: &str,
        saw: &str,
    ) -> Option<String> {
        if configured.contains('.') || saw == own_db {
            return None;
        }
        Some(format!(
            "mysql cdc: `{configured}` is unqualified, so it means the connection's own \
             database (`{own_db}`) — but an event for that name arrived from `{saw}`. The \
             binlog dump is server-wide and routing matches a bare name in any schema, so \
             `{saw}.{configured}`'s rows would land in this export under THIS table's \
             name. No catalog check can warn about \
             this: information_schema is filtered by privilege, so a database this \
             connection cannot see still reaches the binlog. Qualify it \
             (`{saw}.{configured}`) if that is the one you meant."
        ))
    }

    /// The database a BARE configured name means, from the catalog's relations of that name.
    pub(crate) fn bare_name_database(
        own_db: &str,
        matches: &[crate::source::cdc::identity::CatalogMatch],
    ) -> Option<String> {
        if !own_db.is_empty()
            && matches.iter().any(|m| m.schema == own_db)
            && seeded!("mysql-cdc-bare-name-refused-beside-a-twin", false, true)
        {
            return Some(own_db.to_string());
        }
        let mut base: Vec<&str> = matches
            .iter()
            .filter(|m| m.capturable)
            .map(|m| m.schema.as_str())
            .collect();
        base.sort_unstable();
        base.dedup();
        match base.as_slice() {
            [one] => Some((*one).to_string()),
            _ => None,
        }
    }

    /// Every relation outside the system databases the catalog names `table`, views included.
    fn catalog_matches_of(
        conn: &mut mysql::Conn,
        table: &str,
    ) -> Result<Vec<crate::source::cdc::identity::CatalogMatch>> {
        use mysql::prelude::Queryable as _;
        conn.exec_map(
            "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE \
             FROM information_schema.TABLES \
             WHERE TABLE_NAME = ? \
               AND TABLE_SCHEMA NOT IN \
                   ('mysql','information_schema','performance_schema','sys')",
            (table,),
            |(schema, table, kind): (String, String, String)| {
                let capturable = kind == "BASE TABLE";
                crate::source::cdc::identity::CatalogMatch {
                    schema,
                    table,
                    kind,
                    capturable,
                }
            },
        )
        .map_err(unanswered)
    }

    /// The database each BARE configured name means on this connection, by [`Self::bare_name_database`].
    fn bare_name_databases(
        conn: &mut mysql::Conn,
        own_db: &str,
        configured: &[String],
    ) -> Result<HashMap<String, String>> {
        let mut databases = HashMap::new();
        for c in configured.iter().filter(|c| !c.contains('.')) {
            let matches = Self::catalog_matches_of(conn, c)?;
            if let Some(db) = Self::bare_name_database(own_db, &matches) {
                databases.insert(c.clone(), db);
            }
        }
        Ok(databases)
    }

    /// The relation each configured name reads for its baseline.
    pub(crate) fn baseline_reads(
        url: &str,
        tls: Option<&TlsConfig>,
        configured: &[String],
    ) -> Result<HashMap<String, String>> {
        let mut conn = connect_conn(url, tls)?;
        let own_db = Self::own_db_on(&mut conn)?;
        Ok(Self::bare_name_databases(&mut conn, &own_db, configured)?
            .into_iter()
            .map(|(cfg, db)| {
                let read = format!("{db}.{cfg}");
                (cfg, read)
            })
            .collect())
    }

    /// Refusal text unless `@@global.binlog_row_metadata` is FULL (`None`: the server has no such variable).
    pub(crate) fn row_metadata_refusal(metadata: Option<&str>) -> Option<String> {
        let setting = match metadata {
            Some(m) if m.eq_ignore_ascii_case("FULL") => return None,
            Some(m) => format!("the server has binlog_row_metadata = {m}"),
            None => "the server has no binlog_row_metadata variable (MySQL before 8.0.1)".into(),
        };
        Some(format!(
            "mysql cdc: {setting}, so binlog row events carry no column NAMES and values could \
             only be mapped by POSITION: after a column reorder or ALTER they land under the \
             wrong names (source `(1, b='BBB', a='AAA')` arrives as `b='AAA', a='BBB'`). rivet \
             refuses to capture that. Fix: `SET PERSIST binlog_row_metadata = FULL;` (needs \
             SYSTEM_VARIABLES_ADMIN or SUPER), or `binlog_row_metadata = FULL` under [mysqld] in \
             the server's config file and a restart. Events already written under MINIMAL stay \
             nameless after the switch and cannot be read safely, so if this export already has \
             a checkpoint, after the switch: {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        ))
    }

    /// The `binlog_row_metadata` read: a server that predates the variable (ER_UNKNOWN_SYSTEM_VARIABLE) reads as unset.
    fn row_metadata_or_legacy(
        read: std::result::Result<Option<String>, mysql::Error>,
    ) -> std::result::Result<Option<String>, mysql::Error> {
        match read {
            Err(mysql::Error::MySqlError(e)) if e.code == 1193 => Ok(None),
            other => other,
        }
    }

    /// Live half of [`Self::row_metadata_refusal`]: refuse at open unless the server writes column names.
    fn refuse_nameless_binlog(conn: &mut mysql::Conn) -> Result<()> {
        let m =
            Self::row_metadata_or_legacy(conn.query_first("SELECT @@global.binlog_row_metadata"))
                .my()?;
        if let Some(why) = Self::row_metadata_refusal(m.as_deref()) {
            crate::rivet_bail!(crate::error::codes::SOURCE_CDC_PREREQUISITE, "{why}");
        }
        Ok(())
    }

    /// The open's refusals (row metadata, compression, replica re-log, routing, row image), asked before any anchor or snapshot part is written.
    pub(crate) fn refuse_unmet_prerequisites(
        url: &str,
        tls: Option<&TlsConfig>,
        configured_tables: &[String],
        mode: DrainMode,
        columns_from_grants: bool,
    ) -> Result<()> {
        let mut conn = connect_conn(url, tls)?;
        Self::refuse_unmet_prerequisites_on(&mut conn, configured_tables, mode)?;
        crate::source::cdc::refuse_a_partial_image(
            crate::config::SourceType::Mysql,
            Self::row_image_on(&mut conn)?,
        )?;
        if columns_from_grants {
            return Ok(());
        }
        Self::refuse_absent_tables_on(&mut conn, configured_tables)
    }

    /// Every refusal of the open, asked on `conn` before the anchor is written or the dump starts.
    fn refuse_unmet_prerequisites_on(
        conn: &mut mysql::Conn,
        configured_tables: &[String],
        mode: DrainMode,
    ) -> Result<()> {
        Self::refuse_nameless_binlog(conn)?;
        refuse_compressed_binlog(conn)?;
        refuse_replica_without_relog(conn)?;
        Self::check_configured_tables_are_routable(conn, configured_tables)?;
        seeded!(
            "check-skips-the-right-to-read-the-log",
            Ok(()),
            Self::refuse_an_unreadable_log(conn, mode)
        )
    }

    /// Refuse a login that may not dump the binlog or, for a bounded drain, ask where it ends, by statements that need the same rights.
    fn refuse_an_unreadable_log(conn: &mut mysql::Conn, mode: DrainMode) -> Result<()> {
        use mysql::prelude::Queryable as _;
        if mode.is_bounded() {
            Self::current_coordinates(conn)?;
        }
        let asked = match conn.query_drop("SHOW REPLICAS") {
            Err(e) if server_error_code(&e) == Some(UNKNOWN_STATEMENT) => {
                conn.query_drop("SHOW SLAVE HOSTS")
            }
            asked => asked,
        };
        asked.map_err(log_refusal)
    }

    /// Refuse a stream with no position yet whose login may not ask for one.
    pub(crate) fn refuse_an_unknown_start(url: &str, tls: Option<&TlsConfig>) -> Result<()> {
        Self::current_coordinates(&mut connect_conn(url, tls)?).map(drop)
    }

    /// Refuse a table the schema probe could not read, by preparing the probe's own statement.
    fn refuse_absent_tables_on(conn: &mut mysql::Conn, configured_tables: &[String]) -> Result<()> {
        use mysql::prelude::Queryable as _;
        let own_db = Self::own_db_on(conn)?;
        let bare_db = Self::bare_name_databases(conn, &own_db, configured_tables)?;
        for table in configured_tables {
            crate::source::cdc::validate_table_ident(table)?;
            let read = bare_db
                .get(table)
                .map_or_else(|| table.clone(), |db| format!("{db}.{table}"));
            conn.prep(format!("SELECT * FROM {read}"))
                .map_err(|e| table_probe_refusal(table, server_error_code(&e), &e.to_string()))?;
        }
        Ok(())
    }

    /// The binlog row-image verdict, asked on a connection the caller holds.
    fn row_image_on(conn: &mut mysql::Conn) -> Result<crate::source::cdc::RowImage> {
        let image: Option<String> =
            answer_or_unknown(conn.query_first("SELECT @@global.binlog_row_image"))?;
        Ok(Self::row_image_verdict(image.as_deref()))
    }

    /// Live half: ask `information_schema` what each configured name IS, before the stream is read and long before any checkpoint advance.
    pub(crate) fn check_configured_tables_are_routable(
        conn: &mut mysql::Conn,
        configured: &[String],
    ) -> Result<()> {
        use mysql::prelude::Queryable as _;
        let own_db_for_resolution = Self::own_db_on(conn)?;
        for cfg in configured {
            let (schema, table) = match cfg.split_once('.') {
                Some((s, t)) => (Some(s.to_string()), t.to_string()),
                None => (None, cfg.clone()),
            };
            let matches: Vec<crate::source::cdc::identity::CatalogMatch> = match &schema {
                Some(sch) => conn
                    .exec_map(
                        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE \
                         FROM information_schema.TABLES \
                         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                        (sch, &table),
                        |(schema, table, kind): (String, String, String)| {
                            let capturable = kind == "BASE TABLE";
                            crate::source::cdc::identity::CatalogMatch {
                                schema,
                                table,
                                kind,
                                capturable,
                            }
                        },
                    )
                    .map_err(unanswered)?,
                None => Self::catalog_matches_of(conn, &table)?,
            };
            let resolved = if matches.is_empty() {
                None
            } else {
                let chosen = match schema {
                    Some(_) => None,
                    None => Self::bare_name_database(&own_db_for_resolution, &matches),
                };
                if let Some(db) = &chosen
                    && let Some(twin) = configured.iter().find(|c| {
                        c.split_once('.')
                            .is_some_and(|(s, t)| t == table && s != db)
                    })
                {
                    crate::rivet_bail!(
                        crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                        "mysql cdc: `{cfg}` is unqualified, so it means `{db}.{cfg}`, while \
                         `{twin}` in the same stream names another database's table of that \
                         name. Qualify `{cfg}` (`{db}.{cfg}`) so each table is named once."
                    );
                }
                let for_resolution: Vec<_> = match &chosen {
                    Some(db) => matches
                        .iter()
                        .filter(|m| &m.schema == db)
                        .cloned()
                        .collect(),
                    None => matches.clone(),
                };
                let r: CapturedTable =
                    crate::source::cdc::identity::resolve_captured_table(cfg, &for_resolution)?;
                if let Some(note) = &r.note {
                    log::warn!(target: "rivet::source::mysql::cdc", "mysql cdc: {note}");
                }
                Some(r)
            };
            let row: Option<String> = match (&resolved, &schema) {
                (Some(r), _) => conn
                    .exec_first(
                        "SELECT TABLE_TYPE FROM information_schema.TABLES \
                         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                        (&r.schema, &r.table),
                    )
                    .map_err(unanswered)?,
                (None, Some(s)) => conn
                    .exec_first(
                        "SELECT TABLE_TYPE FROM information_schema.TABLES \
                         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                        (s, &table),
                    )
                    .map_err(unanswered)?,
                (None, None) => conn
                    .exec_first(
                        "SELECT TABLE_TYPE FROM information_schema.TABLES \
                         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
                        (&table,),
                    )
                    .map_err(unanswered)?,
            };
            if let MysqlRoutingVerdict::Never(why) = classify_mysql_routing(cfg, row.as_deref()) {
                crate::rivet_bail!(crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED, "{why}");
            }
        }
        Ok(())
    }

    pub(crate) fn open(
        url: &str,
        server_id: u32,
        file: String,
        pos: u64,
        mode: DrainMode,
        tls: Option<&TlsConfig>,
        configured_tables: Vec<String>,
    ) -> Result<Self> {
        let mut conn = connect_conn(url, tls)?;
        if seeded!("cdc-anchor-written-before-the-refusal", false, true) {
            Self::refuse_unmet_prerequisites_on(&mut conn, &configured_tables, mode)?;
        }
        let identity = Self::server_identity(&mut conn)?;
        Self::open_on(
            conn,
            Dial::of(url, tls),
            server_id,
            (file, pos),
            mode,
            identity,
            configured_tables,
        )
    }

    /// The readable columns of each configured table when the run takes them from grants.
    pub(crate) fn readable_on(
        conn: &mut mysql::Conn,
        configured: &[String],
        columns_from_grants: bool,
    ) -> Result<Option<HashMap<String, crate::source::cdc::ReadableColumns>>> {
        if !columns_from_grants {
            return Ok(None);
        }
        if configured.is_empty() {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                "mysql cdc: `columns_from: grants` needs the captured tables named"
            );
        }
        let own_db = Self::own_db_on(conn)?;
        let bare_db = Self::bare_name_databases(conn, &own_db, configured)?;
        crate::mysql::column_grants::readable_columns_of(conn, configured, &own_db, &bare_db)
            .map(Some)
    }

    /// The readable columns of `configured` as a batch read sees them: a bare name is the connection's own database.
    pub(crate) fn readable_for_batch(
        conn: &mut mysql::Conn,
        configured: &[String],
    ) -> Result<HashMap<String, crate::source::cdc::ReadableColumns>> {
        let own_db = Self::own_db_on(conn)?;
        let bare = seeded!(
            "column-grants-batch-bare-name-read-by-the-stream-rule",
            Self::bare_name_databases(conn, &own_db, configured)?,
            HashMap::new()
        );
        crate::mysql::column_grants::readable_columns_of(conn, configured, &own_db, &bare)
    }

    /// The grants of a `columns_from: grants` run, read once on one connection before the anchor.
    pub(crate) fn resolve_grants(
        url: &str,
        tls: Option<&TlsConfig>,
        configured: &[String],
        declared: &HashMap<String, Vec<String>>,
    ) -> Result<std::sync::Arc<HashMap<String, crate::source::cdc::ReadableColumns>>> {
        if configured.is_empty() {
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
                "mysql cdc: `columns_from: grants` needs the captured tables named"
            );
        }
        let mut conn = connect_conn(url, tls)?;
        let own_db = Self::own_db_on(&mut conn)?;
        let bare_db = Self::bare_name_databases(&mut conn, &own_db, configured)?;
        crate::mysql::column_grants::resolve_grants(
            &mut conn, configured, &own_db, &bare_db, declared,
        )
        .map(std::sync::Arc::new)
    }

    /// Refuse when the grants the stream opens under are not the ones this run resolved before its anchor.
    fn refuse_grants_moved_since_resolved(
        configured: &[String],
        resolved: &HashMap<String, crate::source::cdc::ReadableColumns>,
        now: &HashMap<String, crate::source::cdc::ReadableColumns>,
    ) -> Result<()> {
        for table in configured.iter().filter(|_| {
            seeded!(
                "column-grants-moved-between-reads-mixed-in-one-run",
                false,
                true
            )
        }) {
            let (before, after) = (resolved.get(table), now.get(table));
            if before.map(|c| &c.columns) == after.map(|c| &c.columns) {
                continue;
            }
            crate::rivet_bail!(
                crate::error::codes::SOURCE_CDC_GRANTS_CHANGED,
                "mysql cdc: {} between the start of this run and the stream's open; nothing was \
                 delivered by the stream. Re-run: the run then reads the columns as they are now",
                grants_difference(
                    table,
                    before.map(|c| c.columns.as_slice()).unwrap_or(&[]),
                    after.map(|c| c.columns.as_slice()).unwrap_or(&[]),
                )
            );
        }
        Ok(())
    }

    /// The readable columns of `tables` on a fresh connection: the snapshot legs' read, asked before the anchor.
    pub(crate) fn readable_columns_at(
        url: &str,
        tls: Option<&TlsConfig>,
        tables: &[String],
    ) -> Result<HashMap<String, crate::source::cdc::ReadableColumns>> {
        let mut conn = connect_conn(url, tls)?;
        Ok(Self::readable_on(&mut conn, tables, true)?.unwrap_or_default())
    }

    /// `SELECT DATABASE()`, empty for a db-less URL.
    pub(super) fn own_db_on(conn: &mut mysql::Conn) -> Result<String> {
        use mysql::prelude::Queryable as _;
        Ok(conn
            .query_first::<Option<String>, _>("SELECT DATABASE()")
            .map_err(unanswered)?
            .flatten()
            .unwrap_or_default())
    }

    /// Open the stream on `conn`: every question asked before the dump rides the connection that then dumps, so a bounded run costs the server ONE session.
    fn open_on(
        mut conn: mysql::Conn,
        dial: Dial,
        server_id: u32,
        (file, pos): (String, u64),
        mode: DrainMode,
        identity: (String, String),
        configured_tables: Vec<String>,
    ) -> Result<Self> {
        let end = Self::current_coordinates(&mut conn)?;
        let (bound, follow) = if mode.is_bounded() {
            (Some(end), None)
        } else {
            let follow = Follow {
                opened_at: end,
                caught_up: false,
                woke: false,
            };
            (None, Some(follow))
        };
        let row_image = Self::row_image_on(&mut conn)?;
        let scope = Scope::read(&mut conn, configured_tables)?;
        let utc = Self::keeps_utc(&mut conn)?;
        conn.query_drop(format!(
            "SET SESSION net_write_timeout = {DUMP_WRITE_TIMEOUT_SECS}, \
             @master_heartbeat_period = {HEARTBEAT_NANOS}, \
             @source_heartbeat_period = {HEARTBEAT_NANOS}"
        ))
        .map_err(|e| {
            crate::error::coded_driver(
                crate::error::codes::SOURCE_QUERY_FAILED,
                &MYSQL,
                "mysql cdc: raising net_write_timeout on the binlog connection",
                e,
            )
        })?;
        let mut req = BinlogRequest::new(server_id)
            .with_filename(file.clone().into_bytes())
            .with_pos(pos);
        if mode.is_bounded() {
            req = req.with_flags(BinlogDumpFlags::BINLOG_DUMP_NON_BLOCK);
        }
        let held_file = file.clone();
        let stream = conn
            .get_binlog_stream(req)
            .map_err(|e| binlog_read_error(e, &file))?;
        Ok(Self {
            stream,
            place: LogPlace {
                file,
                bound,
                past_bound: false,
                follow,
                quiet: QuietEnd {
                    held_file,
                    ..QuietEnd::default()
                },
                identity,
            },
            scope,
            maps: TableMaps::new(utc),
            grants: GrantWatch::default(),
            tx: OpenTx::new(None),
            committed: Committed::default(),
            spill_error: None,
            row_image,
            dial,
        })
    }

    /// Whether the server's time zone is UTC, so a TIMESTAMP turned into another type reads as rivet reads it.
    fn keeps_utc(conn: &mut mysql::Conn) -> Result<bool> {
        let zones: Option<(String, String)> = conn
            .query_first("SELECT @@global.time_zone, @@global.system_time_zone")
            .my()?;
        Ok(zones.is_some_and(|(zone, system)| {
            let of = if zone == "SYSTEM" { system } else { zone };
            ["UTC", "Etc/UTC", "+00:00"].contains(&of.as_str())
        }))
    }

    /// Whether the server folds identifier case: `lower_case_table_names` other than 0.
    pub(super) fn folds_names_on(conn: &mut mysql::Conn) -> Result<bool> {
        let said: Option<i64> = conn
            .query_first("SELECT @@global.lower_case_table_names")
            .map_err(|e| {
                crate::error::coded_driver(
                    crate::error::codes::SOURCE_QUERY_FAILED,
                    &MYSQL,
                    "mysql cdc: reading lower_case_table_names",
                    e,
                )
            })?;
        let said = said.ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::SOURCE_QUERY_FAILED,
                "mysql cdc: the server reported no lower_case_table_names".to_string(),
            )
        })?;
        Ok(folds_case(said))
    }

    /// The source's current `(binlog_file, position)` coordinate.
    fn server_identity(c: &mut mysql::Conn) -> Result<(String, String)> {
        crate::test_hook::maybe_fail_at("mysql_identity_query")?;
        let uuid: String = c.query_first("SELECT @@server_uuid").my()?.ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::SOURCE_CDC_PREREQUISITE,
                "mysql: server reported no @@server_uuid".to_string(),
            )
        })?;
        let gtid: String = c
            .query_first("SELECT @@gtid_executed")
            .my()?
            .unwrap_or_default();
        Ok((uuid, gtid))
    }

    /// Ask the SERVER whether the checkpoint's GTID set is still contained in what it has executed.
    fn gtid_is_contained(
        c: &mut mysql::Conn,
        subset: &str,
        superset: &str,
    ) -> Result<Option<bool>> {
        if subset.is_empty() {
            return Ok(None);
        }
        crate::test_hook::maybe_fail_at("mysql_gtid_subset_query")?;
        c.exec_first("SELECT GTID_SUBSET(?, ?)", (subset, superset))
            .my()
    }

    /// The binlog event the server holds at the recorded commit's start in `file`, or the server's 1220 refusal to read one there.
    fn event_at(
        c: &mut mysql::Conn,
        file: &str,
        commit: Option<&Json>,
    ) -> Result<std::result::Result<Option<BinlogEventAt>, String>> {
        let Some(at) = commit.and_then(|c| c.get("at")).and_then(Json::as_u64) else {
            return Ok(Ok(None));
        };
        let quoted = file.replace('\\', "\\\\").replace('\'', "''");
        match c.query_first::<(Vec<u8>, u64, Vec<u8>, u64, u64, Vec<u8>), _>(format!(
            "SHOW BINLOG EVENTS IN '{quoted}' FROM {at} LIMIT 1"
        )) {
            Ok(row) => Ok(Ok(row.map(|(_, pos, kind, _, end, info)| BinlogEventAt {
                pos,
                kind: String::from_utf8_lossy(&kind).into_owned(),
                end,
                info: String::from_utf8_lossy(&info).into_owned(),
            }))),
            Err(mysql::Error::MySqlError(e)) if e.code == 1220 => Ok(Err(e.message)),
            Err(e) => Err(
                anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e).context(format!(
                    "mysql cdc: reading the checkpoint's commit event at `{file}:{at}`"
                )),
            ),
        }
    }

    fn current_coordinates(c: &mut mysql::Conn) -> Result<(String, u64)> {
        let row: mysql::Row = match c.query_first("SHOW BINARY LOG STATUS") {
            Ok(Some(row)) => row,
            Ok(None) => return Err(binlog_disabled("binlog status empty")),
            Err(e) if server_error_code(&e) == Some(UNKNOWN_STATEMENT) => c
                .query_first("SHOW MASTER STATUS")
                .map_err(log_refusal)?
                .ok_or_else(|| binlog_disabled("SHOW MASTER STATUS empty"))?,
            Err(e) => return Err(log_refusal(e)),
        };
        Self::binlog_coordinates(&row)
    }

    /// The file and position of a binlog status row, refused when the row does not start with them.
    fn binlog_coordinates(row: &mysql::Row) -> Result<(String, u64)> {
        match (row.get_opt(0), row.get_opt(1)) {
            (Some(Ok(file)), Some(Ok(pos))) => Ok((file, pos)),
            _ => crate::rivet_bail!(
                codes::INTERNAL_SOURCE_INVARIANT,
                "mysql cdc: the binlog status row does not start with a file and a position"
            ),
        }
    }

    /// Refuse the checkpoint `pos` when another server or a renumbered log wrote it, else the identity of this server.
    fn refuse_a_foreign_position(
        conn: &mut mysql::Conn,
        pos: &Position,
        (file, p): (&str, u64),
    ) -> Result<(String, String)> {
        let ckpt_uuid = pos.0.get("server_uuid").and_then(Json::as_str);
        let ckpt_gtid = pos.0.get("gtid_executed").and_then(Json::as_str);
        let (server_uuid, server_gtid) = Self::server_identity(conn)?;
        let contained = ckpt_gtid
            .filter(|g| !g.is_empty())
            .map(|g| Self::gtid_is_contained(conn, g, &server_gtid))
            .transpose()?
            .flatten();
        let verdict = Self::checkpoint_identity_verdict(
            ckpt_uuid,
            ckpt_gtid,
            &server_uuid,
            Some(server_gtid.as_str()),
            contained,
        );
        verdict.verdict().enforce()?;
        let found = Self::event_at(conn, file, pos.0.get("commit"))?;
        commit_verdict(file, p, pos.0.get("commit"), found)
            .verdict()
            .enforce()?;
        Ok((server_uuid, server_gtid))
    }

    /// Refuse a checkpoint this server did not write, as the open of the stream does; writes nothing.
    pub(crate) fn refuse_a_lost_position(
        url: &str,
        tls: Option<&TlsConfig>,
        pos: &Position,
        ckpt: &Path,
    ) -> Result<()> {
        match Self::resume_from_checkpoint(Some(pos), &ckpt.display().to_string())? {
            Some((file, p)) => {
                Self::refuse_a_foreign_position(&mut connect_conn(url, tls)?, pos, (&file, p))
                    .map(drop)
            }
            None => Ok(()),
        }
    }

    /// Refuse a checkpoint after which the binary log tells that a captured table was dropped, replaced or emptied; reads the unread log up to now when it is at most [`UNREAD_LOOK`] bytes.
    pub(crate) fn refuse_a_removed_capture(
        url: &str,
        tls: Option<&TlsConfig>,
        ckpt: &Path,
        tables: &[String],
    ) -> Result<()> {
        let saved = Position::load(ckpt)?;
        let Some((file, pos)) =
            Self::resume_from_checkpoint(saved.as_ref(), &ckpt.display().to_string())?
        else {
            return Ok(());
        };
        let logs: Vec<mysql::Row> = connect_conn(url, tls)?.query("SHOW BINARY LOGS").my()?;
        let logs = logs.iter().filter_map(|r| Some((r.get(0)?, r.get(1)?)));
        let unread = unread_bytes(&logs.collect::<Vec<_>>(), &file, pos);
        if unread > UNREAD_LOOK {
            log::warn!(target: "rivet::source::mysql::cdc",
                "mysql cdc: {} MB of the binary log are not read yet, too much to look through here, \
                 so a captured table dropped since the last run may be unnoticed; the run refuses it",
                unread / (1024 * 1024)
            );
            return Ok(());
        }
        let mode = DrainMode::BoundedAtOpen;
        let mut stream = Self::open(url, look_id(), file, pos, mode, tls, tables.to_vec())?;
        stream.place.quiet.expected_started = saved.as_ref().and_then(file_started);
        for change in stream {
            match change {
                Ok(_) => {}
                Err(e) if tells_of_the_position(crate::error::error_code(&e)) => return Err(e),
                Err(_) => return Ok(()),
            }
        }
        Ok(())
    }

    /// Persist the source's CURRENT position to `ckpt`.
    pub(crate) fn pin_checkpoint_at_current(
        url: &str,
        ckpt: &Path,
        tls: Option<&TlsConfig>,
    ) -> Result<()> {
        let mut conn = connect_conn(url, tls)?;
        let (file, pos) = Self::current_coordinates(&mut conn)?;
        Self::write_anchor(ckpt, &file, pos, &Self::server_identity(&mut conn))
    }

    /// Persist `file:pos` with the server's identity, refusing to write an anchor it cannot verify later.
    fn write_anchor(
        ckpt: &Path,
        file: &str,
        pos: u64,
        identity: &Result<(String, String)>,
    ) -> Result<()> {
        let (uuid, gtid) = identity.as_ref().map_err(|e| {
            crate::error::recoded(
                e,
                crate::error::codes::SOURCE_QUERY_FAILED,
                format!(
                    "mysql cdc: could not record the server's identity for the new \
                 checkpoint ({e:#}) — refusing to write an UNVERIFIABLE anchor: a \
                 checkpoint without a server_uuid cannot be checked against a \
                 foreign server on resume"
                ),
            )
        })?;
        Position::new(serde_json::json!({
            "file": file, "pos": pos, "server_uuid": uuid, "gtid_executed": gtid, "commit": null
        }))
        .save(ckpt)
    }

    /// Open a stream from the source's *current* position (`SHOW MASTER STATUS`).
    #[cfg(test)]
    pub(crate) fn open_from_current(
        url: &str,
        server_id: u32,
        mode: DrainMode,
        tls: Option<&TlsConfig>,
        tables: &[&str],
    ) -> Result<Self> {
        let (file, pos) = Self::current_coordinates(&mut connect_conn(url, tls)?)?;
        let tables = tables.iter().map(|t| t.to_string()).collect();
        Self::open(url, server_id, file, pos, mode, tls, tables)
    }

    /// Resume from a persisted [`Position`] checkpoint, or start from the current position on the first run (no checkpoint yet).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_or_resume(
        url: &str,
        server_id: u32,
        ckpt: Option<&Path>,
        mode: DrainMode,
        tls: Option<&TlsConfig>,
        configured_tables: Vec<String>,
        resolved_grants: Option<
            std::sync::Arc<HashMap<String, crate::source::cdc::ReadableColumns>>,
        >,
        spill_dir: Option<std::path::PathBuf>,
    ) -> Result<Self> {
        let mut conn = connect_conn(url, tls)?;
        Self::refuse_unmet_prerequisites_on(&mut conn, &configured_tables, mode)?;
        let readable = Self::readable_on(&mut conn, &configured_tables, resolved_grants.is_some())?;
        if let (Some(read), Some(resolved)) = (&readable, &resolved_grants) {
            Self::refuse_grants_moved_since_resolved(&configured_tables, resolved, read)?;
        }
        let projecting = readable.is_some();
        let with_dir = |mut s: Self| {
            s.tx = OpenTx::new(spill_dir.clone());
            s.grants.readable = readable;
            s
        };
        if let Some(path) = ckpt
            && let Some(pos) = Position::load(path)?
            && let Some((file, p)) =
                Self::resume_from_checkpoint(Some(&pos), &path.display().to_string())?
        {
            let identity = Self::refuse_a_foreign_position(&mut conn, &pos, (&file, p))?;
            let mut stream = Self::open_on(
                conn,
                Dial::of(url, tls),
                server_id,
                (file, p),
                mode,
                identity,
                configured_tables,
            )
            .map(with_dir)?;
            stream.place.quiet.expected_started = file_started(&pos);
            return Ok(stream);
        }
        if !projecting && seeded!("cdc-anchor-written-before-the-refusal", false, true) {
            Self::refuse_absent_tables_on(&mut conn, &configured_tables)?;
        }
        let (file, pos) = Self::current_coordinates(&mut conn)?;
        let identity = Self::server_identity(&mut conn);
        if let Some(path) = ckpt {
            log::warn!(target: "rivet::source::mysql::cdc",
                "mysql cdc: no checkpoint at `{}` — anchoring at the CURRENT binlog \
                 position ({file}:{pos}), so anything written before now is NOT \
                 captured. On a first run that is expected. If this checkpoint existed \
                 before, it was deleted or the config moved: a RELATIVE \
                 `cdc.checkpoint:` is resolved against the CONFIG FILE's directory, so \
                 the path above is where rivet looked — and the changes since it was \
                 written are gone from this stream. {}",
                path.display(),
                crate::source::cdc::checkpoint_identity::RECOVER
            );
            Self::write_anchor(path, &file, pos, &identity)?;
        }
        if seeded!("cdc-anchor-written-before-the-refusal", true, false) {
            Self::refuse_unmet_prerequisites_on(&mut conn, &configured_tables, mode)?;
            if !projecting {
                Self::refuse_absent_tables_on(&mut conn, &configured_tables)?;
            }
        }
        Self::open_on(
            conn,
            Dial::of(url, tls),
            server_id,
            (file, pos),
            mode,
            identity?,
            configured_tables,
        )
        .map(with_dir)
    }

    /// Release the buffered transaction at `log_pos`, or end the stream when the commit sits past the open-time ceiling.
    fn close_transaction_at(&mut self, log_pos: u64, commit: Json) -> bool {
        self.grants.in_transaction = false;
        self.tx.captured = None;
        if self.place.ends_before(log_pos) {
            self.tx.buffer.clear();
            return false;
        }
        let commit = self.place.commit_position_at(log_pos, commit);
        let place = &mut self.place;
        match self
            .tx
            .buffer
            .close_transaction(&commit, &format_args!("{}:{log_pos}", place.file))
        {
            Ok((head, tail)) => {
                place
                    .quiet
                    .hold(&place.file, head.is_empty(), tail.is_none());
                let head = seeded!(
                    "committed-every-event",
                    head.into_iter()
                        .map(|mut e| {
                            e.committed = true;
                            e
                        })
                        .collect::<Vec<_>>(),
                    head
                );
                self.committed.hold(head, tail);
            }
            Err(e) => self.spill_error = Some(e),
        }
        true
    }

    /// Refuse when a privilege statement met in the log changed what the run may read.
    fn refuse_changed_grants(&mut self) -> Result<()> {
        self.grants.refuse_a_change(&self.scope.tables, &self.dial)
    }

    /// The next event of the dump, or `None` at the end of the log, noting when each file was started.
    fn next_event(&mut self) -> Result<Option<mysql::binlog::events::Event>> {
        let Some(ev) = self.stream.next() else {
            self.refuse_changed_grants()?;
            self.place.quiet.drained = true;
            self.place.follow = None;
            return Ok(None);
        };
        let ev = ev.map_err(|e| binlog_read_error(e, &self.place.file))?;
        self.place.note_read(u64::from(ev.header().log_pos()));
        let LogPlace {
            file, quiet, bound, ..
        } = &mut self.place;
        if let Ok(EventType::FORMAT_DESCRIPTION_EVENT) = ev.header().event_type() {
            quiet.note_started(file, ev.header().timestamp(), bound.as_ref())?;
        }
        Ok(Some(ev))
    }

    /// Refuse a statement that changes captured rows or tables without row events, and note the ones that may change privileges.
    fn refuse_a_statement(&mut self, qe: &QueryEvent<'_>, log_pos: u64) -> Result<()> {
        let file = &self.place.file;
        self.grants.note_statement(qe.query_raw(), file, log_pos);
        let text = QueryText {
            raw: qe.query_raw(),
            db: qe.schema_raw(),
            collation: client_collation(qe.status_vars_raw()),
        };
        let refusal = query_refusal(
            self.grants.readable.is_some(),
            self.scope.fold_names,
            &text,
            event_mode(qe),
            &self.scope.tables,
            &self.scope.databases,
        );
        refusal.map_or(Ok(()), |r| Err(r.into_error()))
    }

    /// Add the rows of `re` to the open transaction when its table is read; a captured table's event that cannot be read is refused.
    fn buffer_rows(&mut self, re: &RowsEventData<'_>, log_pos: u64) -> Result<()> {
        let map = self.maps.by_id.get(&re.table_id());
        let op = match rows_operation(re) {
            Ok(op) => op,
            Err(undecoded) => {
                let named = map.map(|(tme, ..)| (tme.database_name(), tme.table_name()));
                let named = named.as_ref().map(|(d, t)| (d.as_ref(), t.as_ref()));
                return match self.scope.owns(named) {
                    true => Err(undecodable_rows_event_refusal(undecoded)),
                    false => Ok(()),
                };
            }
        };
        let Some((tme, names, labels, types)) = map.cloned() else {
            return Ok(());
        };
        let (schema, table) = (
            tme.database_name().to_string(),
            tme.table_name().to_string(),
        );
        let named = (schema.as_str(), table.as_str());
        let Some(all_names) = names else {
            return match self.scope.owns(Some(named)) {
                true => Err(nameless_rows_refusal(
                    &schema,
                    &table,
                    &self.place.file,
                    log_pos,
                )),
                false => Ok(()),
            };
        };
        if !self.scope.reads(&schema, &table)? {
            return Ok(());
        }
        let kept = self.grants.kept(&self.scope.tables, named, &all_names);
        let captured = seeded!(
            "cdc-partial-image-projected",
            false,
            matches!(kept, Some(Some(_)))
        );
        let keep = kept.map(Option::unwrap_or_default);
        let (names, types) = kept_of(all_names.clone(), types, keep.as_deref())?;
        let project = |r| match &keep {
            Some(k) => grants::project_row(r, k),
            None => r,
        };
        let first = self.tx.captured.take();
        self.tx.captured = first_captured(first, &schema, &table, &self.scope.tables);
        let position = self.place.position_at(log_pos);
        let at = format_args!("{}:{log_pos}", self.place.file);
        for row in re.rows(&tme) {
            let (before, after) = row.or_code(&codes::SOURCE_CDC_UNDECODABLE)?;
            let mut images = [before.map(render_row), after.map(render_row)];
            if captured {
                refuse_partial_images(&images, all_names.len(), named)?;
            }
            if let Some(charsets) = self.maps.foreign_text.get(&re.table_id()) {
                images_into_utf8(&mut images, charsets, &all_names, named)?;
            }
            let [before, after] = images.map(|image| image.map(project));
            let ev = if grants::changes_only_hidden(captured, before.as_ref(), after.as_ref()) {
                if seeded!(
                    "update-delivering-nothing-leaves-the-checkpoint-behind",
                    true,
                    false
                ) {
                    continue;
                }
                boundary_marker(op, &position)
            } else {
                let undecodable: Vec<usize> = before
                    .iter()
                    .chain(after.iter())
                    .flat_map(|(_, bad)| bad.iter().copied())
                    .collect();
                ChangeEvent {
                    op,
                    schema: schema.clone(),
                    table: table.clone(),
                    poison: opaque_json_poison(&undecodable, &names, &schema, &table),
                    before: before.map(|(v, _)| v),
                    after: after.map(|(v, _)| v),
                    position: position.clone(),
                    committed: false,
                    image_names: Some(names.clone()),
                    seq: 0,
                    row_id: None,
                    before_names: None,
                    before_poison: None,
                    image_labels: labels.clone(),
                    image_types: types.clone(),
                }
            };
            self.tx
                .buffer
                .push(ev, crate::source::cdc::spill::encode_event, &at)?;
        }
        Ok(())
    }

    /// Pull one binlog event and expand it into `pending`.
    fn fill(&mut self) -> Result<bool> {
        if self.place.past_bound {
            return Ok(false);
        }
        let Some(ev) = self.next_event()? else {
            return Ok(false);
        };
        let log_pos = u64::from(ev.header().log_pos());
        let size = u64::from(ev.header().event_size());
        let data = ev.read_data().or_code(&codes::SOURCE_CDC_UNDECODABLE)?;
        if grants_re_read_due(
            self.grants.pending.is_some(),
            &data,
            &self.maps.by_id,
            &self.scope.tables,
        ) {
            self.refuse_changed_grants()?;
        }
        if let Some(EventData::QueryEvent(qe)) = &data {
            self.refuse_a_statement(qe, log_pos)?;
        }
        match data {
            Some(EventData::RotateEvent(re)) => {
                self.place.file = re.name().to_string();
            }
            Some(EventData::TableMapEvent(tme)) => {
                self.maps
                    .keep(tme.into_owned(), &self.scope.tables, &self.dial)?;
            }
            Some(EventData::RowsEvent(re)) => self.buffer_rows(&re, log_pos)?,
            Some(EventData::XidEvent(x)) => {
                if !self.close_transaction_at(
                    log_pos,
                    json!({"at": start_of(log_pos, size)?, "xid": x.xid}),
                ) {
                    return Ok(false);
                }
            }
            Some(EventData::XaPrepareLogEvent(_)) => {
                if let Some((schema, table)) = self.tx.captured.take() {
                    return Err(crate::source::cdc::checkpoint_identity::undecodable(
                        xa_prepare_refusal_message(&schema, &table),
                    ));
                }
                self.tx.buffer.clear();
            }
            Some(EventData::QueryEvent(qe)) if is_commit_statement(&qe.query()) => {
                let commit = json!({"at": start_of(log_pos, size)?, "query": qe.query()});
                if !self.close_transaction_at(log_pos, commit) {
                    return Ok(false);
                }
            }
            Some(EventData::TransactionPayloadEvent(_)) => {
                return Err(compressed_payload_refusal());
            }
            _ => {}
        }
        self.place.wake(self.grants.in_transaction);
        Ok(true)
    }
}

/// The captured table an open transaction changed first, `first` when it is known already.
fn first_captured(
    first: Option<(String, String)>,
    schema: &str,
    table: &str,
    configured: &[String],
) -> Option<(String, String)> {
    first.or_else(|| {
        undecodable_event_is_ours(Some((schema, table)), configured)
            .then(|| (schema.to_string(), table.to_string()))
    })
}

/// One rendered row image: its values and the positions no decoder read.
type RenderedImage = Option<(Vec<RivetValue>, Vec<usize>)>;

/// Refuses a row image that lacks columns of its table.
fn refuse_partial_images(
    images: &[RenderedImage; 2],
    full_arity: usize,
    (schema, table): (&str, &str),
) -> Result<()> {
    for image in images.iter().map(Option::as_ref) {
        if grants::is_partial(full_arity, image) {
            let n = image.map_or(0, |(values, _)| values.len());
            return Err(crate::source::cdc::partial_image_refusal(
                schema, table, n, full_arity,
            ));
        }
    }
    Ok(())
}

/// Turns the text of each column `charsets` names into UTF-8 in the whole images of a row, or refuses the value by its column in `names`; an image that lacks columns is left for its own refusal.
fn images_into_utf8(
    images: &mut [RenderedImage; 2],
    charsets: &ColumnCharsets,
    names: &[String],
    (schema, table): (&str, &str),
) -> Result<()> {
    let whole = |(values, _): &&mut (Vec<RivetValue>, Vec<usize>)| values.len() == names.len();
    for (values, _) in images.iter_mut().flatten().filter(whole) {
        into_utf8(values, charsets).map_err(|at| {
            no_text_refusal(schema, table, names.get(at).map_or("", String::as_str))
        })?;
    }
    Ok(())
}

/// The refusal of a value that is no text of its column's character set.
fn no_text_refusal(schema: &str, table: &str, column: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
        format!(
            "mysql cdc: {schema}.{table}: column '{column}' holds bytes that are no text of the column's character set, so they have no UTF-8. \
             Correct the value at the source, then: {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    )
}

/// The refusal text for a row whose JSON column holds an opaque leaf, or None when no column is undecodable.
fn opaque_json_poison(
    undecodable: &[usize],
    image_names: &[String],
    schema: &str,
    table: &str,
) -> Option<String> {
    (!undecodable.is_empty()).then(|| {
        let cols: Vec<String> = undecodable
            .iter()
            .map(|i| {
                image_names
                    .get(*i)
                    .cloned()
                    .unwrap_or_else(|| format!("column {i}"))
            })
            .collect();
        format!(
            "mysql cdc: {schema}.{table}: column(s) [{}] hold a JSON \
             document with an OPAQUE leaf — a DECIMAL, DATE, TIME or \
             DATETIME that MySQL materialised server-side and wrote to \
             the binlog as a type tag plus raw bytes, not as JSON text. \
             rivet cannot render those bytes the way the server does, \
             and refuses rather than writing NULL (which discards the \
             whole document while every count agrees) or the crate's \
             `base64:type<N>:…` placeholder (a marker where a number \
             belongs). A snapshot read renders it correctly — the server \
             does the rendering there — so store it as a JSON string in \
             the source so the binlog carries text, then: {}",
            cols.join(", "),
            crate::source::cdc::checkpoint_identity::RECOVER
        )
    })
}

/// The stream-time sibling of [`compression_refusal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UndecodableRows {
    /// Pre-5.6 row format.
    V1,
    /// `binlog_row_value_options=PARTIAL_JSON` logs a JSON diff, not a row image.
    PartialJson,
    Other,
}

/// What differs between the columns of `table` a run delivers and the ones its account may `SELECT` now.
pub(crate) fn grants_difference(table: &str, before: &[String], now: &[String]) -> String {
    let missing = |from: &[String], of: &[String]| -> Vec<String> {
        from.iter()
            .filter(|c| !of.iter().any(|o| o.eq_ignore_ascii_case(c)))
            .map(|c| format!("`{c}`"))
            .collect()
    };
    let (gained, lost) = seeded!(
        "column-grants-schema-change-names-no-column",
        (
            missing(now, before).into_iter().take(0).collect::<Vec<_>>(),
            missing(before, now).into_iter().take(0).collect::<Vec<_>>()
        ),
        (missing(now, before), missing(before, now))
    );
    let mut changes = Vec::new();
    if !gained.is_empty() {
        changes.push(format!("gained {}", gained.join(", ")));
    }
    if !lost.is_empty() {
        changes.push(format!("lost {}", lost.join(", ")));
    }
    format!(
        "the columns this account may SELECT of `{table}` changed ({}): a grant change, or a \
         schema change under a table-level grant",
        changes.join("; ")
    )
}

/// An event that routes to no table and carries no row.
fn boundary_marker(op: ChangeOp, position: &Position) -> ChangeEvent {
    ChangeEvent {
        op,
        schema: String::new(),
        table: String::new(),
        before: None,
        after: None,
        position: position.clone(),
        committed: false,
        image_names: None,
        seq: 0,
        poison: None,
        row_id: None,
        before_names: None,
        before_poison: None,
        image_labels: None,
        image_types: None,
    }
}

/// Is `cfg` a bare (schema-less) configured name that the event's `schema.table` matches?
fn bare_name_matches(cfg: &str, schema: &str, table: &str) -> bool {
    !cfg.contains('.')
        && crate::source::cdc::sink::table_matches(
            crate::config::SourceType::Mysql,
            cfg,
            schema,
            table,
        )
}

/// Does an UNDECODABLE rows event belong to a table this run captures?
pub(crate) fn undecodable_event_is_ours(
    resolved: Option<(&str, &str)>,
    configured: &[String],
) -> bool {
    if configured.is_empty() {
        return true;
    }
    match resolved {
        None => true,
        Some((schema, table)) => configured.iter().any(|c| {
            crate::source::cdc::sink::table_matches(
                crate::config::SourceType::Mysql,
                c,
                schema,
                table,
            )
        }),
    }
}

/// Whether a `lower_case_table_names` value folds identifier case.
fn folds_case(lower_case_table_names: i64) -> bool {
    lower_case_table_names != 0
}

/// Whether the statement-reading arms may refuse.
fn lexer_may_refuse(policy: bool, mentioned: bool) -> bool {
    !policy || mentioned
}

fn classify_rows_event(ev: &RowsEventData<'_>) -> UndecodableRows {
    #[expect(clippy::wildcard_enum_match_arm)]
    match ev {
        RowsEventData::WriteRowsEventV1(_)
        | RowsEventData::UpdateRowsEventV1(_)
        | RowsEventData::DeleteRowsEventV1(_) => UndecodableRows::V1,
        RowsEventData::PartialUpdateRowsEvent(_) => UndecodableRows::PartialJson,
        _ => UndecodableRows::Other,
    }
}

/// Refuse a rows event this reader cannot decode, naming WHICH one and what to do.
pub(crate) fn undecodable_rows_refusal_message(kind: UndecodableRows) -> String {
    let (what, cause) = match kind {
        UndecodableRows::V1 => (
            "a v1 rows event",
            "the source writes the pre-5.6 row format — MariaDB emits only v1 rows events. \
             Point rivet at a MySQL replica, or use a MariaDB-native CDC reader",
        ),
        UndecodableRows::PartialJson => (
            "a partial-JSON update",
            "the WRITING session had binlog_row_value_options=PARTIAL_JSON, which logs a \
             JSON diff rather than the row image. That is usually the server global, but \
             it is a SESSION variable too — so check `SELECT @@GLOBAL.binlog_row_value_options` \
             first and, if it is already empty, the writer set it per-session. Clear it on \
             the replica rivet reads (and on whatever writes to it), then re-run",
        ),
        UndecodableRows::Other => (
            "an unrecognised rows event",
            "this reader decodes only the v2 write/update/delete rows events",
        ),
    };
    format!(
        "mysql cdc: encountered {what} in the binlog and this reader cannot decode it. \
         Skipping it would capture NOTHING for those rows while the surrounding \
         transaction commits and the checkpoint advances past them — a silent, \
         unrecoverable loss reported as success. {cause}: the un-acked span is re-read \
         from the checkpoint."
    )
}

fn undecodable_rows_event_refusal(ev: &RowsEventData<'_>) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        undecodable_rows_refusal_message(classify_rows_event(ev)),
    ))
}

/// Refuse a captured table's rows event whose TABLE_MAP carries no column names (written under MINIMAL).
fn nameless_rows_refusal(schema: &str, table: &str, file: &str, log_pos: u64) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_UNDECODABLE,
        format!(
            "mysql cdc: `{schema}`.`{table}`: the rows event ending at binlog position \
             {file}:{log_pos} has a TABLE_MAP with no column names: it was written while the \
             server had binlog_row_metadata = MINIMAL, and the events keep the setting in force \
             when they were WRITTEN. rivet never maps values by position, which puts them under \
             the wrong names after a column reorder or ALTER. Make sure the server now has \
             `binlog_row_metadata = FULL` (`SET PERSIST binlog_row_metadata = FULL;`), then: {}",
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    ))
}

fn compressed_payload_refusal() -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "mysql cdc: encountered a Transaction_payload_event in the binlog — the source has \
         binlog_transaction_compression enabled (turned on after this run opened, or a compressed \
         span already in the binlog written while it was on), and this reader cannot expand it. \
         Skipping it would capture NOTHING for that transaction while the checkpoint advanced past \
         it — a silent data loss. Turn compression off for the replica rivet reads \
         (SET GLOBAL binlog_transaction_compression = OFF; and remove it from my.cnf), then \
         re-run: the un-acked span is re-read from the checkpoint.",
    ))
}

/// Refuse to stream when the source packs transactions into `Transaction_payload_event` (MySQL 8.0.20+ `binlog_transaction_compression`).
fn refuse_replica_without_relog(conn: &mut Conn) -> Result<()> {
    let status: Option<mysql::Row> =
        either_spelling(conn, "SHOW REPLICA STATUS", "SHOW SLAVE STATUS")?;
    let relog: Option<String> = either_spelling(
        conn,
        "SELECT @@global.log_replica_updates",
        "SELECT @@global.log_slave_updates",
    )?;
    replica_relog_refusal(status.is_some(), relog.as_deref())
}

/// Whether the server answered that it has no such name or statement (SQLSTATE 42xxx, 1193), or that this account may not ask.
fn server_cannot_say(e: &mysql::Error) -> bool {
    matches!(e, mysql::Error::MySqlError(e) if e.state.starts_with("42") || e.code == 1193)
}

/// The answer of an open check's read, `None` where [`server_cannot_say`]; a read that failed is an error.
fn answer_or_unknown<T>(read: mysql::Result<Option<T>>) -> Result<Option<T>> {
    match read {
        Err(e)
            if server_cannot_say(&e) || seeded!("cdc-open-check-error-read-as-no", true, false) =>
        {
            Ok(None)
        }
        read => read.map_err(unanswered),
    }
}

/// A question of the open the server did not answer: the run stops, since going on would read it as a no.
fn unanswered(e: mysql::Error) -> anyhow::Error {
    crate::error::coded_driver(
        crate::error::codes::SOURCE_QUERY_FAILED,
        &MYSQL,
        "mysql cdc: the server did not answer a question asked before the binlog is read",
        e,
    )
}

/// The first of two spellings of one question that this server knows; a read that failed is not asked again.
fn either_spelling<T: mysql::prelude::FromRow>(
    conn: &mut Conn,
    new: &str,
    old: &str,
) -> Result<Option<T>> {
    let read = match conn.query_first(new) {
        Err(e) if server_cannot_say(&e) => conn.query_first(old),
        read => read,
    };
    answer_or_unknown(read)
}

/// The server's error number of a driver error, when the server sent one.
fn server_error_code(e: &mysql::Error) -> Option<u16> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match e {
        mysql::Error::MySqlError(m) => Some(m.code),
        _ => None,
    }
}

/// The server's error for a statement its version does not know.
const UNKNOWN_STATEMENT: u16 = 1064;

/// The server's error for a login without the right a statement needs.
const PRIVILEGE_MISSING: u16 = 1227;

/// The refusal for a login without the right to read the binlog; any other failure as it is.
fn log_refusal(e: mysql::Error) -> anyhow::Error {
    if server_error_code(&e) == Some(PRIVILEGE_MISSING) {
        crate::source::cdc::log_unreadable("mysql", &e.to_string(), MYSQL_CDC_HINT)
    } else {
        anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e)
    }
}

/// Why a configured table the schema probe cannot prepare is refused.
pub(crate) fn table_probe_refusal(table: &str, code: Option<u16>, said: &str) -> anyhow::Error {
    if matches!(code, Some(1146 | 1049)) {
        return crate::source::cdc::table_absent(
            "mysql",
            table,
            "a bare name is read in the connection's database",
        );
    }
    crate::source::cdc::table_unreadable("mysql", table, said)
}

/// A replica whose binlog omits replicated changes would capture nothing and report success.
fn replica_relog_refusal(replicating: bool, relog: Option<&str>) -> Result<()> {
    let relogs = matches!(relog, Some("1") | Some("ON") | Some("on") | None);
    if !replicating || relogs {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "mysql cdc: this server is a replica with log_replica_updates = OFF, so the changes it \
         applies from its source never reach its own binlog — reading it would capture NOTHING of \
         them and report success. Set log_replica_updates = ON (log_slave_updates before 8.0.26; \
         it needs a restart), or read the source instead."
    )
}

fn refuse_compressed_binlog(conn: &mut Conn) -> Result<()> {
    let raw: Option<String> =
        answer_or_unknown(conn.query_first("SELECT @@global.binlog_transaction_compression"))?;
    compression_refusal(raw.as_deref())
}

/// The verdict on the server's reply, split from the connection so both DIRECTIONS are testable offline.
fn compression_refusal(raw: Option<&str>) -> Result<()> {
    if !binlog_compression_is_on(raw) {
        return Ok(());
    }
    crate::rivet_bail!(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        "mysql cdc: the source has binlog_transaction_compression = ON, and this reader cannot \
         expand a Transaction_payload_event — it would capture NOTHING and report success. \
         Turn it off for the replica rivet reads (SET GLOBAL binlog_transaction_compression = OFF; \
         and remove it from my.cnf), then re-run. To shrink the binlog instead, cut RETENTION \
         (binlog_expire_logs_seconds, or `CALL mysql.rds_set_configuration('binlog retention \
         hours', N)` on RDS) — rivet's bounded cycle keeps lag at minutes, so retention only has \
         to cover the longest outage you want to survive."
    )
}

/// Whether the server's reply to `@@global.binlog_transaction_compression` means ON.
fn binlog_compression_is_on(raw: Option<&str>) -> bool {
    matches!(
        raw.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("1") | Some("on") | Some("true")
    )
}

/// The server keeps no binlog, so there is nothing to capture; `detail` is which status query said so.
fn binlog_disabled(detail: &str) -> anyhow::Error {
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!("mysql: binlog disabled ({detail})"),
    ))
}

/// Dial through the batch path's [`super::dial_conn`], then refuse a proxy that cannot carry the binlog.
pub(super) fn connect_conn(url: &str, tls: Option<&TlsConfig>) -> Result<Conn> {
    let mut conn = crate::mysql::dial_conn(url, tls)?;
    let kind = proxy::detect_proxy_on_conn(&mut conn);
    if kind.is_proxy() {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "CDC cannot stream the binlog through {} — it does not proxy the MySQL \
             replication protocol (COM_BINLOG_DUMP). Point the source at the MySQL host \
             directly (the replication endpoint), not the proxy.",
            kind.log_label()
        );
    }
    Ok(conn)
}

/// What a configured MySQL `table:` actually IS, and whether the binlog can ever name it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MysqlRoutingVerdict {
    Routable,
    Never(String),
}

/// Pure half of the guard.
pub(crate) fn classify_mysql_routing(
    configured: &str,
    table_type: Option<&str>,
) -> MysqlRoutingVerdict {
    match table_type {
        None => MysqlRoutingVerdict::Routable,
        Some(t) if t.eq_ignore_ascii_case("BASE TABLE") => MysqlRoutingVerdict::Routable,
        Some(t) => MysqlRoutingVerdict::Never(format!(
            "mysql cdc: `{configured}` is a {t}, not a base table. The binlog names the relation \
             rows physically landed in — for a view that is the BASE table — and routing is \
             byte-exact, so every change would be dropped while the checkpoint advanced past it: \
             a run reporting success with 0 rows. Capture the base table(s) the view reads \
             instead. If a run already did this, the changes are NOT lost — MySQL binlog \
             retention does not depend on the reader, so deleting the checkpoint re-reads them."
        )),
    }
}

/// The column `names` at the positions `keep`.
fn project_names(names: &[String], keep: &[usize]) -> Result<std::sync::Arc<[String]>> {
    keep.iter()
        .map(|&i| names.get(i).cloned())
        .collect::<Option<_>>()
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SOURCE_INVARIANT,
                format!(
                    "positions {keep:?} were kept of a row of {} columns",
                    names.len()
                ),
            )
        })
}

/// The `sql_mode` a QUERY event was logged under; the default lexing when the event carries none.
pub(super) fn event_mode(qe: &QueryEvent<'_>) -> SqlMode {
    mode_of(seeded!("cdc-sql-mode-not-read", &[], qe.status_vars_raw()))
}

/// The `sql_mode` among the raw status variables of a QUERY event; the default lexing when there is none.
fn mode_of(status_vars: &[u8]) -> SqlMode {
    StatusVarsIterator::new(status_vars)
        .find_map(|var| match var.get_value() {
            Ok(StatusVarVal::SqlMode(flags)) => Some(SqlMode::from_bits(flags.0)),
            _ => None,
        })
        .unwrap_or_default()
}

/// The pieces of `sql` that are not blanks, without the semicolons that end it.
pub(super) fn significant(sql: &str, mode: SqlMode) -> Vec<Tok<'_>> {
    let mut toks: Vec<_> = tokens(sql, mode)
        .into_iter()
        .filter(|t| !matches!(t, Tok::Blank(_)))
        .collect();
    while toks.last() == Some(&Tok::Punct(';')) {
        toks.pop();
    }
    toks
}

/// Whether the piece at `at` is the unquoted word `w`, in any case.
pub(super) fn word_is(toks: &[Tok<'_>], at: usize, w: &str) -> bool {
    matches!(toks.get(at), Some(Tok::Word(t)) if t.eq_ignore_ascii_case(w))
}

/// The table name read at `at` as `(schema when given, table, index past it)`; `None` when no name stands there.
pub(super) fn table_name_at(
    toks: &[Tok<'_>],
    at: usize,
) -> Option<(Option<String>, String, usize)> {
    #[expect(clippy::wildcard_enum_match_arm)]
    let part = |i: usize| match toks.get(i)? {
        Tok::Word(w) => Some((*w).to_string()),
        quoted => quoted.identifier(),
    };
    let first = part(at)?;
    match toks.get(at + 1) {
        Some(Tok::Punct('.')) => Some((Some(first), part(at + 2)?, at + 3)),
        _ => Some((None, first, at + 1)),
    }
}

/// The `(schema, table)` a name read by [`table_name_at`] stands for, given the event's database.
fn qualified(schema: Option<String>, table: String, event_db: &str) -> (String, String) {
    (schema.unwrap_or_else(|| event_db.to_string()), table)
}

/// The table a `TRUNCATE` QUERY event names, as `(schema, table)`.
pub(crate) fn truncate_target(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<(String, String)> {
    let toks = significant(sql, mode);
    if !word_is(&toks, 0, "truncate") {
        return None;
    }
    let at = 1 + usize::from(word_is(&toks, 1, "table"));
    let (schema, table, end) = table_name_at(&toks, at)?;
    (end == toks.len()).then(|| qualified(schema, table, event_db))
}

/// One token of an `ALTER TABLE` statement: a word (`true` when it was backticked), a quoted string, or one punctuation character.
#[derive(Debug, PartialEq, Eq)]
enum AlterToken {
    Word(String, bool),
    Text,
    Punct(char),
}

/// `sql` cut into [`AlterToken`]s; `None` for an unterminated quote.
fn alter_tokens(sql: &str, mode: SqlMode) -> Option<Vec<AlterToken>> {
    let mut out = Vec::new();
    for tok in tokens(sql, mode) {
        match tok {
            Tok::Blank(_) => {}
            Tok::Word(w) => out.push(AlterToken::Word(w.to_string(), false)),
            Tok::Punct(c) => out.push(AlterToken::Punct(c)),
            Tok::Quoted { closed: false, .. } => return None,
            quoted @ Tok::Quoted { closed: true, .. } => out.push(match quoted.identifier() {
                Some(name) => AlterToken::Word(name, true),
                None => AlterToken::Text,
            }),
        }
    }
    Some(out)
}

/// Whether the token at `i` is the unquoted word `w`, in any case.
fn alter_word(tokens: &[AlterToken], i: usize, w: &str) -> bool {
    matches!(tokens.get(i), Some(AlterToken::Word(t, false)) if t.eq_ignore_ascii_case(w))
}

/// The word at `i`, quoted or not.
fn alter_name(tokens: &[AlterToken], i: usize) -> Option<String> {
    match tokens.get(i) {
        Some(AlterToken::Word(t, _)) => Some(t.clone()),
        _ => None,
    }
}

/// The table name read at `at` as `((schema, table), index past it)`.
fn alter_table_name(
    tokens: &[AlterToken],
    at: usize,
    event_db: &str,
) -> Option<((String, String), usize)> {
    let first = alter_name(tokens, at)?;
    if tokens.get(at + 1) == Some(&AlterToken::Punct('.')) {
        Some(((first, alter_name(tokens, at + 2)?), at + 3))
    } else {
        Some(((event_db.to_string(), first), at + 1))
    }
}

/// The table `ALTER [IGNORE] TABLE name` alters and the index of its first specification.
fn alter_header(tokens: &[AlterToken], event_db: &str) -> Option<((String, String), usize)> {
    let mut at = 0;
    if !alter_word(tokens, at, "alter") {
        return None;
    }
    at += 1;
    if alter_word(tokens, at, "ignore") {
        at += 1;
    }
    if !alter_word(tokens, at, "table") {
        return None;
    }
    alter_table_name(tokens, at + 1, event_db)
}

/// The index at which each comma-separated specification of an `ALTER TABLE` starts, from `at` on.
fn alter_spec_starts(tokens: &[AlterToken], at: usize) -> Vec<usize> {
    let (mut depth, mut starts) = (0usize, vec![at]);
    for (i, tok) in tokens.iter().enumerate().skip(at) {
        #[expect(clippy::wildcard_enum_match_arm)]
        match tok {
            AlterToken::Punct('(') => depth += 1,
            AlterToken::Punct(')') => depth -= usize::from(depth > 0),
            AlterToken::Punct(',') if depth == 0 => starts.push(i + 1),
            _ => {}
        }
    }
    starts
}

/// The `(schema, table)` an `ALTER TABLE` QUERY event gives a column a new name; `None` for any other statement.
pub(crate) fn column_rename_target(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<(String, String)> {
    let tokens = alter_tokens(
        seeded!(
            "column-rename-in-an-executable-comment-missed",
            sql.split("/*").next().unwrap_or(""),
            sql
        ),
        mode,
    )?;
    let (table, at) = alter_header(&tokens, event_db)?;
    alter_spec_starts(&tokens, at)
        .into_iter()
        .any(|start| {
            if alter_word(&tokens, start, "rename") && alter_word(&tokens, start + 1, "column") {
                true
            } else if alter_word(&tokens, start, "change") {
                let from = start + 1 + usize::from(alter_word(&tokens, start + 1, "column"));
                match (alter_name(&tokens, from), alter_name(&tokens, from + 1)) {
                    (Some(old), Some(new)) => !old.eq_ignore_ascii_case(&new),
                    _ => false,
                }
            } else {
                false
            }
        })
        .then_some(table)
}

/// Every table a `RENAME TABLE` or an `ALTER TABLE ...
pub(crate) fn renamed_tables(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<Vec<Option<(String, String)>>> {
    let tokens = alter_tokens(sql, mode)?;
    let of_tables = alter_word(&tokens, 1, "table") || alter_word(&tokens, 1, "tables");
    if alter_word(&tokens, 0, "rename") && of_tables {
        let (mut out, mut at) = (Vec::new(), 2);
        loop {
            let Some((from, next)) = alter_table_name(&tokens, at, event_db) else {
                out.push(None);
                break;
            };
            out.push(Some(from));
            if !alter_word(&tokens, next, "to") {
                out.push(None);
                break;
            }
            let Some((to, next)) = alter_table_name(&tokens, next + 1, event_db) else {
                out.push(None);
                break;
            };
            out.push(Some(to));
            if tokens.get(next) != Some(&AlterToken::Punct(',')) {
                break;
            }
            at = next + 1;
        }
        return Some(out);
    }
    let (table, at) = alter_header(&tokens, event_db)?;
    let mut out = vec![Some(table)];
    for start in alter_spec_starts(&tokens, at) {
        if !alter_word(&tokens, start, "rename") {
            continue;
        }
        let mut from = start + 1;
        if alter_word(&tokens, from, "to") || alter_word(&tokens, from, "as") {
            from += 1;
        } else if ["column", "index", "key"]
            .iter()
            .any(|k| alter_word(&tokens, from, k))
        {
            continue;
        }
        out.push(alter_table_name(&tokens, from, event_db).map(|(to, _)| to));
    }
    (out.len() > 1).then_some(out)
}

/// The `(schema, table)` of a column rename a run that projects (`columns_from.
fn refused_column_rename(
    projecting: bool,
    sql: &str,
    event_db: &str,
    mode: SqlMode,
    configured: &[String],
) -> Option<(String, String)> {
    if seeded!(
        "column-rename-in-the-backlog-read-as-before",
        true,
        !projecting
    ) {
        return None;
    }
    column_rename_target(sql, event_db, mode)
        .filter(|(sc, tb)| undecodable_event_is_ours(Some((sc, tb)), configured))
}

/// The table a rename a run that projects refuses touches.
fn refused_table_rename(
    projecting: bool,
    sql: &str,
    event_db: &str,
    mode: SqlMode,
    configured: &[String],
) -> Option<Option<(String, String)>> {
    if !projecting || seeded!("cdc-table-rename-not-refused", !sql.is_empty(), false) {
        return None;
    }
    renamed_tables(sql, event_db, mode)?.into_iter().find(|t| {
        undecodable_event_is_ours(
            t.as_ref().map(|(sc, tb)| (sc.as_str(), tb.as_str())),
            configured,
        )
    })
}

/// The longest table name MySQL holds; the schema-change tools cut a copy's name to it.
const LONGEST_NAME: usize = 64;

/// Whether `copy` is the name gh-ost (`_<table>_gho`) or pt-online-schema-change (`_<table>_new`, with more leading underscores when the name is taken) gives the copy it swaps in for `table`.
pub(super) fn is_schema_change_copy(copy: &str, table: &str) -> bool {
    let cut = copy.chars().count() == LONGEST_NAME;
    let copies = |stem: &str| stem == table || (cut && !stem.is_empty() && table.starts_with(stem));
    let gh_ost = copy
        .strip_prefix('_')
        .and_then(|c| c.strip_suffix("_gho"))
        .is_some_and(copies);
    gh_ost
        || copy.strip_suffix("_new").is_some_and(|stem| {
            let led = stem.bytes().take_while(|&b| b == b'_').count();
            (1..=led.min(10)).any(|n| stem.get(n..).is_some_and(copies))
        })
}

/// The captured table a rename takes the name from or gives another table's rows to, unless the same statement swaps in the copy a schema-change tool made of it.
fn replaced_table(
    renames: &[Option<(String, String)>],
    fold: Option<NameFold>,
    ours: impl Fn(Option<&(String, String)>) -> Option<Option<(String, String)>>,
) -> Option<Option<(String, String)>> {
    let spelled = |name: &str| fold.map_or_else(|| name.to_string(), |f| f.of(name));
    let swaps_in_a_copy = |table: &(String, String)| {
        renames.chunks(2).any(|pair| {
            let [Some(from), Some(to)] = pair else {
                return false;
            };
            (spelled(&to.0), spelled(&to.1)) == (spelled(&table.0), spelled(&table.1))
                && spelled(&from.0) == spelled(&to.0)
                && is_schema_change_copy(&spelled(&from.1), &spelled(&to.1))
        })
    };
    renames.iter().find_map(|name| {
        let named = ours(name.as_ref())?;
        (!name.as_ref().is_some_and(swaps_in_a_copy)).then_some(named)
    })
}

/// What a Query event is refused for, in the order the reader tries the reasons.
#[derive(Debug, PartialEq)]
pub(crate) enum QueryRefusal {
    Truncate((String, String)),
    ColumnRename((String, String)),
    TableRename(Option<(String, String)>),
    TableReplaced(Option<(String, String)>),
    Drop(Option<(String, String)>),
    DropDatabase(Option<String>),
    PartitionRows(Option<(String, String)>),
    StatementWrite(Option<(String, String)>),
    Mention(String),
}

impl QueryRefusal {
    /// The coded error the refusal stops the stream with.
    fn into_error(self) -> anyhow::Error {
        use crate::source::cdc::checkpoint_identity::{truncated, undecodable};
        match self {
            QueryRefusal::Truncate((sc, tb)) => truncated(truncate_refusal_message(&sc, &tb)),
            QueryRefusal::ColumnRename((sc, tb)) => {
                undecodable(column_rename_refusal_message(&sc, &tb))
            }
            QueryRefusal::TableRename(t) => undecodable(table_rename_refusal_message(t.as_ref())),
            QueryRefusal::TableReplaced(t) => truncated(table_replaced_refusal_message(t.as_ref())),
            QueryRefusal::Drop(t) => truncated(drop_refusal_message(t.as_ref())),
            QueryRefusal::DropDatabase(db) => {
                truncated(drop_database_refusal_message(db.as_deref()))
            }
            QueryRefusal::PartitionRows(t) => truncated(partition_rows_refusal_message(t.as_ref())),
            QueryRefusal::StatementWrite(t) => {
                undecodable(statement_dml_refusal_message(t.as_ref()))
            }
            QueryRefusal::Mention(table) => undecodable(statement_mention_refusal_message(&table)),
        }
    }
}

/// A QUERY event's text as the binlog carries it.
pub(crate) struct QueryText<'a> {
    pub raw: &'a [u8],
    pub db: &'a [u8],
    pub(crate) collation: Option<u16>,
}

/// The collation id of the client character set among the raw status variables of a QUERY event.
pub(crate) fn client_collation(status_vars: &[u8]) -> Option<u16> {
    StatusVarsIterator::new(status_vars).find_map(|var| match var.get_value() {
        Ok(StatusVarVal::Charset { charset_client, .. }) => Some(charset_client),
        _ => None,
    })
}

/// How a server that folds identifier case compares the names of one statement.
#[derive(Clone, Copy)]
struct NameFold {
    byte_per_char: bool,
    spelling: folded_name::Spelling,
}

impl NameFold {
    /// The name as the server compares it.
    fn of(self, name: &str) -> String {
        folded_name::folded(name, self.byte_per_char, self.spelling)
    }
}

/// The databases the captured tables live in: a qualified name's own, a bare name's resolved one.
pub(crate) fn captured_databases(
    configured: &[String],
    bare_db: &HashMap<String, String>,
    own_db: &str,
) -> Vec<String> {
    let mut out: Vec<String> = configured
        .iter()
        .filter_map(|c| match c.split_once('.') {
            Some((db, _)) => Some(db.to_string()),
            None => bare_db
                .get(c)
                .cloned()
                .or_else(|| (!own_db.is_empty()).then(|| own_db.to_string())),
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The table to report when a statement's target is a captured one.
fn captured_table(
    target: Option<&(String, String)>,
    configured: &[String],
    fold: Option<NameFold>,
) -> Option<Option<(String, String)>> {
    let Some(fold) = fold else {
        let named = target.map(|(sc, tb)| (sc.as_str(), tb.as_str()));
        return undecodable_event_is_ours(named, configured).then(|| target.cloned());
    };
    if configured.is_empty() {
        return Some(target.cloned());
    }
    let Some((schema, table)) = target else {
        return Some(None);
    };
    let (schema, table) = (fold.of(schema), fold.of(table));
    configured
        .iter()
        .any(|c| {
            crate::source::cdc::sink::table_matches(
                crate::config::SourceType::Mysql,
                &c.to_ascii_lowercase(),
                &schema,
                &table,
            )
        })
        .then_some(Some((schema, table)))
}

/// Whether a database a statement drops holds a captured table.
fn captured_database(
    name: Option<&str>,
    configured: &[String],
    databases: &[String],
    fold: Option<NameFold>,
) -> Option<Option<String>> {
    let Some(name) = name else {
        return Some(None);
    };
    if configured.is_empty() {
        return Some(Some(name.to_string()));
    }
    match fold {
        None => databases
            .iter()
            .any(|d| d == name)
            .then(|| Some(name.to_string())),
        Some(fold) => {
            let name = fold.of(name);
            databases
                .iter()
                .any(|d| d.to_ascii_lowercase() == name)
                .then_some(Some(name))
        }
    }
}

/// The refusal a Query event earns: its text is read only without the grants policy, or under it for a statement that names a captured table.
pub(crate) fn query_refusal(
    policy: bool,
    fold: bool,
    text: &QueryText<'_>,
    mode: SqlMode,
    configured: &[String],
    databases: &[String],
) -> Option<QueryRefusal> {
    use crate::mysql::folded_name::{Spelling, folded, lossless_text};
    let mention = mention_under_policy(policy, fold, text.raw, configured);
    let by_text = lexer_may_refuse(policy, mention.is_some());
    let spelling = Spelling::of_collation(text.collation);
    let (sql, byte_per_char) = lossless_text(text.raw, spelling);
    let (db, db_bytes) = lossless_text(text.db, Spelling::Utf8);
    let fold = seeded!(
        "cdc-no-policy-name-compare-ignores-the-fold",
        policy && fold,
        fold
    )
    .then_some(NameFold {
        byte_per_char,
        spelling,
    });
    let event_db = match fold {
        Some(_) => folded(&db, db_bytes, Spelling::Utf8),
        None => db,
    };
    let (sql, event_db) = (sql.as_str(), event_db.as_str());
    let ours = |t: Option<&(String, String)>| captured_table(t, configured, fold);
    if let Some(t) = truncate_target(sql, event_db, mode)
        .filter(|_| by_text)
        .and_then(|t| ours(Some(&t)).flatten())
    {
        return Some(QueryRefusal::Truncate(t));
    }
    if let Some(t) = refused_column_rename(mention.is_some(), sql, event_db, mode, configured) {
        return Some(QueryRefusal::ColumnRename(t));
    }
    if let Some(t) = refused_table_rename(mention.is_some(), sql, event_db, mode, configured) {
        return Some(QueryRefusal::TableRename(t));
    }
    if let Some(t) = renamed_tables(sql, event_db, mode)
        .filter(|_| seeded!("mysql-cdc-table-replaced-read-on", false, by_text))
        .and_then(|renames| replaced_table(&renames, fold, ours))
    {
        return Some(QueryRefusal::TableReplaced(t));
    }
    if let Some(t) = drop_table_targets(sql, event_db, mode)
        .filter(|_| by_text)
        .and_then(|ts| ts.into_iter().find_map(|t| ours(t.as_ref())))
    {
        return Some(QueryRefusal::Drop(t));
    }
    if let Some(db) = drop_database_target(sql, mode)
        .filter(|_| seeded!("cdc-drop-database-not-refused", false, true))
        .and_then(|name| captured_database(name.as_deref(), configured, databases, fold))
    {
        return Some(QueryRefusal::DropDatabase(db));
    }
    if let Some(t) = partition_rows_targets(sql, event_db, mode)
        .filter(|_| seeded!("cdc-partition-data-change-not-refused", false, by_text))
        .and_then(|ts| ts.into_iter().find_map(|t| ours(t.as_ref())))
    {
        return Some(QueryRefusal::PartitionRows(t));
    }
    if let Some(t) = statement_dml_target(sql, event_db, mode)
        .filter(|_| by_text)
        .and_then(|t| ours(t.as_ref()))
    {
        return Some(QueryRefusal::StatementWrite(t));
    }
    mention
        .filter(|_| !harmless_ddl::is_harmless(text.raw, mode))
        .map(|table| QueryRefusal::Mention(table.to_string()))
}

/// Refuse a captured table renamed under `columns_from: grants`: privileges stay with the name the table had.
pub(crate) fn table_rename_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("`{schema}.{table}`"),
        Some((_, table)) => format!("`{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: {what} was renamed (RENAME TABLE, or ALTER TABLE ... RENAME) in the log \
         being read, under `columns_from: grants`. MySQL does not move privileges when a table \
         is renamed: they stay with the name, so the table now under a name is not the one \
         its readable columns were granted on, and the rows logged before the rename and \
         after it would be read through one table's columns and delivered as another's. \
         Nothing past the rename was delivered. GRANT SELECT on the columns of the table that \
         holds the name now, then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a captured table renamed away, or another table renamed onto its name.
pub(crate) fn table_replaced_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("captured table `{schema}.{table}`"),
        Some((_, table)) => format!("captured table `{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: {what} was renamed away, or another table was renamed onto its name, and the \
         log carries no row change for that. Reading on would leave the rows it held live in the \
         destination and miss the rows the table now under the name brought. The swap of \
         gh-ost (`_<table>_gho`) and pt-online-schema-change (`_<table>_new`) is read on. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a column renamed under `columns_from: grants`: privileges do not follow a rename.
pub(crate) fn column_rename_refusal_message(schema: &str, table: &str) -> String {
    format!(
        "mysql cdc: `{schema}.{table}` had a column renamed (ALTER TABLE ... RENAME COLUMN or \
         CHANGE) in the log being read, under `columns_from: grants`. MySQL does not carry \
         column privileges across a rename, so the rows logged before it would have been read \
         without the column and delivered with it missing, and nothing past the rename was \
         delivered. GRANT SELECT on the column's new name if it is to be delivered, then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// The tables a `DROP TABLE` QUERY event removes (`None` for an unreadable name).
pub(crate) fn drop_table_targets(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<Vec<Option<(String, String)>>> {
    let toks = significant(sql, mode);
    if !(word_is(&toks, 0, "drop") && word_is(&toks, 1, "table")) {
        return None;
    }
    let at = 2 + 2 * usize::from(word_is(&toks, 2, "if") && word_is(&toks, 3, "exists"));
    Some(
        toks.get(at..)
            .unwrap_or_default()
            .split(|t| *t == Tok::Punct(','))
            .map(|group| {
                let group = match group {
                    [rest @ .., Tok::Word(k)]
                        if (k.eq_ignore_ascii_case("restrict")
                            || k.eq_ignore_ascii_case("cascade"))
                            && !matches!(rest.last(), None | Some(Tok::Punct('.'))) =>
                    {
                        rest
                    }
                    _ => group,
                };
                let (schema, table, end) = table_name_at(group, 0)?;
                (end == group.len()).then(|| qualified(schema, table, event_db))
            })
            .collect(),
    )
}

/// The database a `DROP DATABASE` or `DROP SCHEMA` QUERY event removes (`None` for an unreadable name).
pub(crate) fn drop_database_target(sql: &str, mode: SqlMode) -> Option<Option<String>> {
    let toks = significant(sql, mode);
    if !(word_is(&toks, 0, "drop")
        && (word_is(&toks, 1, "database") || word_is(&toks, 1, "schema")))
    {
        return None;
    }
    let at = 2 + 2 * usize::from(word_is(&toks, 2, "if") && word_is(&toks, 3, "exists"));
    Some(match table_name_at(&toks, at) {
        Some((None, name, end)) if end == toks.len() => Some(name),
        _ => None,
    })
}

/// The tables an `ALTER TABLE` QUERY event takes rows from or gives rows to without a row event (`TRUNCATE`, `DROP` and `EXCHANGE PARTITION`.
pub(crate) fn partition_rows_targets(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<Vec<Option<(String, String)>>> {
    let tokens = alter_tokens(sql, mode)?;
    let (table, at) = alter_header(&tokens, event_db)?;
    let mut out = Vec::new();
    for start in alter_spec_starts(&tokens, at) {
        if !alter_word(&tokens, start + 1, "partition") {
            continue;
        }
        if alter_word(&tokens, start, "truncate") || alter_word(&tokens, start, "drop") {
            out.push(Some(table.clone()));
        } else if alter_word(&tokens, start, "exchange") {
            out.push(Some(table.clone()));
            let other = (alter_word(&tokens, start + 3, "with")
                && alter_word(&tokens, start + 4, "table"))
            .then(|| alter_table_name(&tokens, start + 5, event_db))
            .flatten();
            out.push(other.map(|(t, _)| t));
        }
    }
    (!out.is_empty()).then_some(out)
}

/// Refuse a captured table whose partitions are emptied or swapped out.
pub(crate) fn partition_rows_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("`{schema}.{table}`"),
        Some((_, table)) => format!("`{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: captured table {what} had a partition truncated, dropped or exchanged \
         (ALTER TABLE ... TRUNCATE, DROP or EXCHANGE PARTITION) in the log being read, and this \
         reader cannot represent that as a change: the server moves those rows with no row \
         event, so every row it took out would stay live in the destination and every row it \
         brought in would never be delivered. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a database dropped with a captured table in it.
pub(crate) fn drop_database_refusal_message(database: Option<&str>) -> String {
    let what = match database {
        Some(db) => format!("database `{db}`, which holds a captured table,"),
        None => "a database this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: {what} was DROPped, and this reader cannot represent that as a change. \
         Skipping it would leave every row the captured table held live in the destination, and \
         a table created again under the same name would continue that history as if it were \
         one table. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Whether a binlog dump error says the server purged the log the resume position needs (ER_MASTER_FATAL_ERROR_READING_BINLOG with either wording.
pub(crate) fn names_purged_binlog(code: u16, message: &str) -> bool {
    code == 1236
        && (message.contains("Could not find first log file name")
            || message.contains("purged required binary logs"))
}

/// Whether a binlog dump error says the resume position lies past the end of the log the server has, as after a crash that lost its tail.
fn names_position_past_the_log(code: u16, message: &str) -> bool {
    code == 1236
        && message.contains("to start replication from")
        && (message.contains("position > file size") || message.contains("impossible position"))
}

/// Whether a binlog dump error says another replica registered with this reader's `server_id`, in the wording MySQL and MariaDB share.
fn names_a_taken_server_id(code: u16, message: &str) -> bool {
    code == 1236 && message.contains("with the same server_uuid/server_id")
}

/// A binlog dump error as it is shown: the server gives one number, ERROR 1236, to a purged log, a log cut short and a `server_id` in use, so its words tell them apart; anything else is the driver's own error.
pub(super) fn binlog_read_error(e: mysql::Error, file: &str) -> anyhow::Error {
    use crate::source::cdc::checkpoint_identity::{RECOVER, log_gap};
    #[expect(clippy::wildcard_enum_match_arm)]
    match &e {
        mysql::Error::MySqlError(m) if names_purged_binlog(m.code, &m.message) => {
            log_gap(purged_binlog_message(file, &m.message))
        }
        mysql::Error::MySqlError(m) if names_position_past_the_log(m.code, &m.message) => {
            log_gap(format!(
                "mysql cdc: binlog `{file}` on the server ends before the position the checkpoint \
                 resumes from (ERROR 1236: {}) — the server lost the end of its log, or was \
                 restored or reset, so the changes around the checkpoint cannot be told. {RECOVER}",
                m.message
            ))
        }
        mysql::Error::MySqlError(m) if names_a_taken_server_id(m.code, &m.message) => {
            crate::error::coded(
                codes::SOURCE_CDC_PREREQUISITE,
                format!(
                    "mysql cdc: the server ended this stream because another reader connected with \
                     the same `server_id` (ERROR 1236: {}). Stop that reader, or give this one a \
                     number no other replica or stream of the server uses: `cdc.server_id:` of the \
                     export, `--server-id` of `rivet cdc`. Nothing is lost: the next run resumes \
                     from the checkpoint",
                    m.message
                ),
            )
        }
        _ => anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e),
    }
}

/// Refuse a resume position whose binlog the server purged.
pub(crate) fn purged_binlog_message(file: &str, server_said: &str) -> String {
    format!(
        "mysql cdc: the server no longer holds binlog `{file}`, where the checkpoint resumes \
         (ERROR 1236: {server_said}) — it was purged past the checkpoint, and the changes \
         between the checkpoint and the oldest binlog the server still has are no longer in \
         the log. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a DROP of a captured table: its rows leave the source without events, and a table re-created under the name is another table's history.
pub(crate) fn drop_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("`{schema}.{table}`"),
        Some((_, table)) => format!("`{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: captured table {what} was DROPped, and this reader cannot represent that as a \
         change. Skipping it would leave every row it held live in the destination, and a table \
         re-created under the same name would continue that history as if it were one table. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// The table a statement-logged DML event writes.
pub(crate) fn statement_dml_target(
    sql: &str,
    event_db: &str,
    mode: SqlMode,
) -> Option<Option<(String, String)>> {
    let toks = significant(sql, mode);
    let Some(Tok::Word(verb)) = toks.first() else {
        return None;
    };
    let skip: &[&str] = match verb.to_ascii_lowercase().as_str() {
        "insert" | "replace" => &["low_priority", "delayed", "high_priority", "ignore", "into"],
        "update" => &["low_priority", "ignore"],
        "delete" => &["low_priority", "quick", "ignore", "from"],
        "load" => return Some(None),
        _ => return None,
    };
    let at = toks
        .iter()
        .skip(1)
        .take_while(
            |t| matches!(t, Tok::Word(w) if skip.contains(&w.to_ascii_lowercase().as_str())),
        )
        .count()
        + 1;
    if at >= toks.len() {
        return None;
    }
    let Some((schema, table, end)) = table_name_at(&toks, at) else {
        return Some(None);
    };
    if toks.get(end) == Some(&Tok::Punct(',')) {
        return Some(None);
    }
    Some(Some(qualified(schema, table, event_db)))
}

/// Refuse a change a writer logged as a SQL statement: this reader decodes only row events.
pub(crate) fn statement_dml_refusal_message(target: Option<&(String, String)>) -> String {
    let what = match target {
        Some((schema, table)) if !schema.is_empty() => format!("`{schema}.{table}`"),
        Some((_, table)) => format!("`{table}`"),
        None => "a table this reader could not identify".to_string(),
    };
    format!(
        "mysql cdc: a change to {what} was written to the binlog as a SQL STATEMENT (the writing \
         session ran with binlog_format=STATEMENT or MIXED), and this reader decodes only row \
         events. Skipping it would drop the change while the checkpoint moves past it. Set \
         binlog_format=ROW for every writer — the global setting does not bind a session that \
         changes its own — then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Refuse a TRUNCATE on a captured table.
pub(crate) fn truncate_refusal_message(schema: &str, table: &str) -> String {
    let qualified = if schema.is_empty() {
        table.to_string()
    } else {
        format!("{schema}.{table}")
    };
    format!(
        "mysql cdc: `{qualified}` was TRUNCATEd, and this reader cannot represent that as a \
         change. Skipping it would leave every row the truncate removed sitting in the \
         destination with no DELETE to retract it — the source empty, the destination \
         not, permanently, because those rows left the source without events and no \
         later capture can reconcile them. {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// rolled-back row as committed.
pub(crate) fn xa_prepare_refusal_message(schema: &str, table: &str) -> String {
    let qualified = if schema.is_empty() {
        table.to_string()
    } else {
        format!("{schema}.{table}")
    };
    format!(
        "mysql cdc: `{qualified}` was written inside an XA transaction that reached \
         `XA PREPARE`, and this reader cannot frame a prepared branch. Prepared is not \
         committed — the branch may still `XA ROLLBACK` — and rivet holds one \
         transaction buffer per stream, so the NEXT transaction's commit would drain \
         these rows too and publish them under ITS position: rows that never existed, \
         stamped with someone else's commit. Fabricating a row is worse than failing, \
         so the run stops with the checkpoint unmoved.\n\n\
         This does NOT clear by re-running: the prepare stays in the binlog and every \
         run from this checkpoint reaches it again. To move past it: {} To avoid it, \
         do not drive captured tables through an XA transaction manager until rivet \
         frames XA branches by their xid; those tables can be exported with `mode: \
         full` meanwhile.",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Warn, once for each new set of them, of the columns `table` logs in `names` and the account may not read: MySQL's catalog does not list them to it.
fn say_left_out(readable: &mut crate::source::cdc::ReadableColumns, table: &str, names: &[String]) {
    let hidden: Vec<&String> = names
        .iter()
        .filter(|n| !readable.columns.iter().any(|c| NAMES_MATCH(c, n)))
        .collect();
    if hidden.iter().copied().eq(&readable.unreadable) {
        return;
    }
    readable.unreadable = hidden.into_iter().cloned().collect();
    if seeded!("column-grants-left-out-unsaid", false, true)
        && let Some(said) = readable.left_out(table)
    {
        log::warn!("{said}");
    }
}

/// Whether a pending grants re-read is taken at this event: it can carry a row of a captured table or change what is captured.
fn grants_re_read_due(
    pending: bool,
    data: &Option<EventData<'_>>,
    mapped: &HashMap<u64, CachedTableMap>,
    configured: &[String],
) -> bool {
    if !pending {
        return false;
    }
    if seeded!("column-grants-privilege-statement-reconnects", true, false) {
        return true;
    }
    let transaction_event = match data {
        Some(EventData::QueryEvent(qe)) => is_transaction_control(qe.query_raw()),
        Some(EventData::TableMapEvent(_) | EventData::RowsEvent(_) | EventData::XidEvent(_)) => {
            true
        }
        _ => false,
    };
    if transaction_event && seeded!("column-grants-foreign-event-reconnects", true, false) {
        return true;
    }
    let captured = |schema: &str, table: &str| {
        configured.iter().any(|cfg| {
            crate::source::cdc::sink::table_matches(
                crate::config::SourceType::Mysql,
                cfg,
                schema,
                table,
            )
        })
    };
    match data {
        Some(EventData::TableMapEvent(tme)) => captured(&tme.database_name(), &tme.table_name()),
        Some(EventData::RowsEvent(re)) => mapped
            .get(&re.table_id())
            .is_some_and(|(tme, ..)| captured(&tme.database_name(), &tme.table_name())),
        Some(
            EventData::QueryEvent(_)
            | EventData::XidEvent(_)
            | EventData::XaPrepareLogEvent(_)
            | EventData::GtidEvent(_)
            | EventData::AnonymousGtidEvent(_)
            | EventData::PreviousGtidsEvent(_)
            | EventData::RotateEvent(_)
            | EventData::FormatDescriptionEvent(_)
            | EventData::HeartbeatEvent
            | EventData::IgnorableEvent(_)
            | EventData::RowsQueryEvent(_)
            | EventData::UserVarEvent(_)
            | EventData::IntvarEvent(_)
            | EventData::RandEvent(_),
        ) => false,
        _ => true,
    }
}

/// Whether a transaction is open after this statement, and whether the statement marks a grants re-read.
pub(crate) fn statement_frame(in_transaction: bool, raw: &[u8]) -> (bool, bool) {
    match raw {
        b"BEGIN" => (true, false),
        b"ROLLBACK" => (false, false),
        _ => (
            in_transaction,
            seeded!(
                "column-grants-statement-in-a-transaction-re-read",
                !is_transaction_control(raw),
                !in_transaction && !is_transaction_control(raw)
            ),
        ),
    }
}

/// Whether a statement that marks a re-read does so in this run: only under the grants policy.
fn re_read_marked(policy: bool, marks: bool) -> bool {
    policy && marks
}

/// The captured table a statement names, only under the grants policy.
fn mention_under_policy<'a>(
    policy: bool,
    fold: bool,
    raw: &[u8],
    configured: &'a [String],
) -> Option<&'a str> {
    policy
        .then(|| {
            statement_mentions(
                seeded!("cdc-policy-name-arm-ignores-the-case-fold", false, fold),
                raw,
                configured,
            )
        })
        .flatten()
}

/// A statement the server writes to frame a transaction, in the exact form it writes it.
pub(crate) fn is_transaction_control(raw: &[u8]) -> bool {
    matches!(raw, b"BEGIN" | b"COMMIT" | b"ROLLBACK")
        || [
            &b"XA START "[..],
            b"XA END ",
            b"XA PREPARE ",
            b"XA COMMIT ",
            b"XA ROLLBACK ",
            b"SAVEPOINT ",
            b"ROLLBACK TO ",
        ]
        .iter()
        .any(|prefix| raw.starts_with(prefix))
}

/// The first captured table whose bare name occurs in the statement bytes in any case, none for a frame of a transaction.
pub(crate) fn statement_mentions<'a>(
    fold: bool,
    raw: &[u8],
    configured: &'a [String],
) -> Option<&'a str> {
    if is_transaction_control(raw) {
        return None;
    }
    configured.iter().map(String::as_str).find(|name| {
        let bare = name.rsplit('.').next().unwrap_or(name);
        folded_name::mentions_name(fold, bare, raw)
    })
}

/// Refuse a statement that names a captured table under `columns_from.
pub(crate) fn statement_mention_refusal_message(table: &str) -> String {
    format!(
        "mysql cdc: a statement in the log being read names the captured table `{table}`, \
         under `columns_from: grants`. It is not one of the statements read as leaving every \
         column as it was (an index added or dropped, a table comment, a nullable column added \
         without a default), and it may rename, drop, retype or hide a column (privileges stay \
         with the name and do not follow a rename), so the rows \
         logged before it and after it could be read through different columns. Nothing past \
         the statement was delivered. GRANT SELECT on the columns the export needs if they \
         are missing, then: {}",
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

/// Does this QUERY event close a transaction?
fn is_commit_statement(sql: &str) -> bool {
    let t = sql.trim().trim_end_matches(';').trim();
    if t.eq_ignore_ascii_case("commit") {
        return true;
    }
    let mut w = t.split_whitespace();
    matches!(
        (w.next(), w.next()),
        (Some(a), Some(b)) if a.eq_ignore_ascii_case("xa") && b.eq_ignore_ascii_case("commit")
    )
}

/// Is the commit at `(file, pos)` past the open-time bound?
fn commit_past_bound(file: &str, pos: u64, bound: Option<&(String, u64)>) -> bool {
    let Some((bound_file, bound_pos)) = bound else {
        return false;
    };
    let (Some(cur), Some(bnd)) = (
        rivet_core::facade::change_order::binlog_ordinal(file),
        rivet_core::facade::change_order::binlog_ordinal(bound_file),
    ) else {
        return false;
    };
    cur > bnd || (cur == bnd && pos > *bound_pos)
}

/// Decode a binlog row's cells to typed [`RivetValue`]s (structural — no string reparse of temporals).
fn render_row(r: mysql::binlog::row::BinlogRow) -> (Vec<RivetValue>, Vec<usize>) {
    let mut undecodable = Vec::new();
    let vals = r
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, bv)| match binlog_value_to_rivet(bv) {
            Some(v) => v,
            None => {
                undecodable.push(i);
                RivetValue::Null
            }
        })
        .collect();
    (vals, undecodable)
}

/// `None` ⇒ this cell has no faithful representation.
pub(super) fn binlog_value_to_rivet(bv: &BinlogValue<'_>) -> Option<RivetValue> {
    match bv {
        BinlogValue::Value(v) => Some(crate::mysql::cell_fix::cell_of(v)),
        BinlogValue::Jsonb(j) => match serde_json::Value::try_from(j.clone()) {
            Ok(json) => Some(RivetValue::Bytes(mysql_style_json(&json).into_bytes())),
            Err(_) => None,
        },
        diff @ BinlogValue::JsonDiff(_) => {
            Some(RivetValue::Bytes(format!("{diff:?}").into_bytes()))
        }
    }
}

/// A JSON double as MySQL prints it: plain digits up to 15 places either side of the point, else an exponent with no plus sign.
fn mysql_json_double(v: f64) -> String {
    let scientific = format!("{v:e}");
    let point = scientific
        .split_once('e')
        .and_then(|(_, exp)| exp.parse::<i32>().ok())
        .map_or(1, |exp| exp + 1);
    if !(-14..=15).contains(&point) {
        return scientific;
    }
    let plain = v.to_string();
    if plain.contains('.') {
        plain
    } else {
        format!("{plain}.0")
    }
}

/// Serialise with MySQL's own JSON text: its spacing and its doubles.
fn mysql_style_json(v: &serde_json::Value) -> String {
    struct MySqlFmt;
    impl serde_json::ser::Formatter for MySqlFmt {
        fn begin_array_value<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
            first: bool,
        ) -> std::io::Result<()> {
            if !first {
                w.write_all(b", ")?;
            }
            Ok(())
        }
        fn begin_object_key<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
            first: bool,
        ) -> std::io::Result<()> {
            if !first {
                w.write_all(b", ")?;
            }
            Ok(())
        }
        fn begin_object_value<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
        ) -> std::io::Result<()> {
            w.write_all(b": ")
        }
        fn write_f64<W: ?Sized + std::io::Write>(
            &mut self,
            w: &mut W,
            value: f64,
        ) -> std::io::Result<()> {
            let text = seeded!(
                "mysql-cdc-json-double-respelled",
                serde_json::Value::from(value).to_string(),
                mysql_json_double(value)
            );
            w.write_all(text.as_bytes())
        }
    }
    let mut out = Vec::new();
    let mut ser = serde_json::Serializer::with_formatter(&mut out, MySqlFmt);
    use serde::Serialize as _;
    if v.serialize(&mut ser).is_err() {
        return v.to_string();
    }
    String::from_utf8(out).unwrap_or_else(|_| v.to_string())
}

impl Iterator for MysqlChangeStream {
    type Item = Result<ChangeEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let ev = self.next_change();
            if ev.is_some() || self.waiting().is_none() {
                return ev;
            }
        }
    }
}

impl Waiting for MysqlChangeStream {
    fn caught_up(&self) -> bool {
        self.place.follow.as_ref().is_some_and(|f| f.caught_up)
    }

    /// End at the start of the file the dump is in, where a resume finds its first event.
    fn stop(&mut self) -> Result<()> {
        self.refuse_changed_grants()?;
        let place = &mut self.place;
        place.follow = None;
        place.past_bound = true;
        place.quiet.drained = true;
        place.bound = Some((place.file.clone(), BINLOG_START));
        Ok(())
    }
}

/// The change a rows event writes, or the event back when this reader cannot decode it.
fn rows_operation<'e, 'a>(
    re: &'e RowsEventData<'a>,
) -> std::result::Result<ChangeOp, &'e RowsEventData<'a>> {
    match re {
        RowsEventData::WriteRowsEvent(_) => Ok(ChangeOp::Insert),
        RowsEventData::UpdateRowsEvent(_) => Ok(ChangeOp::Update),
        RowsEventData::DeleteRowsEvent(_) => Ok(ChangeOp::Delete),
        undecoded @ (RowsEventData::WriteRowsEventV1(_)
        | RowsEventData::UpdateRowsEventV1(_)
        | RowsEventData::DeleteRowsEventV1(_)
        | RowsEventData::PartialUpdateRowsEvent(_)) => Err(undecoded),
    }
}

/// What a binlog event of `schema` is to a bare configured name the rule resolved to `resolved`.
#[derive(Debug, PartialEq, Eq)]
enum BareRoute {
    /// The database the name means: the event is captured.
    Captured,
    /// Another database's table of that name: not captured.
    Elsewhere,
    /// The rule resolved nothing at open: the wire guard decides.
    Unresolved,
}

/// Route a bare name's event of `schema` by the database the rule resolved it to.
fn bare_event_route(resolved: Option<&str>, schema: &str) -> BareRoute {
    match resolved {
        Some(db) if db == schema => BareRoute::Captured,
        Some(_) => BareRoute::Elsewhere,
        None => BareRoute::Unresolved,
    }
}

impl ChangeStream for MysqlChangeStream {
    fn waiting(&mut self) -> Option<&mut dyn Waiting> {
        self.place.follow.as_ref()?;
        Some(self)
    }

    fn next_change(&mut self) -> Option<Result<ChangeEvent>> {
        loop {
            if let Some(e) = self.spill_error.take() {
                return Some(Err(e));
            }
            if let Some(ev) = self.committed.next(crate::source::cdc::spill::decode_event) {
                return Some(ev);
            }
            if self.place.pauses() {
                return None;
            }
            match self.fill() {
                Ok(true) => continue,
                Ok(false) => return None,
                Err(e) => return Some(Err(e)),
            }
        }
    }

    fn row_image(&mut self, _tables: &[String]) -> Result<crate::source::cdc::RowImage> {
        Ok(self.row_image.clone())
    }

    fn resolved_identity(&self, configured: &str) -> Option<(String, String)> {
        self.scope
            .bare_db
            .get(configured)
            .map(|db| (db.clone(), configured.to_string()))
    }

    fn readable_columns(&self, configured: &str) -> Option<crate::source::cdc::ReadableColumns> {
        self.grants.readable.as_ref()?.get(configured).cloned()
    }

    fn engine(&self) -> crate::config::SourceType {
        crate::config::SourceType::Mysql
    }

    fn retention_warnings(&mut self) -> Vec<String> {
        vec![]
    }

    fn ack(&mut self, _position: &Position) -> Result<()> {
        Ok(())
    }

    fn drained_frontier(&self) -> Option<Position> {
        let LogPlace {
            quiet,
            bound,
            identity,
            ..
        } = &self.place;
        quiet.frontier(bound.as_ref(), identity)
    }

    fn checkpoint_of(&self, position: &Position) -> Position {
        position.clone()
    }
}

#[cfg(test)]
mod tests {
    /// A bracket that nothing opened leaves the commas after it between specifications.
    #[test]
    fn an_unmatched_bracket_does_not_hide_the_next_specification() {
        use crate::mysql::cdc::AlterToken::Punct;
        let tokens = [Punct(')'), Punct(','), Punct('('), Punct(','), Punct(')')];
        assert_eq!(crate::mysql::cdc::alter_spec_starts(&tokens, 0), [0, 2]);
    }

    /// An event starts its own size before its end, and one that would start before the file is refused.
    #[test]
    fn an_event_that_would_start_before_its_file_is_refused() {
        assert_eq!(crate::mysql::cdc::start_of(154, 31).unwrap(), 123);
        assert_eq!(crate::mysql::cdc::start_of(31, 31).unwrap(), 0);
        let err = crate::mysql::cdc::start_of(30, 31).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_UNDECODABLE", 5);
    }

    /// What a server holds past a position is the rest of its file and every later file.
    #[test]
    fn unread_bytes_count_from_the_position_to_the_last_file() {
        let logs = [("b.1", 100), ("b.2", 50), ("b.3", 7)].map(|(n, s)| (n.to_string(), s));
        assert_eq!(cdc::unread_bytes(&logs, "b.2", 20), 37);
        assert_eq!(cdc::unread_bytes(&logs, "b.1", 0), 157);
        assert_eq!(cdc::unread_bytes(&logs, "b.3", 7), 0);
        assert_eq!(cdc::unread_bytes(&logs, "gone", 3), 0);
    }

    /// A refusal of the position is told; one of a single value is left to the run.
    #[test]
    fn a_look_tells_what_the_position_is_refused_for() {
        for told in ["TRUNCATED", "LOG_GAP", "FOREIGN_CHECKPOINT"] {
            let code = format!("RIVET_SOURCE_CDC_{told}");
            assert!(cdc::tells_of_the_position(Some(&code)), "{told}");
        }
        assert!(!cdc::tells_of_the_position(Some(
            "RIVET_SOURCE_CDC_UNDECODABLE"
        )));
        assert!(!cdc::tells_of_the_position(None));
    }

    /// A checkpoint names its file's start time only when it recorded one.
    #[test]
    fn a_checkpoint_tells_when_its_file_started() {
        let at = |v| cdc::file_started(&Position::new(v));
        assert_eq!(at(serde_json::json!({ "file_started": 7 })), Some(7));
        assert_eq!(at(serde_json::json!({ "file": "b.1" })), None);
    }

    /// The id a check reads the log under is not the one a stream takes by default.
    #[test]
    fn a_look_reads_under_an_id_of_its_own() {
        assert!(cdc::look_id() >= 4_000_000_000);
        assert_eq!(cdc::look_id_of(1), 4_000_000_001);
        assert_eq!(cdc::look_id_of(0x2800), 4_000_000_000);
        assert_eq!(cdc::look_id_of(0xFF00_0001), 4_000_000_001);
    }

    /// An image with fewer values than its table has columns is refused, whichever of the two it is.
    #[test]
    fn a_row_image_that_lacks_a_column_is_refused() {
        let image = |n: usize| Some((vec![RivetValue::Null; n], Vec::new()));
        let refused = |images| refuse_partial_images(&images, 2, ("s", "t")).is_err();
        assert!(!refused([None, image(2)]));
        assert!(refused([image(1), image(2)]));
        assert!(refused([None, image(1)]));
    }

    /// A whole image reads by its columns' character sets and a bad value is refused by its column; an image that lacks columns is left as it is.
    #[test]
    fn only_a_whole_image_is_turned_into_utf8() {
        let latin1 = Charset::Table(HashMap::from([(vec![0xE9], "\u{e9}".to_string())]));
        let charsets: ColumnCharsets = vec![None, Some(std::sync::Arc::new(latin1))].into();
        let names = ["id", "v"].map(str::to_string);
        let bytes = |b: &[u8]| RivetValue::Bytes(b.to_vec());
        let read = |values: &[RivetValue]| {
            let mut images = [None, Some((values.to_vec(), Vec::new()))];
            images_into_utf8(&mut images, &charsets, &names, ("s", "t"))
                .map(|()| images[1].take().unwrap().0)
        };
        let whole = read(&[RivetValue::Int(1), bytes(b"\xe9")]).unwrap();
        assert_eq!(whole[1], bytes("\u{e9}".as_bytes()));
        let partial = [bytes(b"\xe9")];
        assert_eq!(read(&partial).unwrap(), partial);
        let refused = read(&[RivetValue::Int(1), bytes(b"\xfe")]).unwrap_err();
        assert!(refused.to_string().contains("s.t: column 'v'"), "{refused}");
    }

    /// Only a DATE or a DATETIME of any precision is a date type.
    #[test]
    fn a_date_type_is_a_date_or_a_datetime() {
        for (native, want) in [
            ("DATE", true),
            ("datetime", true),
            ("datetime(6)", true),
            ("timestamp", false),
            ("time", false),
        ] {
            assert_eq!(is_date_type(native), want, "{native}");
        }
    }

    /// A JSON double prints as MySQL prints it in a query, so the stream and the batch export hold one text.
    #[test]
    fn a_json_double_prints_as_mysql_prints_it() {
        for (value, want) in [
            (1.5, "1.5"),
            (1.0, "1.0"),
            (0.0, "0.0"),
            (-2.0, "-2.0"),
            (1e14, "100000000000000.0"),
            (1e15, "1e15"),
            (1e-7, "0.0000001"),
            (1e-15, "0.000000000000001"),
            (1e-16, "1e-16"),
            (18446744073709551616.0, "1.8446744073709552e19"),
        ] {
            assert_eq!(
                mysql_style_json(&serde_json::json!([value])),
                format!("[{want}]")
            );
        }
    }

    /// The words of the tx-buffer refusal, the spill lines and the spill file, which live tests and the soak parse.
    #[test]
    fn a_projection_keeps_the_entries_at_its_positions() {
        let all: std::sync::Arc<[String]> = vec!["a".to_string(), "b".into(), "c".into()].into();
        let both = Some(all.clone());
        assert_eq!(
            kept_of(all.clone(), both.clone(), None).unwrap(),
            (all.clone(), both.clone())
        );
        let (names, types) = kept_of(all.clone(), both, Some(&[0, 2])).unwrap();
        assert_eq!(names[..], ["a", "c"]);
        assert_eq!(types.unwrap()[..], ["a", "c"]);
        let refused = kept_of(all, None, Some(&[0, 3])).unwrap_err();
        assert_eq!(
            crate::error::code_of(&refused),
            Some(crate::error::codes::INTERNAL_SOURCE_INVARIANT)
        );
    }

    #[test]
    fn the_tx_buffer_is_named_in_the_engines_own_words() {
        let t = cdc::TX_TERMS;
        assert_eq!(
            [t.tag, t.subject, t.unit, t.label, t.repeats],
            [
                "mysql",
                "a single transaction",
                "transaction",
                "mysql-tx",
                "",
            ]
        );
    }

    /// Every arm of the checkpoint-identity verdict.
    #[test]
    fn a_checkpoint_from_another_server_is_refused_and_says_why() {
        use crate::mysql::cdc::CheckpointIdentity as C;
        let a = "feada5c8-8818-11f1-a5e3-0242c0a8e406";
        let b = "00000000-1111-2222-3333-444444444444";

        assert_eq!(
            MysqlChangeStream::checkpoint_identity_verdict(Some(a), None, a, None, None),
            C::Ok
        );
        assert!(C::Ok.refusal().is_none() && C::Ok.warning().is_none());

        let v = MysqlChangeStream::checkpoint_identity_verdict(Some(a), None, b, None, None);
        assert_eq!(
            v,
            C::ForeignServer {
                checkpoint: a.into(),
                server: b.into()
            }
        );
        let msg = v.refusal().expect("a foreign server must REFUSE");
        assert!(
            msg.contains(a) && msg.contains(b) && msg.contains("per-server"),
            "the refusal must name BOTH servers and the reason — an operator whose \
             failover just happened needs to know which is which: {msg}"
        );
        let err = v.verdict().enforce().expect_err("enforced, it refuses");
        assert!(
            err.to_string()
                .ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "and name the recovery, which is a re-snapshot: the old coordinates \
             cannot be carried to a new server at all"
        );

        let v = MysqlChangeStream::checkpoint_identity_verdict(None, None, a, None, None);
        assert_eq!(v, C::Unverifiable);
        assert!(v.refusal().is_none(), "an old checkpoint must still resume");
        assert!(
            v.warning()
                .expect("but it must SAY so")
                .contains("per-server")
                && v.warning()
                    .unwrap()
                    .ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "the warning has to name the hazard, not just admit ignorance"
        );

        let g = "feada5c8-8818-11f1-a5e3-0242c0a8e406:1-100";
        let v = MysqlChangeStream::checkpoint_identity_verdict(
            Some(a),
            Some(g),
            a,
            Some(""),
            Some(false),
        );
        assert_eq!(
            v,
            C::GtidNotContained {
                checkpoint: g.into(),
                server: String::new()
            }
        );
        assert!(v.refusal().expect("must refuse").contains("RESET MASTER"));

        assert_eq!(
            MysqlChangeStream::checkpoint_identity_verdict(
                Some(a),
                Some(g),
                a,
                Some(g),
                Some(true)
            ),
            C::Ok
        );
        assert_eq!(
            MysqlChangeStream::checkpoint_identity_verdict(
                Some(a),
                Some(""),
                a,
                Some(""),
                Some(false)
            ),
            C::Ok,
            "an empty GTID set records `gtid_mode was off`, not `no transactions` — \
             refusing on it would break every non-GTID deployment, which is the \
             DEFAULT one"
        );
        assert_eq!(
            MysqlChangeStream::checkpoint_identity_verdict(Some(a), Some(g), a, None, None),
            C::GtidUnanswered
        );
        assert!(matches!(
            C::GtidUnanswered.verdict(),
            IdentityVerdict::Unverifiable(w) if w.contains("GTID_SUBSET")
        ));
    }

    /// The rule is DETERMINISTIC — a bare name means the connection's own database, and any other schema is the ambiguity.
    #[test]
    fn a_bare_name_resolves_to_its_own_database_then_to_the_only_other() {
        let m = |schema: &str, kind: &str| crate::source::cdc::identity::CatalogMatch {
            schema: schema.into(),
            table: "orders".into(),
            kind: kind.into(),
            capturable: kind == "BASE TABLE",
        };
        let db = MysqlChangeStream::bare_name_database;
        let (base, view) = ("BASE TABLE", "VIEW");
        assert_eq!(
            db("shop", &[m("shop", base), m("archive", base)]),
            Some("shop".into())
        );
        assert_eq!(
            db("shop", &[m("shop", view), m("archive", base)]),
            Some("shop".into()),
            "a view of our own is what the name means; the foreign table is never elected"
        );
        assert_eq!(db("shop", &[m("archive", base)]), Some("archive".into()));
        assert_eq!(db("shop", &[m("archive", base), m("old", base)]), None);
        assert_eq!(db("shop", &[m("archive", view)]), None);
        assert_eq!(db("shop", &[]), None);
        assert_eq!(db("", &[m("archive", base)]), Some("archive".into()));
        assert_eq!(db("", &[m("archive", base), m("old", base)]), None);
        assert_eq!(bare_event_route(Some("shop"), "shop"), BareRoute::Captured);
        assert_eq!(
            bare_event_route(Some("shop"), "archive"),
            BareRoute::Elsewhere
        );
        assert_eq!(bare_event_route(None, "archive"), BareRoute::Unresolved);
    }

    #[test]
    fn only_a_bare_name_naming_the_events_table_is_matched_by_bare_name() {
        assert!(bare_name_matches("orders", "shop", "orders"));
        assert!(!bare_name_matches("orders", "shop", "items"));
        assert!(!bare_name_matches("shop.orders", "shop", "orders"));
        assert!(!bare_name_matches("shop.orders", "shop", "items"));
    }

    #[test]
    fn a_bare_name_means_the_connections_own_database_and_any_other_is_refused() {
        assert_eq!(
            MysqlChangeStream::bare_name_spans_databases("orders", "shop", "shop"),
            None
        );

        assert_eq!(
            MysqlChangeStream::bare_name_spans_databases("shop.orders", "shop", "archive"),
            None,
            "`database.table` names exactly one relation, whatever else exists"
        );

        let why = MysqlChangeStream::bare_name_spans_databases("orders", "shop", "archive")
            .expect("an event from another database is not what a bare name asked for");
        assert!(
            why.contains("shop") && why.contains("archive"),
            "name the database the config MEANT and the one the event came from: {why}"
        );
        assert!(
            why.contains("archive.orders"),
            "and hand over the fix in the form they must type: {why}"
        );
        assert!(
            why.contains("privilege"),
            "say WHY no catalog check warned them, or the next reader adds one and it \
             does not fire either: {why}"
        );
    }

    #[test]
    fn a_statement_that_gives_a_column_a_new_name_names_its_table() {
        let t = |sql: &str| column_rename_target(sql, "shop", SqlMode::default());
        let orders = Some(("shop".to_string(), "orders".to_string()));
        for renames in [
            "ALTER TABLE orders RENAME COLUMN name TO nm",
            "alter table `orders` rename column `name` to `nm`",
            "ALTER TABLE shop.orders CHANGE name nm VARCHAR(20)",
            "ALTER TABLE orders CHANGE COLUMN name nm VARCHAR(20) NOT NULL",
            "ALTER TABLE orders ADD COLUMN x INT, RENAME COLUMN name TO nm",
            "ALTER TABLE orders ALGORITHM=INPLACE, CHANGE `name` `Name2` INT",
            "ALTER IGNORE TABLE orders /* c */ RENAME COLUMN name TO nm;",
            "ALTER TABLE orders ADD COLUMN c VARCHAR(5) DEFAULT 'a,b', CHANGE name nm INT",
        ] {
            assert_eq!(t(renames), orders, "{renames}");
        }
        let other = t("ALTER TABLE `odd.name` RENAME COLUMN a TO b");
        assert_eq!(other, Some(("shop".to_string(), "odd.name".to_string())));
        assert_eq!(
            t("ALTER TABLE données RENAME COLUMN a TO b"),
            Some(("shop".to_string(), "données".to_string()))
        );
        for not_a_rename in [
            "ALTER TABLE orders ADD COLUMN extra INT",
            "ALTER TABLE orders DROP COLUMN name",
            "ALTER TABLE orders RENAME TO orders2",
            "ALTER TABLE orders RENAME INDEX a TO b",
            "ALTER TABLE orders CHANGE name NAME VARCHAR(30)",
            "ALTER TABLE orders MODIFY COLUMN name VARCHAR(30)",
            "ALTER TABLE orders ADD COLUMN c VARCHAR(5) COMMENT 'RENAME COLUMN a TO b'",
            "ALTER TABLE orders ADD (a INT, change INT)",
            "ALTER TABLE orders ADD COLUMN `rename` INT, ADD COLUMN `column` INT",
            "CREATE TABLE t (a INT, `change` INT)",
            "UPDATE orders SET name = 'RENAME COLUMN a TO b'",
            "ALTER TABLE orders RENAME COLUMN `unterminated",
            "",
        ] {
            assert_eq!(t(not_a_rename), None, "{not_a_rename}");
        }
    }

    #[test]
    fn every_scan_of_a_statement_reads_an_executable_comment_as_the_server_runs_it() {
        let orders = Some(("shop".to_string(), "orders".to_string()));
        for wrapped in [
            "/*!80000 ALTER TABLE orders RENAME COLUMN name TO nm */",
            "/*!ALTER TABLE orders CHANGE name nm VARCHAR(20) */",
            "ALTER TABLE orders /*!80000 RENAME COLUMN name TO nm */",
            "/* app */ /*!80000 ALTER TABLE orders RENAME COLUMN name TO nm */ /* xid=7 */",
        ] {
            assert_eq!(
                column_rename_target(wrapped, "shop", SqlMode::default()),
                orders,
                "{wrapped}"
            );
        }
        assert_eq!(
            truncate_target(
                "/*!50000 TRUNCATE TABLE orders */",
                "shop",
                SqlMode::default()
            ),
            orders
        );
        assert_eq!(
            drop_table_targets("/*!50000 DROP TABLE orders */", "shop", SqlMode::default()),
            Some(vec![orders.clone()])
        );
        assert_eq!(
            statement_dml_target(
                "/*!50000 INSERT INTO orders VALUES (1) */",
                "shop",
                SqlMode::default()
            ),
            Some(orders)
        );
        for plain_comment in [
            "/* ALTER TABLE orders RENAME COLUMN name TO nm */",
            "ALTER TABLE orders ADD COLUMN x INT /* RENAME COLUMN name TO nm */",
        ] {
            assert_eq!(
                column_rename_target(plain_comment, "shop", SqlMode::default()),
                None,
                "{plain_comment}"
            );
        }
        assert_eq!(
            truncate_target("/* TRUNCATE TABLE orders */", "shop", SqlMode::default()),
            None
        );
    }

    #[test]
    fn a_grant_difference_names_the_columns_gained_and_lost_folding_case() {
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let said = grants_difference("t", &s(&["id", "Name"]), &s(&["ID", "name", "pass"]));
        assert!(
            said.contains("gained `pass`") && !said.contains("lost"),
            "{said}"
        );
        let said = grants_difference("t", &s(&["id", "name"]), &s(&["id"]));
        assert!(
            said.contains("lost `name`") && !said.contains("gained"),
            "{said}"
        );
        let said = grants_difference("t", &s(&["id", "a"]), &s(&["id", "b"]));
        assert!(said.contains("gained `b`; lost `a`"), "{said}");
    }

    fn bare(t: &str) -> AlterToken {
        AlterToken::Word(t.to_string(), false)
    }

    fn ticked(t: &str) -> AlterToken {
        AlterToken::Word(t.to_string(), true)
    }

    #[test]
    fn an_alter_statement_is_cut_into_names_strings_and_punctuation_whatever_it_holds() {
        use AlterToken::{Punct, Text};
        let cut = |sql: &str| alter_tokens(sql, SqlMode::default());
        assert_eq!(cut("`a` x"), Some(vec![ticked("a"), bare("x")]));
        assert_eq!(cut("`a``b` x"), Some(vec![ticked("a`b"), bare("x")]));
        assert_eq!(cut("`a b.c`"), Some(vec![ticked("a b.c")]));
        assert_eq!(cut("`a``"), None, "a doubled tick opens nothing new");
        assert_eq!(cut("`ab"), None);
        assert_eq!(cut("'a''b' x"), Some(vec![Text, bare("x")]));
        assert_eq!(cut("\"a'b\" x"), Some(vec![ticked("a'b"), bare("x")]));
        assert_eq!(cut("\"a\"\"b\" x"), Some(vec![ticked("a\"b"), bare("x")]));
        assert_eq!(cut("\"ab"), None);
        assert_eq!(cut("'a\\'b' x"), Some(vec![Text, bare("x")]));
        assert_eq!(cut("'a,b' , c"), Some(vec![Text, Punct(','), bare("c")]));
        assert_eq!(cut("'' x"), Some(vec![Text, bare("x")]));
        assert_eq!(cut("'abc"), None);
        assert_eq!(cut("'a\\"), None);
        assert_eq!(
            cut("a.b,(c)"),
            Some(vec![
                bare("a"),
                Punct('.'),
                bare("b"),
                Punct(','),
                Punct('('),
                bare("c"),
                Punct(')')
            ])
        );
        for start in ["a", "7", "_", "$", "\u{20ac}", "\u{540d}"] {
            let word = format!("{start}x_$\u{20ac}\u{540d}1");
            assert_eq!(
                cut(&format!("{word} y")),
                Some(vec![bare(&word), bare("y")]),
                "a word starting with {start:?}"
            );
        }
    }

    #[test]
    fn a_renamed_column_is_found_in_any_spec_of_an_alter_statement_and_nowhere_else() {
        let at = |s: &str, t: &str| Some((s.to_string(), t.to_string()));
        for (sql, want) in [
            (
                "ALTER TABLE orders RENAME COLUMN a TO b",
                at("shop", "orders"),
            ),
            (
                "alter ignore table orders rename column a to b;",
                at("shop", "orders"),
            ),
            ("ALTER TABLE s.t CHANGE a b INT", at("s", "t")),
            ("ALTER TABLE t CHANGE COLUMN a b INT", at("shop", "t")),
            ("ALTER TABLE t CHANGE `a` `b` INT", at("shop", "t")),
            ("ALTER TABLE t ADD x INT, CHANGE a b INT", at("shop", "t")),
            (
                "ALTER TABLE t ADD x INT, RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE t ADD y INT DEFAULT (f(1, 2)), CHANGE a b INT",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE `my.db`.`o``rd` RENAME COLUMN a TO b",
                at("my.db", "o`rd"),
            ),
            (
                "ALTER TABLE \u{8868} CHANGE \u{540d} \u{540d}\u{524d} INT",
                at("shop", "\u{8868}"),
            ),
            (
                "/* app */ ALTER /* x */ TABLE t /* y */ RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE db.t -- c\nRENAME COLUMN name TO nm",
                at("db", "t"),
            ),
            (
                "ALTER TABLE db.t # c\nRENAME COLUMN name TO nm",
                at("db", "t"),
            ),
            (
                "ALTER TABLE db.t --\tc\nRENAME COLUMN a TO b",
                at("db", "t"),
            ),
            (
                "/*!80000 ALTER TABLE db.t /* c */ RENAME COLUMN name TO nm */",
                at("db", "t"),
            ),
            (
                "/*!80000 ALTER TABLE t -- c\nRENAME COLUMN a TO b */",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE \"db\".\"t\" RENAME COLUMN name TO nm",
                at("db", "t"),
            ),
            (
                "ALTER TABLE t CHANGE \"name\" \"nm\" VARCHAR(20)",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE \"o\"\"rd\" RENAME COLUMN \"a\" TO \"b\"",
                at("shop", "o\"rd"),
            ),
            (
                "ALTER TABLE \"\u{8868}\" CHANGE \"\u{540d}\" \"\u{540d}\u{524d}\" INT",
                at("shop", "\u{8868}"),
            ),
            (
                "ALTER TABLE t ADD x INT COMMENT 'a -- b', CHANGE a b INT",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE t ADD x INT COMMENT '#', RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE t ADD x INT COMMENT '/*', RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
            (
                "ALTER TABLE t ADD x INT COMMENT \"it's\", RENAME COLUMN a TO b",
                at("shop", "t"),
            ),
        ] {
            assert_eq!(
                column_rename_target(sql, "shop", SqlMode::default()),
                want,
                "{sql}"
            );
        }
        for sql in [
            "ALTER TABLE t CHANGE a a INT",
            "ALTER TABLE t CHANGE COLUMN a A INT",
            "ALTER TABLE t CHANGE `a` a VARCHAR(5)",
            "ALTER TABLE t CHANGE",
            "ALTER TABLE t CHANGE COLUMN",
            "ALTER TABLE t RENAME TO u",
            "ALTER TABLE t RENAME u",
            "ALTER TABLE t ADD INDEX i (a, change b c)",
            "ALTER TABLE t ADD c VARCHAR(5) COMMENT 'rename column a to b'",
            "ALTER TABLE t ADD x INT /* RENAME COLUMN a TO b */",
            "ALTER TABLE t ADD x INT -- RENAME COLUMN a TO b",
            "ALTER TABLE t ADD x INT # RENAME COLUMN a TO b",
            "ALTER TABLE t ADD x INT /*! -- RENAME COLUMN a TO b\n*/",
            "ALTER TABLE t \"rename\" \"column\" a to b",
            "ALTER TABLE t CHANGE \"a\" \"a\" INT",
            "ALTER TABLE t ADD \"x",
            "ALTER TABLE t `rename` `column` a to b",
            "ALTER TABLE t ADD `x",
            "ALTER TABLE",
            "ALTER TABLE .t RENAME COLUMN a TO b",
            "ALTER VIEW v RENAME COLUMN a TO b",
            "CREATE TABLE t (rename column a to b)",
            "UPDATE t SET a = 'alter table t rename column a to b'",
            "",
        ] {
            assert_eq!(
                column_rename_target(sql, "shop", SqlMode::default()),
                None,
                "{sql}"
            );
        }
    }

    #[test]
    fn a_run_refuses_a_rename_only_when_it_projects_and_captures_the_table() {
        let rename = "ALTER TABLE orders RENAME COLUMN a TO b";
        let only = |t: &str| vec![t.to_string()];
        let orders = Some(("shop".to_string(), "orders".to_string()));
        assert_eq!(
            refused_column_rename(
                true,
                rename,
                "shop",
                SqlMode::default(),
                &only("shop.orders")
            ),
            orders
        );
        assert_eq!(
            refused_column_rename(true, rename, "shop", SqlMode::default(), &[]),
            orders
        );
        assert_eq!(
            refused_column_rename(
                false,
                rename,
                "shop",
                SqlMode::default(),
                &only("shop.orders")
            ),
            None
        );
        assert_eq!(
            refused_column_rename(
                true,
                rename,
                "shop",
                SqlMode::default(),
                &only("shop.other")
            ),
            None
        );
        assert_eq!(
            refused_column_rename(
                true,
                rename,
                "other",
                SqlMode::default(),
                &only("shop.orders")
            ),
            None
        );
        assert_eq!(
            refused_column_rename(
                true,
                "ALTER TABLE orders ADD x INT",
                "shop",
                SqlMode::default(),
                &only("shop.orders")
            ),
            None
        );
    }

    const ANSI: SqlMode = SqlMode {
        no_backslash_escapes: false,
        ansi_quotes: true,
    };
    const NO_BACKSLASH: SqlMode = SqlMode {
        no_backslash_escapes: true,
        ansi_quotes: false,
    };

    fn sql_mode_var(bits: u64) -> Vec<u8> {
        [&[1u8][..], &bits.to_le_bytes()].concat()
    }

    #[test]
    fn a_sql_mode_status_var_is_read_from_the_event_and_found_among_others() {
        assert_eq!(mode_of(&sql_mode_var(0x4)), ANSI);
        assert_eq!(mode_of(&sql_mode_var(0x10_0000)), NO_BACKSLASH);
        assert_eq!(mode_of(&sql_mode_var(0)), SqlMode::default());
        let after_flags2 = [&[0u8, 0, 0, 0, 0][..], &sql_mode_var(0x4)].concat();
        assert_eq!(mode_of(&after_flags2), ANSI);
    }

    #[test]
    fn an_event_with_no_sql_mode_status_var_is_read_with_the_default_lexing() {
        assert_eq!(mode_of(&[]), SqlMode::default());
        assert_eq!(mode_of(&[0u8, 0, 0, 0, 0]), SqlMode::default());
        assert_eq!(
            mode_of(&sql_mode_var(0x4)[..5]),
            SqlMode::default(),
            "a sql_mode cut short is no sql_mode"
        );
    }

    #[test]
    fn a_rename_behind_a_quote_the_mode_makes_a_name_or_a_plain_string_is_found() {
        let at = Some(("shop".to_string(), "orders".to_string()));
        let cases = [
            (
                "ALTER TABLE orders COMMENT = 'x\\', RENAME COLUMN a TO b",
                NO_BACKSLASH,
                at.clone(),
            ),
            (
                "ALTER TABLE orders COMMENT = 'x\\', RENAME COLUMN a TO b",
                SqlMode::default(),
                None,
            ),
            (
                "ALTER TABLE orders ADD COLUMN \"x\\\" INT, RENAME COLUMN a TO b",
                ANSI,
                at.clone(),
            ),
            (
                "ALTER TABLE orders ADD COLUMN \"x\\\" INT, RENAME COLUMN a TO b",
                SqlMode::default(),
                None,
            ),
            (
                "ALTER TABLE orders COMMENT = 'it\\'s', RENAME COLUMN a TO b",
                SqlMode::default(),
                at.clone(),
            ),
            (
                "ALTER TABLE orders COMMENT = 'it\\'s', RENAME COLUMN a TO b",
                ANSI,
                at.clone(),
            ),
            (
                "ALTER TABLE orders COMMENT = 'it\\'s', RENAME COLUMN a TO b",
                NO_BACKSLASH,
                None,
            ),
            (
                "ALTER TABLE orders COMMENT = 'x\\', ADD COLUMN extra INT",
                NO_BACKSLASH,
                None,
            ),
            (
                "ALTER TABLE orders COMMENT = 'rename column a to b'",
                NO_BACKSLASH,
                None,
            ),
        ];
        for (sql, mode, want) in cases {
            assert_eq!(
                column_rename_target(sql, "shop", mode),
                want,
                "{sql} {mode:?}"
            );
        }
    }

    #[test]
    fn a_rename_of_a_table_is_read_from_both_statements_that_carry_one() {
        let at = |d: &str, n: &str| Some((d.to_string(), n.to_string()));
        let t = |sql: &str| renamed_tables(sql, "shop", SqlMode::default());
        assert_eq!(
            t("RENAME TABLE orders TO orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
        assert_eq!(
            t("rename table `shop`.`orders` to `shop`.`orders_old`, orders_new to orders"),
            Some(vec![
                at("shop", "orders"),
                at("shop", "orders_old"),
                at("shop", "orders_new"),
                at("shop", "orders")
            ])
        );
        assert_eq!(
            t("/*!80000 RENAME TABLE a.t -- c\n TO b.t */"),
            Some(vec![at("a", "t"), at("b", "t")])
        );
        assert_eq!(
            t("ALTER TABLE orders RENAME TO archive.orders"),
            Some(vec![at("shop", "orders"), at("archive", "orders")])
        );
        assert_eq!(
            t("ALTER TABLE orders RENAME AS orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
        assert_eq!(
            t("ALTER TABLE orders RENAME orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
        assert_eq!(
            t("ALTER TABLE orders ADD COLUMN k INT, RENAME TO orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
        assert_eq!(
            t("RENAME TABLE orders orders_old"),
            Some(vec![at("shop", "orders"), None])
        );
        assert_eq!(
            t("RENAME TABLE orders TO"),
            Some(vec![at("shop", "orders"), None])
        );
        assert_eq!(t("RENAME TABLE"), Some(vec![None]));
        assert_eq!(
            t("RENAME TABLES orders TO orders_old"),
            Some(vec![at("shop", "orders"), at("shop", "orders_old")])
        );
    }

    #[test]
    fn a_captured_table_renamed_away_or_renamed_onto_is_refused() {
        for (sql, table) in [
            ("RENAME TABLE shop.kinds TO shop.kinds_old", at("kinds")),
            ("RENAME TABLE shop.other TO shop.kinds", at("kinds")),
            (
                "RENAME TABLE shop.kinds TO shop.kinds_old, shop.other TO shop.kinds",
                at("kinds"),
            ),
            ("ALTER TABLE shop.kinds RENAME TO shop.z", at("kinds")),
            ("ALTER TABLE shop.other RENAME shop.ship", at("ship")),
            ("RENAME TABLE shop.kinds TO shop._kinds_del", at("kinds")),
            ("RENAME TABLE shop._ship_gho TO shop.kinds", at("kinds")),
            ("RENAME TABLE z._kinds_gho TO shop.kinds", at("kinds")),
            (
                "RENAME TABLE shop.kinds TO shop._kinds_del, shop._kinds_gho TO shop.kinds, shop.ship TO shop.z",
                at("ship"),
            ),
            ("RENAME TABLE shop.kinds z", at("kinds")),
        ] {
            assert_eq!(
                refusal(false, false, sql.as_bytes()),
                Some(QueryRefusal::TableReplaced(table)),
                "{sql}"
            );
        }
        for sql in [
            "RENAME TABLE shop.other TO shop.z",
            "RENAME TABLE z.kinds TO z.ship",
            "RENAME TABLE shop.KINDS TO shop.z",
            "ALTER TABLE shop.kinds RENAME COLUMN a TO b",
            "ALTER TABLE shop.kinds RENAME INDEX a TO b",
        ] {
            assert_eq!(refusal(false, false, sql.as_bytes()), None, "{sql}");
        }
        assert_eq!(
            refusal(false, true, b"RENAME TABLE shop.other TO shop.KINDS"),
            Some(QueryRefusal::TableReplaced(at("kinds")))
        );
    }

    #[test]
    fn the_cut_over_of_a_schema_change_tool_is_read_on() {
        for (fold, sql) in [
            (
                false,
                "rename /* gh-ost */ table `shop`.`kinds` to `shop`.`_kinds_del`, `shop`.`_kinds_gho` to `shop`.`kinds`",
            ),
            (
                false,
                "RENAME TABLE `shop`.`kinds` TO `shop`.`_kinds_old`, `shop`.`_kinds_new` TO `shop`.`kinds`",
            ),
            (
                false,
                "RENAME TABLE shop.kinds TO shop.__kinds_old, shop.__kinds_new TO shop.kinds",
            ),
            (
                true,
                "RENAME TABLE Shop.Kinds TO shop._Kinds_del, shop._Kinds_gho TO shop.KINDS",
            ),
        ] {
            assert_eq!(refusal(false, fold, sql.as_bytes()), None, "{sql}");
        }
        assert_eq!(
            refusal(
                true,
                false,
                b"RENAME TABLE shop.kinds TO shop._kinds_del, shop._kinds_gho TO shop.kinds"
            ),
            Some(QueryRefusal::TableRename(at("kinds"))),
            "privileges stay with the name, so the policy refuses any rename"
        );
    }

    #[test]
    fn a_copy_is_told_by_the_name_the_tool_gives_it_for_this_table() {
        let long = "t".repeat(64);
        let cut_gho = format!("_{}_gho", "t".repeat(59));
        let cut_new = format!("_{}_new", "t".repeat(59));
        for (copy, table) in [
            ("_orders_gho", "orders"),
            ("_orders_new", "orders"),
            ("__________orders_new", "orders"),
            ("__a_new", "_a"),
            ("__a_gho", "_a"),
            (cut_gho.as_str(), long.as_str()),
            (cut_new.as_str(), long.as_str()),
        ] {
            assert!(is_schema_change_copy(copy, table), "{copy} of {table}");
        }
        for (copy, table) in [
            ("orders_gho", "orders"),
            ("_xorders_new", "orders"),
            ("orders_new", "orders"),
            ("__orders_gho", "orders"),
            ("___________orders_new", "orders"),
            ("_order_gho", "orders"),
            ("_order_new", "orders"),
            ("_orders", "orders"),
            ("_orders_old", "orders"),
            ("_new", ""),
            ("_gho", "orders"),
            (cut_gho.as_str(), "orders"),
        ] {
            assert!(!is_schema_change_copy(copy, table), "{copy} of {table}");
        }
    }

    #[test]
    fn a_replaced_table_is_refused_as_truncated_and_names_the_cut_overs_read_on() {
        let e = QueryRefusal::TableReplaced(at("kinds")).into_error();
        assert_eq!(
            crate::error::code_of(&e).map(|c| c.id),
            Some(crate::error::codes::SOURCE_CDC_TRUNCATED.id)
        );
        let said = e.to_string();
        assert!(
            said.contains("captured table `shop.kinds` was renamed away"),
            "{said}"
        );
        assert!(
            said.contains("_<table>_gho") && said.contains("_<table>_new"),
            "{said}"
        );
        let bare = table_replaced_refusal_message(Some(&(String::new(), "kinds".to_string())));
        assert!(bare.contains("captured table `kinds`"), "{bare}");
        assert!(table_replaced_refusal_message(None).contains("a table this reader could not"));
    }

    #[test]
    fn a_statement_that_renames_no_table_is_not_read_as_one() {
        let t = |sql: &str, mode: SqlMode| renamed_tables(sql, "shop", mode);
        for sql in [
            "ALTER TABLE orders RENAME COLUMN a TO b",
            "ALTER TABLE orders RENAME INDEX a TO b",
            "ALTER TABLE orders RENAME KEY a TO b",
            "ALTER TABLE orders ADD COLUMN `rename` INT",
            "ALTER TABLE orders COMMENT = 'rename to somewhere'",
            "ALTER TABLE orders ADD COLUMN k INT COMMENT 'x', ADD INDEX (a)",
            "ALTER TABLE orders PARTITION BY HASH (rename) PARTITIONS 2",
            "ALTER TABLE orders ADD CONSTRAINT c CHECK (rename = 1)",
            "ALTER TABLE orders /* RENAME TO x */ ADD COLUMN k INT",
            "ALTER TABLE orders ADD COLUMN k INT -- RENAME TO x",
            "RENAME USER a TO b",
            "RENAME ROLE a TO b",
            "CREATE TABLE rename (a INT)",
            "SELECT 'RENAME TABLE a TO b'",
            "DROP TABLE orders",
            "TRUNCATE orders",
            "",
            "ALTER TABLE",
            "ALTER TABLE `unclosed RENAME TO x",
        ] {
            assert_eq!(t(sql, SqlMode::default()), None, "{sql}");
        }
        assert_eq!(
            t(
                "ALTER TABLE orders COMMENT = 'x\\', RENAME TO y",
                NO_BACKSLASH
            ),
            Some(vec![
                Some(("shop".to_string(), "orders".to_string())),
                Some(("shop".to_string(), "y".to_string()))
            ]),
            "a backslash is no escape under NO_BACKSLASH_ESCAPES"
        );
        assert_eq!(
            t(
                "ALTER TABLE orders COMMENT = 'x\\', RENAME TO y",
                SqlMode::default()
            ),
            None,
            "a backslash escapes the quote by default, so the rest is one string"
        );
    }

    #[test]
    fn a_run_refuses_a_table_rename_only_when_it_projects_and_captures_a_table_it_touches() {
        let only = |t: &str| vec![t.to_string()];
        let swap = "RENAME TABLE orders TO orders_old, orders_new TO orders";
        let orders = Some(Some(("shop".to_string(), "orders".to_string())));
        let refuse = |projecting: bool, sql: &str, db: &str, cfg: &[String]| {
            refused_table_rename(projecting, sql, db, SqlMode::default(), cfg)
        };
        assert_eq!(refuse(true, swap, "shop", &only("shop.orders")), orders);
        assert_eq!(refuse(true, swap, "shop", &[]), orders);
        assert_eq!(refuse(false, swap, "shop", &only("shop.orders")), None);
        assert_eq!(refuse(true, swap, "shop", &only("shop.other")), None);
        assert_eq!(refuse(true, swap, "other", &only("shop.orders")), None);
        assert_eq!(
            refuse(
                true,
                "RENAME TABLE staging TO orders",
                "shop",
                &only("shop.orders")
            ),
            orders,
            "a table renamed onto a captured name is touched"
        );
        assert_eq!(
            refuse(
                true,
                "ALTER TABLE orders RENAME TO orders_old",
                "shop",
                &only("shop.orders_old")
            ),
            Some(Some(("shop".to_string(), "orders_old".to_string()))),
            "a table renamed from a captured name is touched"
        );
        assert_eq!(
            refuse(true, "RENAME TABLE a TO", "shop", &only("shop.orders")),
            Some(None),
            "a name this reader cannot read is refused, as every other statement's"
        );
        assert_eq!(
            refuse(
                true,
                "ALTER TABLE orders RENAME COLUMN a TO b",
                "shop",
                &only("shop.orders")
            ),
            None
        );
    }

    #[test]
    fn the_table_rename_refusal_names_the_table_the_cause_and_the_rebaseline() {
        let said = table_rename_refusal_message(Some(&("shop".to_string(), "orders".to_string())));
        assert!(
            said.starts_with(
                "mysql cdc: `shop.orders` was renamed (RENAME TABLE, or ALTER TABLE ... RENAME) in the log being read, under `columns_from: grants`."
            ),
            "{said}"
        );
        assert!(
            said.contains("MySQL does not move privileges when a table is renamed"),
            "{said}"
        );
        assert!(
            said.contains("GRANT SELECT on the columns of the table that holds the name now"),
            "{said}"
        );
        assert!(
            said.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{said}"
        );
        assert!(
            table_rename_refusal_message(None).contains("a table this reader could not identify")
        );
    }

    #[test]
    fn truncate_drop_and_statement_writes_read_their_names_the_same_as_before_for_plain_and_backticked_names()
     {
        let at = |d: &str, n: &str| (d.to_string(), n.to_string());
        let names = [
            ("t", at("shop", "t")),
            ("Orders", at("shop", "Orders")),
            ("rivet.t", at("rivet", "t")),
            ("`t`", at("shop", "t")),
            ("`rivet`.`t`", at("rivet", "t")),
            ("rivet.`t`", at("rivet", "t")),
            ("`odd.name`", at("shop", "odd.name")),
            ("`a``b`", at("shop", "a`b")),
            ("`a`.`b``c`", at("a", "b`c")),
            ("donn\u{e9}es", at("shop", "donn\u{e9}es")),
            ("`\u{540d}`.`\u{8868}`", at("\u{540d}", "\u{8868}")),
            ("$t", at("shop", "$t")),
        ];
        let m = SqlMode::default();
        for (name, want) in names {
            for tail in ["", " /* c */", " -- c", " # c"] {
                for head in [
                    "TRUNCATE ",
                    "TRUNCATE TABLE ",
                    "/* c */ truncate table ",
                    "/*!50000 TRUNCATE */ ",
                ] {
                    let sql = format!("{head}{name}{tail}");
                    assert_eq!(
                        truncate_target(&sql, "shop", m),
                        Some(want.clone()),
                        "{sql}"
                    );
                }
                for head in ["DROP TABLE ", "drop table if exists "] {
                    let sql = format!("{head}{name}{tail}");
                    assert_eq!(
                        drop_table_targets(&sql, "shop", m),
                        Some(vec![Some(want.clone())]),
                        "{sql}"
                    );
                }
                for (head, rest) in [
                    ("INSERT INTO ", " VALUES (1)"),
                    ("INSERT IGNORE INTO ", " (id) VALUES (1)"),
                    ("REPLACE INTO ", " SELECT 1"),
                    ("UPDATE ", " SET v = 1"),
                    ("UPDATE LOW_PRIORITY IGNORE ", " SET v = 1"),
                    ("DELETE FROM ", " WHERE id = 1"),
                    ("DELETE QUICK FROM ", " WHERE id = 1"),
                ] {
                    let sql = format!("{head}{name}{rest}{tail}");
                    assert_eq!(
                        statement_dml_target(&sql, "shop", m),
                        Some(Some(want.clone())),
                        "{sql}"
                    );
                }
            }
        }
    }

    #[test]
    fn truncate_drop_and_statement_writes_read_double_quoted_names_as_identifiers() {
        let at = |d: &str, n: &str| (d.to_string(), n.to_string());
        for mode in [ANSI, SqlMode::default()] {
            assert_eq!(
                truncate_target("TRUNCATE \"rivet\".\"t\"", "shop", mode),
                Some(at("rivet", "t"))
            );
            assert_eq!(
                truncate_target("TRUNCATE TABLE \"t\"", "shop", mode),
                Some(at("shop", "t"))
            );
            assert_eq!(
                truncate_target("TRUNCATE \"a\"\"b\"", "shop", mode),
                Some(at("shop", "a\"b"))
            );
            assert_eq!(
                drop_table_targets(
                    "DROP TABLE IF EXISTS \"rivet\".\"t\", \"u\" RESTRICT",
                    "shop",
                    mode
                ),
                Some(vec![Some(at("rivet", "t")), Some(at("shop", "u"))])
            );
            assert_eq!(
                statement_dml_target("UPDATE \"rivet\".\"t\" SET v = 1", "shop", mode),
                Some(Some(at("rivet", "t")))
            );
            assert_eq!(
                statement_dml_target("INSERT INTO \"t\" (id) VALUES (1)", "shop", mode),
                Some(Some(at("shop", "t")))
            );
        }
    }

    #[test]
    fn a_name_that_cannot_be_read_whole_is_not_a_truncate_drop_or_write_target() {
        let m = SqlMode::default();
        for sql in [
            "TRUNCATE",
            "TRUNCATE TABLE",
            "TRUNCATE `unclosed",
            "TRUNCATE a b",
            "TRUNCATE a, b",
            "TRUNCATE a.b.c",
            "TRUNCATE .t",
            "TRUNCATE a.",
        ] {
            assert_eq!(truncate_target(sql, "shop", m), None, "{sql}");
        }
        assert_eq!(
            drop_table_targets("DROP TABLE", "shop", m),
            Some(vec![None])
        );
        assert_eq!(
            drop_table_targets("DROP TABLE `unclosed", "shop", m),
            Some(vec![None])
        );
        assert_eq!(
            drop_table_targets("DROP TABLE a, b c", "shop", m),
            Some(vec![Some(("shop".to_string(), "a".to_string())), None])
        );
        assert_eq!(
            drop_table_targets("DROP TABLE restrict", "shop", m),
            Some(vec![Some(("shop".to_string(), "restrict".to_string()))])
        );
        assert_eq!(
            drop_table_targets("DROP TEMPORARY TABLE a", "shop", m),
            None
        );
        assert_eq!(statement_dml_target("UPDATE", "shop", m), None);
        assert_eq!(statement_dml_target("UPDATE (", "shop", m), Some(None));
        assert_eq!(
            statement_dml_target("UPDATE a,b SET v = 1", "shop", m),
            Some(None)
        );
    }

    #[test]
    fn the_rename_refusal_names_the_table_the_cause_and_the_rebaseline() {
        let said = column_rename_refusal_message("shop", "orders");
        assert!(
            said.starts_with("mysql cdc: `shop.orders` had a column renamed"),
            "{said}"
        );
        assert!(
            said.contains("GRANT SELECT on the column's new name"),
            "{said}"
        );
        assert!(
            said.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{said}"
        );
        assert!(column_rename_refusal_message("a", "b").contains("`a.b`"));
    }

    #[test]
    fn an_executable_comment_is_statement_text_and_every_other_comment_is_a_space() {
        for (sql, want) in [
            ("", ""),
            ("plain", "plain"),
            ("a/* c */b", "a b"),
            ("/*!80000 REVOKE x */", "  REVOKE x  "),
            ("/*!ALTER*/ t", " ALTER  t"),
            ("/*!*/", "  "),
            ("/*!50000*/", "  "),
            ("/*a*//*!b*/", "  b "),
            ("/* a /* b */ c */", "  c */"),
            ("x /*!80000 DROP", "x   DROP"),
            ("x /* y", "x  "),
            ("\u{e9}/*\u{fc}*/\u{f6}", "\u{e9} \u{f6}"),
            ("/*!80000 \u{540d} */", "  \u{540d}  "),
            ("a /*!80000 b */ c /* d */ e", "a   b   c   e"),
        ] {
            assert_eq!(
                crate::mysql::statement::executable_text(sql, SqlMode::default()),
                want,
                "{sql:?}"
            );
        }
    }

    fn fde() -> mysql_common::binlog::events::FormatDescriptionEvent<'static> {
        mysql_common::binlog::events::FormatDescriptionEvent::new(
            mysql_common::binlog::consts::BinlogVersion::Version4,
        )
    }

    fn parsed<
        'a,
        T: mysql_common::proto::MyDeserialize<'a, Ctx = mysql_common::binlog::BinlogCtx<'a>>,
    >(
        raw: &'a [u8],
        fde: &'a mysql_common::binlog::events::FormatDescriptionEvent<'a>,
        event_type: mysql_common::binlog::consts::EventType,
    ) -> T {
        let ctx = mysql_common::binlog::BinlogCtx::new(
            raw.len(),
            fde,
            crate::mysql::fake_server::event_type_byte(event_type),
        );
        T::deserialize(ctx, &mut mysql_common::io::ParseBuf(raw)).expect("an event")
    }

    fn table_map_event(id: u64, db: &str, table: &str) -> TableMapEvent<'static> {
        let mut raw = id.to_le_bytes()[..6].to_vec();
        raw.extend([0, 0, u8::try_from(db.len()).unwrap()]);
        raw.extend(db.as_bytes());
        raw.extend([0, u8::try_from(table.len()).unwrap()]);
        raw.extend(table.as_bytes());
        raw.extend([0, 1, 3, 0, 0]);
        let fde = fde();
        parsed::<TableMapEvent<'_>>(
            &raw,
            &fde,
            mysql_common::binlog::consts::EventType::TABLE_MAP_EVENT,
        )
        .into_owned()
    }

    fn rows_event(id: u64) -> EventData<'static> {
        let mut raw = id.to_le_bytes()[..6].to_vec();
        raw.extend([0, 0, 2, 0, 1, 1, 0, 1, 0, 0, 0]);
        let fde = fde();
        let write = parsed::<mysql::binlog::events::WriteRowsEvent<'_>>(
            &raw,
            &fde,
            mysql_common::binlog::consts::EventType::WRITE_ROWS_EVENT,
        );
        assert_eq!(write.table_id(), id);
        EventData::RowsEvent(RowsEventData::WriteRowsEvent(write.into_owned()))
    }

    fn mapped_of(tables: &[(u64, &str, &str)]) -> HashMap<u64, CachedTableMap> {
        tables
            .iter()
            .map(|(id, db, table)| {
                let tme = table_map_event(*id, db, table);
                (*id, (std::sync::Arc::new(tme), None, None, None))
            })
            .collect()
    }

    fn query_event(sql: &'static [u8]) -> Option<EventData<'static>> {
        Some(EventData::QueryEvent(
            QueryEvent::new(&b""[..], &b"rivet"[..]).with_query(sql),
        ))
    }

    #[test]
    fn the_test_events_carry_the_table_and_the_name_the_decision_reads() {
        let tme = table_map_event(300, "shop", "orders");
        assert_eq!(
            (tme.table_id(), tme.database_name().into_owned()),
            (300, "shop".to_string())
        );
        assert_eq!(tme.table_name(), "orders");
    }

    #[test]
    fn a_pending_grants_re_read_waits_past_statements_the_frame_and_session_events() {
        let (mapped, configured) = (HashMap::new(), vec!["orders".to_string()]);
        let due =
            |data: &Option<EventData<'_>>| grants_re_read_due(true, data, &mapped, &configured);
        for waits in [
            query_event(b"GRANT SELECT ON t TO u"),
            query_event(b"BEGIN"),
            query_event(b"COMMIT"),
            Some(EventData::XidEvent(mysql::binlog::events::XidEvent {
                xid: 1,
            })),
            Some(EventData::HeartbeatEvent),
            Some(EventData::IgnorableEvent(Vec::new().into())),
            Some(EventData::XaPrepareLogEvent(Vec::new().into())),
        ] {
            assert!(!due(&waits), "{waits:?}");
        }
        assert!(due(&None));
        assert!(due(&Some(EventData::UnknownEvent)));
        assert!(due(&Some(EventData::StopEvent)));
    }

    #[test]
    fn a_pending_grants_re_read_waits_past_the_events_that_precede_a_statement_or_a_row_write() {
        let (mapped, configured) = (HashMap::new(), vec!["orders".to_string()]);
        let due =
            |data: &Option<EventData<'_>>| grants_re_read_due(true, data, &mapped, &configured);
        let fde = fde();
        let rows_query =
            mysql::binlog::events::RowsQueryEvent::new(&b"INSERT INTO other VALUES (1)"[..]);
        let intvar = mysql::binlog::events::IntvarEvent::new(
            mysql_common::binlog::consts::IntvarEventType::INSERT_ID_EVENT,
            7,
        );
        let rand_raw = [1u8; 16];
        let rand = parsed::<mysql::binlog::events::RandEvent>(
            &rand_raw,
            &fde,
            mysql_common::binlog::consts::EventType::RAND_EVENT,
        );
        let user_raw = [1, 0, 0, 0, b'v', 1];
        let user_var = parsed::<mysql::binlog::events::UserVarEvent<'_>>(
            &user_raw,
            &fde,
            mysql_common::binlog::consts::EventType::USER_VAR_EVENT,
        );
        assert!(
            !due(&Some(EventData::RowsQueryEvent(rows_query))),
            "rows query"
        );
        assert!(!due(&Some(EventData::IntvarEvent(intvar))), "intvar");
        assert!(!due(&Some(EventData::RandEvent(rand))), "rand");
        assert!(
            !due(&Some(EventData::UserVarEvent(user_var.into_owned()))),
            "user var"
        );
    }

    #[test]
    fn a_pending_grants_re_read_is_taken_before_a_table_map_of_a_captured_table_only() {
        let mapped = HashMap::new();
        let map =
            |db: &str, table: &str| Some(EventData::TableMapEvent(table_map_event(9, db, table)));
        let due = |configured: &[&str], data: &Option<EventData<'_>>| {
            let configured: Vec<String> = configured.iter().map(|c| c.to_string()).collect();
            grants_re_read_due(true, data, &mapped, &configured)
        };
        assert!(due(&["shop.orders"], &map("shop", "orders")), "captured");
        assert!(
            !due(&["shop.orders"], &map("shop", "audit_log")),
            "foreign table"
        );
        assert!(
            !due(&["shop.orders"], &map("archive", "orders")),
            "same name in another database"
        );
        assert!(
            due(&["audit_log", "shop.orders"], &map("shop", "orders")),
            "the second configured table"
        );
        assert!(
            due(&["orders"], &map("archive", "orders")),
            "a bare name matches in any database"
        );
        assert!(!due(&[], &map("shop", "orders")), "nothing captured");
    }

    #[test]
    fn a_pending_grants_re_read_is_taken_before_a_rows_event_of_a_captured_table_only() {
        let configured = vec!["shop.orders".to_string()];
        let mapped = mapped_of(&[
            (1, "shop", "orders"),
            (2, "shop", "audit_log"),
            (3, "archive", "orders"),
        ]);
        let due = |id: u64| grants_re_read_due(true, &Some(rows_event(id)), &mapped, &configured);
        assert!(due(1), "captured");
        assert!(!due(2), "foreign table");
        assert!(!due(3), "same name in another database");
        assert!(!due(99), "a table id no table map described");
    }

    #[test]
    fn no_grants_re_read_is_due_when_none_is_pending() {
        let configured = vec!["shop.orders".to_string()];
        let mapped = mapped_of(&[(1, "shop", "orders")]);
        let map = Some(EventData::TableMapEvent(table_map_event(
            1, "shop", "orders",
        )));
        for data in [
            map,
            Some(rows_event(1)),
            None,
            Some(EventData::UnknownEvent),
        ] {
            assert!(
                !grants_re_read_due(false, &data, &mapped, &configured),
                "{data:?}"
            );
        }
    }

    #[test]
    fn an_opaque_json_leaf_is_refused_naming_the_table_and_every_undecodable_column() {
        let names = vec!["id".to_string(), "doc".to_string()];
        assert_eq!(opaque_json_poison(&[], &names, "shop", "orders"), None);
        let text = opaque_json_poison(&[1, 7], &names, "shop", "orders").unwrap();
        assert!(
            text.starts_with(
                "mysql cdc: shop.orders: column(s) [doc, column 7] hold a JSON document with an OPAQUE leaf"
            ),
            "{text}"
        );
        assert!(
            text.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{text}"
        );
    }

    #[test]
    fn a_drop_table_names_every_table_it_removes() {
        let t = |sql: &str| drop_table_targets(sql, "shop", SqlMode::default());
        let at = |d: &str, n: &str| Some((d.to_string(), n.to_string()));
        assert_eq!(
            t("DROP TABLE `orders` /* generated by server */"),
            Some(vec![at("shop", "orders")])
        );
        assert_eq!(
            t("drop table if exists a, `b`.`c`, `odd, name`"),
            Some(vec![at("shop", "a"), at("b", "c"), at("shop", "odd, name")])
        );
        assert_eq!(
            t("DROP TABLE orders CASCADE"),
            Some(vec![at("shop", "orders")])
        );
        assert_eq!(t("DROP DATABASE shop"), None);
        assert_eq!(t("DROP TABLESPACE ts"), None);
        assert_eq!(t("TRUNCATE orders"), None);
    }

    #[test]
    fn only_a_replica_that_does_not_relog_is_refused() {
        assert!(replica_relog_refusal(true, Some("0")).is_err());
        assert!(replica_relog_refusal(true, Some("OFF")).is_err());
        assert!(replica_relog_refusal(true, Some("1")).is_ok());
        assert!(
            replica_relog_refusal(false, Some("0")).is_ok(),
            "a primary needs no re-logging"
        );
        assert!(
            replica_relog_refusal(true, None).is_ok(),
            "an unreadable setting must not block a source that may be fine"
        );
    }

    #[test]
    fn a_statement_logged_dml_names_the_table_it_writes() {
        let t = |sql: &str| statement_dml_target(sql, "shop", SqlMode::default());
        let at = |d: &str, n: &str| Some(Some((d.to_string(), n.to_string())));
        assert_eq!(t("INSERT INTO orders VALUES (1)"), at("shop", "orders"));
        assert_eq!(
            t("insert ignore into rivet.orders(id) values (1)"),
            at("rivet", "orders")
        );
        assert_eq!(
            t("/* app */ REPLACE INTO `odd name` VALUES (1)"),
            at("shop", "odd name"),
            "a quoted name is read whole, spaces and all"
        );
        assert_eq!(t("UPDATE `odd, name` SET v = 1"), at("shop", "odd, name"));
        assert_eq!(
            t("UPDATE `a`.`b`.`c` SET v = 1"),
            at("a", "b"),
            "a third part is not read"
        );
        assert_eq!(t("UPDATE `unclosed SET v = 1"), Some(None));
        assert_eq!(t("UPDATE orders , items SET v = 1"), Some(None));
        assert_eq!(t("DELETE"), None);
        assert_eq!(t("UPDATE `a`.`b` SET v = 1"), at("a", "b"));
        assert_eq!(t("DELETE FROM orders WHERE id = 1"), at("shop", "orders"));
        assert_eq!(
            t("UPDATE orders, items SET v = 1"),
            Some(None),
            "multi-table is unknown"
        );
        assert_eq!(t("LOAD DATA INFILE 'x' INTO TABLE orders"), Some(None));
        assert_eq!(t("BEGIN"), None);
        assert_eq!(t("COMMIT"), None);
        assert_eq!(
            t("CREATE TABLE orders (id INT)"),
            None,
            "DDL is not row data"
        );
        assert_eq!(t("TRUNCATE orders"), None, "TRUNCATE has its own refusal");
    }

    /// MySQL's TRUNCATE parser had ZERO offline coverage while the evidence matrix claimed it was graded by `a_mysql_truncate_statement_resolves_the_table_it_names`.
    #[test]
    fn a_mysql_truncate_statement_resolves_the_table_it_names() {
        let t = |sql: &str| truncate_target(sql, "shop", SqlMode::default());

        assert_eq!(t("TRUNCATE orders"), Some(("shop".into(), "orders".into())));
        assert_eq!(
            t("TRUNCATE TABLE orders"),
            Some(("shop".into(), "orders".into())),
            "the optional TABLE keyword is not part of the name"
        );
        assert_eq!(
            t("truncate table Orders;"),
            Some(("shop".into(), "Orders".into())),
            "the keyword is case-insensitive and the trailing semicolon is not a token; \
             the NAME's case is preserved because MySQL table names can be \
             case-sensitive depending on lower_case_table_names"
        );

        assert_eq!(
            t("TRUNCATE archive.orders"),
            Some(("archive".into(), "orders".into())),
            "an explicit database must win over the event's — routing it to `shop` \
             would refuse the wrong export, or none"
        );
        assert_eq!(
            t("TRUNCATE TABLE `archive`.`odd name`"),
            Some(("archive".into(), "odd name".into())),
            "backticks are quoting, not part of the identifier"
        );

        assert_eq!(
            t("TRUNCATE TABLE orders /* xid=42 */"),
            Some(("shop".into(), "orders".into()))
        );
        assert_eq!(
            t("/* app='api' */ TRUNCATE TABLE orders"),
            Some(("shop".into(), "orders".into()))
        );

        for not_one in [
            "DELETE FROM orders",
            "DROP TABLE orders",
            "TRUNCATE",
            "TRUNCATE TABLE",
            "SELECT 'TRUNCATE orders'",
            "CREATE TABLE truncate_log(id int)",
        ] {
            assert_eq!(t(not_one), None, "{not_one} is not a truncate of a table");
        }

        assert_eq!(
            t("TRUNCATE TABLE a, b"),
            None,
            "MySQL does not accept a list here, and inventing an answer for an \
             unrecognised shape is how a reader refuses an export it should not"
        );

        assert_eq!(
            t("TRUNCATE TABLE `odd.name`"),
            Some(("shop".into(), "odd.name".into())),
            "a quoted dot is a character in the identifier"
        );
        assert_eq!(
            t("TRUNCATE TABLE `db.x`.`t.y`"),
            Some(("db.x".into(), "t.y".into())),
            "...and the qualifier splits on the dot BETWEEN the quoted parts"
        );
        assert_eq!(
            t("TRUNCATE TABLE `we``ird`"),
            Some(("shop".into(), "we`ird".into()))
        );
        assert_eq!(t("TRUNCATE TABLE `unclosed"), None);
    }

    /// Any `binlog_row_metadata` but FULL (or none at all) is refused, and the text names the fix and the order.
    #[test]
    fn row_metadata_other_than_full_is_refused_with_the_sql_fix_and_the_recovery_order() {
        assert_eq!(MysqlChangeStream::row_metadata_refusal(Some("FULL")), None);
        assert_eq!(MysqlChangeStream::row_metadata_refusal(Some("full")), None);
        for m in [Some("MINIMAL"), Some("minimal"), Some("NO_LOG"), None] {
            let why = MysqlChangeStream::row_metadata_refusal(m)
                .unwrap_or_else(|| panic!("{m:?} carries no column names and must be refused"));
            assert!(why.contains("binlog_row_metadata"), "{why}");
            assert!(
                why.contains("`SET PERSIST binlog_row_metadata = FULL;`"),
                "{why}"
            );
            assert!(why.contains("by POSITION"), "{why}");
            assert!(
                why.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
                "the recovery must anchor FIRST, then re-snapshot: {why}"
            );
        }
        assert!(
            MysqlChangeStream::row_metadata_refusal(Some("MINIMAL"))
                .unwrap()
                .contains("binlog_row_metadata = MINIMAL")
        );
    }

    /// Only ER_UNKNOWN_SYSTEM_VARIABLE (a pre-8.0.1 server) reads as unset; any other error stays an error.
    #[test]
    fn only_an_unknown_variable_error_reads_as_an_unset_row_metadata() {
        let err = |code| {
            Err(mysql::Error::MySqlError(mysql::MySqlError {
                state: "HY000".into(),
                message: "x".into(),
                code,
            }))
        };
        let read = MysqlChangeStream::row_metadata_or_legacy;
        assert_eq!(read(err(1193)).unwrap(), None);
        assert!(
            read(err(1227)).is_err(),
            "a permission error is not an old server"
        );
        assert_eq!(read(Ok(Some("FULL".into()))).unwrap(), Some("FULL".into()));
    }

    /// A nameless rows event is refused as UNDECODABLE, naming the table and the binlog position.
    #[test]
    fn a_nameless_rows_event_refusal_names_table_position_and_code() {
        let err = nameless_rows_refusal("shop", "orders", "binlog.000007", 4321);
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_UNDECODABLE")
        );
        let text = err.to_string();
        assert!(text.contains("`shop`.`orders`"), "{text}");
        assert!(text.contains("binlog.000007:4321"), "{text}");
        assert!(text.contains("binlog_row_metadata = MINIMAL"), "{text}");
        assert!(
            text.contains("`SET PERSIST binlog_row_metadata = FULL;`"),
            "{text}"
        );
    }

    /// The MySQL routing guard's decision surface.
    #[test]
    fn a_non_base_relation_is_refused_and_a_base_table_is_not() {
        assert_eq!(
            classify_mysql_routing("rivet.orders", Some("BASE TABLE")),
            MysqlRoutingVerdict::Routable,
            "an ordinary table must stay routable — refusing it would break every config"
        );
        assert_eq!(
            classify_mysql_routing("rivet.orders", Some("base table")),
            MysqlRoutingVerdict::Routable,
            "TABLE_TYPE casing is not something to depend on"
        );
        assert_eq!(
            classify_mysql_routing("rivet.orders", None),
            MysqlRoutingVerdict::Routable,
            "an absent catalog row is the schema probe's error to report, not this \
             guard's — two errors for one cause is worse than one"
        );

        let MysqlRoutingVerdict::Never(why) =
            classify_mysql_routing("rivet.orders_v", Some("VIEW"))
        else {
            panic!("a VIEW can never be routed — the binlog names its BASE table");
        };
        assert!(
            why.contains("rivet.orders_v") && why.contains("VIEW"),
            "the refusal must name the relation and what it is: {why}"
        );
        assert!(
            why.contains("base table(s)"),
            "it must say what to capture instead: {why}"
        );
        assert!(
            why.contains("NOT lost"),
            "MySQL binlog retention is reader-independent, so this IS recoverable by \
             deleting the checkpoint — saying so is the difference between a config \
             fix and a re-snapshot the operator does not need: {why}"
        );
        assert!(matches!(
            classify_mysql_routing("x", Some("SYSTEM VIEW")),
            MysqlRoutingVerdict::Never(_)
        ));
    }

    /// The refusal of an XA branch names the first captured table it changed, and nothing for a branch of other tables.
    #[test]
    fn an_open_transaction_remembers_the_first_captured_table_it_changed() {
        let cfg = ["orders".to_string(), "users".to_string()];
        let pair = |t: &str| Some(("rivet".to_string(), t.to_string()));
        assert_eq!(first_captured(None, "rivet", "audit", &cfg), None);
        assert_eq!(
            first_captured(None, "rivet", "orders", &cfg),
            pair("orders")
        );
        let first = pair("orders");
        assert_eq!(
            first_captured(first, "rivet", "users", &cfg),
            pair("orders")
        );
        assert_eq!(
            first_captured(pair("orders"), "rivet", "audit", &cfg),
            pair("orders")
        );
    }

    /// The refusal message IS the remediation — an operator has nothing else to go on.
    #[test]
    fn an_undecodable_event_fails_only_the_runs_that_capture_that_table() {
        let cfg = vec!["rivet.orders".to_string()];

        assert!(
            undecodable_event_is_ours(Some(("rivet", "orders")), &cfg),
            "our own table must refuse — skipping loses the change while the \
             transaction commits and the checkpoint advances past it"
        );
        assert!(
            !undecodable_event_is_ours(Some(("rivet", "audit")), &cfg),
            "another table must NOT fail this run: the routing filter would have \
             dropped it anyway, so refusing turns one PARTIAL_JSON table into a \
             server-wide outage"
        );
        assert!(
            undecodable_event_is_ours(None, &cfg),
            "an UNRESOLVED table must refuse — guessing 'not mine' with no TABLE_MAP \
             is the silent drop this path exists to prevent"
        );
        assert!(
            undecodable_event_is_ours(Some(("rivet", "audit")), &[]),
            "`rivet cdc` with no --table captures whatever the stream emits, so \
             every event is ours"
        );
        assert!(
            undecodable_event_is_ours(Some(("otherdb", "orders")), &["orders".to_string()]),
            "a bare config name matches any schema, like sink::table_matches"
        );
    }

    #[test]
    fn an_undecodable_rows_event_refusal_names_the_cause_and_the_way_out() {
        let v1 = undecodable_rows_refusal_message(UndecodableRows::V1);
        assert!(v1.contains("v1 rows event"), "must name the variant: {v1}");
        assert!(v1.contains("MariaDB"), "must name who emits it: {v1}");

        let partial = undecodable_rows_refusal_message(UndecodableRows::PartialJson);
        assert!(
            partial.contains("binlog_row_value_options"),
            "must name the SETTING to change, not just the symptom: {partial}"
        );

        for msg in [&v1, &partial] {
            assert!(
                msg.contains("re-read"),
                "must say the un-acked span is re-read — an operator who believes the data \
                 is already gone has no reason to fix the source and re-run: {msg}"
            );
            assert!(
                msg.contains("checkpoint advances"),
                "must say WHY silence was unacceptable: the surrounding transaction \
                 commits and the checkpoint moves past the dropped rows: {msg}"
            );
        }
    }

    /// `Xid` is written only by a transactional engine's own commit.
    #[test]
    fn a_commit_query_closes_a_transaction_but_a_prepare_does_not() {
        for yes in [
            "COMMIT",
            "commit",
            "  COMMIT ;",
            "XA COMMIT 'x1'",
            "xa commit 0x01",
        ] {
            assert!(
                is_commit_statement(yes),
                "`{yes}` must close the transaction"
            );
        }
        for no in [
            "BEGIN",
            "XA START 'x1'",
            "XA PREPARE 'x1'",
            "XA ROLLBACK 'x1'",
            "ROLLBACK",
            "SAVEPOINT s1",
            "COMMIT_LOG_ENTRY",
            "INSERT INTO commit VALUES (1)",
        ] {
            assert!(
                !is_commit_statement(no),
                "`{no}` must NOT release a transaction — releasing an uncommitted or \
                 unrelated statement publishes rows that may never be committed"
            );
        }
    }

    use super::*;
    use crate::mysql::cdc;
    use mysql::Opts;

    /// The compression guard's decision, offline.
    #[test]
    fn binlog_compression_is_recognized_in_both_renderings_and_fails_open() {
        for on in ["1", "ON", "on", " on ", "TRUE"] {
            assert!(binlog_compression_is_on(Some(on)), "{on:?} means ON");
        }
        for off in ["0", "OFF", "off", "", "NONE", "ZSTD_unexpected"] {
            assert!(
                !binlog_compression_is_on(Some(off)),
                "{off:?} must not block"
            );
        }
        assert!(
            !binlog_compression_is_on(None),
            "no such variable (pre-8.0.20 / MariaDB) is not a compressed source"
        );
    }

    /// The predicate above says what the reply MEANS.
    #[test]
    fn compression_refusal_blocks_a_compressed_binlog_and_only_that() {
        let err = compression_refusal(Some("ON")).expect_err("ON must refuse");
        let msg = err.to_string();
        assert!(
            msg.contains("binlog_transaction_compression") && msg.contains("capture NOTHING"),
            "the refusal must name the setting and the harm: {msg}"
        );
        for ok in [Some("OFF"), Some("0"), Some(""), None] {
            assert!(
                compression_refusal(ok).is_ok(),
                "{ok:?} is not a compressed binlog — the run must proceed"
            );
        }
    }

    /// #200-2: the open-time guard is not the whole story.
    #[test]
    fn compressed_payload_refusal_names_the_setting_and_the_harm() {
        let msg = compressed_payload_refusal().to_string();
        assert!(
            msg.contains("Transaction_payload_event")
                && msg.contains("binlog_transaction_compression")
                && msg.contains("capture NOTHING"),
            "the stream-time refusal must name the event, the setting, and the harm: {msg}"
        );
    }

    const URL: &str = "mysql://rivet:rivet@127.0.0.1:3307/rivet";

    #[test]
    fn commit_past_bound_matrix() {
        let bound = ("binlog.000042".to_string(), 1000u64);
        assert!(!commit_past_bound("binlog.000099", u64::MAX, None));
        assert!(!commit_past_bound("binlog.000042", 999, Some(&bound)));
        assert!(!commit_past_bound("binlog.000042", 1000, Some(&bound)));
        assert!(commit_past_bound("binlog.000042", 1001, Some(&bound)));
        assert!(!commit_past_bound("binlog.000041", u64::MAX, Some(&bound)));
        assert!(commit_past_bound("binlog.000043", 4, Some(&bound)));
        let wide = ("mysql-bin.999999".to_string(), 1000u64);
        assert!(commit_past_bound("mysql-bin.1000000", 4, Some(&wide)));
        assert!(!commit_past_bound("mysql-bin.999999", 500, Some(&wide)));
        assert!(!commit_past_bound("garbage", 99, Some(&bound)));
        assert!(!commit_past_bound(
            "binlog.000042",
            99,
            Some(&("garbage".to_string(), 0))
        ));
    }

    /// The dump thread must outlive a long store flush.
    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn the_binlog_dump_session_outlives_a_long_flush() {
        let _stream =
            MysqlChangeStream::open_from_current(URL, 4250, DrainMode::Continuous, None, &[])
                .unwrap();
        let mut c =
            Conn::new(Opts::from_url("mysql://root:rivet@127.0.0.1:3307/rivet").unwrap()).unwrap();
        let seen: Option<u32> = c
            .query_first(
                "SELECT CAST(v.VARIABLE_VALUE AS UNSIGNED) \
                 FROM performance_schema.threads t \
                 JOIN performance_schema.variables_by_thread v USING (THREAD_ID) \
                 WHERE t.PROCESSLIST_COMMAND LIKE 'Binlog Dump%' \
                   AND v.VARIABLE_NAME = 'net_write_timeout' \
                 ORDER BY t.THREAD_ID DESC LIMIT 1",
            )
            .unwrap();
        assert_eq!(
            seen,
            Some(DUMP_WRITE_TIMEOUT_SECS),
            "the dump thread runs on the server default, so a flush longer than it kills the stream"
        );
    }

    /// A server or account that cannot say is an unknown; a read that was cut off is an error, never a no.
    #[test]
    fn an_open_check_the_server_cut_off_is_an_error_and_one_it_cannot_answer_is_unknown() {
        let said = |code: u16, state: &str| {
            answer_or_unknown::<String>(Err(mysql::Error::MySqlError(mysql::error::MySqlError {
                state: state.into(),
                message: "said".into(),
                code,
            })))
        };
        for (code, state) in [
            (1064, "42000"),
            (1227, "42000"),
            (1142, "42000"),
            (1193, "HY000"),
        ] {
            assert!(said(code, state).unwrap().is_none(), "{code}");
        }
        for (code, state) in [(3024, "HY000"), (1317, "70100"), (1205, "HY000")] {
            let err = said(code, state).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some(crate::error::codes::SOURCE_QUERY_FAILED.id),
                "{code}"
            );
        }
    }

    /// The clock and the case rule are the server's own words, and a refused question is an error under a code.
    #[test]
    fn the_clock_and_the_case_rule_are_what_the_server_says() {
        use crate::mysql::fake_server::scripted;
        let conn = |url: String| crate::mysql::dial_conn(&url, None).unwrap();
        let utc = |url| MysqlChangeStream::keeps_utc(&mut conn(url));
        let folds = |url| MysqlChangeStream::folds_names_on(&mut conn(url));
        assert!(utc(scripted(&[("system_time_zone", Ok(&["SYSTEM", "UTC"]))])).unwrap());
        assert!(!utc(scripted(&[("system_time_zone", Ok(&["CET", "UTC"]))])).unwrap());
        assert!(folds(scripted(&[("lower_case_table_names", Ok(&["1"]))])).unwrap());
        assert!(!folds(scripted(&[("lower_case_table_names", Ok(&["0"]))])).unwrap());
        let clock = utc(scripted(&[("system_time_zone", Err(PRIVILEGE_MISSING))]));
        let case = folds(scripted(&[(
            "lower_case_table_names",
            Err(PRIVILEGE_MISSING),
        )]));
        for refused in [clock, case] {
            crate::error::assert_coded(&refused.unwrap_err(), "RIVET_SOURCE_QUERY_FAILED", 1);
        }
    }

    /// The identity, the containment of a GTID set and the event at a commit are what the server answers.
    #[test]
    fn the_identity_the_gtid_check_and_the_commit_event_are_the_servers_answers() {
        use crate::mysql::fake_server::{preparing, scripted};
        let conn = |url: String| crate::mysql::dial_conn(&url, None).unwrap();
        let mut c = conn(scripted(&[
            ("@@server_uuid", Ok(&["u-1"])),
            ("@@gtid_executed", Ok(&["u-1:1-5"])),
        ]));
        let identity = MysqlChangeStream::server_identity(&mut c).unwrap();
        assert_eq!(identity, ("u-1".to_string(), "u-1:1-5".to_string()));

        for (said, contained) in [("1", true), ("0", false)] {
            let mut c = conn(preparing(2, said));
            let mut ask = |set| MysqlChangeStream::gtid_is_contained(&mut c, set, "u-1:1-5");
            assert_eq!(ask("u-1:1-3").unwrap(), Some(contained));
            assert_eq!(ask("").unwrap(), None);
        }

        let mut c = conn(scripted(&[(
            "SHOW BINLOG EVENTS IN 'b.1' FROM 120 LIMIT 1",
            Ok(&["b.1", "120", "Xid", "1", "151", "COMMIT /* xid=9 */"]),
        )]));
        let commit = serde_json::json!({ "at": 120 });
        let mut at = |commit| MysqlChangeStream::event_at(&mut c, "b.1", commit).unwrap();
        assert_eq!(
            at(Some(&commit)),
            Ok(Some(BinlogEventAt {
                pos: 120,
                kind: "Xid".to_string(),
                end: 151,
                info: "COMMIT /* xid=9 */".to_string(),
            }))
        );
        assert_eq!(at(None), Ok(None));
    }

    /// The connection's own database is the server's answer, empty for a URL without one.
    #[test]
    fn the_own_database_is_what_the_server_says() {
        for (answer, own_db) in [(Some("shop"), "shop"), (None, "")] {
            let url = crate::mysql::fake_server::answering("DATABASE()", answer);
            let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
            assert_eq!(MysqlChangeStream::own_db_on(&mut conn).unwrap(), own_db);
        }
    }

    /// A bare name whose lookup the server does not answer is an error; a qualified one is not looked up.
    #[test]
    fn a_bare_name_the_server_does_not_look_up_is_an_error() {
        let url = crate::mysql::fake_server::answering("nothing", None);
        let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
        let mut databases =
            |name: &str| MysqlChangeStream::bare_name_databases(&mut conn, "db", &[name.into()]);
        assert!(databases("db.t").unwrap().is_empty());
        assert!(databases("t").is_err());
    }

    /// Live: every question of the open, asked on a session the server has killed, stops the open.
    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn live_no_question_of_the_open_reads_a_killed_session_as_a_no() {
        type Question = fn(&mut Conn) -> Result<()>;
        let questions: [(&str, Question); 6] = [
            ("row image", |c| {
                MysqlChangeStream::row_image_on(c).map(drop)
            }),
            ("compression", refuse_compressed_binlog),
            ("replica re-log", refuse_replica_without_relog),
            ("own database", |c| {
                MysqlChangeStream::own_db_on(c).map(drop)
            }),
            ("bare name", |c| {
                MysqlChangeStream::catalog_matches_of(c, "t").map(drop)
            }),
            ("routing", |c| {
                MysqlChangeStream::check_configured_tables_are_routable(c, &["rivet.t".into()])
            }),
        ];
        let mut admin =
            Conn::new(Opts::from_url("mysql://root:rivet@127.0.0.1:3307/rivet").unwrap()).unwrap();
        for (name, ask) in questions {
            let mut asked = Conn::new(Opts::from_url(URL).unwrap()).unwrap();
            assert!(ask(&mut asked).is_ok(), "{name}: a live session answers");
            admin
                .query_drop(format!("KILL {}", asked.connection_id()))
                .unwrap();
            assert!(ask(&mut asked).is_err(), "{name}");
        }
    }

    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn streams_typed_insert_update_delete() {
        let mut c = Conn::new(Opts::from_url(URL).unwrap()).unwrap();
        c.query_drop("DROP TABLE IF EXISTS cdc_unit").unwrap();
        c.query_drop("CREATE TABLE cdc_unit (id INT PRIMARY KEY, v INT)")
            .unwrap();

        let mut stream = MysqlChangeStream::open_from_current(
            URL,
            4243,
            DrainMode::Continuous,
            None,
            &["cdc_unit"],
        )
        .unwrap();
        c.query_drop("INSERT INTO cdc_unit VALUES (1, 10)").unwrap();
        c.query_drop("UPDATE cdc_unit SET v = 20 WHERE id = 1")
            .unwrap();
        c.query_drop("DELETE FROM cdc_unit WHERE id = 1").unwrap();

        let mut events = Vec::new();
        for ev in stream.by_ref() {
            let ev = ev.unwrap();
            if ev.table == "cdc_unit" {
                events.push(ev);
            }
            if events.len() >= 3 {
                break;
            }
        }

        let ops: Vec<ChangeOp> = events.iter().map(|e| e.op).collect();
        assert_eq!(
            ops,
            vec![ChangeOp::Insert, ChangeOp::Update, ChangeOp::Delete]
        );
        assert_eq!(
            events[0].after.as_deref(),
            Some([RivetValue::Int(1), RivetValue::Int(10)].as_slice())
        );
        assert_eq!(events[1].before.as_ref().unwrap()[1], RivetValue::Int(10));
        assert_eq!(events[1].after.as_ref().unwrap()[1], RivetValue::Int(20));
        assert!(
            events[2]
                .position
                .0
                .get("pos")
                .and_then(Json::as_u64)
                .unwrap()
                > 0
        );
    }

    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn first_run_with_zero_changes_pins_the_checkpoint_at_open() {
        let mut c = Conn::new(Opts::from_url(URL).unwrap()).unwrap();
        c.query_drop("DROP TABLE IF EXISTS cdc_idle_first").unwrap();
        c.query_drop("CREATE TABLE cdc_idle_first (id INT PRIMARY KEY, v INT)")
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("mysql.ckpt.json");

        let mut s = MysqlChangeStream::open_or_resume(
            URL,
            4245,
            Some(&ckpt),
            DrainMode::BoundedAtOpen,
            None,
            vec!["cdc_idle_first".to_string()],
            None,
            None,
        )
        .unwrap();
        assert!(
            s.by_ref()
                .map(|e| e.unwrap())
                .all(|e| e.table != "cdc_idle_first"),
            "run 1 must drain zero changes for this table"
        );
        drop(s);
        assert!(
            Position::load(&ckpt).unwrap().is_some(),
            "a first run with no prior checkpoint must pin the open position, \
             even when it captures nothing"
        );

        c.query_drop("INSERT INTO cdc_idle_first VALUES (1, 100)")
            .unwrap();

        let mut s2 = MysqlChangeStream::open_or_resume(
            URL,
            4245,
            Some(&ckpt),
            DrainMode::BoundedAtOpen,
            None,
            vec!["cdc_idle_first".to_string()],
            None,
            None,
        )
        .unwrap();
        let got = s2
            .by_ref()
            .map(|e| e.unwrap())
            .find(|e| e.table == "cdc_idle_first");
        assert!(
            got.is_some(),
            "the change between an idle run and the next run must be captured, not skipped"
        );
    }

    #[test]
    #[ignore = "live: requires docker compose mysql (binlog_format=ROW)"]
    fn resumes_from_checkpoint() {
        let mut c = Conn::new(Opts::from_url(URL).unwrap()).unwrap();
        c.query_drop("DROP TABLE IF EXISTS cdc_resume").unwrap();
        c.query_drop("CREATE TABLE cdc_resume (id INT PRIMARY KEY, v INT)")
            .unwrap();

        let mut s = MysqlChangeStream::open_from_current(
            URL,
            4244,
            DrainMode::Continuous,
            None,
            &["cdc_resume"],
        )
        .unwrap();
        c.query_drop("INSERT INTO cdc_resume VALUES (1, 100)")
            .unwrap();
        let a = s
            .by_ref()
            .map(|e| e.unwrap())
            .find(|e| e.table == "cdc_resume")
            .unwrap();
        assert_eq!(a.after.as_ref().unwrap()[0], RivetValue::Int(1));

        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("mysql.ckpt.json");
        a.position.save(&ckpt).unwrap();
        assert_eq!(Position::load(&ckpt).unwrap().as_ref(), Some(&a.position));
        drop(s);

        c.query_drop("INSERT INTO cdc_resume VALUES (2, 200)")
            .unwrap();

        let mut s2 = MysqlChangeStream::open_or_resume(
            URL,
            4244,
            Some(&ckpt),
            DrainMode::Continuous,
            None,
            vec!["cdc_resume".to_string()],
            None,
            None,
        )
        .unwrap();
        let b = s2
            .by_ref()
            .map(|e| e.unwrap())
            .find(|e| e.table == "cdc_resume")
            .unwrap();
        assert_eq!(b.op, ChangeOp::Insert);
        assert_eq!(
            b.after.as_ref().unwrap()[0],
            RivetValue::Int(2),
            "resumed stream must start after the checkpoint, not re-read A"
        );
    }

    /// #161: both directions of the pure row-image verdict, RED against an inverted/`Ok(())`-style mutant (the compression_refusal precedent).
    #[test]
    fn row_image_verdict_both_directions() {
        use crate::source::cdc::RowImage;
        assert!(matches!(
            MysqlChangeStream::row_image_verdict(Some("FULL")),
            RowImage::Whole
        ));
        assert!(matches!(
            MysqlChangeStream::row_image_verdict(Some("full")),
            RowImage::Whole
        ));
        assert!(matches!(
            MysqlChangeStream::row_image_verdict(None),
            RowImage::Whole
        ));
        for bad in ["MINIMAL", "noblob"] {
            match MysqlChangeStream::row_image_verdict(Some(bad)) {
                RowImage::Partial { why } => assert!(
                    why.contains(bad) && why.contains("Set `binlog_row_image = FULL`"),
                    "{why}"
                ),
                other @ (RowImage::Whole | RowImage::KeyOnlyDeletes { .. }) => {
                    panic!("{bad} must refuse, got {other:?}")
                }
            }
        }
    }

    #[test]
    fn a_frame_of_a_transaction_is_told_by_its_exact_text_only() {
        for frame in [
            "BEGIN",
            "COMMIT",
            "ROLLBACK",
            "XA START X'31',X'',1",
            "XA END X'31',X'',1",
            "XA PREPARE X'31',X'',1",
            "XA COMMIT X'31',X'',1",
            "XA ROLLBACK X'31',X'',1",
            "SAVEPOINT `orders`",
            "ROLLBACK TO `orders`",
        ] {
            assert!(is_transaction_control(frame.as_bytes()), "{frame}");
        }
        for text in [
            "",
            "begin",
            "commit",
            "BEGIN ",
            "COMMIT;",
            "/* x */ COMMIT",
            "BEGIN WORK",
            "XA",
            "SAVEPOINT",
            "ROLLBACK WORK",
            "GRANT SELECT ON t TO u",
            "ALTER TABLE orders ADD INDEX i (id)",
        ] {
            assert!(!is_transaction_control(text.as_bytes()), "{text}");
        }
    }

    #[test]
    fn a_statement_mentions_a_captured_table_by_its_bare_name_in_any_case_and_any_place() {
        let configured = vec!["shop.orders".to_string(), "Items".to_string()];
        let hit = |sql: &[u8]| statement_mentions(false, sql, &configured);
        for (sql, table) in [
            ("ALTER TABLE orders ADD INDEX i (id)", "shop.orders"),
            ("alter table ORDERS add index i (id)", "shop.orders"),
            ("ALTER TABLE other.Orders RENAME TO x", "shop.orders"),
            ("RENAME TABLE a TO `orders_old`", "shop.orders"),
            ("DROP TABLE /*!80000 orders */", "shop.orders"),
            ("DROP TABLE ord/**/ers, items", "Items"),
            ("DELETE x --\u{1}\n, y FROM ITEMS", "Items"),
            ("TRUNCATE neworders", "shop.orders"),
        ] {
            assert_eq!(hit(sql.as_bytes()), Some(table), "{sql}");
        }
        assert_eq!(hit(b"SAVEPOINT `orders`"), None);
        assert_eq!(hit(b"BEGIN"), None);
        assert_eq!(hit(b"CREATE TABLE ord_ers (id INT)"), None);
        assert_eq!(hit(b"GRANT SELECT ON shop.other TO u"), None);
        assert_eq!(hit(b"ALTER TABLE orde\xffrs ADD INDEX i (id)"), None);
        assert_eq!(hit(b""), None);
        assert_eq!(
            statement_mentions(false, b"ALTER TABLE orders ADD INDEX i (id)", &[]),
            None
        );
    }

    #[test]
    fn a_statement_marks_a_re_read_only_outside_a_transaction_and_outside_its_frame() {
        assert_eq!(statement_frame(false, b"BEGIN"), (true, false));
        assert_eq!(statement_frame(true, b"BEGIN"), (true, false));
        assert_eq!(statement_frame(true, b"ROLLBACK"), (false, false));
        assert_eq!(statement_frame(false, b"ROLLBACK"), (false, false));
        assert_eq!(statement_frame(true, b"COMMIT"), (true, false));
        assert_eq!(statement_frame(false, b"COMMIT"), (false, false));
        assert_eq!(statement_frame(false, b"SAVEPOINT `a`"), (false, false));
        assert_eq!(
            statement_frame(false, b"GRANT SELECT ON db.* TO u"),
            (false, true)
        );
        assert_eq!(
            statement_frame(false, b"CREATE TABLE t (id INT)"),
            (false, true)
        );
        assert_eq!(
            statement_frame(true, b"INSERT INTO t VALUES (1)"),
            (true, false)
        );
        assert_eq!(statement_frame(false, b""), (false, true));
        assert!(re_read_marked(true, true));
        assert!(!re_read_marked(true, false));
        assert!(!re_read_marked(false, true));
        assert!(!re_read_marked(false, false));
        let configured = vec!["shop.orders".to_string()];
        assert_eq!(
            mention_under_policy(
                true,
                false,
                b"ALTER TABLE ORDERS ADD INDEX i (id)",
                &configured
            ),
            Some("shop.orders")
        );
        assert_eq!(
            mention_under_policy(
                false,
                false,
                b"ALTER TABLE ORDERS ADD INDEX i (id)",
                &configured
            ),
            None
        );
        assert_eq!(
            mention_under_policy(true, false, b"SELECT 1", &configured),
            None
        );
    }

    /// Only a statement outside a transaction that may change privileges is remembered, the first one, and only when the run reads grants.
    #[test]
    fn the_first_privilege_statement_of_a_run_under_grants_is_remembered() {
        let mut watch = GrantWatch {
            readable: Some(HashMap::new()),
            ..Default::default()
        };
        watch.note_statement(b"BEGIN", "bin.1", 4);
        assert!(watch.in_transaction);
        assert_eq!(watch.pending, None);
        watch.note_statement(b"ROLLBACK", "bin.1", 5);
        watch.note_statement(b"GRANT SELECT ON db.* TO u", "bin.1", 6);
        watch.note_statement(b"REVOKE SELECT ON db.* FROM u", "bin.2", 7);
        assert!(!watch.in_transaction);
        assert_eq!(watch.pending, Some(("bin.1".to_string(), 6)));
        let mut every_column = GrantWatch::default();
        every_column.note_statement(b"GRANT SELECT ON db.* TO u", "bin.1", 6);
        assert_eq!(every_column.pending, None);
    }

    #[test]
    fn the_fold_comes_from_lower_case_table_names() {
        assert!(!folds_case(0));
        assert!(folds_case(1));
        assert!(folds_case(2));
    }

    fn refusal(policy: bool, fold: bool, raw: &[u8]) -> Option<QueryRefusal> {
        let cfg = vec!["shop.kinds".to_string(), "shop.ship".to_string()];
        let text = QueryText {
            raw,
            db: b"x",
            collation: Some(45),
        };
        query_refusal(
            policy,
            fold,
            &text,
            SqlMode::default(),
            &cfg,
            &["shop".to_string()],
        )
    }

    fn at(t: &str) -> Option<(String, String)> {
        Some(("shop".to_string(), t.to_string()))
    }

    fn refusal_in(collation: u16, fold: bool, raw: &[u8]) -> Option<QueryRefusal> {
        let cfg = vec!["shop.kinds".to_string(), "shop.ship".to_string()];
        let text = QueryText {
            raw,
            db: b"x",
            collation: Some(collation),
        };
        query_refusal(
            false,
            fold,
            &text,
            SqlMode::default(),
            &cfg,
            &["shop".to_string()],
        )
    }

    #[test]
    fn a_statement_is_read_for_the_table_it_spells_whatever_the_server_folds() {
        for fold in [false, true] {
            assert_eq!(
                refusal(false, fold, b"TRUNCATE TABLE shop.kinds"),
                Some(QueryRefusal::Truncate(at("kinds").unwrap()))
            );
            assert_eq!(
                refusal(false, fold, b"DROP TABLE shop.kinds"),
                Some(QueryRefusal::Drop(at("kinds")))
            );
            assert_eq!(
                refusal(false, fold, b"DELETE FROM shop.kinds"),
                Some(QueryRefusal::StatementWrite(at("kinds")))
            );
            assert_eq!(
                refusal(
                    false,
                    fold,
                    "TRUNCATE TABLE shop.\u{43a}\u{438}\u{43d}".as_bytes()
                ),
                None
            );
            assert_eq!(
                refusal(
                    false,
                    fold,
                    "TRUNCATE TABLE shop.\u{4e00}\u{4e8c}".as_bytes()
                ),
                None
            );
            assert_eq!(refusal(false, fold, b"TRUNCATE TABLE shop.kind"), None);
            assert_eq!(refusal(false, fold, b"TRUNCATE TABLE shop.kindsx"), None);
            assert_eq!(refusal(false, fold, b"TRUNCATE TABLE other.kinds"), None);
            assert_eq!(
                refusal(false, fold, b"ALTER TABLE shop.kinds RENAME COLUMN a TO b"),
                None
            );
            assert_eq!(
                refusal(false, fold, b"RENAME TABLE shop.kinds TO shop.z"),
                Some(QueryRefusal::TableReplaced(at("kinds")))
            );
        }
    }

    #[test]
    fn a_server_that_keeps_case_reads_another_spelling_as_another_table() {
        let kelvin = "TRUNCATE TABLE shop.\u{212a}inds";
        for raw in [
            &b"TRUNCATE TABLE shop.KINDS"[..],
            b"DROP TABLE shop.KINDS",
            b"DELETE FROM shop.KINDS",
            b"TRUNCATE TABLE SHOP.kinds",
            kelvin.as_bytes(),
        ] {
            assert_eq!(
                refusal(false, false, raw),
                None,
                "{}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn a_server_that_folds_reads_the_spellings_it_resolves_to_the_captured_table() {
        let kelvin = "\u{212a}inds";
        for raw in [
            "TRUNCATE TABLE shop.KINDS".to_string(),
            "TRUNCATE TABLE SHOP.kinds".to_string(),
            format!("TRUNCATE TABLE `shop`.`{kelvin}`"),
            format!("TRUNCATE TABLE shop.{kelvin}"),
            "TRUNCATE TABLE shop.k\u{130}nds".to_string(),
            "TRUNCATE TABLE shop.K\u{130}NDS".to_string(),
        ] {
            let got = refusal(false, true, raw.as_bytes());
            assert!(
                matches!(&got, Some(QueryRefusal::Truncate(t)) if t.1 == "kinds"),
                "{raw}: {got:?}"
            );
        }
        assert_eq!(
            refusal(false, true, b"DROP TABLE shop.KINDS"),
            Some(QueryRefusal::Drop(at("kinds")))
        );
        assert_eq!(
            refusal(false, true, b"DELETE FROM shop.KINDS WHERE id = 1"),
            Some(QueryRefusal::StatementWrite(at("kinds")))
        );
        assert_eq!(
            refusal(
                false,
                true,
                format!("DROP TABLE shop.a, shop.{kelvin}").as_bytes()
            ),
            Some(QueryRefusal::Drop(at("kinds")))
        );
    }

    #[test]
    fn a_bare_name_is_read_in_the_database_the_event_ran_in_as_the_server_folds_it() {
        let cfg = vec!["shop.kinds".to_string()];
        let run = |fold: bool, db: &[u8], raw: &[u8]| {
            let text = QueryText {
                raw,
                db,
                collation: Some(45),
            };
            query_refusal(
                false,
                fold,
                &text,
                SqlMode::default(),
                &cfg,
                &["shop".to_string()],
            )
        };
        assert_eq!(
            run(true, b"SHOP", b"TRUNCATE KINDS"),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
        assert_eq!(
            run(true, "SHOP".as_bytes(), b"DELETE FROM kinds"),
            Some(QueryRefusal::StatementWrite(at("kinds")))
        );
        assert_eq!(run(false, b"SHOP", b"TRUNCATE KINDS"), None);
        assert_eq!(
            run(false, b"shop", b"TRUNCATE kinds"),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
        assert_eq!(run(true, b"other", b"TRUNCATE KINDS"), None);
    }

    #[test]
    fn the_fold_is_the_one_the_client_character_set_spells() {
        let spelled = |bytes: &[u8]| [&b"TRUNCATE TABLE shop.k"[..], bytes, b"nds"].concat();
        let kelvin = [
            (45, &[0xE2, 0x84, 0xAA][..]),
            (33, &[0xE2, 0x84, 0xAA]),
            (63, &[0xE2, 0x84, 0xAA]),
            (248, &[0x81, 0x36, 0xBF, 0x32]),
        ];
        for (collation, bytes) in kelvin {
            let raw = [&b"TRUNCATE TABLE shop."[..], bytes, b"inds"].concat();
            assert_eq!(
                refusal_in(collation, true, &raw),
                Some(QueryRefusal::Truncate(at("kinds").unwrap())),
                "collation {collation}"
            );
        }
        let dotted = [
            (45, &[0xC4, 0xB0][..]),
            (248, &[0x81, 0x30, 0x90, 0x32]),
            (12, &[0x8F, 0xAA, 0xC4]),
            (97, &[0x8F, 0xAA, 0xC4]),
            (30, &[0xDD]),
        ];
        for (collation, bytes) in dotted {
            let raw = spelled(bytes);
            assert_eq!(
                refusal_in(collation, true, &raw),
                Some(QueryRefusal::Truncate(at("kinds").unwrap())),
                "collation {collation}"
            );
        }
        for (collation, bytes) in [
            (8, &[0xC4, 0xB0][..]),
            (8, &[0xDD]),
            (45, &[0xDD]),
            (45, &[0x8F, 0xAA, 0xC4]),
            (248, &[0xC4, 0xB0]),
            (30, &[0xC4, 0xB0]),
            (12, &[0xC4, 0xB0]),
        ] {
            assert_eq!(
                refusal_in(collation, true, &spelled(bytes)),
                None,
                "collation {collation} {bytes:02x?}"
            );
        }
    }

    #[test]
    fn a_database_dropped_with_a_captured_table_in_it_is_refused_in_the_spelling_the_server_folds()
    {
        let drop_db = |fold: bool, raw: &str| refusal(false, fold, raw.as_bytes());
        for raw in [
            "DROP DATABASE shop",
            "DROP SCHEMA shop",
            "DROP DATABASE IF EXISTS shop",
            "drop database `shop`",
            "DROP /**/ DATABASE /**/ shop",
        ] {
            for fold in [false, true] {
                assert_eq!(
                    drop_db(fold, raw),
                    Some(QueryRefusal::DropDatabase(Some("shop".to_string()))),
                    "{raw} fold={fold}"
                );
            }
        }
        for raw in [
            "DROP DATABASE SHOP",
            "DROP SCHEMA IF EXISTS `Shop`",
            "DROP DATABASE sh\u{130}p",
        ] {
            assert_eq!(drop_db(false, raw), None, "{raw}");
        }
        for raw in ["DROP DATABASE SHOP", "DROP SCHEMA IF EXISTS `Shop`"] {
            assert_eq!(
                drop_db(true, raw),
                Some(QueryRefusal::DropDatabase(Some("shop".to_string()))),
                "{raw}"
            );
        }
        for raw in [
            "DROP DATABASE other",
            "DROP DATABASE IF EXISTS shopx",
            "DROP DATABASE sho",
            "DROP TABLESPACE shop",
            "SELECT 'DROP DATABASE shop'",
            "DROP DATABASE \u{43a}\u{438}\u{43d}",
        ] {
            for fold in [false, true] {
                assert_eq!(drop_db(fold, raw), None, "{raw} fold={fold}");
            }
        }
        assert_eq!(
            drop_db(false, "DROP DATABASE `a"),
            Some(QueryRefusal::DropDatabase(None))
        );
    }

    #[test]
    fn a_database_drop_names_the_cause_the_harm_and_the_recovery() {
        let said = drop_database_refusal_message(Some("shop"));
        assert!(
            said.contains("database `shop`, which holds a captured table, was DROPped"),
            "{said}"
        );
        assert!(
            said.contains("every row the captured table held live in the destination"),
            "{said}"
        );
        assert!(
            said.contains(crate::source::cdc::checkpoint_identity::RECOVER),
            "{said}"
        );
        assert!(
            drop_database_refusal_message(None)
                .contains("a database this reader could not identify")
        );
    }

    #[test]
    fn a_partition_of_a_captured_table_that_loses_or_gains_rows_without_a_row_event_is_refused() {
        let part = |fold: bool, raw: &str| refusal(false, fold, raw.as_bytes());
        for raw in [
            "ALTER TABLE shop.kinds TRUNCATE PARTITION p0",
            "ALTER TABLE shop.kinds TRUNCATE PARTITION ALL",
            "ALTER TABLE shop.kinds DROP PARTITION p0, p1",
            "ALTER TABLE shop.kinds EXCHANGE PARTITION p0 WITH TABLE shop.swap",
            "ALTER TABLE shop.kinds EXCHANGE PARTITION p0 WITH TABLE shop.swap WITHOUT VALIDATION",
            "ALTER TABLE shop.swap EXCHANGE PARTITION p0 WITH TABLE shop.kinds",
            "alter table `shop`.`kinds` truncate partition p0",
            "ALTER TABLE shop.kinds ADD COLUMN c INT, TRUNCATE PARTITION p1",
            "ALTER TABLE shop.a EXCHANGE PARTITION p0 WITH TABLE shop.ship",
        ] {
            let got = part(false, raw);
            assert!(
                matches!(got, Some(QueryRefusal::PartitionRows(_))),
                "{raw}: {got:?}"
            );
        }
        assert_eq!(
            part(
                false,
                "ALTER TABLE shop.a EXCHANGE PARTITION p0 WITH TABLE shop.b, ADD COLUMN c INT"
            ),
            None
        );
        assert_eq!(
            part(true, "ALTER TABLE SHOP.KINDS TRUNCATE PARTITION p0"),
            Some(QueryRefusal::PartitionRows(at("kinds")))
        );
        assert_eq!(
            part(false, "ALTER TABLE SHOP.KINDS TRUNCATE PARTITION p0"),
            None
        );
        assert_eq!(
            part(true, "ALTER TABLE shop.\u{212a}inds DROP PARTITION p0"),
            Some(QueryRefusal::PartitionRows(at("kinds")))
        );
    }

    #[test]
    fn a_partition_statement_that_moves_no_rows_or_touches_no_captured_table_is_no_refusal() {
        for fold in [false, true] {
            for raw in [
                "ALTER TABLE shop.kinds REORGANIZE PARTITION p0, p1 INTO (PARTITION p01 VALUES LESS THAN (6))",
                "ALTER TABLE shop.kinds REBUILD PARTITION p0",
                "ALTER TABLE shop.kinds OPTIMIZE PARTITION p0",
                "ALTER TABLE shop.kinds ANALYZE PARTITION p0",
                "ALTER TABLE shop.kinds CHECK PARTITION p0",
                "ALTER TABLE shop.kinds ADD PARTITION (PARTITION p9 VALUES LESS THAN (99))",
                "ALTER TABLE shop.kinds DROP COLUMN note",
                "ALTER TABLE shop.kinds COMMENT = 'TRUNCATE PARTITION p0'",
                "ALTER TABLE shop.other TRUNCATE PARTITION p0",
                "ALTER TABLE shop.other DROP PARTITION p0",
                "ALTER TABLE shop.other EXCHANGE PARTITION p0 WITH TABLE shop.swap",
                "ALTER TABLE other.kinds TRUNCATE PARTITION p0",
                "SELECT 'ALTER TABLE shop.kinds TRUNCATE PARTITION p0'",
            ] {
                assert_eq!(
                    refusal(false, fold, raw.as_bytes()),
                    None,
                    "{raw} fold={fold}"
                );
            }
        }
    }

    #[test]
    fn the_client_collation_is_read_from_the_charset_status_variable() {
        let flags2 = [0u8, 1, 2, 3, 4];
        let charset = [4u8, 45, 0, 8, 0, 255, 0];
        assert_eq!(
            client_collation(&[flags2.as_slice(), &charset].concat()),
            Some(45)
        );
        assert_eq!(client_collation(&charset), Some(45));
        assert_eq!(client_collation(&flags2), None);
        assert_eq!(client_collation(&[]), None);
    }

    #[test]
    fn a_database_drop_with_text_after_the_name_is_unreadable_and_refused() {
        assert_eq!(
            refusal(false, false, b"DROP DATABASE other extra"),
            Some(QueryRefusal::DropDatabase(None))
        );
        assert_eq!(
            drop_database_target("DROP DATABASE shop extra", SqlMode::default()),
            Some(None)
        );
        assert_eq!(
            drop_database_target("DROP DATABASE shop", SqlMode::default()),
            Some(Some("shop".to_string()))
        );
        assert_eq!(
            drop_database_target("DROP DATABASE IF", SqlMode::default()),
            Some(Some("IF".to_string()))
        );
    }

    #[test]
    fn an_exchange_names_its_other_table_only_after_with_table() {
        let t = |sql: &str| partition_rows_targets(sql, "shop", SqlMode::default());
        assert_eq!(
            t("ALTER TABLE a EXCHANGE PARTITION p0 WITH TABLE b"),
            Some(vec![
                Some(("shop".to_string(), "a".to_string())),
                Some(("shop".to_string(), "b".to_string()))
            ])
        );
        assert_eq!(
            t("ALTER TABLE a EXCHANGE PARTITION p0 BOGUS TABLE b"),
            Some(vec![Some(("shop".to_string(), "a".to_string())), None])
        );
        assert_eq!(
            t("ALTER TABLE a EXCHANGE PARTITION p0 WITH b c"),
            Some(vec![Some(("shop".to_string(), "a".to_string())), None])
        );
    }

    #[test]
    fn a_partition_refusal_without_a_schema_names_the_bare_table() {
        let said = partition_rows_refusal_message(Some(&(String::new(), "kinds".to_string())));
        assert!(
            said.contains("captured table `kinds` had a partition"),
            "{said}"
        );
    }

    #[test]
    fn a_partition_refusal_names_the_table_the_harm_and_the_recovery() {
        let said = partition_rows_refusal_message(at("kinds").as_ref());
        assert!(
            said.contains(
                "captured table `shop.kinds` had a partition truncated, dropped or exchanged"
            ),
            "{said}"
        );
        assert!(
            said.contains("every row it took out would stay live in the destination"),
            "{said}"
        );
        assert!(
            said.contains(crate::source::cdc::checkpoint_identity::RECOVER),
            "{said}"
        );
        assert!(
            partition_rows_refusal_message(None).contains("a table this reader could not identify")
        );
    }

    #[test]
    fn the_databases_of_the_captured_tables_come_from_their_names_and_the_bare_ones_resolve() {
        let bare: HashMap<String, String> = [("kinds".to_string(), "resolved".to_string())].into();
        let cfg = vec![
            "b.t".to_string(),
            "a.t".to_string(),
            "a.u".to_string(),
            "kinds".to_string(),
            "free".to_string(),
        ];
        assert_eq!(
            captured_databases(&cfg, &bare, "own"),
            vec!["a", "b", "own", "resolved"]
        );
        assert_eq!(
            captured_databases(&cfg, &bare, ""),
            vec!["a", "b", "resolved"]
        );
        assert!(captured_databases(&[], &bare, "own").is_empty());
    }

    #[test]
    fn a_collation_nothing_is_known_of_tries_every_spelling() {
        let raw = [&b"TRUNCATE TABLE shop.k"[..], &[0xDD], b"nds"].concat();
        assert_eq!(
            refusal_in(251, true, &raw),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
        let none = QueryText {
            raw: &raw,
            db: b"x",
            collation: None,
        };
        assert_eq!(
            query_refusal(
                false,
                true,
                &none,
                SqlMode::default(),
                &["shop.kinds".to_string()],
                &[]
            ),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
    }

    #[test]
    fn under_the_policy_a_statement_naming_a_captured_table_is_refused_whatever_its_spelling() {
        let kelvin = "TRUNCATE TABLE shop.`\u{212a}inds`".as_bytes().to_vec();
        let gb18030_kelvin = [
            &b"TRUNCATE TABLE shop.`"[..],
            &[0x81, 0x36, 0xBF, 0x32],
            b"inds`",
        ]
        .concat();
        let gb18030_dotted_i = [
            &b"TRUNCATE TABLE shop.`sh"[..],
            &[0x81, 0x30, 0x90, 0x32],
            b"p`",
        ]
        .concat();
        let ujis_dotted_i = [&b"TRUNCATE TABLE shop.`sh"[..], &[0x8F, 0xAA, 0xC4], b"p`"].concat();
        for stmt in [
            kelvin,
            gb18030_kelvin,
            gb18030_dotted_i,
            ujis_dotted_i,
            b"TRUNCATE TABLE shop.KINDS".to_vec(),
            b"RENAME TABLE shop.KINDS TO shop.z".to_vec(),
            b"ALTER TABLE shop.KINDS RENAME COLUMN a TO b".to_vec(),
        ] {
            assert!(
                refusal(true, true, &stmt).is_some(),
                "{}",
                String::from_utf8_lossy(&stmt)
            );
            assert_eq!(
                refusal(true, false, &stmt).is_some(),
                stmt.is_ascii(),
                "{}",
                String::from_utf8_lossy(&stmt)
            );
        }
    }

    #[test]
    fn under_the_policy_the_reasons_come_in_order_and_a_statement_naming_no_captured_table_is_met_as_before()
     {
        let at = |t: &str| Some(("shop".to_string(), t.to_string()));
        assert_eq!(
            refusal(true, false, b"TRUNCATE TABLE shop.kinds"),
            Some(QueryRefusal::Truncate(at("kinds").unwrap()))
        );
        assert_eq!(
            refusal(true, false, b"ALTER TABLE shop.kinds RENAME COLUMN a TO b"),
            Some(QueryRefusal::ColumnRename(at("kinds").unwrap()))
        );
        assert_eq!(
            refusal(true, false, b"RENAME TABLE shop.kinds TO shop.z"),
            Some(QueryRefusal::TableRename(at("kinds")))
        );
        assert_eq!(
            refusal(true, false, b"DROP TABLE shop.kinds"),
            Some(QueryRefusal::Drop(at("kinds")))
        );
        assert_eq!(
            refusal(true, false, b"DELETE FROM shop.kinds"),
            Some(QueryRefusal::StatementWrite(at("kinds")))
        );
        assert_eq!(
            refusal(true, false, b"ALTER TABLE shop.kinds MODIFY a BIGINT"),
            Some(QueryRefusal::Mention("shop.kinds".to_string()))
        );
        assert_eq!(
            refusal(true, false, b"ALTER TABLE shop.kinds ADD INDEX i (a)"),
            None
        );
        for other in [
            &b"TRUNCATE TABLE shop.other"[..],
            b"DROP TABLE shop.other",
            b"DELETE FROM shop.other",
            b"RENAME TABLE shop.other TO shop.z",
            b"ALTER TABLE shop.other RENAME COLUMN a TO b",
            b"GRANT SELECT ON shop.other TO u",
        ] {
            assert_eq!(refusal(true, true, other), None, "{other:?}");
        }
    }

    #[test]
    fn a_statement_whose_target_cannot_be_read_is_refused_without_the_policy_and_met_under_it_when_no_captured_name_is_in_it()
     {
        for (stmt, refused) in [
            (&b"DROP TABLE `a"[..], QueryRefusal::Drop(None)),
            (b"DELETE FROM `a", QueryRefusal::StatementWrite(None)),
        ] {
            assert_eq!(refusal(true, false, stmt), None, "{stmt:?}");
            assert_eq!(refusal(true, true, stmt), None, "{stmt:?}");
            assert_eq!(refusal(false, false, stmt), Some(refused), "{stmt:?}");
        }
    }

    #[test]
    fn under_the_policy_a_statement_text_is_refused_only_when_it_names_a_captured_table() {
        assert!(lexer_may_refuse(false, false));
        assert!(lexer_may_refuse(false, true));
        assert!(lexer_may_refuse(true, true));
        assert!(!lexer_may_refuse(true, false));
    }

    #[test]
    fn a_mention_follows_the_fold_of_the_server() {
        let cfg = vec!["shop.kinds".to_string()];
        let kelvin = "TRUNCATE TABLE shop.`\u{212a}inds`";
        assert_eq!(
            statement_mentions(true, kelvin.as_bytes(), &cfg),
            Some("shop.kinds")
        );
        assert_eq!(statement_mentions(false, kelvin.as_bytes(), &cfg), None);
        assert_eq!(
            statement_mentions(false, b"TRUNCATE TABLE shop.KINDS", &cfg),
            Some("shop.kinds")
        );
        assert_eq!(
            mention_under_policy(true, true, kelvin.as_bytes(), &cfg),
            Some("shop.kinds")
        );
        assert_eq!(
            mention_under_policy(false, true, kelvin.as_bytes(), &cfg),
            None
        );
    }

    #[test]
    fn a_rename_between_tables_the_run_does_not_capture_is_no_refusal_by_any_reading() {
        let cfg = vec!["shop.orders".to_string()];
        let rename = b"RENAME TABLE shop.x\x81\x60y TO shop.z\x81\x60";
        assert_eq!(statement_mentions(true, rename, &cfg), None);
        assert_eq!(statement_mentions(false, rename, &cfg), None);
        assert!(!lexer_may_refuse(true, false));
    }

    #[test]
    fn the_mention_refusal_names_the_table_and_the_remedy() {
        let msg = statement_mention_refusal_message("shop.orders");
        assert!(msg.contains("`shop.orders`"), "{msg}");
        assert!(msg.contains("columns_from: grants"), "{msg}");
        assert!(
            msg.contains("Nothing past the statement was delivered"),
            "{msg}"
        );
        assert!(msg.contains("Re-baseline the stream"), "{msg}");
    }
}

#[cfg(test)]
mod identity_recovery_order {
    use crate::mysql::cdc;
    use crate::mysql::cdc::{CheckpointIdentity, IdentityVerdict};

    #[test]
    fn every_identity_refusal_names_the_anchor_before_the_snapshot() {
        for v in [
            CheckpointIdentity::ForeignServer {
                checkpoint: "a".into(),
                server: "b".into(),
            },
            CheckpointIdentity::GtidNotContained {
                checkpoint: "a:1-5".into(),
                server: "a:1-2".into(),
            },
        ] {
            let err = v.verdict().enforce().expect_err("refuses");
            assert_eq!(crate::error::classify_exit(&err), 5, "{v:?}: {err}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT")
            );
            let why = err.to_string();
            assert!(
                why.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
                "{v:?}: {why}"
            );
        }
        assert_eq!(CheckpointIdentity::Ok.verdict(), IdentityVerdict::Ok);
        assert!(matches!(
            CheckpointIdentity::Unverifiable.verdict(),
            IdentityVerdict::Unverifiable(w) if w.contains("per-server")
        ));
    }

    #[test]
    fn a_checkpoint_without_file_or_pos_is_refused_as_invalid_with_exit_5() {
        use crate::source::cdc::Position;
        for hollow in [
            serde_json::json!({"pos": 4}),
            serde_json::json!({"file": "binlog.000001"}),
        ] {
            let err =
                cdc::MysqlChangeStream::resume_from_checkpoint(Some(&Position::new(hollow)), "/x")
                    .unwrap_err();
            assert_eq!(crate::error::classify_exit(&err), 5, "{err}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_CHECKPOINT_INVALID")
            );
            assert!(
                err.to_string().ends_with(&format!(
                    "Restore the file, or: {}",
                    crate::source::cdc::checkpoint_identity::RECOVER
                )),
                "the remedy must be anchor FIRST, then re-snapshot: {err}"
            );
        }
    }
}

/// One `SHOW BINLOG EVENTS` row: where the event starts and ends, its type, and the server's rendering of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BinlogEventAt {
    pub pos: u64,
    pub kind: String,
    pub end: u64,
    pub info: String,
}

/// Whether the commit the checkpoint recorded still ends at `pos` in `file`.
pub(crate) fn commit_verdict(
    file: &str,
    pos: u64,
    recorded: Option<&Json>,
    found: std::result::Result<Option<BinlogEventAt>, String>,
) -> CheckpointIdentity {
    let Some(recorded) = recorded else {
        return CheckpointIdentity::CommitUnrecorded {
            file: file.to_string(),
        };
    };
    let Some(at) = recorded.get("at").and_then(Json::as_u64) else {
        return CheckpointIdentity::Ok;
    };
    let moved = |found: String| CheckpointIdentity::CommitMoved {
        file: file.to_string(),
        pos,
        recorded: recorded.to_string(),
        found,
    };
    let event = match found {
        Err(why) if why.contains("Could not find target log") => return CheckpointIdentity::Ok,
        Err(why) => return moved(why),
        Ok(None) => return moved("no event".to_string()),
        Ok(Some(event)) => event,
    };
    let same = event.pos == at
        && event.end == pos
        && match (
            recorded.get("xid").and_then(Json::as_u64),
            recorded.get("query").and_then(Json::as_str),
        ) {
            (Some(xid), _) => event.kind == "Xid" && event.info.contains(&format!("xid={xid} ")),
            (None, Some(query)) => event.kind == "Query" && event.info == query,
            (None, None) => false,
        };
    if same {
        CheckpointIdentity::Ok
    } else {
        moved(format!(
            "{} at {}..{}: {}",
            event.kind, event.pos, event.end, event.info
        ))
    }
}

/// The outcome of [`MysqlChangeStream::checkpoint_identity_verdict`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CheckpointIdentity {
    /// Same server, and any recorded GTID set is still present.
    Ok,
    /// The checkpoint predates identity recording.
    Unverifiable,
    /// Written by a DIFFERENT server.
    ForeignServer { checkpoint: String, server: String },
    /// Same server, but the transactions the checkpoint names are gone.
    GtidNotContained { checkpoint: String, server: String },
    /// Same server, but the server gave no containment answer for a non-empty GTID set.
    GtidUnanswered,
    /// The checkpoint predates commit fingerprints, so a renumbered binlog cannot be ruled out.
    CommitUnrecorded { file: String },
    /// The commit the checkpoint ends at is no longer the event at that offset of `file`.
    CommitMoved {
        file: String,
        pos: u64,
        recorded: String,
        found: String,
    },
    /// The file the checkpoint names was started at another time than the server's file of that name.
    FileReplaced {
        file: String,
        recorded: u32,
        found: u32,
    },
}

impl CheckpointIdentity {
    /// The refusal text, or `None` when the resume may proceed.
    pub(crate) fn refusal(&self) -> Option<String> {
        match self {
            Self::Ok
            | Self::Unverifiable
            | Self::GtidUnanswered
            | Self::CommitUnrecorded { .. } => None,
            Self::CommitMoved {
                file,
                pos,
                recorded,
                found,
            } => Some(format!(
                "mysql cdc: the checkpoint resumes at `{file}:{pos}` after the commit {recorded}, \
                 but the server holds {found} there — `{file}` is a different file of the same \
                 name, which is what a `RESET MASTER` leaves once the numbering reaches the \
                 checkpoint's file again. Resuming would skip whatever the new file holds before \
                 that offset, silently."
            )),
            Self::FileReplaced {
                file,
                recorded,
                found,
            } => Some(format!(
                "mysql cdc: the checkpoint resumes in `{file}`, which the server started at Unix \
                 time {recorded}, but the server's `{file}` was started at {found} — it is a \
                 different file of the same name, which is what a `RESET MASTER` leaves once the \
                 numbering reaches the checkpoint's file again. Resuming would skip whatever the \
                 new file holds before that offset, silently."
            )),
            Self::ForeignServer { checkpoint, server } => Some(format!(
                "mysql cdc: this checkpoint was written by server `{checkpoint}` and \
                 the connection is to `{server}`. Binlog coordinates are per-server: \
                 resuming would start at an arbitrary point in a DIFFERENT binlog, \
                 capturing whatever is there and skipping whatever was between — \
                 silently, in both directions. If the source genuinely moved \
                 (a failover, a restore), the old coordinates cannot be carried over."
            )),
            Self::GtidNotContained { checkpoint, server } => Some(format!(
                "mysql cdc: the checkpoint's GTID set `{checkpoint}` is not contained \
                 in the server's executed set `{server}` — the same server no longer \
                 has those transactions, which is what a `RESET MASTER` or a rebuild \
                 leaves behind. The coordinates address a binlog that no longer \
                 exists."
            )),
        }
    }

    /// The shared verdict this outcome enforces.
    pub(crate) fn verdict(&self) -> IdentityVerdict {
        match (self.refusal(), self.warning()) {
            (Some(why), _) => IdentityVerdict::Foreign(why),
            (None, Some(warn)) => IdentityVerdict::Unverifiable(warn),
            (None, None) => IdentityVerdict::Ok,
        }
    }

    /// What to WARN about when the resume proceeds but could not be verified.
    pub(crate) fn warning(&self) -> Option<String> {
        #[expect(clippy::wildcard_enum_match_arm)]
        match self {
            Self::Unverifiable => Some(format!(
                "mysql cdc: this checkpoint carries no server identity, so rivet cannot \
                 confirm it belongs to the server it is resuming against. It was written \
                 before rivet recorded one. Binlog coordinates are per-server — if this \
                 config has ever been pointed at a different host, do not trust the resume. {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            )),
            Self::GtidUnanswered => Some(
                "mysql cdc: the server gave no answer to GTID_SUBSET for this checkpoint's \
                 GTID set, so a RESET MASTER since it was written cannot be ruled out; \
                 resuming on the server uuid alone."
                    .to_string(),
            ),
            Self::CommitUnrecorded { file } => Some(format!(
                "mysql cdc: this checkpoint records no commit fingerprint (it was written before \
                 rivet recorded one), so a `RESET MASTER` that renumbered the binlog back to \
                 `{file}` cannot be ruled out; resuming on the coordinates alone."
            )),
            _ => None,
        }
    }
}

#[cfg(test)]
mod refusal_text_tests {
    use super::*;
    use crate::source::cdc::checkpoint_identity::RECOVER;

    /// An unknown table or database is the coded absent-table refusal.
    #[test]
    fn a_table_the_probe_cannot_prepare_is_absent_only_by_its_error_number() {
        for code in [1146, 1049] {
            let absent = table_probe_refusal("shop.orders", Some(code), "Table doesn't exist");
            assert_eq!(
                crate::error::error_code(&absent),
                Some("RIVET_SOURCE_TABLE_NOT_FOUND"),
                "{code}"
            );
            assert_eq!(
                absent.to_string(),
                "mysql cdc: table `shop.orders` does not exist on this server (a bare name is read \
                 in the connection's database), so no change to it can be captured. Create the \
                 table, or fix `table:` in the export, then re-run. If the table was captured \
                 before and has been dropped, take it out of the config: the rows it had stay \
                 in the destination until you delete them there."
            );
        }
        for other in [Some(1142), None] {
            let denied = table_probe_refusal("orders", other, "SELECT command denied");
            assert_eq!(
                crate::error::error_code(&denied),
                Some("RIVET_SOURCE_QUERY_FAILED")
            );
            assert_eq!(
                denied.to_string(),
                "mysql cdc: cannot read `orders` (SELECT command denied); nothing was read or written."
            );
        }
        let server = mysql::Error::MySqlError(mysql::error::MySqlError {
            state: "42S02".into(),
            message: "Table 'rivet.t' doesn't exist".into(),
            code: 1146,
        });
        assert_eq!(server_error_code(&server), Some(1146));
        let io = mysql::Error::IoError(std::io::Error::other("gone"));
        assert_eq!(server_error_code(&io), None);
    }

    fn target(schema: &str, table: &str) -> Option<(String, String)> {
        Some((schema.to_string(), table.to_string()))
    }

    /// A DROP refusal names the table, says why skipping is wrong, and ends in the recovery steps.
    #[test]
    fn a_drop_refusal_names_the_table_the_harm_and_the_recovery() {
        let said = drop_refusal_message(target("shop", "orders").as_ref());
        assert!(
            said.starts_with("mysql cdc: captured table `shop.orders` was DROPped"),
            "{said}"
        );
        assert!(
            said.contains("leave every row it held live in the destination"),
            "{said}"
        );
        assert!(said.ends_with(RECOVER), "{said}");
        let bare = drop_refusal_message(target("", "orders").as_ref());
        assert!(
            bare.contains("captured table `orders` was DROPped"),
            "{bare}"
        );
        let unknown = drop_refusal_message(None);
        assert!(
            unknown.contains("a table this reader could not identify"),
            "{unknown}"
        );
        assert!(unknown.ends_with(RECOVER), "{unknown}");
    }

    /// The older statement is asked only of a server that does not know the newer one; a login without the right is refused, by the engine's question too.
    #[test]
    fn only_an_unknown_statement_falls_back_to_the_older_one() {
        use crate::mysql::fake_server::{Reply, scripted};
        use crate::source::engine_interface::EngineInterface as _;
        const OLDER: (&str, Reply) = ("SHOW MASTER STATUS", Ok(&["binlog.000007", "157"]));
        const NO_PROXY: (&str, Reply) = ("PROXYSQL", Err(UNKNOWN_STATEMENT));
        let old = scripted(&[
            NO_PROXY,
            ("SHOW BINARY LOG STATUS", Err(UNKNOWN_STATEMENT)),
            OLDER,
        ]);
        let mut conn = connect_conn(&old, None).unwrap();
        let at = MysqlChangeStream::current_coordinates(&mut conn).unwrap();
        assert_eq!(at, ("binlog.000007".to_string(), 157));

        const OLDER_LIST: (&str, Reply) = ("SHOW SLAVE HOSTS", Ok(&["1"]));
        let asked = |url: &str| {
            let mut conn = connect_conn(url, None).unwrap();
            MysqlChangeStream::refuse_an_unreadable_log(&mut conn, DrainMode::Continuous)
        };
        asked(&scripted(&[
            NO_PROXY,
            ("SHOW REPLICAS", Err(UNKNOWN_STATEMENT)),
            OLDER_LIST,
        ]))
        .unwrap();
        asked(&scripted(&[
            NO_PROXY,
            ("SHOW REPLICAS", Err(PRIVILEGE_MISSING)),
            OLDER_LIST,
        ]))
        .unwrap_err();

        let denied = scripted(&[
            NO_PROXY,
            ("SHOW BINARY LOG STATUS", Err(PRIVILEGE_MISSING)),
            OLDER,
            ("binlog_row_metadata", Ok(&["FULL"])),
        ]);
        let refused = crate::mysql::MysqlEngine
            .refuse_unmet_cdc_prerequisites(
                &denied,
                None,
                &[],
                DrainMode::BoundedAtOpen,
                None,
                true,
            )
            .unwrap_err();
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_CDC_PREREQUISITE")
        );
        assert!(
            format!("{refused:#}").contains("REPLICATION CLIENT"),
            "{refused:#}"
        );
    }

    /// A login without a right gets the coded refusal in the server's words; any other failure stays the server's own.
    #[test]
    fn only_a_missing_privilege_is_an_unreadable_log() {
        let said = |code| {
            log_refusal(mysql::Error::MySqlError(mysql::error::MySqlError {
                state: "42000".into(),
                message: "you need the REPLICATION SLAVE privilege".into(),
                code,
            }))
        };
        let refused = said(PRIVILEGE_MISSING);
        assert_eq!(
            crate::error::error_code(&refused),
            Some("RIVET_SOURCE_CDC_PREREQUISITE")
        );
        assert!(refused.to_string().contains("REPLICATION SLAVE"));
        assert_eq!(
            crate::error::error_code(&said(1205)),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
    }

    /// ERROR 1236 is a log gap, a taken `server_id` or the driver's own error by what the server says with it.
    #[test]
    fn each_meaning_of_error_1236_has_its_own_code() {
        const BY_FILE: &str = "Could not find first log file name in binary log index file";
        const BY_GTID: &str = "Cannot replicate because the source purged required binary logs.";
        const SAME_ID: &str = "A replica with the same server_uuid/server_id as this replica \
                               has connected to the source";
        assert!(names_purged_binlog(1236, BY_FILE));
        assert!(names_purged_binlog(1236, BY_GTID));
        assert!(!names_purged_binlog(1236, SAME_ID));
        assert!(!names_purged_binlog(1045, BY_FILE));
        let server = |code, message: &str| {
            mysql::Error::MySqlError(mysql::error::MySqlError {
                state: "HY000".into(),
                message: message.into(),
                code,
            })
        };
        let gap = binlog_read_error(server(1236, BY_FILE), "binlog.000007");
        assert_eq!(crate::error::classify_exit(&gap), 5);
        assert_eq!(
            crate::error::error_code(&gap),
            Some("RIVET_SOURCE_CDC_LOG_GAP")
        );
        assert_eq!(
            gap.to_string(),
            format!(
                "mysql cdc: the server no longer holds binlog `binlog.000007`, where the \
                 checkpoint resumes (ERROR 1236: {BY_FILE}) — it was purged past the checkpoint, \
                 and the changes between the checkpoint and the oldest binlog the server still \
                 has are no longer in the log. {RECOVER}"
            )
        );
        let taken = binlog_read_error(server(1236, SAME_ID), "binlog.000007");
        crate::error::assert_coded(&taken, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert!(taken.to_string().contains("`cdc.server_id:`"), "{taken}");
        for past in [
            "Client requested source to start replication from position > file size",
            "Client requested master to start replication from impossible position",
        ] {
            let cut = binlog_read_error(server(1236, past), "binlog.000007");
            crate::error::assert_coded(&cut, "RIVET_SOURCE_CDC_LOG_GAP", 5);
            assert!(cut.to_string().contains("ends before"), "{cut}");
        }
        for (code, message) in [
            (1236, "log event entry exceeded max_allowed_packet"),
            (
                1236,
                "Client requested source to start replication from a file",
            ),
            (1236, "position > file size"),
            (1045, SAME_ID),
            (1045, "to start replication from position > file size"),
        ] {
            let other = binlog_read_error(server(code, message), "binlog.000007");
            crate::error::assert_coded(&other, "RIVET_SOURCE_QUERY_FAILED", 1);
            assert!(other.to_string().contains(message), "{other}");
        }
    }

    /// A statement-logged change names the table, the setting to change, and the recovery steps.
    #[test]
    fn a_statement_logged_change_names_the_table_the_setting_and_the_recovery() {
        let said = statement_dml_refusal_message(target("shop", "orders").as_ref());
        assert!(
            said.starts_with(
                "mysql cdc: a change to `shop.orders` was written to the binlog as a SQL STATEMENT"
            ),
            "{said}"
        );
        assert!(
            said.contains("Set binlog_format=ROW for every writer"),
            "{said}"
        );
        assert!(
            said.contains("drop the change while the checkpoint moves past it"),
            "{said}"
        );
        assert!(said.ends_with(RECOVER), "{said}");
        let bare = statement_dml_refusal_message(target("", "orders").as_ref());
        assert!(bare.contains("a change to `orders` was written"), "{bare}");
        let unknown = statement_dml_refusal_message(None);
        assert!(
            unknown.contains("a table this reader could not identify"),
            "{unknown}"
        );
    }

    /// A TRUNCATE refusal names the table, says the destination would keep the rows, and ends in the recovery steps.
    #[test]
    fn a_truncate_refusal_names_the_table_the_harm_and_the_recovery() {
        let said = truncate_refusal_message("shop", "orders");
        assert!(
            said.starts_with("mysql cdc: `shop.orders` was TRUNCATEd"),
            "{said}"
        );
        assert!(said.contains("with no DELETE to retract it"), "{said}");
        assert!(said.ends_with(RECOVER), "{said}");
        let bare = truncate_refusal_message("", "orders");
        assert!(
            bare.starts_with("mysql cdc: `orders` was TRUNCATEd"),
            "{bare}"
        );
    }

    /// An XA PREPARE refusal names the table, says a re-run does not clear it, and gives both ways out.
    #[test]
    fn an_xa_prepare_refusal_names_the_table_that_a_rerun_will_not_help_and_the_ways_out() {
        let said = xa_prepare_refusal_message("shop", "orders");
        assert!(said.starts_with("mysql cdc: `shop.orders` was written inside an XA transaction that reached `XA PREPARE`"), "{said}");
        assert!(
            said.contains("the run stops with the checkpoint unmoved"),
            "{said}"
        );
        assert!(said.contains("This does NOT clear by re-running"), "{said}");
        assert!(
            said.contains(&format!("To move past it: {RECOVER} To avoid it")),
            "{said}"
        );
        assert!(
            said.contains("exported with `mode: full` meanwhile"),
            "{said}"
        );
        let bare = xa_prepare_refusal_message("", "orders");
        assert!(
            bare.starts_with("mysql cdc: `orders` was written inside an XA transaction"),
            "{bare}"
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::*;

    /// Names are cut to the kept positions in order, and a position past the row is refused with a code.
    #[test]
    fn names_follow_the_kept_positions_and_a_position_past_the_row_is_refused() {
        let names = ["id", "secret", "note"].map(str::to_string);
        assert_eq!(*project_names(&names, &[0, 2]).unwrap(), ["id", "note"]);
        let err = project_names(&names, &[0, 3]).unwrap_err();
        assert_eq!(
            crate::error::code_of(&err),
            Some(crate::error::codes::INTERNAL_SOURCE_INVARIANT)
        );
    }

    /// A binlog status row is read by position, and one that does not start with a file and a position is refused by code.
    #[test]
    fn a_binlog_status_row_without_a_file_and_a_position_is_refused_by_code() {
        use mysql::consts::ColumnType::MYSQL_TYPE_VAR_STRING;
        let row = |values: Vec<mysql::Value>| {
            let columns = values
                .iter()
                .map(|_| mysql::Column::new(MYSQL_TYPE_VAR_STRING));
            let columns = std::sync::Arc::from(columns.collect::<Vec<_>>());
            MysqlChangeStream::binlog_coordinates(&mysql_common::row::new_row(values, columns))
        };
        let file = mysql::Value::Bytes(b"binlog.000002".to_vec());
        let good = row(vec![file.clone(), mysql::Value::UInt(157)]).unwrap();
        assert_eq!(good, ("binlog.000002".to_string(), 157));
        for bad in [vec![file.clone()], vec![file, mysql::Value::NULL], vec![]] {
            let err = row(bad).unwrap_err();
            crate::error::assert_coded(&err, "RIVET_INTERNAL_SOURCE_INVARIANT", 6);
        }
    }

    /// An anchor refused because the identity query failed keeps the query's own code when it has one, else the query-failed code.
    #[test]
    fn an_unverifiable_anchor_and_a_disabled_binlog_are_refused_by_code() {
        let dir = tempfile::tempdir().unwrap();
        let ckpt = dir.path().join("c.ckpt");
        let err = MysqlChangeStream::write_anchor(
            &ckpt,
            "binlog.000001",
            4,
            &Err(anyhow::Error::uncoded(std::io::Error::other("boom"))),
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_QUERY_FAILED", 1);
        let inner = crate::error::coded(crate::error::codes::SOURCE_CDC_PREREQUISITE, "x");
        let err =
            MysqlChangeStream::write_anchor(&ckpt, "binlog.000001", 4, &Err(inner)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert!(!ckpt.exists(), "a refused anchor writes nothing");
        let err = binlog_disabled("binlog status empty");
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_PREREQUISITE", 1);
        assert_eq!(
            err.to_string(),
            "mysql: binlog disabled (binlog status empty)"
        );
    }
}

#[cfg(test)]
mod quiet_end_tests {
    use crate::mysql::cdc;
    use crate::mysql::cdc::{FILE_STARTED, QuietEnd};

    /// A drain that ended in the bound's file, last held in `held`.
    fn ended(held: &str) -> QuietEnd {
        QuietEnd {
            drained: true,
            held_file: held.into(),
            bound_started: Some(70),
            expected_started: None,
        }
    }

    /// The checkpoint moves to the open-time end only after a whole drain and only off an older file.
    #[test]
    fn a_drain_moves_the_checkpoint_only_off_an_older_binlog() {
        let id = ("uuid".to_string(), "g:1-5".to_string());
        let bound = ("binlog.000009".to_string(), 157u64);
        let to = ended("binlog.000007").frontier(Some(&bound), &id).unwrap();
        let mut want = serde_json::json!({"file": "binlog.000009", "pos": 157,
            "server_uuid": "uuid", "gtid_executed": "g:1-5", "commit": null});
        want[FILE_STARTED] = 70.into();
        assert_eq!(*to.json(), want);
        for (held, why) in [
            ("binlog.000009", "the commit in the bound's file is kept"),
            ("binlog.000010", "a later file is never left"),
        ] {
            assert!(ended(held).frontier(Some(&bound), &id).is_none(), "{why}");
        }
        let mut cut = ended("binlog.000007");
        cut.drained = false;
        assert!(cut.frontier(Some(&bound), &id).is_none(), "not drained");
        let mut unseen = ended("binlog.000007");
        unseen.bound_started = None;
        assert!(
            unseen.frontier(Some(&bound), &id).is_none(),
            "the bound's file was never reached"
        );
        assert!(ended("binlog.000007").frontier(None, &id).is_none());
    }

    /// A drain of a dump with no transaction ends at the open-time end, which is handed out only when it lies in a newer file.
    #[test]
    fn a_quiet_dump_hands_out_the_end_of_a_newer_file_only() {
        use crate::source::cdc::{ChangeStream, DrainMode};
        for (end, files, want) in [
            (
                ("binlog.000009", "157"),
                &[
                    ("binlog.000007", 60),
                    ("binlog.000008", 65),
                    ("binlog.000009", 70),
                ][..],
                Some(("binlog.000009", 157, 70)),
            ),
            (("binlog.000007", "400"), &[("binlog.000007", 60)][..], None),
        ] {
            let url = crate::mysql::fake_server::dumping_quiet_files(end, files);
            let mut stream = cdc::MysqlChangeStream::open_on(
                crate::mysql::dial_conn(&url, None).unwrap(),
                cdc::Dial::of(&url, None),
                7,
                ("binlog.000007".into(), 157),
                DrainMode::BoundedAtOpen,
                ("uuid".into(), String::new()),
                Vec::new(),
            )
            .unwrap();
            assert!(stream.next_change().is_none(), "no change");
            let got = stream.drained_frontier().map(|p| p.json().clone());
            let want = want.map(|(file, pos, started)| {
                let mut at = serde_json::json!({"file": file, "pos": pos,
                    "server_uuid": "uuid", "gtid_executed": "", "commit": null});
                at[FILE_STARTED] = started.into();
                at
            });
            assert_eq!(got, want);
        }
    }

    /// A dump that stays up pauses outside a transaction, tells when it read the log to its end at open, and stops at the start of the file it is in.
    #[test]
    fn a_dump_that_stays_up_pauses_and_stops_at_the_file_it_is_in() {
        use crate::mysql::cdc::{Dial, MysqlChangeStream};
        use crate::source::cdc::{ChangeStream, DrainMode};
        let open = || {
            let url = crate::mysql::fake_server::dumping_quiet_files(
                ("binlog.000008", "157"),
                &[
                    ("binlog.000007", 60),
                    ("binlog.000008", 65),
                    ("binlog.000009", 70),
                ],
            );
            MysqlChangeStream::open_on(
                crate::mysql::dial_conn(&url, None).unwrap(),
                Dial::of(&url, None),
                7,
                ("binlog.000007".into(), 157),
                DrainMode::Continuous,
                ("uuid".into(), String::new()),
                Vec::new(),
            )
            .unwrap()
        };
        let mut stream = open();
        while stream.place.file != "binlog.000009" {
            assert!(stream.next_change().is_none(), "a pause");
            let behind = stream.place.file == "binlog.000007";
            let wait = stream.waiting().expect("the dump stays up");
            assert!(!(behind && wait.caught_up()));
        }
        assert!(stream.next_change().is_none());
        assert!(stream.drained_frontier().is_none(), "it still reads");
        let wait = stream.waiting().unwrap();
        assert!(wait.caught_up());
        wait.stop().unwrap();
        assert!(stream.next_change().is_none() && stream.waiting().is_none());
        let at = stream.drained_frontier().unwrap();
        let at = at.json();
        assert_eq!(
            (&at["file"], &at["pos"], &at[FILE_STARTED]),
            (&"binlog.000009".into(), &4.into(), &70.into())
        );
        let mut inside = open();
        inside.grants.in_transaction = true;
        assert!(inside.next_change().is_none());
        assert!(inside.waiting().is_none(), "read on to the end of the dump");
        assert!(inside.drained_frontier().is_none());
    }

    /// The columns the log names and the account may not read are kept in table order, whatever the case of a name; a later set replaces them.
    #[test]
    fn the_hidden_columns_are_the_logged_ones_the_account_may_not_read() {
        let mut readable = crate::source::cdc::ReadableColumns {
            columns: vec!["id".into(), "Name".into()],
            select: String::new(),
            unreadable: Vec::new(),
        };
        let logged = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        for (names, hidden) in [
            (logged(&["id", "name"]), logged(&[])),
            (logged(&["id", "pass", "name"]), logged(&["pass"])),
            (
                logged(&["id", "pass", "name", "note"]),
                logged(&["pass", "note"]),
            ),
            (logged(&["id", "name"]), logged(&[])),
        ] {
            cdc::say_left_out(&mut readable, "t", &names);
            assert_eq!(readable.unreadable, hidden, "{names:?}");
        }
    }

    /// A grant change met in the log is not passed over when the server cannot be asked again; with none met, or no grants to hold to, nothing is asked.
    #[test]
    fn a_met_grant_change_stops_the_stream_when_the_grants_cannot_be_read_again() {
        use crate::source::cdc::{ChangeStream, DrainMode, ReadableColumns};
        let url = crate::mysql::fake_server::dumping_quiet_files(
            ("binlog.000007", "400"),
            &[("binlog.000007", 60)],
        );
        let mut stream = cdc::MysqlChangeStream::open_on(
            crate::mysql::dial_conn(&url, None).unwrap(),
            cdc::Dial::of("mysql://root@127.0.0.1:1/db", None),
            7,
            ("binlog.000007".into(), 157),
            DrainMode::BoundedAtOpen,
            ("uuid".into(), String::new()),
            vec!["db.t".into()],
        )
        .unwrap();
        stream.scope.bare_db = [("t".to_string(), "db".to_string())].into();
        let means = Some(("db".to_string(), "t".to_string()));
        assert_eq!(stream.resolved_identity("t"), means);
        let met = Some(("binlog.000007".to_string(), 200));
        stream.grants.pending = met.clone();
        assert!(stream.refuse_changed_grants().is_ok(), "no grants to hold");
        let readable = ReadableColumns {
            columns: vec!["id".into()],
            select: String::new(),
            unreadable: Vec::new(),
        };
        assert!(stream.readable_columns("t").is_none());
        stream.grants.readable = Some([("t".to_string(), readable)].into());
        let told = stream.readable_columns("t").expect("the resolved columns");
        assert_eq!(told.columns, ["id"]);
        assert!(stream.refuse_changed_grants().is_ok(), "no change met");
        stream.grants.pending = met;
        assert!(stream.refuse_changed_grants().is_err(), "a change met");
    }

    /// A captured table whose text, labels or bytes may read by another character set is not passed over when the server cannot be asked; another table, or one of UTF-8 alone, asks nothing.
    #[test]
    fn a_table_in_another_character_set_stops_the_stream_when_the_server_cannot_be_asked() {
        use crate::mysql::table_map_labels::tests::{table_map, tlv};
        let url = crate::mysql::fake_server::dumping_quiet_files(
            ("binlog.000007", "400"),
            &[("binlog.000007", 60)],
        );
        let stream = cdc::MysqlChangeStream::open_on(
            crate::mysql::dial_conn(&url, None).unwrap(),
            cdc::Dial::of("mysql://root@127.0.0.1:1/db", None),
            7,
            ("binlog.000007".into(), 157),
            crate::source::cdc::DrainMode::BoundedAtOpen,
            ("uuid".into(), String::new()),
            vec!["db.t".into()],
        )
        .unwrap();
        let name = tlv(4, vec![1, b'c']);
        let text = |collation: u8| table_map("v", [tlv(2, vec![collation]), name.clone()].concat());
        let label = [tlv(6, vec![1, 1, 0xE9]), tlv(10, vec![8]), name.clone()].concat();
        let (mut maps, dial) = (stream.maps, stream.dial);
        let ours = ["db.t".to_string()];
        let mut note = |tme, of: &[String]| maps.note_foreign_text(&tme, of, &dial);
        assert!(note(text(45), &ours).is_ok(), "utf8mb4");
        assert!(note(text(8), &ours).is_err(), "latin1");
        assert!(note(text(63), &ours).is_err(), "binary");
        assert!(
            note(table_map("e", label), &ours).is_err(),
            "a latin1 label"
        );
        assert!(
            note(text(8), &["db.other".to_string()]).is_ok(),
            "not captured"
        );
        assert!(maps.keep(text(8), &ours, &dial).is_err(), "nor kept");
        assert!(maps.keep(text(45), &ours, &dial).is_ok() && maps.by_id.len() == 1);
    }

    /// The questions about every table map are asked on one connection, opened again only once the server has closed it.
    #[test]
    fn the_questions_about_table_maps_share_one_connection_reopened_when_the_server_closed_it() {
        use crate::mysql::fake_server::{HANGS_UP, scripted};
        use crate::mysql::table_map_labels::tests::{table_map, tlv};
        use mysql::prelude::Queryable as _;
        let url = scripted(&[
            ("PROXYSQL", Err(1064)),
            ("c.COLUMN_NAME", Err(1142)),
            ("hang up", Err(HANGS_UP)),
        ]);
        let (server, nowhere) = (
            cdc::Dial::of(&url, None),
            cdc::Dial::of("mysql://root@127.0.0.1:1/db", None),
        );
        let mut maps = cdc::TableMaps::new(true);
        let mut answer = |dial: &cdc::Dial| {
            let blob = table_map("v", [tlv(2, vec![63]), tlv(4, vec![1, b'c'])].concat());
            let refused = maps.note_foreign_text(&blob, &["db.t".to_string()], dial);
            format!("{:#}", refused.unwrap_err())
        };
        for dial in [&server, &nowhere] {
            let said = answer(dial);
            assert!(said.contains("needs the REPLICATION CLIENT"), "{said}");
        }
        drop(maps);
        let mut kept = None;
        let asked = server.question(&mut kept).unwrap().query_drop("hang up");
        assert!(asked.is_err(), "the server closed the connection");
        let reopened = server.question(&mut kept).unwrap();
        assert!(reopened.ping().is_ok(), "a new connection");
    }

    /// Only a commit that hands something out moves the held file.
    #[test]
    fn an_empty_transaction_holds_nothing() {
        let mut q = ended("binlog.000007");
        q.hold("binlog.000008", true, true);
        assert_eq!(q.held_file, "binlog.000007");
        q.hold("binlog.000008", false, true);
        assert_eq!(q.held_file, "binlog.000008");
        q.hold("binlog.000009", true, false);
        assert_eq!(q.held_file, "binlog.000009");
    }

    /// A checkpoint in a file the server started at another time is refused by code; the start of the bound's file is kept.
    #[test]
    fn a_file_started_at_another_time_is_refused() {
        let bound = ("binlog.000009".to_string(), 157u64);
        let mut q = QuietEnd {
            expected_started: Some(70),
            ..QuietEnd::default()
        };
        q.note_started("binlog.000008", 70, Some(&bound)).unwrap();
        assert_eq!(q.bound_started, None);
        q.note_started("binlog.000009", 90, Some(&bound))
            .expect("only the resumed file is compared");
        assert_eq!(q.bound_started, Some(90));
        q.expected_started = Some(70);
        let err = q.note_started("binlog.000009", 71, None).unwrap_err();
        assert_eq!(crate::error::classify_exit(&err), 5);
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT")
        );
        let why = err.to_string();
        assert!(
            why.contains("`binlog.000009`") && why.contains("70") && why.contains("71"),
            "{why}"
        );
    }
}

#[cfg(test)]
mod scope_and_place_tests {
    use crate::mysql::cdc::{GrantWatch, LogPlace, QuietEnd, Scope, regranted};
    use crate::source::cdc::ReadableColumns;

    /// The first commit past the open-time ceiling ends the drain and marks it whole.
    #[test]
    fn a_commit_past_the_ceiling_ends_the_drain() {
        let mut place = LogPlace {
            file: "binlog.000007".into(),
            bound: Some(("binlog.000007".into(), 400)),
            past_bound: false,
            follow: None,
            quiet: QuietEnd::default(),
            identity: ("uuid".into(), String::new()),
        };
        for (at, past) in [(400, false), (401, true)] {
            assert_eq!(place.ends_before(at), past, "{at}");
            assert_eq!((place.past_bound, place.quiet.drained), (past, past));
        }
    }

    /// A bare name takes the rows of the database it resolved to, and with none resolved only those of the connection's own.
    #[test]
    fn a_bare_name_reads_one_database() {
        let scope = Scope {
            tables: vec!["found".into(), "unknown".into(), "db.full".into()],
            own_db: "own".into(),
            bare_db: [("found".to_string(), "db".to_string())].into(),
            databases: Vec::new(),
            fold_names: false,
        };
        for (schema, table, read) in [
            ("db", "found", true),
            ("other", "found", false),
            ("own", "unknown", true),
            ("db", "full", true),
        ] {
            assert_eq!(
                scope.reads(schema, table).unwrap(),
                read,
                "{schema}.{table}"
            );
        }
        let refused = scope.reads("other", "unknown").unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_SOURCE_CDC_TABLE_UNRESOLVED", 1);
        assert!(scope.owns(Some(("db", "full"))) && scope.owns(None));
        assert!(!scope.owns(Some(("db", "stranger"))));
    }

    /// Without column grants every column is kept; with them only the readable ones of a captured table.
    #[test]
    fn the_kept_columns_are_the_readable_ones_of_a_captured_table() {
        let ours = ["db.t".to_string()];
        let names = ["id", "pass", "name"].map(String::from);
        let mut watch = GrantWatch::default();
        assert_eq!(watch.kept(&ours, ("db", "t"), &names), None);
        let readable = ReadableColumns {
            columns: vec!["id".into(), "name".into()],
            select: String::new(),
            unreadable: Vec::new(),
        };
        watch.readable = Some([("db.t".to_string(), readable)].into());
        assert_eq!(
            watch.kept(&ours, ("db", "t"), &names),
            Some(Some(vec![0, 2]))
        );
        assert_eq!(watch.kept(&ours, ("db", "other"), &names), Some(None));
    }

    /// The table named is the first whose readable columns differ or are gone.
    #[test]
    fn the_first_table_with_other_columns_is_named() {
        let of = |tables: &[(&str, &str)]| {
            let readable = |column: &str| ReadableColumns {
                columns: vec![column.into()],
                select: String::new(),
                unreadable: Vec::new(),
            };
            tables
                .iter()
                .map(|(t, c)| (t.to_string(), readable(c)))
                .collect()
        };
        let ours = ["a", "b"].map(String::from);
        let before = of(&[("a", "id"), ("b", "id")]);
        for (now, named) in [
            (of(&[("a", "id"), ("b", "id")]), None),
            (of(&[("a", "id"), ("b", "note")]), Some("b")),
            (of(&[("b", "id")]), Some("a")),
        ] {
            let found = regranted(&ours, &before, &now).map(String::as_str);
            assert_eq!(found, named);
        }
    }
}

#[cfg(test)]
mod commit_fingerprint {
    use crate::mysql::cdc::{BinlogEventAt, CheckpointIdentity, IdentityVerdict, commit_verdict};
    use serde_json::json;

    /// An Xid event as `SHOW BINLOG EVENTS` renders it.
    fn xid(pos: u64, end: u64, xid: u64) -> Result<Option<BinlogEventAt>, String> {
        Ok(Some(BinlogEventAt {
            pos,
            kind: "Xid".into(),
            end,
            info: format!("COMMIT /* xid={xid} */"),
        }))
    }

    /// The fingerprint passes only where the same commit still ends at the checkpoint.
    #[test]
    fn a_resume_passes_only_where_the_recorded_commit_still_ends_at_the_checkpoint() {
        let rec = json!({"at": 457, "xid": 39});
        assert_eq!(
            commit_verdict("binlog.000005", 488, Some(&rec), xid(457, 488, 39)),
            CheckpointIdentity::Ok
        );
        for (found, why) in [
            (xid(457, 488, 3903), "another transaction"),
            (xid(457, 512, 39), "an event of another size"),
            (xid(400, 488, 39), "an event at another start"),
            (Ok(None), "no event"),
            (
                Err("ERROR 1220: Error reading Log_event at position 457".into()),
                "an unreadable offset",
            ),
            (xid(457, 488, 390), "an xid that only shares a prefix"),
        ] {
            assert!(
                matches!(
                    commit_verdict("binlog.000005", 488, Some(&rec), found),
                    CheckpointIdentity::CommitMoved { .. }
                ),
                "{why}"
            );
        }
    }

    /// A Query `COMMIT` is matched by its text, and a missing file is left to the dump's log-gap refusal.
    #[test]
    fn a_query_commit_matches_by_text_and_a_missing_file_is_the_log_gap() {
        let rec = json!({"at": 900, "query": "COMMIT"});
        let query = |info: &str| {
            Ok(Some(BinlogEventAt {
                pos: 900,
                kind: "Query".into(),
                end: 950,
                info: info.into(),
            }))
        };
        assert_eq!(
            commit_verdict("b.1", 950, Some(&rec), query("COMMIT")),
            CheckpointIdentity::Ok
        );
        assert!(matches!(
            commit_verdict("b.1", 950, Some(&rec), query("BEGIN")),
            CheckpointIdentity::CommitMoved { .. }
        ));
        assert_eq!(
            commit_verdict(
                "b.1",
                950,
                Some(&rec),
                Err("ERROR 1220: Could not find target log".into())
            ),
            CheckpointIdentity::Ok
        );
    }

    /// An anchor records no commit and passes; a checkpoint from before fingerprints warns.
    #[test]
    fn an_old_checkpoint_warns_and_a_moved_commit_refuses_with_exit_5() {
        assert_eq!(
            commit_verdict("b.1", 4, Some(&serde_json::Value::Null), Ok(None)),
            CheckpointIdentity::Ok
        );
        assert!(matches!(
            commit_verdict("b.1", 4, None, Ok(None)).verdict(),
            IdentityVerdict::Unverifiable(w) if w.contains("records no commit fingerprint") && w.contains("`b.1`")
        ));
        let moved = commit_verdict(
            "binlog.000005",
            488,
            Some(&json!({"at": 457, "xid": 39})),
            xid(457, 488, 3903),
        );
        let err = moved.verdict().enforce().expect_err("refuses");
        assert_eq!(crate::error::classify_exit(&err), 5, "{err}");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT")
        );
        let why = err.to_string();
        assert!(
            why.contains("binlog.000005:488") && why.contains("xid=3903"),
            "{why}"
        );
        assert!(
            why.ends_with(crate::source::cdc::checkpoint_identity::RECOVER),
            "{why}"
        );
    }
}

#[cfg(test)]
mod engine_interface_tests {
    use crate::mysql::MysqlEngine;
    use crate::mysql::cdc;
    use crate::mysql::cdc::MYSQL_CDC_HINT;
    use crate::source::cdc::*;

    /// The setup hint names its docs section and serves the refusal of an unreadable log.
    #[test]
    fn the_setup_hint_names_a_docs_section_that_exists() {
        assert_setup_hint(MYSQL_CDC_HINT);
    }

    #[test]
    fn only_a_projecting_run_reads_a_denied_schema_read_as_moved_grants() {
        let denied = || {
            anyhow::Error::uncoded_of(
                &crate::mysql::errors::MYSQL,
                mysql::Error::MySqlError(mysql::MySqlError {
                    state: "42000".into(),
                    message: "SELECT command denied".into(),
                    code: 1143,
                }),
            )
        };
        assert!(grants_moved_mid_resolve(&[&MysqlEngine], true, &denied()));
        assert!(!grants_moved_mid_resolve(&[&MysqlEngine], false, &denied()));
        assert!(!grants_moved_mid_resolve(
            &[&MysqlEngine],
            true,
            &anyhow::Error::uncoded(std::io::Error::other("other"))
        ));

        let moved = schema_read_error(&[&MysqlEngine], true, "d.t", denied());
        assert_eq!(
            crate::error::code_of(&moved),
            Some(crate::error::codes::SOURCE_CDC_GRANTS_CHANGED)
        );
        assert!(format!("{moved:#}").contains("lost SELECT on a column of `d.t`"));
        for (projecting, err) in [
            (false, denied()),
            (true, anyhow::Error::uncoded(std::io::Error::other("other"))),
        ] {
            let said = format!("{err:#}");
            let kept = schema_read_error(&[&MysqlEngine], projecting, "d.t", err);
            assert_eq!(crate::error::code_of(&kept), None);
            assert_eq!(format!("{kept:#}"), said);
        }
    }

    #[test]
    fn mysql_cdc_open_names_the_refused_port() {
        let open = cdc::MysqlChangeStream::open_or_resume(
            "mysql://u:p@127.0.0.1:1/db",
            1,
            None,
            DrainMode::Continuous,
            None,
            vec![],
            None,
            None,
        );
        assert_names_refused_port(open.map(drop), MYSQL_CDC_HINT);
    }

    #[test]
    fn mysql_corrupt_checkpoint_error_is_not_masked_by_the_grants_hint() {
        let d = tempfile::tempdir().unwrap();
        let ckpt = d.path().join("ck.json");
        std::fs::write(&ckpt, b"{not valid json").unwrap();
        let cfg = CdcConfig {
            config_dir: std::path::PathBuf::from("."),
            url: "mysql://rivet:rivet@127.0.0.1:1/rivet".into(),
            checkpoint: Some(ckpt),
            drain: DrainMode::BoundedAtOpen,
            tls: None,
            opts: CdcOpts::of(crate::config::SourceType::Mysql, Vec::new()),
        };
        let err = match create_change_stream(&MysqlEngine, &cfg, PeekBound::Unbounded) {
            Ok(_) => panic!("a corrupt checkpoint must error, not open a stream"),
            Err(e) => e,
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains("corrupt or truncated"),
            "the error must be the clean corrupt-checkpoint message: {msg}"
        );
        assert!(
            !msg.contains("REPLICATION SLAVE") && !msg.contains("binlog_format"),
            "a checkpoint-file error must NOT carry the binlog-grants hint: {msg}"
        );
    }

    #[test]
    fn mysql_hollow_checkpoint_refusal_is_not_masked_by_the_grants_hint() {
        let d = tempfile::tempdir().unwrap();
        let ckpt = d.path().join("ck.json");
        for hollow in [&b"{\"pos\":4}"[..], &b"{\"file\":\"binlog.000001\"}"[..]] {
            std::fs::write(&ckpt, hollow).unwrap();
            let cfg = CdcConfig {
                config_dir: std::path::PathBuf::from("."),
                url: "mysql://rivet:rivet@127.0.0.1:1/rivet".into(),
                checkpoint: Some(ckpt.clone()),
                drain: DrainMode::BoundedAtOpen,
                tls: None,
                opts: CdcOpts::of(crate::config::SourceType::Mysql, Vec::new()),
            };
            let Err(err) = create_change_stream(&MysqlEngine, &cfg, PeekBound::Unbounded) else {
                panic!("a hollow checkpoint must be refused, not open a stream");
            };
            let msg = format!("{err:#}");
            assert!(
                msg.starts_with("checkpoint '") && !msg.contains("permissions/setup"),
                "the checkpoint refusal must come first, with no grants hint: {msg}"
            );
            assert_eq!(crate::error::classify_exit(&err), 5, "{msg}");
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_SOURCE_CDC_CHECKPOINT_INVALID")
            );
        }
    }

    #[test]
    fn resolve_cdc_columns_rejects_a_non_identifier_table() {
        for bad in ["orders; DROP TABLE x", "orders WHERE 1=1", "a b", "o'r", ""] {
            let err = resolve_cdc_columns(
                &MysqlEngine,
                &[],
                "mysql://u:p@127.0.0.1:3306/db",
                bad,
                None,
                &crate::types::ColumnOverrides::new(),
            )
            .expect_err(&format!("{bad:?} must be rejected"));
            assert!(
                err.to_string().contains("plain [schema.]table identifier"),
                "{bad:?} → {err}"
            );
        }
    }
}

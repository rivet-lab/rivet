//! Whether a name finds the table it found before: by the second the table was last altered in and, when that moved, by what the binary log says was done to it. An equal second costs nothing: two tables made in one second with the same columns are not told apart.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use mysql::binlog::EventType;
use mysql::binlog::events::EventData;
use mysql::prelude::Queryable as _;
use mysql::{BinlogDumpFlags, BinlogRequest};

use crate::answer::{Answer, Evidence, Why};
use crate::error::{Result, codes};
use crate::mysql::cdc::copy_swap::{CopySwaps, Maker, created_table};
use crate::mysql::cdc::ddl::{
    drop_database_target, drop_table_targets, event_mode, renamed_tables, significant,
    table_name_at, word_is,
};
use crate::mysql::cdc::place::{UNREAD_LOOK, look_id, unread_bytes};
use crate::mysql::cdc::query_refusal::client_collation;
use crate::mysql::cdc_server::{current_coordinates, folds_names_on};
use crate::mysql::column_alters::{Watched, altered_table};
use crate::mysql::errors::{MYSQL, My as _};
use crate::mysql::folded_name::{Spelling, lossless_text};
use crate::mysql::statement::{SqlMode, Tok};
use crate::source::catalog::Replaced;
use crate::sql::{FoundRelation, NamePart, Sighting};
use anyhow::OrCode as _;

/// What lets a login read the binary log.
const LET_IT_READ: &str =
    "`GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.*` lets this login read the log";

/// The first major version of MariaDB that is none of MySQL's; a MariaDB server has no `server_uuid`.
const FIRST_MARIADB: u16 = 10;

/// A place in the binary log of one server.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct LogPlace {
    server: String,
    file: String,
    pos: u64,
}

impl LogPlace {
    /// Whether this place is at or before `file:pos` of the same log; the number that ends a file's name grows a digit when it has to.
    fn is_by(&self, file: &str, pos: u64) -> bool {
        (self.file.len(), self.file.as_str(), self.pos) <= (file.len(), file, pos)
    }
}

/// Where the log ends now, as file and position, of a server that gave itself an id and tells this login; a connection that broke says so at its next question.
fn end_of_log(conn: &mut mysql::Conn) -> Option<(String, u64)> {
    let keeps_an_id = conn.server_version().0 < FIRST_MARIADB;
    keeps_an_id
        .then(|| current_coordinates(conn).ok())
        .flatten()
}

/// What the state keeps of a look at a table beside the second it was altered in.
#[derive(Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Kept {
    /// Where the log stood before the look.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    at: Option<LogPlace>,
}

impl Kept {
    /// As the state keeps it; `None` when there is nothing to keep.
    fn stored(&self) -> Option<String> {
        (*self != Self::default())
            .then(|| serde_json::to_string(self).ok())
            .flatten()
    }

    /// What `stored` tells.
    fn read(stored: Option<&str>) -> Self {
        stored
            .and_then(|kept| serde_json::from_str(kept).ok())
            .unwrap_or_default()
    }
}

/// The id the server behind `conn` gave itself.
fn server_of(conn: &mut mysql::Conn) -> Result<Option<String>> {
    conn.query_first("SELECT @@server_uuid").my()
}

/// Where the log of a server ended, asked at one moment and true of every table not altered since.
#[derive(Debug, Clone)]
pub(super) struct LogEnd {
    /// As [`end_of_log`] tells it.
    at: Option<(String, u64)>,
    asked: Instant,
    /// The server that answered.
    server: Option<String>,
    /// A second of the server's clock that was over when it was asked.
    before: i64,
}

impl LogEnd {
    /// The end of the log of the server behind `conn` now.
    fn now(conn: &mut mysql::Conn) -> Self {
        Self {
            asked: Instant::now(),
            at: end_of_log(conn),
            server: None,
            before: i64::MIN,
        }
    }

    /// Whether it still stands for now: a log read from it on is not much longer.
    fn is_recent(&self) -> bool {
        self.asked.elapsed() < END_ASKED_AGAIN
    }

    /// Learn from `looks`, taken right after it was asked, which server answers and which second was over at the question.
    fn dated(self, looks: &[Option<Look>]) -> Self {
        let since = self.asked.elapsed().as_secs() + 2;
        let first = looks.iter().flatten().next();
        Self {
            before: first
                .and_then(|look| look.now.checked_sub_unsigned(since))
                .unwrap_or(i64::MIN),
            server: first.and_then(Look::server).map(str::to_string),
            ..self
        }
    }

    /// Whether each of `looks` finds, on the same server, a table last altered before it was asked.
    fn is_after(&self, looks: &[Option<Look>]) -> bool {
        looks.iter().flatten().all(|look| {
            look.server() == self.server.as_deref()
                && look.altered_at.is_none_or(|at| at <= self.before)
        })
    }
}

/// What a login asked of the binary log of its server about tables, shared by every export of the process, in turn or at once.
#[derive(Default)]
pub(super) struct LogAsked {
    /// Where the log ended when it was last asked.
    end: Mutex<Option<LogEnd>>,
    /// What the log held about tables as far as it was read; one export reads it while the others wait for it.
    read: Mutex<Option<LogRead>>,
}

/// What each login of a server asked of its log, by the login's address.
static ASKED: Mutex<Option<HashMap<String, Arc<LogAsked>>>> = Mutex::new(None);

/// What `shared` holds, also after another export failed over it.
fn held<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

impl LogAsked {
    /// What the login of `url` asked so far; a URL without a login shares nothing.
    pub(super) fn of(url: &str) -> Arc<Self> {
        let login = mysql::Opts::from_url(url).ok().and_then(|opts| {
            let (host, port) = (opts.get_ip_or_hostname(), opts.get_tcp_port());
            Some(format!("{}@{host}:{port}", opts.get_user()?))
        });
        match login {
            Some(login) => {
                let mut asked = held(&ASKED);
                let asked = asked.get_or_insert_default();
                asked.entry(login).or_default().clone()
            }
            None => Arc::default(),
        }
    }
}

/// How long the exports of one run share one answer of where the log ends.
const END_ASKED_AGAIN: Duration = Duration::from_secs(10);

/// The schema each of `relations` is found in, `own` for a bare name, and the second its table was last altered in, which is over when it is read; where the log ended is taken from `log` when that answer still stands.
pub(super) fn found(
    conn: &mut mysql::Conn,
    own: &str,
    relations: &[Vec<NamePart>],
    log: &LogAsked,
) -> Result<Vec<Option<FoundRelation>>> {
    let names: Vec<(&str, &str)> = relations
        .iter()
        .map(|relation| schema_and_table(own, relation))
        .collect();
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let shared = held(&log.end).clone().filter(LogEnd::is_recent);
    let looked = match shared {
        Some(shared) => Some((look(conn, &names, &shared.at)?, shared)),
        None => None,
    };
    let (looks, at) = match looked.filter(|(looks, shared)| shared.is_after(looks)) {
        Some(told) => told,
        None => looked_afresh(conn, &names)?,
    };
    *held(&log.end) = Some(at);
    let found = |((schema, _), look): (&(&str, &str), Option<Look>)| {
        look.filter(|_| seeded!("progress-not-bound-to-the-url-database", false, true))
            .map(|look| FoundRelation {
                schema: (*schema).to_string(),
                log: look.kept.stored().filter(|_| look.altered_at.is_some()),
                number: look.altered_at.and_then(told_second),
                database: None,
            })
    };
    Ok(names.iter().zip(looks).map(found).collect())
}

/// Each of the tables `names` once the second it was last altered in is over, and where the log ended before the look.
fn looked_afresh(
    conn: &mut mysql::Conn,
    names: &[(&str, &str)],
) -> Result<(Vec<Option<Look>>, LogEnd)> {
    let end = LogEnd::now(conn);
    let mut looks = look(conn, names, &end.at)?;
    let end = end.dated(&looks);
    let just_altered = |look: &Look| look.altered_at.is_some_and(|at| at >= look.now);
    if looks.iter().flatten().any(just_altered) {
        std::thread::sleep(Duration::from_secs(1));
        looks = look(conn, names, &end.at)?;
    }
    Ok((looks, end))
}

/// The second `at` as the state keeps it.
fn told_second(at: i64) -> Option<String> {
    let at = chrono::DateTime::from_timestamp(at, 0)?;
    Some(at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

/// The database and the name `relation` spells, `own` for one written without a database.
fn schema_and_table<'a>(own: &'a str, relation: &'a [NamePart]) -> (&'a str, &'a str) {
    match relation {
        [schema, table] => (&schema.name, &table.name),
        [table] => (own, &table.name),
        _ => (own, ""),
    }
}

/// What the catalog tells of a table at one look.
struct Look {
    /// The second it was last altered in, `None` for a view.
    altered_at: Option<i64>,
    /// The second of the server's clock at the look.
    now: i64,
    kept: Kept,
}

impl Look {
    /// The server whose log the look kept a place of.
    fn server(&self) -> Option<&str> {
        self.kept.at.as_ref().map(|place| place.server.as_str())
    }
}

/// `name` as a literal no SQL mode reads another way.
pub(super) fn literal(name: &str) -> String {
    format!("_utf8mb4 X'{}'", crate::types::hex_bytes(name.as_bytes()))
}

/// Each of the tables `names` as the catalog tells it now, in one question, its log ending at `end`; `None` when there is no such relation.
fn look(
    conn: &mut mysql::Conn,
    names: &[(&str, &str)],
    end: &Option<(String, u64)>,
) -> Result<Vec<Option<Look>>> {
    let server = end.as_ref().map_or("NULL", |_| "@@server_uuid");
    let one = |(nth, (schema, table)): (usize, &(&str, &str))| {
        format!(
            "SELECT {nth}, UNIX_TIMESTAMP(CREATE_TIME), UNIX_TIMESTAMP(), {server} \
               FROM information_schema.TABLES \
              WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {}",
            literal(schema),
            literal(table)
        )
    };
    let each: Vec<String> = names.iter().enumerate().map(one).collect();
    type Told = (usize, Option<i64>, i64, Option<String>);
    let told: Vec<Told> = conn.query(each.join(" UNION ALL ")).my()?;
    let mut looks: Vec<Option<Look>> = names.iter().map(|_| None).collect();
    for (nth, altered_at, now, server) in told {
        let place = server.zip(end.clone());
        if let Some(look) = looks.get_mut(nth) {
            *look = Some(Look {
                altered_at,
                now,
                kept: Kept {
                    at: place.map(|(server, (file, pos))| LogPlace { server, file, pos }),
                },
            });
        }
    }
    Ok(looks)
}

/// A statement of the log that may have made, altered, renamed or dropped a table.
struct Logged {
    sql: String,
    db: String,
    mode: SqlMode,
    /// The second its server began it in, which a table it writes down anew is then told to be altered in.
    at: i64,
    /// The file it is in, and where it ends there.
    ends: (String, u64),
}

impl Logged {
    /// Whether the log held it only after `place`.
    fn is_after(&self, place: &LogPlace) -> bool {
        let ended = (self.ends.0.as_str(), self.ends.1);
        place.is_by(ended.0, ended.1) && ended != (place.file.as_str(), place.pos)
    }
}

/// The statements about tables that the log of one server holds between two places.
pub(super) struct LogRead {
    from: LogPlace,
    to: LogPlace,
    statements: Vec<Logged>,
    folds: bool,
    /// Whether the catalog tells the second of the statement that altered a table; before MySQL 8.0 it is the one a file was made in.
    tells_the_statement: bool,
}

impl LogRead {
    /// Nothing read yet of the log of the server behind `conn`, from `from` on.
    fn none_yet(conn: &mut mysql::Conn, from: LogPlace) -> Result<Self> {
        Ok(Self {
            to: from.clone(),
            from,
            statements: Vec::new(),
            folds: folds_names_on(conn)?,
            tells_the_statement: conn.server_version().0 >= 8,
        })
    }

    /// Whether what was read holds the log of the same server from `place` on.
    fn starts_by(&self, place: &LogPlace) -> bool {
        self.from.server == place.server && self.from.is_by(&place.file, place.pos)
    }

    /// Whether what was read goes up to `end`, where the log ended before a look at a table.
    fn reaches(&self, end: Option<&LogPlace>) -> bool {
        end.is_some_and(|end| end.server == self.to.server && end.is_by(&self.to.file, self.to.pos))
    }

    /// What the statements read from `place` on tell of the table `schema.table`, which the catalog says was last altered in the second `altered_at`.
    fn verdict(
        &self,
        (schema, table): (&str, &str),
        place: &LogPlace,
        altered_at: Option<i64>,
    ) -> Answer<(), Replaced> {
        let watched = Watched {
            schema: schema.to_string(),
            table: table.to_string(),
            folds: self.folds,
        };
        let mut followed = Followed::new(watched, altered_at.filter(|_| self.tells_the_statement));
        for said in self.statements.iter().filter(|said| said.is_after(place)) {
            followed.read(&said.sql, &said.db, said.mode, said.at);
        }
        followed.verdict()
    }

    /// Read on from where the last read ended to the end of the log now; why it cannot be read, if it cannot.
    fn read_on(&mut self, mut conn: mysql::Conn) -> Result<Option<String>> {
        if let Some(why) = unreadable(&mut conn, &self.to)? {
            return Ok(Some(why));
        }
        Ok(match statements_from(conn, &self.to, None)? {
            Ok((more, to)) => {
                self.statements.extend(more);
                self.to = to;
                None
            }
            Err(why) => Some(why),
        })
    }

    /// Read the part from the earlier `place` up to what was read before; why it cannot be read, if it cannot.
    fn read_before(&mut self, place: &LogPlace, mut conn: mysql::Conn) -> Result<Option<String>> {
        if let Some(why) = unreadable(&mut conn, place)? {
            return Ok(Some(why));
        }
        Ok(match statements_from(conn, place, Some(&self.from))? {
            Ok((earlier, _)) => {
                self.statements.splice(..0, earlier);
                self.from = place.clone();
                None
            }
            Err(why) => Some(why),
        })
    }
}

/// The statements about tables in the log from `place` on, up to `until` or its end now, and where the read ended; or why the server does not send it.
fn statements_from(
    conn: mysql::Conn,
    place: &LogPlace,
    until: Option<&LogPlace>,
) -> Result<std::result::Result<(Vec<Logged>, LogPlace), String>> {
    let mut statements = Vec::new();
    let read = each_statement(conn, (&place.file, place.pos), until, |said, mode, ends| {
        let toks = significant(said.sql, mode);
        let of_tables = ["alter", "create", "drop", "rename", "optimize"];
        if of_tables.iter().any(|word| word_is(&toks, 0, word)) {
            statements.push(Logged {
                sql: said.sql.to_string(),
                db: said.db.to_string(),
                mode,
                at: said.at,
                ends: (ends.0.to_string(), ends.1),
            });
        }
    })?;
    Ok(match read {
        Ok((file, pos)) => {
            let server = place.server.clone();
            Ok((statements, LogPlace { server, file, pos }))
        }
        Err(refused) => Err(format!("{refused}; {LET_IT_READ}")),
    })
}

/// Whether the table seen `now` is the one seen as `was`: `conn` gives the connection the log is read over, asked for only when the table was altered since, and only for the part of the log that `asked` does not hold, so the tables of one run share one read. An `ALTER` that began before the look and ended after it is logged beyond the part held, so what that part leaves open is read on for.
pub(super) fn answered(
    mut conn: impl FnMut() -> Result<mysql::Conn>,
    asked: &LogAsked,
    (own, table): (&str, &[NamePart]),
    (was, now): (&Sighting, &Sighting),
) -> Result<Answer<(), Replaced>> {
    if was.number == now.number {
        return Ok(Answer::proven((), Evidence::Catalog));
    }
    let Some(place) = Kept::read(was.log.as_deref()).at else {
        return Ok(Answer::unknown(Why::LogUnread(no_place(&mut conn()?)?)));
    };
    let table = schema_and_table(own, table);
    let altered_at = chrono::DateTime::parse_from_rfc3339(&now.number).ok();
    let altered_at = altered_at.map(|at| at.timestamp());
    let unread = |why| Ok(Answer::unknown(Why::LogUnread(why)));
    let mut kept = held(&asked.read);
    let known = kept.take().filter(|log| {
        log.from.server == place.server
            && seeded!("mysql-log-read-again-for-every-table", false, true)
    });
    let mut dialled = None;
    let mut log = match known {
        Some(log) => log,
        None => LogRead::none_yet(dialled.insert(conn()?), place.clone())?,
    };
    if !log.starts_by(&place)
        && let Some(why) = log.read_before(&place, conn()?)?
    {
        *kept = Some(log);
        return unread(why);
    }
    let told = match log.reaches(Kept::read(now.log.as_deref()).at.as_ref()) {
        true => log.verdict(table, &place, altered_at),
        false => Answer::unknown(Why::NotLogged),
    };
    let mut cut = false;
    let told = told.or_ask(|_| -> Result<_> {
        match log.read_on(dialled.map_or_else(conn, Ok)?)? {
            Some(why) => {
                cut = true;
                unread(why)
            }
            None => Ok(log.verdict(table, &place, altered_at)),
        }
    })?;
    *kept = (!cut).then_some(log);
    Ok(told)
}

/// Why no place in the log was kept of the last look: the server writes none rivet reads, or did not tell this login.
fn no_place(conn: &mut mysql::Conn) -> Result<String> {
    if conn.server_version().0 >= FIRST_MARIADB {
        return Ok("the binary log of a MariaDB server is not read for this".to_string());
    }
    let writes: Option<bool> = conn.query_first("SELECT @@log_bin").my()?;
    Ok(match writes {
        Some(false) => "the server writes no binary log".to_string(),
        _ => format!(
            "where the binary log stood when the table was last read is not known; {LET_IT_READ}"
        ),
    })
}

/// Why the log cannot be read from `place` on, if it cannot.
fn unreadable(conn: &mut mysql::Conn, place: &LogPlace) -> Result<Option<String>> {
    if server_of(conn)?.as_ref() != Some(&place.server) {
        return Ok(Some("another server answers now".to_string()));
    }
    let logs: Vec<mysql::Row> = match conn.query("SHOW BINARY LOGS") {
        Ok(logs) => logs,
        Err(mysql::Error::MySqlError(refused)) => {
            return Ok(Some(format!("{refused}; {LET_IT_READ}")));
        }
        Err(e) => return Err(anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e)),
    };
    let logs: Vec<(String, u64)> = logs
        .iter()
        .filter_map(|row| Some((row.get(0)?, row.get(1)?)))
        .collect();
    if !logs.iter().any(|(name, _)| *name == place.file) {
        return Ok(Some(format!(
            "the server no longer holds the binary log `{}`, which was written when the table was \
             last read",
            place.file
        )));
    }
    let unread = unread_bytes(&logs, &place.file, place.pos);
    Ok((unread > UNREAD_LOOK).then(|| {
        format!(
            "{} MB of the binary log were written since the table was last read, too much to look \
             through",
            unread / (1024 * 1024)
        )
    }))
}

/// A statement as the binary log holds it, with the database it ran in and the second it began in.
pub(super) struct Said<'a> {
    pub(super) sql: &'a str,
    pub(super) db: &'a str,
    pub(super) at: i64,
}

/// Hand every statement the binary log holds from `file:pos` to `until`, or to its end now, to `each`, with its SQL mode and where it ends, and tell where the log ended; the inner error is the server's refusal to send the log.
pub(super) fn each_statement(
    conn: mysql::Conn,
    (file, pos): (&str, u64),
    until: Option<&LogPlace>,
    mut each: impl FnMut(Said<'_>, SqlMode, (&str, u64)),
) -> Result<std::result::Result<(String, u64), mysql::MySqlError>> {
    static READERS: AtomicU32 = AtomicU32::new(0);
    let id = look_id().wrapping_add(READERS.fetch_add(1, Ordering::Relaxed));
    let request = BinlogRequest::new(id)
        .with_filename(file.as_bytes().to_vec())
        .with_pos(pos)
        .with_flags(BinlogDumpFlags::BINLOG_DUMP_NON_BLOCK);
    let met = |e| anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e);
    let log = match conn.get_binlog_stream(request) {
        Ok(log) => log,
        Err(mysql::Error::MySqlError(refused)) => return Ok(Err(refused)),
        Err(e) => return Err(met(e)),
    };
    let (mut file, mut pos) = (file.to_string(), pos);
    for event in log {
        if until.is_some_and(|end| end.is_by(&file, pos)) {
            break;
        }
        let event = match event {
            Ok(event) => event,
            Err(mysql::Error::MySqlError(refused)) => return Ok(Err(refused)),
            Err(e) => return Err(met(e)),
        };
        if event.header().log_pos() != 0 {
            pos += u64::from(event.header().event_size());
        }
        let kind = event.header().event_type();
        if !matches!(kind, Ok(EventType::QUERY_EVENT | EventType::ROTATE_EVENT)) {
            continue;
        }
        let at = i64::from(event.header().timestamp());
        let data = event.read_data().or_code(&codes::SOURCE_CDC_UNDECODABLE)?;
        if let Some(EventData::RotateEvent(next)) = &data {
            (file, pos) = (next.name().into_owned(), next.position());
        }
        if let Some(EventData::QueryEvent(said)) = data {
            let spelling = Spelling::of_collation(client_collation(said.status_vars_raw()));
            let (sql, _) = lossless_text(said.query_raw(), spelling);
            let (db, _) = lossless_text(said.schema_raw(), Spelling::Utf8);
            let (sql, db) = (&*sql, &*db);
            each(Said { sql, db, at }, event_mode(&said), (&file, pos));
        }
    }
    Ok(Ok((file, pos)))
}

/// One table followed through the statements of a log, under whatever name it has.
struct Followed {
    of: Watched,
    /// Where the table is now; `None` once it was dropped.
    lives: Option<(String, String)>,
    /// The second the catalog tells the table was last altered in, where that is the second of a statement.
    altered_at: Option<i64>,
    /// Whether that second is accounted for: it did not move, or a statement moved it.
    accounted: bool,
    /// The copies that took the table's name.
    copies: CopySwaps,
    /// Whether another table has had the name since the table lost it, so a copy made after is not of the table.
    another: bool,
}

impl Followed {
    /// The table `of` before the first statement, last altered at `altered_at` now.
    fn new(of: Watched, altered_at: Option<i64>) -> Self {
        Self {
            lives: Some((of.schema.clone(), of.table.clone())),
            of,
            altered_at,
            accounted: false,
            copies: CopySwaps::default(),
            another: false,
        }
    }

    /// Whether `name` is the table as it is called now.
    fn is_it(&self, name: &(String, String)) -> bool {
        self.lives.as_ref().is_some_and(|l| self.of.same(l, name))
    }

    /// Whether the table has the name it is asked about.
    fn has_the_name(&self) -> bool {
        self.lives.as_ref().is_some_and(|name| self.of.is(name))
    }

    /// Take in the statement `sql`, run in the database `event_db` at the second `at`.
    fn read(&mut self, sql: &str, event_db: &str, mode: SqlMode, at: i64) {
        if let Some(names) = renamed_tables(sql, event_db, mode) {
            return self.renamed(sql, &names, at);
        }
        let toks = significant(sql, mode);
        self.copies.read(&toks, event_db, &self.of);
        let made = created_table(&toks, event_db).is_some_and(|name| self.of.is(&name));
        self.another |= made && !self.has_the_name();
        if let Some(dropped) = drop_table_targets(sql, event_db, mode) {
            if dropped.iter().flatten().any(|name| self.is_it(name)) {
                self.lives = None;
            }
            return;
        }
        if let Some(database) = drop_database_target(sql, mode).flatten() {
            let of_it = |(_, table): &(String, String)| (database.clone(), table.clone());
            if self
                .lives
                .as_ref()
                .map(of_it)
                .is_some_and(|l| self.is_it(&l))
            {
                self.lives = None;
            }
            return;
        }
        let altered = rebuilt(&toks).into_iter().any(|at| {
            let named = table_name_at(&toks, at);
            named.is_some_and(|(schema, table, _)| {
                self.is_it(&(schema.unwrap_or_else(|| event_db.to_string()), table))
            })
        });
        let another_did_it = self.altered_at.is_some_and(|told| told != at);
        let taken_for_it = seeded!(
            "mysql-unlogged-change-behind-an-alter",
            true,
            !another_did_it
        );
        self.accounted |= altered && taken_for_it;
    }

    /// Take in the names, before and after in turn, of the statement `sql` that renames tables at the second `at`: the copy a schema-change tool made of the table is the table once it has its name.
    fn renamed(&mut self, sql: &str, names: &[Option<(String, String)>], at: i64) {
        for pair in names.chunks(2) {
            let [Some(from), Some(to)] = pair else {
                continue;
            };
            let takes = self.of.is(to);
            if !(takes && self.of.is_copy(from)) {
                self.copies.named((from, to), &self.of);
            }
            let copied = !self.is_it(from)
                && takes
                && self.of.is_copy(from)
                && self.copies.takes_the_name(from, sql, &self.of) != Maker::Person
                && !self.another;
            if self.is_it(from) || copied {
                self.lives = Some(to.clone());
                self.accounted |= copied || self.altered_at.is_none_or(|told| told == at);
            } else if takes {
                self.another = true;
            }
            self.another &= !self.has_the_name();
        }
    }

    /// What the statements read say of the name.
    fn verdict(&self) -> Answer<(), Replaced> {
        match &self.lives {
            Some(name) if self.of.is(name) && self.copies.untold() => {
                Answer::unknown(Why::CopyUntold)
            }
            Some(name) if self.of.is(name) => {
                match seeded!("mysql-altered-table-not-known-again", false, self.accounted) {
                    true => Answer::proven((), Evidence::Log),
                    false => Answer::unknown(Why::NotLogged),
                }
            }
            _ => Answer::refuted(Replaced::Logged),
        }
    }
}

/// Where the names of the tables stand that an `ALTER TABLE`, `CREATE INDEX`, `DROP INDEX` or `OPTIMIZE TABLE` writes down anew.
fn rebuilt(toks: &[Tok<'_>]) -> Vec<usize> {
    if let Some(at) = altered_table(toks) {
        return vec![at];
    }
    let of_index = word_is(toks, 0, "create") || word_is(toks, 0, "drop");
    if of_index && (1..3).any(|at| word_is(toks, at, "index")) {
        let on = (2..toks.len()).find(|at| word_is(toks, *at, "on"));
        return on.map(|at| at + 1).into_iter().collect();
    }
    if !word_is(toks, 0, "optimize") {
        return Vec::new();
    }
    let commas = (2..toks.len()).filter(|at| toks.get(*at) == Some(&Tok::Punct(',')));
    std::iter::once(2).chain(commas.map(|at| at + 1)).collect()
}

#[cfg(test)]
mod tests {
    use crate::answer::{Evidence, No, Why};
    use crate::mysql::column_alters::Watched;
    use crate::mysql::same_table::{
        Followed, Kept, LogAsked, LogEnd, LogPlace, LogRead, Logged, Look, answered, found, held,
        literal, no_place, statements_from,
    };
    use crate::mysql::statement::SqlMode;
    use crate::source::catalog::Replaced;
    use crate::sql::{NamePart, Sighting};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// What the statements, run in the database `d`, say of the table `d.t`.
    fn told(statements: &[&str], folds: bool) -> Result<Evidence, No<Replaced>> {
        let at_once: Vec<(&str, i64)> = statements.iter().map(|sql| (*sql, 0)).collect();
        told_at(None, &at_once, folds)
    }

    /// [`told`] of statements run at their seconds, where the catalog says the table was last altered at `altered_at`.
    fn told_at(
        altered_at: Option<i64>,
        statements: &[(&str, i64)],
        folds: bool,
    ) -> Result<Evidence, No<Replaced>> {
        let of = Watched {
            schema: "d".into(),
            table: "t".into(),
            folds,
        };
        let mut followed = Followed::new(of, altered_at);
        for (sql, at) in statements {
            followed.read(sql, "d", SqlMode::default(), *at);
        }
        let told = followed.verdict().settle(|no| no);
        told.map(|same| same.evidence())
    }

    /// Every statement that moves the time of a table and leaves it the same table explains the move.
    #[test]
    fn an_altered_table_is_the_same_table() {
        for statements in [
            &["ALTER TABLE t ADD w INT"][..],
            &["alter table d.t engine=InnoDB"],
            &["CREATE UNIQUE INDEX i ON t (v)"],
            &["create index `on` using btree on `d`.`t`(v)"],
            &["DROP INDEX i ON t"],
            &["OPTIMIZE TABLE x, t"],
            &["optimize table t"],
            &["RENAME TABLE t TO x", "RENAME TABLE x TO t"],
            &["ALTER TABLE t RENAME TO x", "ALTER TABLE x RENAME t"],
            &[
                "create /* gh-ost */ table `d`.`_t_gho` like `d`.`t`",
                "rename /* gh-ost */ table `d`.`t` to `d`.`_t_del`, `d`.`_t_gho` to `d`.`t`",
                "DROP TABLE IF EXISTS `_t_ghc` /* generated by server */",
            ],
            &[
                "alter /* gh-ost */ table `d`.`t` rename `_t_20270101235458_del`",
                "alter /* gh-ost */ table `d`.`_t_gho` rename `t`",
            ],
            &[COPY, WATCH, SWAP, GONE],
            &[
                "CREATE TABLE IF NOT EXISTS t (id INT)",
                COPY,
                WATCH,
                SWAP,
                GONE,
            ],
            &[COPY, WATCH, GONE, COPY, WATCH, SWAP, GONE],
            &[WATCH, SWAP],
            &[SWAP, GONE],
            &["DROP TABLE _t_new", SWAP, GONE],
            &[COPY, WATCH, "DROP TABLE t", "RENAME TABLE _t_new TO t"],
        ] {
            let same = Ok(Evidence::Log);
            assert_eq!(told(statements, false), same, "{statements:?}");
        }
    }

    /// The statements pt-online-schema-change leaves in the log: the copy, a trigger on the table, the swap, and the trigger gone.
    const COPY: &str = "CREATE TABLE `d`.`_t_new` (id INT)";
    const WATCH: &str = "CREATE DEFINER=`root`@`%` TRIGGER `pt_osc_d_t_ins` AFTER INSERT ON `d`.`t` \
                         FOR EACH ROW REPLACE INTO `d`.`_t_new` (`id`) VALUES (NEW.`id`)";
    const SWAP: &str = "RENAME TABLE `d`.`t` TO `d`.`_t_old`, `d`.`_t_new` TO `d`.`t`";
    const GONE: &str = "DROP TRIGGER IF EXISTS `d`.`pt_osc_d_t_ins`";

    /// The name of a copy proves nothing: one made with no trace of a tool is another table, and one the log tells nothing of is not known.
    #[test]
    fn a_copy_is_told_by_the_trace_of_its_tool() {
        let another = Err(No::Cause(Replaced::Logged));
        let untold = Err(No::NotKnown(Why::CopyUntold));
        let of_another = "CREATE TRIGGER pt_osc_d_x_ins AFTER INSERT ON x FOR EACH ROW SET @a = 1";
        for (statements, want) in [
            (&[COPY, SWAP][..], another.clone()),
            (
                &[
                    "CREATE TABLE IF NOT EXISTS _t_gho LIKE t",
                    "RENAME TABLE t TO o, _t_gho TO t",
                ],
                another.clone(),
            ),
            (&[COPY, WATCH, GONE, SWAP], another.clone()),
            (&[COPY, WATCH, GONE, COPY, SWAP], another.clone()),
            (&[COPY, of_another, SWAP], another.clone()),
            (&["ALTER TABLE fresh RENAME _t_new", SWAP], another.clone()),
            (
                &["RENAME TABLE t TO _t_new", "RENAME TABLE _t_new TO t"],
                Ok(Evidence::Log),
            ),
            (&[COPY, SWAP, COPY, WATCH, SWAP, GONE], another.clone()),
            (
                &[
                    "DROP TABLE t",
                    "CREATE TABLE t (id INT)",
                    COPY,
                    WATCH,
                    SWAP,
                    GONE,
                ],
                another,
            ),
            (&[SWAP], untold.clone()),
            (&[SWAP, SWAP, GONE], untold.clone()),
            (&[SWAP, COPY, WATCH, SWAP, GONE], untold.clone()),
            (&[SWAP, "DROP TRIGGER pt_osc_d_t_x_ins"], untold),
        ] {
            assert_eq!(told(statements, false), want, "{statements:?}");
        }
    }

    /// A statement explains the second it ran in and no other, so a change made with the log turned off is not taken for the alter before it; the copy of a schema-change tool brings a second of its own.
    #[test]
    fn an_alter_explains_its_own_second_only() {
        let not_told = Err(No::NotKnown(Why::NotLogged));
        for (statements, want) in [
            (&[("ALTER TABLE t ADD w INT", 7)][..], Ok(Evidence::Log)),
            (&[("ALTER TABLE t ADD w INT", 6)], not_told.clone()),
            (
                &[("RENAME TABLE t TO x", 7), ("RENAME TABLE x TO t", 9)],
                Ok(Evidence::Log),
            ),
            (&[("RENAME TABLE t TO x, x TO t", 6)], not_told),
            (
                &[("RENAME /* gh-ost */ TABLE t TO _t_del, _t_gho TO t", 9)],
                Ok(Evidence::Log),
            ),
        ] {
            assert_eq!(told_at(Some(7), statements, false), want, "{statements:?}");
        }
    }

    /// A name its table was taken from finds another table, whatever it is given after.
    #[test]
    fn a_dropped_or_swapped_table_is_another_table() {
        for statements in [
            &["DROP TABLE t", "CREATE TABLE t (id INT)"][..],
            &["DROP TABLE IF EXISTS x, `d`.`t`", "CREATE TABLE t LIKE x"],
            &["RENAME TABLE t TO told, t2 TO t"],
            &["RENAME TABLE t TO x", "DROP TABLE x", "RENAME TABLE y TO t"],
            &["ALTER TABLE t ADD w INT", "DROP TABLE t"],
            &[
                "DROP DATABASE d",
                "CREATE DATABASE d",
                "CREATE TABLE t (id INT)",
            ],
        ] {
            let other = Err(No::Cause(Replaced::Logged));
            assert_eq!(told(statements, false), other, "{statements:?}");
        }
    }

    /// Statements about other tables explain nothing, and on a server that folds names a name in another case is the table.
    #[test]
    fn statements_about_other_tables_explain_nothing() {
        for statements in [
            &[][..],
            &["ALTER TABLE x ADD w INT", "CREATE INDEX i ON x (t)"],
            &["DROP TABLE d2.t", "DROP DATABASE d2", "OPTIMIZE TABLE d2.t"],
            &["TRUNCATE TABLE t", "ANALYZE TABLE t", "DROP TRIGGER t"],
            &["ALTER TABLE T ADD w INT", "DROP TABLE T"],
            &["CREATE TRIGGER x AFTER INSERT ON t FOR EACH ROW SET @a = 1"],
        ] {
            let nothing = Err(No::NotKnown(Why::NotLogged));
            assert_eq!(told(statements, false), nothing, "{statements:?}");
        }
        assert_eq!(
            told(&["ALTER TABLE D.T ADD w INT"], true),
            Ok(Evidence::Log)
        );
        assert_eq!(
            told(&["DROP TABLE T"], true),
            Err(No::Cause(Replaced::Logged))
        );
    }

    /// A name is spelled by its bytes, so no quote or backslash ends it.
    #[test]
    fn a_name_is_a_literal_by_its_bytes() {
        assert_eq!(literal("t'\\é"), "_utf8mb4 X'74275cc3a9'");
    }

    /// The end of the log asked for one table stands for another of the same server last altered two seconds or more before, and for no longer than its time.
    #[test]
    fn the_end_of_the_log_is_shared_by_tables_altered_before_it() {
        let look = |altered_at, server: &str| {
            let at = Some(LogPlace {
                server: server.into(),
                ..place("b.1", 4)
            });
            let kept = Kept { at };
            let now = 1_000;
            Some(Look {
                altered_at,
                now,
                kept,
            })
        };
        let asked = |ago| LogEnd {
            at: Some(("b.1".into(), 4)),
            asked: Instant::now()
                .checked_sub(Duration::from_secs(ago))
                .unwrap(),
            server: None,
            before: i64::MIN,
        };
        let end = asked(0).dated(&[None, look(Some(1_000), "u")]);
        for (looks, shared) in [
            (vec![look(Some(998), "u"), None, look(None, "u")], true),
            (vec![look(Some(998), "u"), look(Some(999), "u")], false),
            (vec![look(Some(998), "v")], false),
            (vec![], true),
        ] {
            assert_eq!(end.is_after(&looks), shared);
        }
        let late = asked(3).dated(&[look(Some(1), "u")]);
        assert!(late.is_after(&[look(Some(995), "u")]));
        assert!(!late.is_after(&[look(Some(996), "u")]));
        assert!(!asked(0).dated(&[None]).is_after(&[look(Some(1), "u")]));
        assert!(asked(8).is_recent() && !asked(10).is_recent());
    }

    /// A read of an earlier part of the log ends where the part read before begins, one without such a part at the end of the log.
    #[test]
    fn an_earlier_part_of_the_log_is_read_up_to_the_one_held() {
        let files = &[("b.1", 1), ("b.2", 2), ("b.3", 3)];
        let held = place("b.2", 4);
        for (until, ends) in [(Some(&held), "b.2"), (None, "b.3")] {
            let url = crate::mysql::fake_server::dumping_quiet_files(("b.3", "4"), files);
            let conn = crate::mysql::dial_conn(&url, None).unwrap();
            let (said, to) = statements_from(conn, &place("b.1", 4), until)
                .unwrap()
                .unwrap();
            assert!(said.is_empty());
            assert_eq!((to.file.as_str(), to.pos), (ends, 4));
        }
    }

    /// Every source of one login shares what was asked of its log; another login, server or a URL without a login does not.
    #[test]
    fn the_exports_of_one_login_share_what_was_asked_of_the_log() {
        let of = |url: &str| LogAsked::of(url);
        let one = of("mysql://u:p@shared-log:3306/d");
        assert!(Arc::ptr_eq(&one, &of("mysql://u:p@shared-log:3306/other")));
        for other in [
            "v:p@shared-log:3306",
            "u:p@shared-log:3307",
            "u:p@shared:3306",
        ] {
            assert!(
                !Arc::ptr_eq(&one, &of(&format!("mysql://{other}/d"))),
                "{other}"
            );
        }
        assert!(!Arc::ptr_eq(&of("mysql://server"), &of("mysql://server")));
    }

    /// A table looked at after another keeps the end of the log asked for that one, unless it was altered since.
    #[test]
    fn a_second_table_asks_for_the_end_of_the_log_only_when_altered_since() {
        let script = |told| {
            [
                ("MASTER STATUS", Ok(&["b.2", "8"][..])),
                ("TABLES", Ok(told)),
            ]
        };
        let (before, since) = (
            script(&["0", "990", "1000", "u"]),
            script(&["0", "999", "1000", "u"]),
        );
        let name = NamePart {
            name: "t".into(),
            quoted: false,
        };
        for (script, kept) in [(before, "b.1"), (since, "b.2")] {
            let url = crate::mysql::fake_server::scripted(Box::leak(Box::new(script)));
            let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
            let end = Some(LogEnd {
                at: Some(("b.1".into(), 4)),
                asked: Instant::now(),
                server: Some("u".into()),
                before: 998,
            });
            let asked = LogAsked {
                end: Mutex::new(end),
                ..LogAsked::default()
            };
            let told = found(&mut conn, "db", &[vec![name.clone()]], &asked).unwrap();
            let log = told[0].as_ref().unwrap().log.clone();
            let at = held(&asked.end).clone().unwrap().at.unwrap().0;
            assert_eq!(
                (Kept::read(log.as_deref()).at.unwrap().file, at),
                (kept.into(), kept.into())
            );
        }
    }

    fn place(file: &str, pos: u64) -> LogPlace {
        LogPlace {
            server: "u".into(),
            file: file.into(),
            pos,
        }
    }

    /// A look at a table altered at `second`, with the log ending at `at` then.
    fn seen(second: u32, at: Option<LogPlace>) -> Sighting {
        Sighting {
            number: format!("2027-01-01T00:00:0{second}Z"),
            log: Kept { at }.stored(),
        }
    }

    fn named(name: &[&str]) -> Vec<NamePart> {
        let part = |part: &&str| NamePart {
            name: part.to_string(),
            quoted: false,
        };
        name.iter().map(part).collect()
    }

    /// A server that lets no one read its log is not dialled for it.
    fn no_dial() -> crate::error::Result<mysql::Conn> {
        Err(test_anyhow!("dialled"))
    }

    /// A connection for the log is opened only when the time moved, whatever the state kept of the last look.
    #[test]
    fn a_table_that_was_not_altered_costs_no_connection() {
        let table = named(&["t"]);
        let at = Some(place("b.1", 4));
        let older = Sighting {
            log: Some(r#"{"at":{"server":"u","file":"b.1","pos":4},"has_twin":true}"#.into()),
            ..seen(1, None)
        };
        assert_eq!(Kept::read(older.log.as_deref()), Kept { at: at.clone() });
        assert_eq!(Kept { at: None }.stored(), None);
        let garbled = Sighting {
            log: Some("not a place".into()),
            ..seen(1, None)
        };
        for was in [&seen(1, at), &seen(1, None), &older, &garbled] {
            let asked = |now| answered(no_dial, &LogAsked::default(), ("d", &table), (was, &now));
            let same = asked(seen(1, None)).unwrap().settle(|no| no);
            assert_eq!(same.map(|s| s.evidence()), Ok(Evidence::Catalog));
            assert!(asked(seen(2, None)).is_err(), "{was:?}");
        }
    }

    /// The log read once answers for every table seen at a place it holds, each from its own place on and under the database its name means.
    #[test]
    fn a_log_read_once_answers_for_every_table() {
        let logged = |sql: &str, second: i64, end: (&str, u64)| Logged {
            sql: sql.into(),
            db: "d".into(),
            mode: SqlMode::default(),
            at: 1_798_761_600 + second,
            ends: (end.0.into(), end.1),
        };
        let asked = |read| LogAsked {
            read: Mutex::new(Some(read)),
            ..LogAsked::default()
        };
        let read = || LogRead {
            from: place("b.9", 50),
            to: place("b.10", 90),
            statements: vec![
                logged("DROP TABLE t", 2, ("b.9", 60)),
                logged("CREATE TABLE t (id INT)", 3, ("b.9", 70)),
                logged("ALTER TABLE t ADD w INT", 7, ("b.10", 80)),
            ],
            folds: false,
            tells_the_statement: true,
        };
        let kept = asked(read());
        let another = Some(Err(No::Cause(Replaced::Logged)));
        let same = Some(Ok(Evidence::Log));
        for (own, name, from, now, want) in [
            ("d2", &["d", "t"][..], ("b.9", 70), 7, same.clone()),
            ("d", &["t"], ("b.9", 70), 7, same.clone()),
            ("d", &["t"], ("b.10", 79), 7, same.clone()),
            ("d", &["t"], ("b.9", 69), 7, same),
            ("d", &["t"], ("b.9", 50), 7, another),
        ] {
            let was = seen(1, Some(place(from.0, from.1)));
            let now = seen(now, Some(place("b.10", 90)));
            let told = answered(no_dial, &kept, (own, &named(name)), (&was, &now));
            let told = told
                .ok()
                .map(|told| told.settle(|no| no).map(|same| same.evidence()));
            assert_eq!(told, want, "{own} {name:?} {from:?}");
        }
        for (own, from, now) in [
            ("d", ("b.10", 80), 7),
            ("d2", ("b.9", 50), 7),
            ("d", ("b.9", 70), 8),
        ] {
            let kept = asked(read());
            let was = seen(1, Some(place(from.0, from.1)));
            let now = seen(now, Some(place("b.10", 90)));
            let told = answered(no_dial, &kept, (own, &named(&["t"])), (&was, &now));
            assert!(
                told.is_err(),
                "a change not logged yet is read on for: {own} {from:?}"
            );
        }
        let was = seen(1, Some(place("b.9", 70)));
        let on_another = LogPlace {
            server: "v".into(),
            ..place("b.10", 90)
        };
        for end in [
            Some(place("b.10", 91)),
            Some(place("b.11", 4)),
            Some(on_another),
            None,
        ] {
            let kept = asked(read());
            let now = seen(7, end);
            let told = answered(no_dial, &kept, ("d", &named(&["t"])), (&was, &now));
            assert!(told.is_err(), "a log that grew is read on: {now:?}");
        }
    }

    /// A place that was not kept is told by its reason, and a grant is advised only where one would help.
    #[test]
    fn a_grant_is_advised_only_to_a_server_that_writes_a_log() {
        for (writes, want, grants) in [
            ("0", "writes no binary log", false),
            ("1", "is not known", true),
        ] {
            let url = crate::mysql::fake_server::answering("@@log_bin", Some(writes));
            let mut conn = crate::mysql::dial_conn(&url, None).unwrap();
            let told = no_place(&mut conn).unwrap();
            assert!(told.contains(want), "{told}");
            assert_eq!(told.contains("GRANT"), grants, "{told}");
        }
    }
}

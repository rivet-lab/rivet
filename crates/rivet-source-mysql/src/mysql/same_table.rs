//! Whether a name finds the table it found before: by the second the table was last altered in and, when that moved, by what the binary log says was done to it.

use std::sync::atomic::{AtomicU32, Ordering};

use mysql::binlog::EventType;
use mysql::binlog::events::EventData;
use mysql::prelude::Queryable as _;
use mysql::{BinlogDumpFlags, BinlogRequest};

use crate::answer::{Answer, Evidence, Why};
use crate::error::{Result, codes};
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

/// A place in the binary log of one server.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct LogPlace {
    server: String,
    file: String,
    pos: u64,
}

impl LogPlace {
    /// Where the log of the server behind `conn` ends now; `None` when it keeps none or does not tell this login.
    pub(super) fn now(conn: &mut mysql::Conn) -> Result<Option<Self>> {
        let (file, pos) = match current_coordinates(conn) {
            Ok(found) => found,
            Err(refused) => {
                return match conn.ping() {
                    Ok(()) => Ok(None),
                    Err(_) => Err(refused),
                };
            }
        };
        Ok(server_of(conn)?.map(|server| Self { server, file, pos }))
    }

    /// The place as the state keeps it.
    fn stored(&self) -> Option<String> {
        serde_json::to_string(self).ok()
    }

    /// The place `stored` names, if it is one.
    fn read(stored: &str) -> Option<Self> {
        serde_json::from_str(stored).ok()
    }
}

/// The id the server behind `conn` gave itself.
fn server_of(conn: &mut mysql::Conn) -> Result<Option<String>> {
    conn.query_first("SELECT @@server_uuid").my()
}

/// The schema each of `relations` is found in, `own` for a bare name, and the second its table was last altered in, which is over when it is read.
pub(super) fn found(
    conn: &mut mysql::Conn,
    own: &str,
    relations: &[Vec<NamePart>],
) -> Result<Vec<Option<FoundRelation>>> {
    let log = LogPlace::now(conn)?.and_then(|place| place.stored());
    let mut all = Vec::with_capacity(relations.len());
    for relation in relations {
        let (schema, table) = schema_and_table(own, relation);
        let mut seen = altered_at(conn, schema, table)?;
        if seen.as_ref().is_some_and(|(_, over)| *over == Some(false)) {
            std::thread::sleep(std::time::Duration::from_secs(1));
            seen = altered_at(conn, schema, table)?;
        }
        all.push(
            seen.filter(|_| seeded!("progress-not-bound-to-the-url-database", false, true))
                .map(|(number, _)| FoundRelation {
                    schema: schema.to_string(),
                    log: log.clone().filter(|_| number.is_some()),
                    number,
                    database: None,
                }),
        );
    }
    Ok(all)
}

/// The database and the name `relation` spells, `own` for one written without a database.
fn schema_and_table<'a>(own: &'a str, relation: &'a [NamePart]) -> (&'a str, &'a str) {
    match relation {
        [schema, table] => (&schema.name, &table.name),
        [table] => (own, &table.name),
        _ => (own, ""),
    }
}

/// The second a table was last altered in, `None` for a view, and whether that second is over.
type AlteredAt = (Option<String>, Option<bool>);

/// When the table was last altered, as the catalog tells it now; `None` when there is no such relation.
fn altered_at(conn: &mut mysql::Conn, schema: &str, table: &str) -> Result<Option<AlteredAt>> {
    let row: Option<(Option<i64>, Option<bool>)> = conn
        .exec_first(
            "SELECT UNIX_TIMESTAMP(CREATE_TIME), CREATE_TIME < NOW() \
               FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (schema, table),
        )
        .my()?;
    let second = |at| {
        let at = chrono::DateTime::from_timestamp(at, 0)?;
        Some(at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    };
    Ok(row.map(|(at, over)| (at.and_then(second), over)))
}

/// Whether the table seen `now` is the one seen as `was`: `conn` gives the connection the log is read over, asked for only when the table was altered since.
pub(super) fn answered(
    conn: impl FnOnce() -> Result<mysql::Conn>,
    (own, table): (&str, &[NamePart]),
    (was, now): (&Sighting, &Sighting),
) -> Result<Answer<(), Replaced>> {
    if was.number == now.number {
        return Ok(Answer::proven((), Evidence::Catalog));
    }
    let Some(place) = was.log.as_deref().and_then(LogPlace::read) else {
        let why = "where the binary log stood when the table was last read is not known";
        return Ok(Answer::unknown(Why::LogUnread(format!(
            "{why}; {LET_IT_READ}"
        ))));
    };
    let mut conn = conn()?;
    if let Some(why) = unreadable(&mut conn, &place)? {
        return Ok(Answer::unknown(Why::LogUnread(why)));
    }
    let (schema, table) = schema_and_table(own, table);
    let mut followed = Followed::new(Watched {
        schema: schema.to_string(),
        table: table.to_string(),
        folds: folds_names_on(&mut conn)?,
    });
    let read = each_statement(conn, (&place.file, place.pos), |sql, db, mode| {
        followed.read(sql, db, mode);
    })?;
    Ok(match read {
        Ok(()) => followed.verdict(),
        Err(refused) => Answer::unknown(Why::LogUnread(format!("{refused}; {LET_IT_READ}"))),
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

/// Hand every statement the binary log holds from `file:pos` to its end now to `each`, with the database it ran in and its SQL mode; the inner error is the server's refusal to send the log.
pub(super) fn each_statement(
    conn: mysql::Conn,
    (file, pos): (&str, u64),
    mut each: impl FnMut(&str, &str, SqlMode),
) -> Result<std::result::Result<(), mysql::MySqlError>> {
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
    for event in log {
        let event = match event {
            Ok(event) => event,
            Err(mysql::Error::MySqlError(refused)) => return Ok(Err(refused)),
            Err(e) => return Err(met(e)),
        };
        if !matches!(event.header().event_type(), Ok(EventType::QUERY_EVENT)) {
            continue;
        }
        let data = event.read_data().or_code(&codes::SOURCE_CDC_UNDECODABLE)?;
        if let Some(EventData::QueryEvent(said)) = data {
            let spelling = Spelling::of_collation(client_collation(said.status_vars_raw()));
            let (sql, _) = lossless_text(said.query_raw(), spelling);
            let (db, _) = lossless_text(said.schema_raw(), Spelling::Utf8);
            each(&sql, &db, event_mode(&said));
        }
    }
    Ok(Ok(()))
}

/// One table followed through the statements of a log, under whatever name it has.
struct Followed {
    of: Watched,
    /// Where the table is now; `None` once it was dropped.
    lives: Option<(String, String)>,
    /// Whether a statement moved the second the table was last altered in.
    altered: bool,
}

impl Followed {
    /// The table `of` before the first statement.
    fn new(of: Watched) -> Self {
        Self {
            lives: Some((of.schema.clone(), of.table.clone())),
            of,
            altered: false,
        }
    }

    /// Whether `name` is the table as it is called now.
    fn is_it(&self, name: &(String, String)) -> bool {
        self.lives.as_ref().is_some_and(|l| self.of.same(l, name))
    }

    /// Take in the statement `sql`, run in the database `event_db`.
    fn read(&mut self, sql: &str, event_db: &str, mode: SqlMode) {
        if let Some(names) = renamed_tables(sql, event_db, mode) {
            return self.renamed(&names);
        }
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
        let toks = significant(sql, mode);
        let altered = rebuilt(&toks).into_iter().any(|at| {
            let named = table_name_at(&toks, at);
            named.is_some_and(|(schema, table, _)| {
                self.is_it(&(schema.unwrap_or_else(|| event_db.to_string()), table))
            })
        });
        self.altered |= altered;
    }

    /// Take in the names, before and after in turn, of a statement that renames tables: the copy a schema-change tool made of the table is the table once it has its name.
    fn renamed(&mut self, names: &[Option<(String, String)>]) {
        for pair in names.chunks(2) {
            let [Some(from), Some(to)] = pair else {
                continue;
            };
            let copied = self.of.is(to) && self.of.is_copy(from);
            if self.is_it(from) || copied {
                self.lives = Some(to.clone());
                self.altered = true;
            }
        }
    }

    /// What the statements read say of the name.
    fn verdict(&self) -> Answer<(), Replaced> {
        match &self.lives {
            Some(name) if self.of.is(name) => {
                match seeded!("mysql-altered-table-not-known-again", false, self.altered) {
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
    use crate::mysql::same_table::{Followed, LogPlace, answered};
    use crate::mysql::statement::SqlMode;
    use crate::source::catalog::Replaced;
    use crate::sql::{NamePart, Sighting};

    /// What the statements, run in the database `d`, say of the table `d.t`.
    fn told(statements: &[&str], folds: bool) -> Result<Evidence, No<Replaced>> {
        let mut followed = Followed::new(Watched {
            schema: "d".into(),
            table: "t".into(),
            folds,
        });
        for sql in statements {
            followed.read(sql, "d", SqlMode::default());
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
            &["RENAME TABLE t TO _t_del, _t_gho TO t", "DROP TABLE _t_del"],
            &["RENAME TABLE `d`.`t` TO `d`.`_t_old`, `d`.`_t_new` TO `d`.`t`"],
        ] {
            let same = Ok(Evidence::Log);
            assert_eq!(told(statements, false), same, "{statements:?}");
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

    /// The server is asked for its log only when the time moved and the place to read from is known.
    #[test]
    fn a_table_that_was_not_altered_costs_no_connection() {
        let table = [NamePart {
            name: "t".into(),
            quoted: false,
        }];
        let seen = |number: &str, log: Option<&str>| Sighting {
            number: number.into(),
            log: log.map(str::to_string),
        };
        let asked = |was: &Sighting, now: &Sighting| {
            let dials = || -> crate::error::Result<mysql::Conn> { Err(test_anyhow!("dialled")) };
            answered(dials, ("d", &table), (was, now))
        };
        let place = LogPlace {
            server: "u".into(),
            file: "b.1".into(),
            pos: 4,
        };
        let stored = place.stored().unwrap();
        assert_eq!(LogPlace::read(&stored), Some(place));
        let same = asked(&seen("1", Some(&stored)), &seen("1", None)).unwrap();
        let same = same.settle(|no| no).map(|same| same.evidence());
        assert_eq!(same, Ok(Evidence::Catalog));
        for log in [None, Some("not a place")] {
            let told = asked(&seen("1", log), &seen("2", None)).unwrap();
            let told = told.settle(|no| format!("{no:?}")).unwrap_err();
            assert!(told.contains("LogUnread"), "{told}");
        }
        assert!(asked(&seen("1", Some(&stored)), &seen("2", None)).is_err());
    }
}

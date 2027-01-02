//! Whether a name finds the table it found before: by the second the table was last altered in and, when that moved, by what the binary log says was done to it.

use std::sync::atomic::{AtomicU32, Ordering};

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
    /// Whether a table with all its columns was last altered in the same second, so the two could swap their names unseen.
    #[serde(default)]
    has_twin: bool,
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

/// The schema each of `relations` is found in, `own` for a bare name, and the second its table was last altered in, which is over when it is read.
pub(super) fn found(
    conn: &mut mysql::Conn,
    own: &str,
    relations: &[Vec<NamePart>],
) -> Result<Vec<Option<FoundRelation>>> {
    let end = end_of_log(conn);
    let mut all = Vec::with_capacity(relations.len());
    for relation in relations {
        let (schema, table) = schema_and_table(own, relation);
        let mut seen = look(conn, schema, table, &end)?;
        if seen.as_ref().is_some_and(|look| look.over == Some(false)) {
            std::thread::sleep(std::time::Duration::from_secs(1));
            seen = look(conn, schema, table, &end)?;
        }
        all.push(
            seen.filter(|_| seeded!("progress-not-bound-to-the-url-database", false, true))
                .map(|look| FoundRelation {
                    schema: schema.to_string(),
                    log: look.kept.stored().filter(|_| look.altered_at.is_some()),
                    number: look.altered_at,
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

/// What the catalog tells of a table at one look.
struct Look {
    /// The second it was last altered in, `None` for a view.
    altered_at: Option<String>,
    /// Whether that second is over.
    over: Option<bool>,
    kept: Kept,
}

/// `name` as a literal no SQL mode reads another way.
fn literal(name: &str) -> String {
    format!("_utf8mb4 X'{}'", crate::types::hex_bytes(name.as_bytes()))
}

/// The table `schema.table` as the catalog tells it now, its log ending at `end`; `None` when there is no such relation.
fn look(
    conn: &mut mysql::Conn,
    schema: &str,
    table: &str,
    end: &Option<(String, u64)>,
) -> Result<Option<Look>> {
    let (schema, table) = (literal(schema), literal(table));
    let server = end.as_ref().map_or("NULL", |_| "@@server_uuid");
    type Told = (Option<i64>, Option<bool>, Option<String>, bool);
    let told: Option<Told> = conn
        .query_first(format!(
            "SELECT UNIX_TIMESTAMP(t.CREATE_TIME), t.CREATE_TIME < NOW(), {server}, \
                    CASE WHEN EXISTS (SELECT 1 FROM information_schema.TABLES o \
                                       WHERE o.CREATE_TIME = t.CREATE_TIME \
                                         AND NOT (o.TABLE_SCHEMA = t.TABLE_SCHEMA \
                                                  AND o.TABLE_NAME = t.TABLE_NAME)) \
                         THEN EXISTS ({twin}) ELSE FALSE END \
               FROM information_schema.TABLES t \
              WHERE t.TABLE_SCHEMA = {schema} AND t.TABLE_NAME = {table}",
            twin = twin_of(&schema, &table)
        ))
        .my()?;
    let Some((at, over, server, has_twin)) = told else {
        return Ok(None);
    };
    let place = server.zip(end.clone());
    let second = |at| {
        let at = chrono::DateTime::from_timestamp(at, 0)?;
        Some(at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    };
    Ok(Some(Look {
        altered_at: at.and_then(second),
        over,
        kept: Kept {
            at: place.map(|(server, (file, pos))| LogPlace { server, file, pos }),
            has_twin: seeded!("mysql-twin-tables-not-told-apart", false, has_twin),
        },
    }))
}

/// The query of the tables last altered in the second of `t` that have every column of it; `t` is the table that the literals `schema` and `table` name.
fn twin_of(schema: &str, table: &str) -> String {
    format!(
        "SELECT 1 FROM information_schema.TABLES o \
           JOIN information_schema.COLUMNS c \
             ON c.TABLE_SCHEMA = o.TABLE_SCHEMA AND c.TABLE_NAME = o.TABLE_NAME \
           JOIN information_schema.COLUMNS m ON m.COLUMN_NAME = c.COLUMN_NAME \
            AND m.TABLE_SCHEMA = {schema} AND m.TABLE_NAME = {table} \
          WHERE o.CREATE_TIME = t.CREATE_TIME \
            AND NOT (o.TABLE_SCHEMA = {schema} AND o.TABLE_NAME = {table}) \
          GROUP BY o.TABLE_SCHEMA, o.TABLE_NAME \
         HAVING COUNT(*) = (SELECT COUNT(*) FROM information_schema.COLUMNS \
                             WHERE TABLE_SCHEMA = {schema} AND TABLE_NAME = {table})"
    )
}

/// A statement of the log that may have made, altered, renamed or dropped a table.
struct Logged {
    sql: String,
    db: String,
    mode: SqlMode,
    /// The second its server began it in, which a table it writes down anew is then told to be altered in.
    at: i64,
}

/// The statements about tables that the log of one server holds from a place on.
pub(super) struct LogSince {
    from: LogPlace,
    statements: Vec<Logged>,
    folds: bool,
    /// Whether the catalog tells the second of the statement that altered a table; before MySQL 8.0 it is the one a file was made in.
    tells_the_statement: bool,
}

/// What the log of the server behind `conn` holds about tables from `from` on, or why it cannot be read.
fn log_since(
    mut conn: mysql::Conn,
    from: LogPlace,
) -> Result<std::result::Result<LogSince, String>> {
    if let Some(why) = unreadable(&mut conn, &from)? {
        return Ok(Err(why));
    }
    let folds = folds_names_on(&mut conn)?;
    let tells_the_statement = conn.server_version().0 >= 8;
    let mut statements = Vec::new();
    let read = each_statement(conn, (&from.file, from.pos), |sql, db, mode, at| {
        let toks = significant(sql, mode);
        let of_tables = ["alter", "create", "drop", "rename", "optimize"];
        if of_tables.iter().any(|word| word_is(&toks, 0, word)) {
            let (sql, db) = (sql.to_string(), db.to_string());
            statements.push(Logged { sql, db, mode, at });
        }
    })?;
    Ok(match read {
        Ok(()) => Ok(LogSince {
            from,
            statements,
            folds,
            tells_the_statement,
        }),
        Err(refused) => Err(format!("{refused}; {LET_IT_READ}")),
    })
}

/// Whether the table seen `now` is the one seen as `was`: `conn` gives the connection the log is read over, asked for only when the table was altered since or had a twin it could have been swapped with, and only when `kept` is not already what the log holds from that place on.
pub(super) fn answered(
    conn: impl FnOnce() -> Result<mysql::Conn>,
    kept: &mut Option<LogSince>,
    (own, table): (&str, &[NamePart]),
    (was, now): (&Sighting, &Sighting),
) -> Result<Answer<(), Replaced>> {
    let same_second = was.number == now.number;
    let before = Kept::read(was.log.as_deref());
    if same_second && !before.has_twin {
        return Ok(Answer::proven((), Evidence::Catalog));
    }
    let Some(place) = before.at else {
        return Ok(Answer::unknown(Why::LogUnread(no_place(&mut conn()?)?)));
    };
    let log = match kept.take().filter(|log| log.from == place) {
        Some(log) => log,
        None => match log_since(conn()?, place)? {
            Ok(log) => log,
            Err(why) => return Ok(Answer::unknown(Why::LogUnread(why))),
        },
    };
    let (schema, table) = schema_and_table(own, table);
    let altered_at = chrono::DateTime::parse_from_rfc3339(&now.number).ok();
    let mut followed = Followed::new(
        Watched {
            schema: schema.to_string(),
            table: table.to_string(),
            folds: log.folds,
        },
        altered_at
            .filter(|_| log.tells_the_statement)
            .map(|at| at.timestamp()),
    );
    followed.accounted = same_second;
    for said in &log.statements {
        followed.read(&said.sql, &said.db, said.mode, said.at);
    }
    *kept = Some(log);
    Ok(followed.verdict())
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

/// Hand every statement the binary log holds from `file:pos` to its end now to `each`, with the database it ran in, its SQL mode and the second it began in; the inner error is the server's refusal to send the log.
pub(super) fn each_statement(
    conn: mysql::Conn,
    (file, pos): (&str, u64),
    mut each: impl FnMut(&str, &str, SqlMode, i64),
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
        let at = i64::from(event.header().timestamp());
        let data = event.read_data().or_code(&codes::SOURCE_CDC_UNDECODABLE)?;
        if let Some(EventData::QueryEvent(said)) = data {
            let spelling = Spelling::of_collation(client_collation(said.status_vars_raw()));
            let (sql, _) = lossless_text(said.query_raw(), spelling);
            let (db, _) = lossless_text(said.schema_raw(), Spelling::Utf8);
            each(&sql, &db, event_mode(&said), at);
        }
    }
    Ok(Ok(()))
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
        Followed, Kept, LogPlace, LogSince, Logged, answered, literal, no_place,
    };
    use crate::mysql::statement::SqlMode;
    use crate::source::catalog::Replaced;
    use crate::sql::{NamePart, Sighting};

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

    /// A connection for the log is opened only when the time moved, or a twin makes an equal time no evidence.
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
            answered(dials, &mut None, ("d", &table), (was, now))
        };
        let place = LogPlace {
            server: "u".into(),
            file: "b.1".into(),
            pos: 4,
        };
        let kept = |at: Option<LogPlace>, has_twin| Kept { at, has_twin };
        let stored = kept(Some(place.clone()), false).stored().unwrap();
        let twin = kept(Some(place.clone()), true).stored().unwrap();
        let twin_alone = kept(None, true).stored().unwrap();
        assert_eq!(Kept::read(Some(&twin)), kept(Some(place), true));
        assert_eq!(kept(None, false).stored(), None);
        let same = asked(&seen("1", Some(&stored)), &seen("1", None)).unwrap();
        let same = same.settle(|no| no).map(|same| same.evidence());
        assert_eq!(same, Ok(Evidence::Catalog));
        for (log, now) in [
            (None, "2"),
            (Some("not a place"), "2"),
            (Some(twin_alone.as_str()), "1"),
        ] {
            assert!(asked(&seen("1", log), &seen(now, None)).is_err());
        }
        assert!(asked(&seen("1", Some(&stored)), &seen("2", None)).is_err());
        assert!(asked(&seen("1", Some(&twin)), &seen("1", None)).is_err());
    }

    /// What the log held from a place on answers for every table seen at that place, each under the database its name means.
    #[test]
    fn a_log_read_once_answers_for_every_table() {
        let place = LogPlace {
            server: "u".into(),
            file: "b.1".into(),
            pos: 4,
        };
        let twin = Kept {
            at: Some(place.clone()),
            has_twin: true,
        };
        let seen = |second: u32| Sighting {
            number: format!("2027-01-01T00:00:0{second}Z"),
            log: twin.stored(),
        };
        let altered = Logged {
            sql: "ALTER TABLE t ADD w INT".into(),
            db: "d".into(),
            mode: SqlMode::default(),
            at: 1_798_761_607,
        };
        let mut kept = Some(LogSince {
            from: place,
            statements: vec![altered],
            folds: false,
            tells_the_statement: true,
        });
        let not_told = Err(No::NotKnown(Why::NotLogged));
        for (own, name, now, want) in [
            ("d", &["t"][..], 7, Ok(Evidence::Log)),
            ("d2", &["d", "t"], 7, Ok(Evidence::Log)),
            ("d2", &["t"], 7, not_told.clone()),
            ("d", &["t"], 8, not_told),
            ("d2", &["t"], 1, Ok(Evidence::Log)),
        ] {
            let parts = name.iter().map(|part| NamePart {
                name: part.to_string(),
                quoted: false,
            });
            let table: Vec<NamePart> = parts.collect();
            let dials = || -> crate::error::Result<mysql::Conn> { Err(test_anyhow!("dialled")) };
            let told = answered(dials, &mut kept, (own, &table), (&seen(1), &seen(now)));
            let told = told.unwrap().settle(|no| no).map(|same| same.evidence());
            assert_eq!(told, want, "{own} {name:?} {now}");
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

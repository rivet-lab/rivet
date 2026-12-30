//! The column grants of the run's account, and what moves them while the log is read.

use crate::config::TlsConfig;
use crate::error::Result;
use crate::mysql::MysqlSource;
use crate::mysql::cdc::ddl::{is_transaction_control, statement_frame};
use crate::mysql::cdc::rows_event::CachedTableMap;
use crate::mysql::cdc::session::{Dial, connect_conn};
use crate::mysql::cdc_names::{bare_name_databases, own_db_on};
use crate::mysql::column_grants::NAMES_MATCH;
use crate::source::column_grants as grants;
use crate::source::engine_interface::SourceLink;
use mysql::binlog::events::EventData;
use std::collections::HashMap;

#[cfg(feature = "seeded")]
pub(super) static GRANTS_SESSION: std::sync::Mutex<Option<mysql::Conn>> =
    std::sync::Mutex::new(None);

/// The columns the run may read, and the statements that may have changed them.
#[derive(Default)]
pub(super) struct GrantWatch {
    /// `columns_from: grants`: each configured table's readable columns; `None` = every column.
    pub(super) readable: Option<HashMap<String, crate::source::cdc::ReadableColumns>>,
    /// `(file, position)` of the first privilege statement not yet answered by a re-read.
    pub(super) pending: Option<(String, u64)>,
    /// Whether the binlog is between a `BEGIN` and the commit that closes it: no privilege statement can sit inside.
    pub(super) in_transaction: bool,
}

impl GrantWatch {
    /// The positions of `names` the run may deliver of `schema`.`table`: `None` for every column, `Some(None)` for a table it does not capture; the columns it leaves out are said.
    pub(super) fn kept(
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
    pub(super) fn note_statement(&mut self, raw: &[u8], file: &str, log_pos: u64) {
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
    pub(super) fn refuse_a_change(&mut self, configured: &[String], dial: &Dial) -> Result<()> {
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
        let read = readable_on(&mut conn, configured, true)?;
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
    let own_db = own_db_on(conn)?;
    let bare_db = bare_name_databases(conn, &own_db, configured)?;
    crate::mysql::column_grants::readable_columns_of(conn, configured, &own_db, &bare_db).map(Some)
}

/// The readable columns of `configured` as a batch read sees them: a bare name is the connection's own database.
pub(crate) fn readable_for_batch(
    conn: &mut mysql::Conn,
    configured: &[String],
) -> Result<HashMap<String, crate::source::cdc::ReadableColumns>> {
    let own_db = own_db_on(conn)?;
    let bare = seeded!(
        "column-grants-batch-bare-name-read-by-the-stream-rule",
        bare_name_databases(conn, &own_db, configured)?,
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
    let own_db = own_db_on(&mut conn)?;
    let bare_db = bare_name_databases(&mut conn, &own_db, configured)?;
    crate::mysql::column_grants::resolve_grants(&mut conn, configured, &own_db, &bare_db, declared)
        .map(std::sync::Arc::new)
}

/// Refuse when the grants the stream opens under are not the ones this run resolved before its anchor.
pub(super) fn refuse_grants_moved_since_resolved(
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
    source: SourceLink<'_>,
    tables: &[String],
) -> Result<HashMap<String, crate::source::cdc::ReadableColumns>> {
    let src = MysqlSource::lent(source)?;
    let readable = src.ask(|conn| readable_on(conn.as_mut(), tables, true))?;
    source.kept.give(Box::new(src));
    Ok(readable.unwrap_or_default())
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
        log::warn!(target: "rivet_source_mysql::mysql::cdc", "{said}");
    }
}

/// Whether a pending grants re-read is taken at this event: it can carry a row of a captured table or change what is captured.
pub(super) fn grants_re_read_due(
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

/// Whether a statement that marks a re-read does so in this run: only under the grants policy.
fn re_read_marked(policy: bool, marks: bool) -> bool {
    policy && marks
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::account_grants::{
        GrantWatch, grants_difference, grants_re_read_due, re_read_marked, regranted, say_left_out,
    };
    use crate::mysql::cdc::ddl::statement_frame;
    use crate::mysql::cdc::query_refusal::mention_under_policy;
    use crate::mysql::cdc::rows_event::CachedTableMap;
    use crate::source::cdc::ReadableColumns;
    use mysql::binlog::events::{EventData, QueryEvent, RowsEventData, TableMapEvent};
    use std::collections::HashMap;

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
            say_left_out(&mut readable, "t", &names);
            assert_eq!(readable.unreadable, hidden, "{names:?}");
        }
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

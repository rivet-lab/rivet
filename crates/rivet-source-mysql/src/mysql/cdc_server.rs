//! What a change stream needs of its MySQL server, and where the server's log stands.

use crate::mysql::MysqlSource;
use crate::source::engine_interface::SourceLink;
use mysql::prelude::Queryable as _;
use serde_json::Value as Json;

use crate::error::{Result, codes};
use crate::mysql::cdc::identity::{BinlogEventAt, EventUnread};
use crate::mysql::cdc::routing::folds_case;
use crate::mysql::cdc::session::{
    UNKNOWN_STATEMENT, answer_or_unknown, binlog_disabled, log_refusal, refuse_compressed_binlog,
    refuse_replica_without_relog, server_error_code,
};
use crate::mysql::cdc_names::{check_configured_tables_are_routable, refuse_absent_tables_on};
use crate::mysql::errors::{MYSQL, My as _};
use crate::source::cdc::DrainMode;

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
pub(crate) fn row_metadata_or_legacy(
    read: std::result::Result<Option<String>, mysql::Error>,
) -> std::result::Result<Option<String>, mysql::Error> {
    match read {
        Err(mysql::Error::MySqlError(e)) if e.code == 1193 => Ok(None),
        other => other,
    }
}

/// Live half of [`row_metadata_refusal`]: refuse at open unless the server writes column names.
pub(crate) fn refuse_nameless_binlog(conn: &mut mysql::Conn) -> Result<()> {
    let m = row_metadata_or_legacy(conn.query_first("SELECT @@global.binlog_row_metadata")).my()?;
    if let Some(why) = row_metadata_refusal(m.as_deref())
        && seeded!("mysql-cdc-nameless-binlog-opened", false, true)
    {
        crate::rivet_bail!(crate::error::codes::SOURCE_CDC_PREREQUISITE, "{why}");
    }
    Ok(())
}

/// The open's refusals (row metadata, compression, replica re-log, routing, row image), asked before any anchor or snapshot part is written.
pub(crate) fn refuse_unmet_prerequisites(
    source: SourceLink<'_>,
    configured_tables: &[String],
    mode: DrainMode,
    columns_from_grants: bool,
) -> Result<()> {
    MysqlSource::asked(source, |conn| {
        refuse_unmet_prerequisites_on(conn, configured_tables, mode)?;
        crate::source::cdc::refuse_a_partial_image(
            crate::config::SourceType::Mysql,
            row_image_on(conn)?,
        )?;
        if columns_from_grants {
            return Ok(());
        }
        refuse_absent_tables_on(conn, configured_tables)
    })
}

/// Every refusal of the open, asked on `conn` before the anchor is written or the dump starts.
pub(crate) fn refuse_unmet_prerequisites_on(
    conn: &mut mysql::Conn,
    configured_tables: &[String],
    mode: DrainMode,
) -> Result<()> {
    refuse_nameless_binlog(conn)?;
    refuse_compressed_binlog(conn)?;
    refuse_replica_without_relog(conn)?;
    check_configured_tables_are_routable(conn, configured_tables)?;
    seeded!(
        "check-skips-the-right-to-read-the-log",
        Ok(()),
        refuse_an_unreadable_log(conn, mode)
    )
}

/// Refuse a login that may not dump the binlog or, for a bounded drain, ask where it ends, by statements that need the same rights.
pub(crate) fn refuse_an_unreadable_log(conn: &mut mysql::Conn, mode: DrainMode) -> Result<()> {
    if mode.is_bounded() {
        current_coordinates(conn)?;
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
pub(crate) fn refuse_an_unknown_start(source: SourceLink<'_>) -> Result<()> {
    MysqlSource::asked(source, |conn| current_coordinates(conn).map(drop))
}

/// The binlog row-image verdict, asked on a connection the caller holds.
pub(crate) fn row_image_on(conn: &mut mysql::Conn) -> Result<crate::source::cdc::RowImage> {
    let image: Option<String> =
        answer_or_unknown(conn.query_first("SELECT @@global.binlog_row_image"))?;
    Ok(row_image_verdict(image.as_deref()))
}

/// Whether the server's time zone is UTC, so a TIMESTAMP turned into another type reads as rivet reads it.
pub(crate) fn keeps_utc(conn: &mut mysql::Conn) -> Result<bool> {
    let zones: Option<(String, String)> = conn
        .query_first("SELECT @@global.time_zone, @@global.system_time_zone")
        .my()?;
    Ok(zones.is_some_and(|(zone, system)| {
        let of = if zone == "SYSTEM" { system } else { zone };
        ["UTC", "Etc/UTC", "+00:00"].contains(&of.as_str())
    }))
}

/// Whether the server folds identifier case: `lower_case_table_names` other than 0.
pub(crate) fn folds_names_on(conn: &mut mysql::Conn) -> Result<bool> {
    let said: Option<i64> = conn
        .query_first("SELECT @@global.lower_case_table_names")
        .map_err(|e| {
            crate::source::cdc::step_failed(&MYSQL, "mysql cdc: reading lower_case_table_names", e)
        })?;
    let said = said.ok_or_else(|| {
        let stop = crate::error::CodedError::new(
            crate::error::codes::SOURCE_QUERY_FAILED,
            "mysql cdc: the server reported no lower_case_table_names",
        );
        anyhow::Error::new(stop.ruled(crate::source::cdc::NamesStep))
    })?;
    Ok(folds_case(said))
}

/// The source's current `(binlog_file, position)` coordinate.
pub(crate) fn server_identity(c: &mut mysql::Conn) -> Result<(String, String)> {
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
pub(crate) fn gtid_is_contained(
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
pub(crate) fn event_at(
    c: &mut mysql::Conn,
    file: &str,
    commit: Option<&Json>,
) -> Result<std::result::Result<Option<BinlogEventAt>, EventUnread>> {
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
        Err(e) => Ok(Err(event_unread(e, file, at)?)),
    }
}

/// What the server's error 1220 says of the event asked for at `file:at`; any other failure is the read's own stop.
fn event_unread(e: mysql::Error, file: &str, at: u64) -> Result<EventUnread> {
    if let mysql::Error::MySqlError(said) = &e
        && said.code == 1220
    {
        return Ok(EventUnread::of(said.message.clone()));
    }
    Err(
        anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &MYSQL, e).context(
            crate::source::cdc::Step(format!(
                "mysql cdc: reading the checkpoint's commit event at `{file}:{at}`"
            )),
        ),
    )
}

pub(crate) fn current_coordinates(c: &mut mysql::Conn) -> Result<(String, u64)> {
    let row: mysql::Row = match c.query_first("SHOW BINARY LOG STATUS") {
        Ok(Some(row)) => row,
        Ok(None) => return Err(binlog_disabled("binlog status empty")),
        Err(e) if server_error_code(&e) == Some(UNKNOWN_STATEMENT) => c
            .query_first("SHOW MASTER STATUS")
            .map_err(log_refusal)?
            .ok_or_else(|| binlog_disabled("SHOW MASTER STATUS empty"))?,
        Err(e) => return Err(log_refusal(e)),
    };
    binlog_coordinates(&row)
}

/// The file and position of a binlog status row, refused when the row does not start with them.
pub(crate) fn binlog_coordinates(row: &mysql::Row) -> Result<(String, u64)> {
    match (row.get_opt(0), row.get_opt(1)) {
        (Some(Ok(file)), Some(Ok(pos))) => Ok((file, pos)),
        _ => crate::rivet_bail!(
            codes::INTERNAL_SOURCE_INVARIANT,
            "mysql cdc: the binlog status row does not start with a file and a position"
        ),
    }
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::identity::EventUnread;
    use crate::mysql::cdc_server::event_unread;

    /// Error 1220 is an answer about the event; another number stops the read, whatever its words.
    #[test]
    fn only_error_1220_is_an_answer_about_the_event() {
        let met = |code| {
            let message = "Could not find target log".to_string();
            let state = "HY000".to_string();
            let said = mysql::MySqlError {
                state,
                message,
                code,
            };
            event_unread(mysql::Error::MySqlError(said), "b.1", 457)
        };
        assert_eq!(met(1220).expect("an answer"), EventUnread::FileAbsent);
        let stop = met(1227).expect_err("a refused read");
        crate::error::assert_coded(&stop, "RIVET_SOURCE_QUERY_FAILED", 1);
        assert!(format!("{stop:#}").contains("`b.1:457`"), "{stop:#}");
    }
}

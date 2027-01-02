//! What is proven before a stream is opened.

use crate::config::TlsConfig;
use crate::error::Result;
use crate::source::cdc::Position;
use crate::source::cdc::{PositionStore, ReadTo};
use crate::source::oracle::cdc::logs::{list_logs, plan_logs};
use crate::source::oracle::cdc::position::{resumed_from, with_identity};
use crate::source::oracle::cdc::query::{container, scn};
use crate::source::oracle::cdc::root::{low_water_here, pin_frontier, root_identity};
use crate::source::oracle::cdc::tables::{logging_check, resolve_tables, vetted_tables};
use crate::source::oracle::connect;

/// Refuse a checkpoint of another database, or one whose redo the server no longer keeps, as the open of the stream does; writes nothing.
pub(crate) fn refuse_a_lost_position(
    url: &str,
    tls: Option<&TlsConfig>,
    pos: &Position,
    kept: &dyn PositionStore,
) -> Result<()> {
    let conn = connect(url, tls)?;
    let (_, con_name, con_dbid) = container(&conn)?;
    let identity = root_identity(&conn, con_name, con_dbid)?;
    let from = resumed_from(pos, kept, &identity)?;
    let now = scn(&conn, "SELECT TO_CHAR(current_scn) FROM v$database")?;
    if from.commit_scn >= now {
        return Ok(());
    }
    let (archived, online) = list_logs(&conn, &identity.resetlogs)?;
    plan_logs(&archived, &online, from.low_water, now).map(drop)
}

/// Doctor's view of the prerequisites: `(check, Ok(detail) | Err(problem))` per item.
pub(crate) fn prerequisites(
    url: &str,
    tls: Option<&TlsConfig>,
    tables: &[String],
) -> Result<Vec<(&'static str, std::result::Result<String, String>)>> {
    let conn = connect(url, tls)?;
    let (_, con_name, con_dbid) = container(&conn)?;
    let mut out = Vec::new();
    match resolve_tables(&conn, tables, None) {
        Ok(t) => {
            out.push(("CDC tables", Ok(format!("{} table(s) capturable", t.len()))));
            out.push((
                "CDC supplemental logging",
                match logging_check(&conn, &t)? {
                    None => Ok("ALL COLUMNS logging on every captured table".into()),
                    Some(why) => Err(why),
                },
            ));
        }
        Err(e) => out.push(("CDC tables", Err(format!("{e:#}")))),
    }
    out.push((
        "CDC redo mining",
        root_identity(&conn, con_name, con_dbid)
            .map(|id| {
                let mined = format!(
                    "ARCHIVELOG + minimal supplemental logging (DBID {})",
                    id.dbid
                );
                match id.rewind_unseen() {
                    Some(why) => format!("{mined}; {why}"),
                    None => mined,
                }
            })
            .map_err(|e| format!("{e:#}")),
    ));
    Ok(out)
}

/// The open's refusals (container, table vetting, the database's log mode and supplemental logging), asked before any anchor or snapshot part is written.
pub(crate) fn refuse_unmet_prerequisites(
    url: &str,
    tls: Option<&TlsConfig>,
    tables: &[String],
) -> Result<()> {
    let conn = connect(url, tls)?;
    let (_, con_name, con_dbid) = container(&conn)?;
    vetted_tables(&conn, tables, None)?;
    seeded!(
        "check-skips-the-right-to-read-the-log",
        Ok(()),
        root_identity(&conn, con_name, con_dbid).map(drop)
    )
}

pub(crate) fn pin_checkpoint_at_current(
    url: &str,
    tls: Option<&TlsConfig>,
    kept: &dyn PositionStore,
) -> Result<()> {
    let conn = connect(url, tls)?;
    let (_, con_name, con_dbid) = container(&conn)?;
    let low_water = low_water_here(&conn)?;
    let identity = root_identity(&conn, con_name, con_dbid)?;
    let here = with_identity(&pin_frontier(&conn, low_water)?.position(), &identity);
    kept.save(&ReadTo::anchor(here))
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::{CheckpointFile, assert_names_refused_port};
    use crate::source::engine_interface::SourceLink;
    use crate::source::oracle::cdc::open_check::{
        pin_checkpoint_at_current, refuse_unmet_prerequisites,
    };
    use crate::source::oracle::cdc::root::ORACLE_CDC_HINT;
    use crate::source::oracle::column_grants;

    #[test]
    fn each_read_before_the_first_write_names_the_refused_port() {
        let (url, tables) = ("oracle://u:p@127.0.0.1:1/db", ["S.T".to_string()]);
        let dir = tempfile::tempdir().unwrap();
        let ckpt = CheckpointFile(dir.path().join("cdc.ckpt"));
        for asked in [
            refuse_unmet_prerequisites(url, None, &tables),
            pin_checkpoint_at_current(url, None, &ckpt),
            column_grants::resolve_grants(
                SourceLink::alone(url, None),
                &tables,
                &Default::default(),
            )
            .map(drop),
        ] {
            assert_names_refused_port(asked, ORACLE_CDC_HINT);
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

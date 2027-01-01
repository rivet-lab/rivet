//! Whether a `pgoutput` slot holds a change older than the publication it is read through, asked before the run.

use crate::config::dial::postgres::{POSTGRES, Pg as _};
use crate::error::{Result, codes};
use crate::source::engine_interface::SourceLink;
use crate::source::postgres::pgoutput_stream::{self, SlotRef};
use postgres::Client;
use postgres::error::SqlState;
use postgres::types::Type;

/// Whether the publication's last change is not yet older than all the slot may read; the slot's own horizon follows some seconds and runs behind.
const IN_DOUBT_SQL: &str = "SELECT EXISTS (SELECT 1 FROM pg_publication p, pg_replication_slots s \
      WHERE p.pubname = $1 AND s.slot_name = $2 AND s.plugin = 'pgoutput' \
        AND current_setting('server_version_num')::pg_catalog.int4 >= 140000 \
        AND age(p.xmin) <= age(s.catalog_xmin))";

/// The first changes of the slot, which stays where it is: streamed, so a large transaction ends the read at its first 64 kB.
const FIRST_CHANGES_SQL: &str = "SELECT count(*) FROM pg_logical_slot_peek_binary_changes(\
     $1, NULL, $2, 'proto_version', '2', 'publication_names', $3, 'streaming', 'on')";

/// The limits the read of the first changes has on the server.
const LIMITS_SQL: &str = "SET logical_decoding_work_mem = '64kB'; SET statement_timeout = '2s'";

/// How many rows the read asks for: PostgreSQL 14 also sends two for each transaction that changed no table.
const FIRST_CHANGES: i32 = 1000;

/// What the read of the slot's first changes showed.
#[derive(Debug, PartialEq, Eq)]
enum Found {
    /// A change the publication did not exist for.
    Gap,
    /// None among the first changes, or another reader holds the slot.
    Nothing,
    /// The time ran out before the first change.
    NotReached,
    /// The read failed as the run's would.
    Failed,
}

/// What a read that ended in `refused`, with rows left out when `skipped`, says of the slot.
fn found(refused: Option<&postgres::Error>, skipped: bool) -> Found {
    match refused {
        Some(e) => found_by_code(e.code()),
        None if skipped => Found::Gap,
        None => Found::Nothing,
    }
}

/// What the SQLSTATE a read was refused with says of the slot.
fn found_by_code(code: Option<&SqlState>) -> Found {
    match code {
        Some(code) if *code == SqlState::UNDEFINED_OBJECT => Found::Gap,
        Some(code) if *code == SqlState::OBJECT_IN_USE => Found::Nothing,
        Some(code) if *code == SqlState::QUERY_CANCELED => Found::NotReached,
        Some(_) | None => Found::Failed,
    }
}

/// Whether the slot of `at` may hold a change older than its publication.
pub(super) fn in_doubt(client: &mut Client, at: SlotRef<'_>) -> Result<bool> {
    let row = client
        .query_typed_one(
            IN_DOUBT_SQL,
            &[(&at.publication, Type::NAME), (&at.slot, Type::NAME)],
        )
        .pg()?;
    Ok(row.get(0))
}

/// Refuse what the run is refused at its first read: a change the publication did not exist for.
pub(super) fn refuse_an_older_change(source: SourceLink<'_>, at: SlotRef<'_>) -> Result<()> {
    let (mut client, skipped) = pgoutput_stream::connect_watched(source.url, source.tls)?;
    client.batch_execute(LIMITS_SQL).pg()?;
    let option = crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Postgres, at.publication);
    let refused = client
        .query_typed_one(
            FIRST_CHANGES_SQL,
            &[
                (&at.slot, Type::NAME),
                (&FIRST_CHANGES, Type::INT4),
                (&option, Type::TEXT),
            ],
        )
        .err();
    match (found(refused.as_ref(), skipped.take()), refused) {
        (Found::Gap, _) => Err(pgoutput_stream::publication_gap(at.slot, at.publication)),
        (Found::NotReached, _) => {
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: not checked: whether slot '{}' holds changes older than publication '{}', \
                 which the run would refuse; the server did not reach the first one in 2 s",
                at.slot, at.publication
            );
            Ok(())
        }
        (Found::Failed, Some(e)) => Err(anyhow::Error::met(
            &codes::SOURCE_QUERY_FAILED,
            &POSTGRES,
            e,
        )),
        (Found::Failed | Found::Nothing, _) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::late_publication::{Found, found, found_by_code};
    use postgres::error::SqlState;

    /// A missing publication is a gap, also where the server only skips the rows; a busy slot is not one, and time running out is told apart from a failure.
    #[test]
    fn each_end_of_the_first_read_has_its_own_verdict() {
        assert_eq!(
            [found(None, true), found(None, false)],
            [Found::Gap, Found::Nothing]
        );
        for (code, verdict) in [
            (Some(SqlState::UNDEFINED_OBJECT), Found::Gap),
            (Some(SqlState::OBJECT_IN_USE), Found::Nothing),
            (Some(SqlState::QUERY_CANCELED), Found::NotReached),
            (Some(SqlState::INSUFFICIENT_PRIVILEGE), Found::Failed),
            (None, Found::Failed),
        ] {
            assert_eq!(found_by_code(code.as_ref()), verdict, "{code:?}");
        }
    }
}

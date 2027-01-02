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

/// A temporary copy of the slot at its position, named by this session: the slot itself is never held, so a run beside it is not refused, and the server drops the copy when a statement of the session fails.
const COPY_SQL: &str = "SELECT slot_name::pg_catalog.text FROM pg_copy_logical_replication_slot(\
     $1, ('rivet_check_' || pg_backend_pid())::pg_catalog.name, true)";

/// Ends the copy: a pooler keeps the session, and with it a temporary slot.
const DROP_COPY_SQL: &str = "SELECT pg_drop_replication_slot($1)";

/// The first changes of the copy, streamed: a large transaction is not decoded whole before the first of them is sent.
const FIRST_CHANGES_SQL: &str = "SELECT count(*) FROM pg_logical_slot_peek_binary_changes(\
     $1, NULL, $2, 'proto_version', '2', 'publication_names', $3, 'streaming', 'on')";

/// The limits each statement of the look has on the server; they end with the transaction, so a pooler's next client does not meet them.
const LIMITS_SQL: &str =
    "SET LOCAL logical_decoding_work_mem = '64kB'; SET LOCAL statement_timeout = '2s'";

/// How many rows the read asks for: PostgreSQL 14 also sends two for each transaction that changed no table.
const FIRST_CHANGES: i32 = 1000;

/// What the read of the slot's first changes showed.
#[derive(Debug, PartialEq, Eq)]
enum Found {
    /// A change the publication did not exist for.
    Gap,
    /// None among the first changes.
    Nothing,
    /// The time ran out, or the server made no copy of the slot.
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
        Some(code)
            if [
                SqlState::QUERY_CANCELED,
                SqlState::CONFIGURATION_LIMIT_EXCEEDED,
                SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE,
            ]
            .contains(code) =>
        {
            Found::NotReached
        }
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

/// Read the first changes of a copy of the slot of `at`, in one transaction that leaves the session as it was.
pub(super) fn read_the_first_changes(
    client: &mut Client,
    at: SlotRef<'_>,
) -> std::result::Result<(), postgres::Error> {
    let mut tx = client.transaction()?;
    tx.batch_execute(LIMITS_SQL)?;
    let copy: String = tx
        .query_typed_one(COPY_SQL, &[(&at.slot, Type::NAME)])?
        .get(0);
    let option = crate::sql::quote_ident(crate::sql::dialect::SqlEngine::Postgres, at.publication);
    tx.query_typed_one(
        FIRST_CHANGES_SQL,
        &[
            (&copy, Type::NAME),
            (&FIRST_CHANGES, Type::INT4),
            (&option, Type::TEXT),
        ],
    )?;
    tx.query_typed_one(DROP_COPY_SQL, &[(&copy, Type::NAME)])?;
    tx.commit()
}

/// Refuse what the run is refused at its first read: a change the publication did not exist for.
pub(super) fn refuse_an_older_change(source: SourceLink<'_>, at: SlotRef<'_>) -> Result<()> {
    let (mut client, skipped) = pgoutput_stream::connect_watched(source.url, source.tls)?;
    let refused = read_the_first_changes(&mut client, at).err();
    match (found(refused.as_ref(), skipped.take()), refused) {
        (Found::Gap, _) => Err(pgoutput_stream::publication_gap(at.slot, at.publication)),
        (Found::NotReached, Some(e)) => {
            log::warn!(target: "rivet::source::postgres::cdc",
                "pg cdc: not checked: whether slot '{}' holds changes older than publication '{}', \
                 which the run would refuse; the server ended the look at a copy of the slot: {}",
                at.slot, at.publication, e.as_db_error().map_or("", |said| said.message())
            );
            Ok(())
        }
        (Found::Failed, Some(e)) => Err(anyhow::Error::met(
            &codes::SOURCE_QUERY_FAILED,
            &POSTGRES,
            e,
        )),
        (Found::Failed | Found::NotReached | Found::Nothing, _) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::late_publication::{Found, found, found_by_code};
    use postgres::error::SqlState;

    /// A missing publication is a gap, also where the server only skips the rows; time running out and a server with no room for a copy are told apart from a failure.
    #[test]
    fn each_end_of_the_first_read_has_its_own_verdict() {
        assert_eq!(
            [found(None, true), found(None, false)],
            [Found::Gap, Found::Nothing]
        );
        for (code, verdict) in [
            (Some(SqlState::UNDEFINED_OBJECT), Found::Gap),
            (Some(SqlState::QUERY_CANCELED), Found::NotReached),
            (
                Some(SqlState::CONFIGURATION_LIMIT_EXCEEDED),
                Found::NotReached,
            ),
            (
                Some(SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE),
                Found::NotReached,
            ),
            (Some(SqlState::INSUFFICIENT_PRIVILEGE), Found::Failed),
            (None, Found::Failed),
        ] {
            assert_eq!(found_by_code(code.as_ref()), verdict, "{code:?}");
        }
    }
}

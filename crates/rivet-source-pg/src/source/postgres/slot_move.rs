//! Moving a `test_decoding` slot to `pgoutput` at the position it holds, with no re-baseline.

use postgres::Client;

use super::cdc::{SlotPlugin, slot_exists_on, slot_plugin_on, slot_plugin_refusal};
use super::pgoutput_stream::{SlotRef, sends_binary};
use super::publication::{self, server_version_num};
use crate::error::Result;
use crate::source::engine_interface::SlotMove;

/// The slot that holds the position of `slot` while it is dropped and made again; the name survives a killed move.
pub(crate) fn holding_slot(slot: &str) -> String {
    format!(
        "rivet_move_{:016x}",
        xxhash_rust::xxh3::xxh3_64(slot.as_bytes())
    )
}

/// What a move finds on the server and does next.
#[derive(Debug, PartialEq, Eq)]
enum Next {
    /// The old slot is in place; a holding slot beside it is left over and goes first.
    Start {
        leftover: bool,
    },
    /// Killed after the old slot was dropped: only the holding slot has the position.
    Resume,
    /// The new slot is in place and only the holding slot is left to drop.
    Finish,
    Already,
    Missing,
    Foreign(SlotPlugin),
}

/// Decide the next step from the plugin of the slot and whether its holding slot exists.
fn next(slot: Option<SlotPlugin>, held: bool) -> Next {
    match (slot, held) {
        (Some(SlotPlugin::TestDecoding), leftover) => Next::Start { leftover },
        (Some(SlotPlugin::Pgoutput), true) => Next::Finish,
        (Some(SlotPlugin::Pgoutput), false) => Next::Already,
        (Some(other @ SlotPlugin::Other(_)), _) => Next::Foreign(other),
        (None, true) => Next::Resume,
        (None, false) => Next::Missing,
    }
}

/// A refusal of the move, which leaves the stream as it was.
fn refused(why: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!("pg cdc: {why} Nothing was moved, and the stream reads its slot as before."),
    )
}

/// The refusal of a stream opened while only the holding slot has its position, or `Ok` when no move was interrupted.
pub(crate) fn refuse_an_interrupted_move(client: &mut Client, slot: &str) -> Result<()> {
    let held = holding_slot(slot);
    if slot_exists_on(client, &held)? {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "pg cdc: slot '{slot}' is missing because `rivet state move-slot` was interrupted; its position \
             is kept by slot '{held}'. Run `rivet state move-slot` for this export again to finish, then re-run."
        );
    }
    Ok(())
}

/// Move the slot `at` names to `pgoutput`, or finish a move that was interrupted.
pub(crate) fn move_slot(client: &mut Client, at: SlotRef<'_>) -> Result<SlotMove> {
    let slot = at.slot;
    let held = holding_slot(slot);
    match next(
        slot_plugin_on(client, slot)?,
        slot_exists_on(client, &held)?,
    ) {
        Next::Start { leftover } => {
            if leftover {
                drop_one(client, &held)?;
            }
            refuse_an_unmovable_slot(client, at)?;
            publication::publish_for_a_new_slot(client, at)?;
            publication::wait_for_older_writers(client, at.publication, publication::WRITER_WAIT)?;
            refuse_changes_older_than_the_publication(client, at)?;
            copy(client, slot, &held)?;
            if let Err(e) = drop_one(client, slot) {
                drop_one(client, &held)?;
                return Err(e);
            }
            copy(client, &held, slot)?;
        }
        Next::Resume => copy(client, &held, slot)?,
        Next::Finish => {}
        Next::Already => return Ok(SlotMove::Already),
        Next::Missing => {
            return Err(refused(&format!(
                "slot '{slot}' does not exist, so there is no position to move; a first run creates its slot with the right plugin."
            )));
        }
        Next::Foreign(plugin) => {
            return Err(refused(&slot_plugin_refusal(slot, &plugin)));
        }
    }
    drop_one(client, &held)?;
    Ok(SlotMove::Moved)
}

/// Refuse a slot that `pgoutput` cannot serve, or whose copy would lose a setting.
fn refuse_an_unmovable_slot(client: &mut Client, at: SlotRef<'_>) -> Result<()> {
    let slot = at.slot;
    let version = server_version_num(client)?;
    if !sends_binary(version) {
        return Err(refused(&format!(
            "a 'pgoutput' slot is read on PostgreSQL 14 and newer, and this server is {version}."
        )));
    }
    if !publication::publishable(client, at.tables)? {
        return Err(refused(
            "the export captures a materialized view, which PostgreSQL cannot publish.",
        ));
    }
    let failover = version >= 170_000
        && client
            .query_one(
                "SELECT failover FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )?
            .get(0);
    if failover {
        return Err(refused(&format!(
            "slot '{slot}' is a failover slot, and PostgreSQL does not carry that setting to a copy."
        )));
    }
    Ok(())
}

/// Refuse while the slot may still hold a change written before its table was published: `pgoutput` cannot send it.
fn refuse_changes_older_than_the_publication(client: &mut Client, at: SlotRef<'_>) -> Result<()> {
    let sql = format!(
        "SELECT coalesce(bool_and(age(m.x) > age(s.catalog_xmin)), false) \
           FROM ({}) m, pg_replication_slots s WHERE s.slot_name = $2",
        publication::changed_by(client)?
    );
    let settled: bool = client.query_one(&sql, &[&at.publication, &at.slot])?.get(0);
    if settled {
        return Ok(());
    }
    Err(refused(&format!(
        "publication '{}' is ready, but slot '{}' may still hold changes written before it, which the new \
         plugin cannot send. Run the export so that it reads them, then repeat this command; \
         PostgreSQL notes how far the slot has come about every 15 seconds, and a transaction left \
         open holds it back, so it can take several runs.",
        at.publication, at.slot
    )))
}

/// Copy the logical slot `from` as a `pgoutput` slot named `to`, at the same position.
fn copy(client: &mut Client, from: &str, to: &str) -> Result<()> {
    client.execute(
        "SELECT pg_copy_logical_replication_slot($1, $2, false, 'pgoutput')",
        &[&from, &to],
    )?;
    let same: bool = client
        .query_one(
            "SELECT count(DISTINCT confirmed_flush_lsn) = 1 AND count(*) = 2 FROM pg_replication_slots WHERE slot_name IN ($1, $2)",
            &[&from, &to],
        )?
        .get(0);
    if same {
        return Ok(());
    }
    drop_one(client, to)?;
    Err(refused(&format!(
        "slot '{from}' moved while it was copied, so another reader uses it."
    )))
}

/// Drop one slot by name.
fn drop_one(client: &mut Client, slot: &str) -> Result<()> {
    client.execute("SELECT pg_drop_replication_slot($1)", &[&slot])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every state a killed move can leave has its own next step.
    #[test]
    fn each_state_of_the_two_slots_has_its_next_step() {
        let foreign = || SlotPlugin::Other("wal2json".into());
        for (slot, held, want) in [
            (
                Some(SlotPlugin::TestDecoding),
                false,
                Next::Start { leftover: false },
            ),
            (
                Some(SlotPlugin::TestDecoding),
                true,
                Next::Start { leftover: true },
            ),
            (None, true, Next::Resume),
            (Some(SlotPlugin::Pgoutput), true, Next::Finish),
            (Some(SlotPlugin::Pgoutput), false, Next::Already),
            (None, false, Next::Missing),
            (Some(foreign()), false, Next::Foreign(foreign())),
            (Some(foreign()), true, Next::Foreign(foreign())),
        ] {
            assert_eq!(next(slot.clone(), held), want, "{slot:?} {held}");
        }
    }

    /// The holding slot's name is fixed for a slot, differs between slots and fits the server's limit.
    #[test]
    fn a_holding_slot_has_a_name_a_later_process_finds() {
        assert_eq!(holding_slot("rivet_slot"), holding_slot("rivet_slot"));
        assert_ne!(holding_slot("a"), holding_slot("b"));
        let name = holding_slot(&"x".repeat(63));
        assert!(name.len() <= 63, "{name}");
        assert!(
            name.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        );
    }
}

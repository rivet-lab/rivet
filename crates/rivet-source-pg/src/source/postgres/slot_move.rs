//! Moving a `test_decoding` slot to `pgoutput` at the position it holds, with no re-baseline.

use crate::config::dial::postgres::{POSTGRES, Pg as _};
use crate::error::codes;
use postgres::Client;
use postgres::error::SqlState;

use crate::error::Result;
use crate::source::engine_interface::SlotMove;
use crate::source::postgres::cdc::slot::{
    SlotPlugin, slot_exists_on, slot_plugin_on, slot_plugin_refusal,
};
use crate::source::postgres::pgoutput_stream::{SlotRef, sends_binary};
use crate::source::postgres::publication::{self, server_version_num};
use crate::source::postgres::table_names::TableNames;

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

/// What a refusal says when the old slot is still in place.
const UNTOUCHED: &str = "Nothing was moved, and the stream reads its slot as before.";

/// What a failure says once the old slot is dropped and its position is in `held` only.
fn halfway(slot: &str, held: &str) -> String {
    format!(
        "The move is not finished: slot '{slot}' is dropped, its position is kept by slot '{held}', and the \
         export does not run until this command is repeated and succeeds."
    )
}

/// A refusal of the move, which leaves the stream as it was.
fn refused(why: &str) -> anyhow::Error {
    refused_leaving(why, UNTOUCHED)
}

/// A refusal of the move, with `left`: what is on the server now.
fn refused_leaving(why: &str, left: &str) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::SOURCE_CDC_PREREQUISITE,
        format!("pg cdc: {why} {left}"),
    )
}

/// The server's error on a step over `slot`, with its remedy when the server is full or the slot is busy, and `left`.
pub(super) fn step_failed(e: postgres::Error, slot: &str, left: &str) -> anyhow::Error {
    let why = match e.code() {
        Some(c) if *c == SqlState::CONFIGURATION_LIMIT_EXCEEDED => format!(
            "the server has no free replication slot for a copy of slot '{slot}'. Raise `max_replication_slots` \
             or drop a slot that nothing needs, then repeat this command."
        ),
        Some(c) if *c == SqlState::OBJECT_IN_USE => format!(
            "slot '{slot}' is being read by another process. Stop that reader, then repeat this command."
        ),
        _ => {
            return anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &POSTGRES, e)
                .context(left.trim_end_matches('.').to_string());
        }
    };
    refused_leaving(&why, left)
}

/// Refuse a stream whose position only the holding slot has; warn when the holding slot is left beside a slot that `exists`.
pub(crate) fn check_for_an_interrupted_move(
    client: &mut Client,
    at: SlotRef<'_>,
    exists: bool,
) -> Result<()> {
    let slot = at.slot;
    let args = at.export_args.unwrap_or("-c <config> -e <export>");
    let held = holding_slot(slot);
    if !slot_exists_on(client, &held)? {
        return Ok(());
    }
    if exists {
        log::warn!(target: "rivet::source::postgres::cdc",
            "pg cdc: slot '{held}' was left by an interrupted `rivet state move-slot` and makes the server keep WAL. \
             This run reads slot '{slot}' and is not affected; `rivet state move-slot {args}` finishes the move."
        );
    } else {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_PREREQUISITE,
            "pg cdc: slot '{slot}' is missing because `rivet state move-slot` was interrupted; its position \
             is kept by slot '{held}'. Run `rivet state move-slot {args}` to finish it, then re-run."
        );
    }
    Ok(())
}

/// Move the slot `at` names to `pgoutput`, or finish a move that was interrupted.
pub(crate) fn move_slot(client: &mut Client, at: SlotRef<'_>) -> Result<SlotMove> {
    let slot = at.slot;
    let held = holding_slot(slot);
    let mut names = TableNames::default();
    refuse_a_slot_of_another_database(client, slot, &held)?;
    match next(
        slot_plugin_on(client, slot)?,
        slot_exists_on(client, &held)?,
    ) {
        Next::Start { leftover } => {
            if leftover {
                drop_one(client, &held, UNTOUCHED)?;
            }
            refuse_an_unmovable_slot(client, at, &mut names)?;
            publication::publish_for_a_new_slot(client, at, &mut names)?;
            publication::wait_for_older_writers(client, at.publication, publication::WRITER_WAIT)?;
            refuse_changes_older_than_the_publication(client, at)?;
            copy(client, slot, &held, UNTOUCHED)?;
            drop_the_old_slot(client, slot, &held)?;
            copy(client, &held, slot, &halfway(slot, &held))?;
        }
        Next::Resume => copy(client, &held, slot, &halfway(slot, &held))?,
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
    let left = format!(
        "Slot '{slot}' is moved and the export can run; repeat this command to drop slot '{held}', which is left over."
    );
    drop_one(client, &held, &left)?;
    Ok(SlotMove::Moved)
}

/// Refuse a slot, or its holding slot, that another database of the server owns: a copy would take it from there.
fn refuse_a_slot_of_another_database(client: &mut Client, slot: &str, held: &str) -> Result<()> {
    let other = client.query_opt(
        "SELECT slot_name::pg_catalog.text, database::pg_catalog.text, current_database()::pg_catalog.text \
           FROM pg_replication_slots \
          WHERE slot_name IN ($1, $2) AND database <> current_database() LIMIT 1",
        &[&slot, &held],
    ).pg()?;
    let Some(row) = seeded!("move-slot-takes-another-databases-slot", None, other) else {
        return Ok(());
    };
    let [name, owner, here]: [String; 3] = [row.get(0), row.get(1), row.get(2)];
    Err(refused(&format!(
        "slot '{name}' belongs to database '{owner}', and this source reads database '{here}'. Slot names are \
         shared by all databases of a server: give this export a `cdc.slot` of its own, or run the command with \
         the config that reads '{owner}'."
    )))
}

/// Refuse a slot that `pgoutput` cannot serve, or whose copy would lose a setting.
fn refuse_an_unmovable_slot(
    client: &mut Client,
    at: SlotRef<'_>,
    names: &mut TableNames,
) -> Result<()> {
    let slot = at.slot;
    let version = server_version_num(client)?;
    if !sends_binary(version) {
        return Err(refused(&format!(
            "a 'pgoutput' slot is read on PostgreSQL 14 and newer, and this server is {version}."
        )));
    }
    if let Some(why) = publication::unpublishable(client, at.tables, names)? {
        return Err(refused(why));
    }
    let failover = version >= 170_000
        && client
            .query_one(
                "SELECT failover FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .pg()?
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
    let settled: bool = client
        .query_one(&sql, &[&at.publication, &at.slot])
        .pg()?
        .get(0);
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

/// Drop the old slot once `held` has its position; when the server kept the old slot, `held` goes instead.
fn drop_the_old_slot(client: &mut Client, slot: &str, held: &str) -> Result<()> {
    let Err(e) = client.execute("SELECT pg_drop_replication_slot($1)", &[&slot]) else {
        return Ok(());
    };
    if slot_exists_on(client, slot).unwrap_or(false) {
        drop_one(client, held, UNTOUCHED)?;
        return Err(step_failed(e, slot, UNTOUCHED));
    }
    let unknown = format!(
        "It is not known whether slot '{slot}' was dropped; no change is lost, and this command repeated goes on from either state."
    );
    Err(step_failed(e, slot, &unknown))
}

/// Copy the logical slot `from` as a `pgoutput` slot named `to`, at the same position; a failure says what is `left`.
fn copy(client: &mut Client, from: &str, to: &str, left: &str) -> Result<()> {
    client
        .execute(
            "SELECT pg_copy_logical_replication_slot($1, $2, false, 'pgoutput')",
            &[&from, &to],
        )
        .map_err(|e| step_failed(e, from, left))?;
    let same: bool = client
        .query_one(
            "SELECT count(DISTINCT confirmed_flush_lsn) = 1 AND count(*) = 2 FROM pg_replication_slots WHERE slot_name IN ($1, $2)",
            &[&from, &to],
        )
        .map_err(|e| step_failed(e, from, left))?
        .get(0);
    if same {
        return Ok(());
    }
    drop_one(client, to, left)?;
    Err(refused_leaving(
        &format!("slot '{from}' moved while it was copied, so another reader uses it."),
        left,
    ))
}

/// Drop one slot by name; a failure says what is `left`.
fn drop_one(client: &mut Client, slot: &str, left: &str) -> Result<()> {
    client
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .map_err(|e| step_failed(e, slot, left))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::cdc::slot::SlotPlugin;
    use crate::source::postgres::slot_move::{Next, holding_slot, next};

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

//! Which relation each captured name stood for, so a rename, drop or re-create onto a captured name stops the stream (#1356).

use postgres::Client;

use crate::error::Result;
use crate::source::cdc::Position;

/// The prefix of the logical message that records the relations a run read.
pub(crate) const PREFIX: &str = "rivet_relations";

/// The checkpoint key that records the relation each captured name stood for.
pub(crate) const KEY: &str = "relations";

/// One captured name and the relation it resolved to.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Relation {
    pub(crate) configured: String,
    pub(crate) schema: String,
    pub(crate) table: String,
    pub(crate) oid: u32,
}

/// The relations a run of `slot` recorded in the WAL.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Record {
    slot: String,
    relations: Vec<Relation>,
}

/// The relations routing elects for the configured names now; a name no relation answers to is left out.
pub(crate) fn resolve(client: &mut Client, configured: &[String]) -> Result<Vec<Relation>> {
    let mut out = Vec::new();
    for cfg in configured {
        if let Some(r) = resolve_one(client, cfg)? {
            out.push(r);
        }
    }
    Ok(out)
}

/// The relation routing elects for `cfg` now, or `None`.
fn resolve_one(client: &mut Client, cfg: &str) -> Result<Option<Relation>> {
    let Some((schema, table)) = super::cdc::PgChangeStream::elected_relation(client, cfg, false)?
    else {
        return Ok(None);
    };
    let oid: Option<u32> = client
        .query_one(
            "SELECT to_regclass(format('%I.%I', $1::text, $2::text))::oid",
            &[&schema, &table],
        )?
        .get(0);
    Ok(oid.map(|oid| Relation {
        configured: cfg.to_string(),
        schema,
        table,
        oid,
    }))
}

/// The refusal for the first opened name that now resolves to another relation or to none.
pub(crate) fn moved(
    client: &mut Client,
    opened: &[Relation],
    slot: &str,
) -> Result<Option<String>> {
    for r in opened {
        let now = resolve_one(client, &r.configured)?;
        if now.as_ref() != Some(r) {
            return Ok(Some(replaced_refusal_message(r, now.as_ref(), slot)));
        }
    }
    Ok(None)
}

/// Write `opened` into the WAL as a non-transactional message the next run of `slot` reads; a failure is a warning.
pub(crate) fn emit(client: &mut Client, slot: &str, opened: &[Relation]) {
    if opened.is_empty() {
        return;
    }
    let record = Record {
        slot: slot.to_string(),
        relations: opened.to_vec(),
    };
    let Ok(content) = serde_json::to_string(&record) else {
        return;
    };
    if let Err(e) = client.execute(
        "SELECT pg_logical_emit_message(false, $1, $2)",
        &[&PREFIX, &content],
    ) {
        log::warn!(
            "pg cdc: could not record the captured relations in the WAL ({e}); without \
             `cdc.checkpoint:` a rename onto a captured name between this run and the next is \
             then seen only if the next run reads it while it happens"
        );
    }
}

/// The refusal a `test_decoding` line read from `slot` carries when it is that slot's record of a captured name as another relation than `opened` holds.
pub(crate) fn contradicted(line: &str, opened: &[Relation], slot: &str) -> Option<String> {
    let (head, content) = super::td_line::message_parts(line)?;
    if !head.contains(&format!("prefix: {PREFIX},")) {
        return None;
    }
    let record: Record = serde_json::from_str(content.trim_end()).ok()?;
    if record.slot != slot {
        return None;
    }
    first_disagreement(&record.relations, opened, slot)
}

/// The refusal for the first name `was` records as another relation than `opened` holds.
fn first_disagreement(was: &[Relation], opened: &[Relation], slot: &str) -> Option<String> {
    was.iter().find_map(|w| {
        opened
            .iter()
            .find(|o| o.configured == w.configured && *o != w)
            .map(|o| replaced_refusal_message(w, Some(o), slot))
    })
}

/// `position` with the relation each captured name stands for, keyed by the configured name.
pub(crate) fn stamp(position: &Position, opened: &[Relation]) -> Position {
    let mut v = position.json().clone();
    let map: serde_json::Map<String, serde_json::Value> = opened
        .iter()
        .filter_map(|r| Some((r.configured.clone(), serde_json::to_value(r).ok()?)))
        .collect();
    if let Some(o) = v.as_object_mut() {
        o.insert(KEY.into(), map.into());
    }
    Position::new(v)
}

/// The refusal for the first captured name the checkpoint `saved` records as another relation than `opened` holds.
pub(crate) fn recorded_disagreement(
    saved: &Position,
    opened: &[Relation],
    slot: &str,
) -> Option<String> {
    let map = saved.json().get(KEY)?.as_object()?;
    let was: Vec<Relation> = map
        .values()
        .filter_map(|v| serde_json::from_value(v.clone()).ok())
        .collect();
    first_disagreement(&was, opened, slot)
}

/// The stop for a captured name whose relation `was` is no longer the relation under it (`now`), read from `slot`.
pub(crate) fn replaced_refusal_message(
    was: &Relation,
    now: Option<&Relation>,
    slot: &str,
) -> String {
    let now = now.map_or_else(
        || "no relation".to_string(),
        |n| format!("`{}.{}` (relation {})", n.schema, n.table, n.oid),
    );
    format!(
        "pg cdc: captured table `{}` was `{}.{}` (relation {}) when the stream read it and is \
         {now} now: it was renamed away or dropped, or another table was renamed or created onto \
         its name, and test_decoding carries no change for that. Reading on would leave the rows \
         it held live in the destination and miss the rows the table now under the name holds. \
         Every run stops here until the slot is past this point, so first run \
         SELECT pg_replication_slot_advance('{slot}', pg_current_wal_lsn()); then: {}",
        was.configured,
        was.schema,
        was.table,
        was.oid,
        crate::source::cdc::checkpoint_identity::RECOVER
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rel(table: &str, oid: u32) -> Relation {
        Relation {
            configured: table.into(),
            schema: "public".into(),
            table: table.into(),
            oid,
        }
    }

    fn line(slot: &str, relations: &[Relation]) -> String {
        let content = serde_json::to_string(&Record {
            slot: slot.into(),
            relations: relations.to_vec(),
        })
        .unwrap();
        format!(
            "message: transactional: 0 prefix: {PREFIX}, sz: {} content:{content}",
            content.len()
        )
    }

    /// A record of this slot naming a captured name as another relation is refused, naming the table and the slot advance.
    #[test]
    fn a_recorded_relation_another_now_holds_the_name_of_is_refused() {
        let why = contradicted(&line("s1", &[rel("t", 10)]), &[rel("t", 11)], "s1").unwrap();
        assert!(why.contains("`public.t` (relation 10)"), "{why}");
        assert!(
            why.contains("pg_replication_slot_advance('s1', pg_current_wal_lsn())"),
            "{why}"
        );
        assert!(why.ends_with(crate::source::cdc::checkpoint_identity::RECOVER));
    }

    /// The same relation, an uncaptured name, another slot, another prefix and a malformed content all read on.
    #[test]
    fn a_record_that_agrees_or_is_not_ours_reads_on() {
        let recorded = line("s", &[rel("t", 10), rel("u", 7)]);
        assert_eq!(contradicted(&recorded, &[rel("t", 10)], "s"), None);
        assert_eq!(contradicted(&recorded, &[rel("v", 99)], "s"), None);
        assert_eq!(contradicted(&recorded, &[rel("t", 11)], "other"), None);
        let other = recorded.replace(PREFIX, "rivet");
        assert_eq!(contradicted(&other, &[rel("t", 11)], "s"), None);
        let bad = format!("message: transactional: 0 prefix: {PREFIX}, sz: 3 content:not");
        assert_eq!(contradicted(&bad, &[rel("t", 11)], "s"), None);
    }

    /// A name that now resolves to another schema is another relation, even under the same oid.
    #[test]
    fn a_name_the_search_path_sends_to_another_schema_is_refused() {
        let mut moved = rel("t", 10);
        moved.schema = "app".into();
        assert!(first_disagreement(&[rel("t", 10)], &[moved], "s").is_some());
    }

    /// A checkpoint stamped with the relations reads them back; one from an earlier release has none and is adopted.
    #[test]
    fn a_stamped_checkpoint_is_compared_and_an_unstamped_one_is_adopted() {
        let base = Position::new(serde_json::json!({ "lsn": "0/1" }));
        let stamped = stamp(&base, &[rel("t", 10)]);
        assert_eq!(stamped.json()["lsn"], "0/1");
        assert!(recorded_disagreement(&stamped, &[rel("t", 11)], "s").is_some());
        assert_eq!(recorded_disagreement(&stamped, &[rel("t", 10)], "s"), None);
        assert_eq!(recorded_disagreement(&base, &[rel("t", 11)], "s"), None);
    }
}

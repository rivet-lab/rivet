//! Which relation each captured name stood for, so a rename, drop or re-create onto a captured name stops the stream (#1356).

use postgres::Client;

use crate::error::Result;

/// The prefix of the logical message that records the relations a run opened with.
pub(crate) const PREFIX: &str = "rivet_relations";

/// One captured name and the relation it resolved to.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Relation {
    pub(crate) schema: String,
    pub(crate) table: String,
    pub(crate) oid: u32,
}

/// The relations the configured names resolve to now; a name that resolves to nothing is left out.
pub(crate) fn resolve(client: &mut Client, configured: &[String]) -> Result<Vec<Relation>> {
    let mut out = Vec::new();
    for cfg in configured {
        let row = client.query_opt(
            "SELECT n.nspname::text, c.relname::text, c.oid FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = to_regclass($1)",
            &[&cfg.trim()],
        )?;
        if let Some(r) = row {
            out.push(Relation {
                schema: r.get(0),
                table: r.get(1),
                oid: r.get(2),
            });
        }
    }
    Ok(out)
}

/// The refusal for the first opened relation whose name now resolves to another relation or to none.
pub(crate) fn moved(client: &mut Client, opened: &[Relation]) -> Result<Option<String>> {
    for r in opened {
        let now: Option<u32> = client
            .query_one(
                "SELECT to_regclass(format('%I.%I', $1::text, $2::text))::oid",
                &[&r.schema, &r.table],
            )?
            .get(0);
        if now != Some(r.oid) {
            return Ok(Some(replaced_refusal_message(r, now, None)));
        }
    }
    Ok(None)
}

/// Write `opened` into the WAL as a non-transactional message the next run reads; a failure is a warning.
pub(crate) fn emit(client: &mut Client, opened: &[Relation]) {
    let Ok(content) = serde_json::to_string(opened) else {
        return;
    };
    if let Err(e) = client.execute(
        "SELECT pg_logical_emit_message(false, $1, $2)",
        &[&PREFIX, &content],
    ) {
        log::warn!(
            "pg cdc: could not record the captured relations in the WAL ({e}); a rename onto a \
             captured name between this run and the next is then seen only if the next run \
             reads it while it happens"
        );
    }
}

/// The refusal a `test_decoding` line at `lsn` of `slot` carries when it records a captured name as another relation than `opened` holds.
pub(crate) fn contradicted(
    line: &str,
    opened: &[Relation],
    slot: &str,
    lsn: &str,
) -> Option<String> {
    let (head, content) = super::td_line::message_parts(line)?;
    if !head.contains(&format!("prefix: {PREFIX},")) {
        return None;
    }
    let seen: Vec<Relation> = serde_json::from_str(content.trim_end()).ok()?;
    seen.iter().find_map(|s| {
        opened
            .iter()
            .find(|o| o.schema == s.schema && o.table == s.table && o.oid != s.oid)
            .map(|o| replaced_refusal_message(s, Some(o.oid), Some((slot, lsn))))
    })
}

/// The stop for a captured name whose relation `was` is no longer the relation under it (`now`), read at `past` (slot, LSN) when the WAL said so.
pub(crate) fn replaced_refusal_message(
    was: &Relation,
    now: Option<u32>,
    past: Option<(&str, &str)>,
) -> String {
    let now = now.map_or_else(|| "no relation".to_string(), |o| format!("relation {o}"));
    let advance = past.map_or_else(String::new, |(slot, lsn)| {
        format!(
            "Every run stops at this record until the slot is past it, so first run \
             SELECT pg_replication_slot_advance('{slot}', '{lsn}'); then: "
        )
    });
    format!(
        "pg cdc: captured table `{}.{}` was relation {} when the stream read it and is {now} now: \
         it was renamed away or dropped, or another table was renamed or created onto its name, \
         and test_decoding carries no change for that. Reading on would leave the rows it held \
         live in the destination and miss the rows the table now under the name holds. \
         {advance}{}",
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
            schema: "public".into(),
            table: table.into(),
            oid,
        }
    }

    fn line(content: &str) -> String {
        format!(
            "message: transactional: 0 prefix: {PREFIX}, sz: {} content:{content}",
            content.len()
        )
    }

    /// A recorded relation that another relation now holds the name of is refused, naming the table.
    #[test]
    fn a_recorded_relation_another_now_holds_the_name_of_is_refused() {
        let recorded = serde_json::to_string(&[rel("t", 10)]).unwrap();
        let why = contradicted(&line(&recorded), &[rel("t", 11)], "s1", "0/16B3748").unwrap();
        assert!(why.contains("`public.t` was relation 10"), "{why}");
        assert!(
            why.contains("pg_replication_slot_advance('s1', '0/16B3748')"),
            "{why}"
        );
        assert!(why.ends_with(crate::source::cdc::checkpoint_identity::RECOVER));
    }

    /// The same relation, an uncaptured name, another prefix and a malformed content all read on.
    #[test]
    fn a_record_that_agrees_or_is_not_ours_reads_on() {
        let recorded = serde_json::to_string(&[rel("t", 10), rel("u", 7)]).unwrap();
        assert_eq!(
            contradicted(&line(&recorded), &[rel("t", 10)], "s", "0/1"),
            None
        );
        assert_eq!(
            contradicted(&line(&recorded), &[rel("v", 99)], "s", "0/1"),
            None
        );
        let other = line(&recorded).replace(PREFIX, "rivet");
        assert_eq!(contradicted(&other, &[rel("t", 11)], "s", "0/1"), None);
        assert_eq!(
            contradicted(&line("not json"), &[rel("t", 11)], "s", "0/1"),
            None
        );
    }
}

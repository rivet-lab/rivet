//! One line of test_decoding as a change event, and the refusal of one that cannot be read.

use crate::error::Result;
use crate::source::cdc::value::RivetValue;
use crate::source::cdc::{ChangeEvent, ChangeOp, Position};
use crate::source::postgres::cdc::cell::is_vector;
use crate::source::postgres::cdc::label::{
    domain_base, label_is_unresolved, name_in_doubt, name_may_be_taken, owned_name, read_by_label,
    spells_only_its_own_text, unresolved_as_text,
};
use crate::source::postgres::cdc::spill::BROKEN;
use crate::source::postgres::cdc::types::{ColumnNow, Domains};
use crate::source::postgres::pgoutput::broken_text_refusal;
use crate::source::postgres::td_line::split_qualified_ident;
use crate::source::postgres::{column_grants, td_line};
use serde_json::json;
use std::collections::HashMap;

/// Parse one `test_decoding` line into a canonical change, or `None` for the `BEGIN`/`COMMIT` markers and anything unrecognised.
pub fn parse_test_decoding(
    lsn: &str,
    data: &str,
    domains: &Domains,
) -> Result<Option<ChangeEvent>> {
    parse_test_decoding_keeping(lsn, data, domains, None)
}

pub(super) type Keep<'a, 'r> = Option<&'r dyn Fn(&str, &str) -> Option<&'a [String]>>;

/// [`parse_test_decoding`] keeping only the columns `keep` names for the line's table (all when it names none); an update that changed none of them is no change.
pub(crate) fn parse_test_decoding_keeping(
    lsn: &str,
    data: &str,
    domains: &Domains,
    keep: Keep<'_, '_>,
) -> Result<Option<ChangeEvent>> {
    let Some(line) = td_line::tokenize(data) else {
        return Ok(None);
    };
    decode_line(lsn, line, domains, keep)
}

/// Why a change is refused when a column's value has no faithful reading.
fn undecodable_refusal(schema: &str, table: &str, cols: &[ParsedColumn]) -> Option<String> {
    let bad: Vec<&str> = cols
        .iter()
        .filter(|c| c.unrepresentable)
        .map(|c| c.name.as_str())
        .collect();
    (!bad.is_empty()).then(|| {
        format!(
            "pg cdc: {schema}.{table}: column(s) [{}] hold a value rivet cannot decode \
             faithfully (e.g. `infinity`, a BC date, a time of 24:00:00). rivet \
             refuses rather than writing NULL, because a NULL here is \
             indistinguishable from a genuinely absent value and every count and \
             checksum would agree about the loss. Map such values to representable \
             ones in the source, or exclude the column from capture.",
            bad.join(", ")
        )
    })
}

/// Why a change is refused when a text's bytes are not UTF-8.
fn broken_refusal(slot: &str, schema: &str, table: &str, cols: &[ParsedColumn]) -> Option<String> {
    let broken: Vec<String> = cols
        .iter()
        .filter(|c| c.broken_text)
        .map(|c| c.name.clone())
        .collect();
    (!broken.is_empty()).then(|| broken_text_refusal(slot, schema, table, &broken))
}

/// Why a change is refused when the source did not log a value it left unchanged.
fn lost_toast_refusal(
    schema: &str,
    table: &str,
    slot: &str,
    unrecovered: &[String],
) -> Option<String> {
    (!unrecovered.is_empty()).then(|| {
        format!(
            "pg cdc: {schema}.{table}: column(s) [{}] arrived as an unchanged-TOAST \
             datum with no pre-image value — logical decoding does not re-log an \
             externally stored value that an UPDATE leaves unchanged, so rivet cannot \
             recover it and refuses to write the literal `unchanged-toast-datum` marker \
             as data. {}",
            unrecovered.join(", "),
            lost_value_steps(schema, table, slot)
        )
    })
}

/// The values of one row image and the names they stand under.
pub(super) type NamedImage = (Image, Names);

/// The values of one row image, one per column.
pub(super) type Image = Vec<RivetValue>;

/// The column names a row image stands under.
pub(super) type Names = std::sync::Arc<[String]>;

/// The before and after image of a change, then the names of the main image and of a before image that has its own.
pub(super) fn images(
    op: ChangeOp,
    cols: Vec<RivetValue>,
    old: Option<NamedImage>,
    names: Names,
) -> (Option<Image>, Option<Image>, Option<Names>, Option<Names>) {
    match op {
        ChangeOp::Delete => (Some(cols), None, Some(names), None),
        ChangeOp::Update => {
            let (before, before_names) = old.unzip();
            let (before, before_names) = seeded!(
                "absent-old-cell-read-as-moved-key",
                (
                    before.zip(before_names).map(|(v, bn)| {
                        names
                            .iter()
                            .map(|n| {
                                let at = bn.iter().position(|b| b == n);
                                match at.and_then(|i| v.get(i)) {
                                    Some(old) => old.clone(),
                                    None => RivetValue::Null,
                                }
                            })
                            .collect::<Vec<RivetValue>>()
                    }),
                    None
                ),
                (before, before_names)
            );
            (before, Some(cols), Some(names), before_names)
        }
        ChangeOp::Insert => (None, Some(cols), Some(names), None),
    }
}

/// One tokenized `test_decoding` line as a canonical change, keeping only the columns `keep` names for its table.
pub(super) fn decode_line(
    lsn: &str,
    line: td_line::Line<'_>,
    domains: &Domains,
    keep: Keep<'_, '_>,
) -> Result<Option<ChangeEvent>> {
    let (schema, table) = split_qualified_ident(line.relations);
    let op = match line.op {
        td_line::LineOp::Insert => ChangeOp::Insert,
        td_line::LineOp::Update => ChangeOp::Update,
        td_line::LineOp::Delete => ChangeOp::Delete,
    };
    let current = domains.current(&schema, &table);
    let written: Vec<(String, String)> = if domains.says_types {
        let of = |c: &td_line::RawColumn| (c.name.clone(), c.typ.clone());
        line.new.iter().map(of).collect()
    } else {
        Vec::new()
    };
    let (new, old) = match domains.declared_text.columns(&table) {
        Some(text) => (
            as_declared_text(line.new, domains, current, text),
            line.old
                .map(|o| as_declared_text(o, domains, current, text)),
        ),
        None => (line.new, line.old),
    };
    let mut named = map_columns(new, domains, current);
    let mut old_named = old.map(|o| map_columns(o, domains, current));
    let keep = keep.and_then(|of| of(&schema, &table));
    if let Some(keep) = keep {
        let readable = |c: &ParsedColumn| keep.contains(&c.name);
        named.retain(readable);
        if let Some(o) = old_named.as_mut() {
            o.retain(readable);
        }
    }

    let unrecovered = recover_unchanged_toast(&mut named, old_named.as_deref());
    let refused = |cols: &[ParsedColumn]| {
        broken_refusal(&domains.slot, &schema, &table, cols)
            .or_else(|| undecodable_refusal(&schema, &table, cols))
            .or_else(|| unresolved_label_refusal(&schema, &table, &domains.slot, cols))
            .or_else(|| shifted_label_refusal(&schema, &table, &domains.slot, cols))
    };
    let infinity_poison = refused(&named);
    let before_poison = old_named.as_deref().and_then(refused);
    let poison = lost_toast_refusal(&schema, &table, &domains.slot, &unrecovered);

    let names: std::sync::Arc<[String]> = named.iter().map(|c| c.name.clone()).collect();
    let image_types = domains.says_types.then(|| {
        written
            .into_iter()
            .filter(|(n, _)| names.contains(n))
            .map(|(_, t)| t)
            .collect()
    });
    let cols: Vec<RivetValue> = named.into_iter().map(|c| c.value).collect();
    let old: Option<NamedImage> = old_named.map(|o| {
        let kept: Vec<ParsedColumn> = o.into_iter().filter(|c| !c.toast_unchanged).collect();
        let old_names = kept.iter().map(|c| c.name.clone()).collect();
        (kept.into_iter().map(|c| c.value).collect(), old_names)
    });
    let (before, after, image_names, before_names) = images(op, cols, old, names);
    let poisoned = [&poison, &infinity_poison, &before_poison]
        .iter()
        .any(|p| p.is_some());
    if keep.is_some()
        && seeded!("column-grants-pg-hidden-only-update-delivered", false, true)
        && op == ChangeOp::Update
        && !poisoned
        && let (Some(before), Some(after), Some(names), Some(before_names)) =
            (&before, &after, &image_names, &before_names)
        && column_grants::only_unread_columns_changed(names, after, before_names, before)
    {
        return Ok(None);
    }
    Ok(Some(ChangeEvent {
        op,
        schema,
        table,
        before,
        after,
        image_names,
        position: Position::new(json!({ "lsn": lsn })),
        committed: false,
        seq: 0,
        poison: poison.or(infinity_poison),
        row_id: None,
        before_names,
        before_poison,
        image_labels: None,
        image_types,
    }))
}

/// One parsed `test_decoding` column: name, typed value, and the wire forms that decide whether it may be delivered.
struct ParsedColumn {
    name: String,
    value: RivetValue,
    toast_unchanged: bool,
    unrepresentable: bool,
    broken_text: bool,
    unresolved: Option<String>,
    shifted: Option<String>,
}

/// What to do about a value the log does not hold: keep the old rows of later changes, and read this one from the table.
pub(in crate::source::postgres) fn lost_value_steps(
    schema: &str,
    table: &str,
    slot: &str,
) -> String {
    format!(
        "Log the whole old row with every later change: \
         `ALTER TABLE {schema}.{table} REPLICA IDENTITY FULL;`. This change is in the log already \
         and stays without the value, so then take it from the table. To read only this table \
         again, take it out of this export and give it an export of its own, with a name, a \
         destination, a checkpoint and a slot no other export has, and `cdc.initial: snapshot`; \
         if a warehouse load consumes it, truncate its `<table>__changes` table before the next \
         load. The other tables go on. Or read the whole stream again. {}",
        rebaseline_steps(slot)
    )
}

/// The re-baseline order a refusal prints, each step built by its own seeded switch.
fn rebaseline_steps(slot: &str) -> String {
    let drop_slot = seeded!(
        "pg-cdc-refusal-remedy-omits-the-slot-drop",
        String::new(),
        format!(
            "first drop its slot (`SELECT pg_drop_replication_slot('{slot}')` on the source): \
             a PostgreSQL stream resumes from its slot, not from a checkpoint file, and a \
             re-baseline that keeps the slot reads the same log from the same position and \
             refuses again; then "
        )
    );
    let truncate = seeded!(
        "pg-cdc-refusal-remedy-omits-the-changes-truncate",
        "",
        "truncate its `<table>__changes` table if a warehouse load consumes the stream, "
    );
    let late = seeded!(
        "pg-cdc-refusal-remedy-omits-the-late-drop-recovery",
        "",
        " If a re-baseline already ran before the slot was dropped, it wrote a snapshot into \
         the destination and `cdc_snapshot` rows and then refused: dropping the slot now and \
         re-running ends in RIVET_SOURCE_CDC_LOG_GAP, so move those files out and delete \
         those rows again first."
    );
    format!(
        "Re-baseline the stream in this order: {drop_slot}delete the checkpoint file \
         if there is one, move every file out of the export's destination, delete the export's `cdc_snapshot` rows, {truncate}give it \
         `cdc.initial: snapshot`, and re-run. The new baseline reads the table as it is now, \
         under the column's current type.{late}"
    )
}

/// Why a change that carries a value written under a type label no catalog type holds is refused, or `None` when it carries none.
fn unresolved_label_refusal(
    schema: &str,
    table: &str,
    slot: &str,
    cols: &[ParsedColumn],
) -> Option<String> {
    let bad: Vec<String> = cols
        .iter()
        .filter_map(|c| {
            c.unresolved
                .as_ref()
                .map(|label| format!("{} (type {label})", c.name))
        })
        .collect();
    (!bad.is_empty()).then(|| {
        format!(
            "pg cdc: {schema}.{table}: column(s) [{}] hold a value written under a type that no \
             catalog type bears under that name now: it was dropped, renamed or moved to another \
             schema after the change was written. The log records only a type's name, never its \
             definition, so rivet cannot tell how the value is to be read, and refuses rather \
             than reading it as text, which delivers wrong bytes for a binary type. {}",
            bad.join(", "),
            rebaseline_steps(slot)
        )
    })
}

/// Why a change that carries a value whose type name may have been taken by another type since is refused, or `None` when it carries none.
fn shifted_label_refusal(
    schema: &str,
    table: &str,
    slot: &str,
    cols: &[ParsedColumn],
) -> Option<String> {
    let bad: Vec<String> = cols
        .iter()
        .filter_map(|c| {
            c.shifted
                .as_ref()
                .map(|label| format!("{} (type {label})", c.name))
        })
        .collect();
    (!bad.is_empty()).then(|| {
        format!(
            "pg cdc: {schema}.{table}: column(s) [{}] hold a value written under a type name \
             that may mean another type now: a type or schema of that name was created, altered, \
             renamed or dropped since, and the type it means now does not read the value as the \
             column's own type does. The log records only a type's name, never its definition, so \
             rivet refuses rather than writing a value the source may never have held. \
             No change is lost: they stay in the slot. To deliver every one of them, \
             make the name mean its old type for one run: rename the type that bears \
             it now away, create a domain of that name over the type it stood for, \
             re-run, then drop that domain and give the name back. If the table no longer \
             has a column of the name above, add one of that old type for the same run. \
             If the column has since been given a type that reads the value otherwise, only a \
             re-baseline is left, and it delivers the rows as they are now, without the \
             changes between. {}",
            bad.join(", "),
            rebaseline_steps(slot)
        )
    })
}

/// Whether a batch export of a column of type `base` declared text delivers the server's own text, which the stream's typed form would respell.
fn declared_text_is_server_text(base: &str) -> bool {
    base == "date"
        || base == "time"
        || base == "time without time zone"
        || base.starts_with("timestamp")
        || base.ends_with("[]")
        || is_vector(base)
}

/// The cells of a row with each date, time, timestamp and array column of `text` relabelled as text, so it keeps the server's own spelling; a name in doubt keeps its label.
fn as_declared_text(
    raw: Vec<td_line::RawColumn>,
    domains: &Domains,
    current: Option<&HashMap<String, ColumnNow>>,
    text: &std::collections::BTreeSet<String>,
) -> Vec<td_line::RawColumn> {
    raw.into_iter()
        .map(|mut c| {
            let settled = || current.is_none_or(|m| !name_in_doubt(domains, &c, m.get(&c.name)));
            if text.contains(&c.name)
                && declared_text_is_server_text(domain_base(domains, &c.typ))
                && settled()
            {
                c.typ = seeded!("cdc-declared-text-reprinted", c.typ, "text".to_string());
            }
            c
        })
        .collect()
}

/// Type each tokenized cell: a typed value, the unchanged-TOAST marker, an unrepresentable value, a value under a label no type bears, or a refused type.
fn map_columns(
    raw: Vec<td_line::RawColumn>,
    domains: &Domains,
    current: Option<&HashMap<String, ColumnNow>>,
) -> Vec<ParsedColumn> {
    raw.into_iter()
        .map(|c| {
            let toast_unchanged = !c.quoted && c.value == "unchanged-toast-datum";
            let now = current.and_then(|m| m.get(&c.name));
            if c.value.contains(BROKEN) {
                return ParsedColumn {
                    name: c.name,
                    value: RivetValue::Null,
                    toast_unchanged: false,
                    unrepresentable: false,
                    broken_text: true,
                    unresolved: None,
                    shifted: None,
                };
            }
            if label_is_unresolved(domains, &c, toast_unchanged) {
                let text = unresolved_as_text(&c, now);
                return ParsedColumn {
                    unresolved: text.is_none().then_some(c.typ),
                    name: c.name,
                    value: text.unwrap_or(RivetValue::Null),
                    toast_unchanged,
                    unrepresentable: false,
                    broken_text: false,
                    shifted: None,
                };
            }
            let (mapped, base) = read_by_label(domains, &c, now);
            if current.is_some()
                && !toast_unchanged
                && name_may_be_taken(domains, &c, now, mapped.as_ref())
            {
                let (value, shifted) = match unresolved_as_text(&c, now) {
                    Some(text) => (Some(text), None),
                    None if domains.proven.contains_key(owned_name(&c.typ)) => (None, None),
                    None => (Some(RivetValue::Null), Some(c.typ.clone())),
                };
                if let Some(value) = value {
                    return ParsedColumn {
                        shifted,
                        name: c.name,
                        value,
                        toast_unchanged,
                        unrepresentable: false,
                        broken_text: false,
                        unresolved: None,
                    };
                }
            }
            let refused = mapped.is_none() && !toast_unchanged;
            let shifted = refused
                && seeded!(
                    "cdc-label-shift-stop-prints-the-generic-text",
                    false,
                    base.is_some_and(spells_only_its_own_text)
                );
            ParsedColumn {
                shifted: shifted.then(|| c.typ.clone()),
                name: c.name,
                value: mapped.unwrap_or(RivetValue::Null),
                toast_unchanged,
                unrepresentable: refused && !shifted,
                broken_text: false,
                unresolved: None,
            }
        })
        .collect()
}

/// Substitute each NEW-tuple `unchanged-toast-datum` column with the real value from the pre-image (`before`, present under REPLICA IDENTITY FULL), matched by column NAME.
fn recover_unchanged_toast(
    after: &mut [ParsedColumn],
    before: Option<&[ParsedColumn]>,
) -> Vec<String> {
    let mut unrecovered = Vec::new();
    for col in after.iter_mut() {
        if !col.toast_unchanged {
            continue;
        }
        let recovered = before.and_then(|b| {
            b.iter()
                .find(|pre| pre.name == col.name && !pre.toast_unchanged)
                .map(|pre| (pre.value.clone(), pre.broken_text))
        });
        match recovered {
            Some((value, broken)) => {
                col.value = value;
                col.broken_text = broken;
                col.toast_unchanged = false;
            }
            None => unrecovered.push(col.name.clone()),
        }
    }
    unrecovered
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeOp, Position};
    use crate::source::postgres::cdc::cell::{
        map_pg_value, parse_pg_array_literal, parse_pg_interval, parse_pg_time_micros,
        parse_pg_time_micros_unbounded, parse_pg_timestamp,
    };
    use crate::source::postgres::cdc::decode::{
        Keep, declared_text_is_server_text, map_columns, parse_test_decoding,
        parse_test_decoding_keeping, shifted_label_refusal, unresolved_label_refusal,
    };
    use crate::source::postgres::cdc::label::{
        names_in_doubt, spells_only_its_own_text, written_as,
    };
    use crate::source::postgres::cdc::test_support::{column, tokenized};
    use crate::source::postgres::cdc::types::{ColumnNow, Domains, column_now, untouched_base};
    use crate::source::postgres::td_line;
    use serde_json::json;
    use std::collections::HashMap;

    /// Bytes that are not UTF-8 refuse the change by column in the image that holds them, and in the new one when it takes them unchanged from the old; a change without them is delivered.
    #[test]
    fn a_text_with_bytes_that_are_not_utf8_is_refused_by_its_column() {
        let parsed = |line: &[u8]| {
            let text = crate::source::postgres::cdc::spill::wire_text(line).unwrap();
            let change = parse_test_decoding("0/1", &text, &Domains::default());
            change.unwrap().expect("a change")
        };
        let told =
            |why: Option<String>| why.is_some_and(|w| w.contains("column(s) [v] hold a text"));
        let sound = parsed(b"table public.t: INSERT: id[integer]:1 v[text]:'\xc3\xa9'");
        assert_eq!((sound.poison, sound.before_poison), (None, None));
        let new = parsed(b"table public.t: INSERT: id[integer]:1 v[text]:'a\xe9'");
        assert!(told(new.poison));
        let old = parsed(
            b"table public.t: UPDATE: old-key: id[integer]:1 v[text]:'\xe9' new-tuple: id[integer]:1 v[text]:'x'",
        );
        assert!(old.poison.is_none() && told(old.before_poison));
        let kept = parsed(
            b"table public.t: UPDATE: old-key: id[integer]:1 v[text]:'\xe9' new-tuple: id[integer]:1 v[text]:unchanged-toast-datum",
        );
        assert!(told(kept.poison));
    }

    /// Under `text` a date, time, timestamp or array keeps the server's own text, a domain over one too; the same table's other columns stay typed.
    #[test]
    fn a_column_declared_text_keeps_the_servers_text() {
        let line = "table public.t: INSERT: id[integer]:1 d[date]:'2024-02-29' \
                    z[timestamp with time zone]:'2024-02-29 13:14:15.5+00' \
                    l[integer[]]:'{1,NULL}' v[int2vector]:'1 2' x[timestamp without time zone]:'2024-02-29 13:14:15.5'";
        let cells = |declared: &[&str]| {
            let overrides = declared
                .iter()
                .map(|c| (c.to_string(), crate::types::RivetType::String))
                .collect();
            let tables = ["public.t".to_string()];
            let mut domains = Domains::new();
            domains.declared_text = crate::source::cdc::DeclaredText::of(&tables, &overrides);
            let event = parse_test_decoding("0/1", line, &domains).unwrap().unwrap();
            event.after.unwrap()
        };
        let text = |s: &str| RivetValue::Bytes(s.as_bytes().to_vec());
        assert_eq!(
            cells(&["d", "z", "l", "v"])[..5],
            [
                RivetValue::Int(1),
                text("2024-02-29"),
                text("2024-02-29 13:14:15.5+00"),
                text("{1,NULL}"),
                text("1 2"),
            ]
        );
        for declared in [&["d"][..], &[]] {
            assert!(
                matches!(cells(declared)[5], RivetValue::DateTime(_)),
                "{declared:?}"
            );
        }
    }

    /// A declared text column keeps the server's text under a domain name it holds or one proven, and refuses it under a name another type may have taken.
    #[test]
    fn a_declared_text_column_refuses_a_name_another_type_may_have_taken() {
        let read = |now: Option<ColumnNow>, proven: bool| {
            let tables = ["public.t".to_string()];
            let overrides = [("b".to_string(), crate::types::RivetType::String)].into();
            let mut d: Domains = [("d".to_string(), "date".to_string())].into();
            d.declared_text = crate::source::cdc::DeclaredText::of(&tables, &overrides);
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                now.map(|now| ("b".to_string(), now)).into_iter().collect(),
            );
            if proven {
                d.proven.insert("d".to_string(), "date".to_string());
            }
            let line = "table public.t: INSERT: id[integer]:1 b[d]:'2024-01-02'";
            let ev = parse_test_decoding("0/1", line, &d).unwrap().unwrap();
            (ev.poison.is_some(), ev.after.unwrap().remove(1))
        };
        let kept = (false, RivetValue::Bytes(b"2024-01-02".to_vec()));
        let refused = (true, RivetValue::Null);
        let holds = column("d", false, false).map(|c| ColumnNow {
            base: "date".to_string(),
            ..c
        });
        let left = column("bigint", false, false);
        for (now, proven, want) in [
            (holds, false, &kept),
            (left.clone(), true, &kept),
            (left, false, &refused),
            (None, false, &refused),
        ] {
            assert_eq!(&read(now.clone(), proven), want, "{proven} {now:?}");
        }
    }

    /// The types whose typed form the stream would spell another way than the server are the ones kept as its text.
    #[test]
    fn only_a_respelled_type_keeps_the_servers_text() {
        for (base, want) in [
            ("date", true),
            ("time", true),
            ("time without time zone", true),
            ("timestamp with time zone", true),
            ("integer[]", true),
            ("oidvector", true),
            ("time with time zone", false),
            ("numeric", false),
        ] {
            assert_eq!(declared_text_is_server_text(base), want, "{base}");
        }
    }

    /// Every arm of the infinity predicate, and the doubled-quote path of both scanners.
    #[test]
    fn a_value_the_decoder_cannot_read_is_unrepresentable_never_null() {
        for (typ, val) in [
            ("date", "300000-03-15 BC"),
            ("timestamp without time zone", "300000-03-15 00:00:00"),
            ("timestamp with time zone", "1800-01-01 00:00:00+09:18:59"),
            ("time without time zone", "24:00:00"),
            ("integer", "12x"),
        ] {
            assert_eq!(map_pg_value(typ, val, false), None, "{typ} {val}");
        }
        assert_eq!(map_pg_value("date", "null", false), Some(RivetValue::Null));
        let cols = map_columns(
            td_line::columns("d[date]:'300000-03-15 BC' n[integer]:unchanged-toast-datum").0,
            &Domains::new(),
            None,
        );
        assert!(cols[0].unrepresentable && cols[0].value == RivetValue::Null);
        assert!(
            !cols[1].unrepresentable,
            "an unchanged-TOAST marker is recovered elsewhere, not refused as unreadable"
        );
    }

    /// A boolean cell is the server's boolean text; any other text is unrepresentable, never `false`, under the label itself and under a domain over it.
    #[test]
    fn a_boolean_cell_is_the_servers_boolean_text_and_no_other_text_is_false() {
        for (val, want) in [("t", true), ("true", true), ("f", false), ("false", false)] {
            for quoted in [false, true] {
                assert_eq!(
                    map_pg_value("boolean", val, quoted),
                    Some(RivetValue::Bool(want)),
                    "{val}"
                );
            }
        }
        for val in [
            "2024-01-02",
            "42",
            "hello",
            "",
            "T",
            "TRUE",
            "F",
            "0",
            "1",
            "yes",
            "tr",
            "trueish",
            "\u{1F600}",
        ] {
            for quoted in [false, true] {
                assert_eq!(map_pg_value("boolean", val, quoted), None, "{val:?}");
            }
        }
        assert_eq!(
            map_pg_value("boolean", "null", false),
            Some(RivetValue::Null)
        );
        assert_eq!(
            map_pg_value("boolean[]", "{t,f,NULL}", false),
            Some(RivetValue::Array(vec![
                RivetValue::Bool(true),
                RivetValue::Bool(false),
                RivetValue::Null
            ]))
        );
        assert!(!matches!(
            map_pg_value("boolean[]", "{2024-01-02,2024-02-03}", false),
            Some(RivetValue::Array(_))
        ));
        let shadow: Domains = [("d".to_string(), "boolean".to_string())].into();
        let cols = map_columns(
            td_line::columns("v[d]:'2024-01-02' w[d]:42 x[d]:true y[d]:null").0,
            &shadow,
            None,
        );
        for c in &cols[..2] {
            assert!(c.shifted.as_deref() == Some("d") && !c.unrepresentable);
            assert_eq!(c.value, RivetValue::Null);
        }
        assert!(cols[2].shifted.is_none() && !cols[2].unrepresentable);
        assert_eq!(cols[2].value, RivetValue::Bool(true));
        assert!(cols[3].shifted.is_none() && !cols[3].unrepresentable);
        assert_eq!(cols[3].value, RivetValue::Null);
    }

    /// A bytea cell is the server's hex text; any other text is unrepresentable, never the text's own bytes.
    #[test]
    fn a_bytea_cell_is_the_servers_hex_text_and_no_other_text_is_its_bytes() {
        for (val, want) in [
            ("\\x0102ff", vec![1, 2, 255]),
            ("\\x", vec![]),
            ("\\xAB", vec![0xab]),
        ] {
            assert_eq!(
                map_pg_value("bytea", val, true),
                Some(RivetValue::Bytes(want)),
                "{val}"
            );
        }
        for val in [
            "42",
            "hello",
            "",
            "\\x0",
            "\\xzz",
            "x0102",
            "\\\\x01",
            "2024-01-02",
        ] {
            assert_eq!(map_pg_value("bytea", val, true), None, "{val:?}");
        }
        let shadow: Domains = [("d".to_string(), "bytea".to_string())].into();
        let cols = map_columns(
            td_line::columns("v[d]:'hello' w[d]:'\\x0102ff'").0,
            &shadow,
            None,
        );
        assert!(cols[0].shifted.as_deref() == Some("d") && !cols[0].unrepresentable);
        assert_eq!(cols[0].value, RivetValue::Null);
        assert!(cols[1].shifted.is_none() && !cols[1].unrepresentable);
        assert_eq!(cols[1].value, RivetValue::Bytes(vec![1, 2, 255]));
    }

    /// A value under a domain name its column does not hold is delivered when both types read it alike, as text under a text column, and refused otherwise; a column that holds the name, or is not known, keeps the domain's reading.
    #[test]
    fn a_domain_name_its_column_does_not_hold_is_read_only_where_both_types_agree() {
        let line = |v: &str| format!("table public.t: INSERT: id[integer]:1 b[d]:{v}");
        let read = |base: &str, v: &str, now: Option<ColumnNow>| {
            let mut d: Domains = [("d".to_string(), base.to_string())].into();
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                now.map(|now| ("b".to_string(), now)).into_iter().collect(),
            );
            let ev = parse_test_decoding("0/1", &line(v), &d).unwrap().unwrap();
            (ev.poison.is_some(), ev.after.unwrap().remove(1))
        };
        let own = |base: &str| {
            column("d", false, false).map(|c| ColumnNow {
                base: base.to_string(),
                ..c
            })
        };
        let bytes = |b: &[u8]| (false, RivetValue::Bytes(b.to_vec()));
        let refused = (true, RivetValue::Null);
        let hex = r"'\x0102ff'";
        for (base, v, now, want) in [
            ("text", hex, column("bytea", false, false), &refused),
            (
                "bytea",
                hex,
                column("bytea", false, false),
                &bytes(&[1, 2, 255]),
            ),
            (
                "integer",
                "42",
                column("bigint", false, false),
                &(false, RivetValue::Int(42)),
            ),
            (
                "integer",
                "null",
                column("bytea", false, false),
                &(false, RivetValue::Null),
            ),
            (
                "integer",
                "007",
                column("text", false, true),
                &bytes(b"007"),
            ),
            ("text", hex, own("bytea"), &bytes(br"\x0102ff")),
            ("text", hex, None, &refused),
            ("text", "null", None, &(false, RivetValue::Null)),
        ] {
            assert_eq!(&read(base, v, now.clone()), want, "{base} {v} {now:?}");
        }
    }

    /// A proven name is read by the base it was proven under; a name is proven only when every spelling of it was found untouched with one base.
    #[test]
    fn a_name_is_proven_only_by_untouched_domains_of_one_base() {
        let found = |rows: &[(&str, Option<bool>)]| -> Vec<(String, Option<bool>)> {
            rows.iter().map(|(b, u)| ((*b).to_string(), *u)).collect()
        };
        for (asked, rows, want) in [
            (1, found(&[("date", Some(true))]), Some("date")),
            (
                2,
                found(&[("date", Some(true)), ("date", Some(true))]),
                Some("date"),
            ),
            (2, found(&[("date", Some(true))]), None),
            (
                2,
                found(&[("date", Some(true)), ("text", Some(true))]),
                None,
            ),
            (
                2,
                found(&[("date", Some(true)), ("date", Some(false))]),
                None,
            ),
            (1, found(&[("date", None)]), None),
            (0, found(&[]), None),
        ] {
            assert_eq!(untouched_base(asked, &rows).as_deref(), want, "{rows:?}");
        }
        let names = ["a.d", "public.xd", "d", "a.e"].map(String::from);
        assert_eq!(written_as("d", names.iter()), ["a.d", "d"]);
        assert_eq!(written_as("a.d", names.iter()), ["a.d"]);
        let line = "table public.t: INSERT: id[integer]:1 b[d]:'2024-01-02'";
        let mut d: Domains = [("d".to_string(), "date".to_string())].into();
        d.columns.insert(
            ("public".to_string(), "t".to_string()),
            HashMap::from([("b".to_string(), column("integer", false, false).unwrap())]),
        );
        let doubt = |d: &Domains, tables: &[&str]| {
            let tables: Vec<String> = tables.iter().map(|t| (*t).to_string()).collect();
            names_in_doubt(d, &tables, &HashMap::new(), &tokenized(line)).len()
        };
        assert_eq!((doubt(&d, &["public.t"]), doubt(&d, &["public.o"])), (1, 0));
        d.proven.insert("d".to_string(), "date".to_string());
        assert_eq!(doubt(&d, &["public.t"]), 0);
        assert!(matches!(after_of(&d, line)[1], RivetValue::DateTime(_)));
    }

    /// Only a type whose cell is the server's own text is a label shift when its cell is not that text; `infinity` under a date stays the undecodable value.
    #[test]
    fn a_label_shift_is_only_a_type_that_spells_its_own_text() {
        for (base, val, quoted) in [("boolean", "x", false), ("bytea", "x", true)] {
            assert!(spells_only_its_own_text(base) && map_pg_value(base, val, quoted).is_none());
        }
        assert!(!spells_only_its_own_text("date"));
        let cols = map_columns(
            td_line::columns("v[date]:'infinity'").0,
            &Domains::default(),
            None,
        );
        assert!(cols[0].unrepresentable && cols[0].shifted.is_none());
    }

    /// The label-shift stop names the column and its label, why the log cannot tell, and the re-baseline order from the slot drop on; the generic stop does not.
    #[test]
    fn a_label_shift_stop_prints_the_rebaseline_order_and_the_generic_stop_does_not() {
        let shadow: Domains = [("d".to_string(), "boolean".to_string())].into();
        let cols = map_columns(
            td_line::columns("v[d]:'2024-01-02' w[date]:'infinity'").0,
            &shadow,
            None,
        );
        let said = shifted_label_refusal("public", "t", "the_slot", &cols).expect("a shifted cell");
        let want = "pg cdc: public.t: column(s) [v (type d)] hold a value written under a type \
            name that may mean another type now: a type or schema of that name was created, \
            altered, renamed or dropped since, and the type it means now does not read the value \
            as the column's own type does. The log records only a type's name, never its \
            definition, so rivet refuses rather than writing a value the source may never have \
            held. \
            No change is lost: they stay in the slot. To deliver every one of them, \
            make the name mean its old type for one run: rename the type that bears \
            it now away, create a domain of that name over the type it stood for, \
            re-run, then drop that domain and give the name back. If the table no longer \
            has a column of the name above, add one of that old type for the same run. \
            If the column has since been given a type that reads the value otherwise, only a \
            re-baseline is left, and it delivers the rows as they are now, without the \
            changes between. \
            Re-baseline the stream in this \
            order: first drop its slot (`SELECT pg_drop_replication_slot('the_slot')` on the \
            source): a PostgreSQL stream resumes from its slot, not from a checkpoint file, and a \
            re-baseline that keeps the slot reads the same log from the same position and \
            refuses again; then delete the checkpoint file if there is one, move every file out \
            of the export's destination, delete the export's `cdc_snapshot` rows, truncate its `<table>__changes` table if a warehouse \
            load consumes the stream, give it `cdc.initial: snapshot`, and re-run. The new \
            baseline reads the table as it is now, under the column's current type. If a \
            re-baseline already ran before the slot was dropped, it wrote a snapshot into the \
            destination and `cdc_snapshot` rows and then refused: dropping the slot now and \
            re-running ends in RIVET_SOURCE_CDC_LOG_GAP, so move those files out and delete those \
            rows again first.";
        assert_eq!(said, want);
        assert!(unresolved_label_refusal("public", "t", "the_slot", &cols).is_none());
    }

    /// A line whose array type label is in the domain map decodes as text and keeps the server's literal whole.
    #[test]
    fn an_array_label_mapped_to_text_keeps_the_servers_literal() {
        let domains: Domains = [("inet[]".to_string(), "text".to_string())].into();
        let ev = parse_test_decoding(
            "0/ABC",
            "table public.t: INSERT: id[integer]:1 ips[inet[]]:'{10.0.0.1,\"::1\"}'",
            &domains,
        )
        .unwrap()
        .expect("an insert");
        assert_eq!(
            ev.after.expect("after image")[1],
            RivetValue::Bytes(b"{10.0.0.1,\"::1\"}".to_vec())
        );
    }

    /// A change names the type of each cell it keeps, only where the run asks for it.
    #[test]
    fn a_change_names_the_types_of_its_cells_when_the_run_asks() {
        let line = "table public.t: INSERT: id[integer]:1 v[text]:'007'";
        let types = |says_types, keep: Keep<'_, '_>| {
            let domains = Domains {
                says_types,
                ..Domains::default()
            };
            parse_test_decoding_keeping("0/1", line, &domains, keep)
                .unwrap()
                .unwrap()
                .image_types
                .map(|t| t.to_vec())
        };
        assert_eq!(
            types(true, None),
            Some(vec!["integer".to_string(), "text".to_string()])
        );
        assert_eq!(types(false, None), None);
    }

    fn left_domains(now: Option<ColumnNow>) -> Domains {
        let mut d: Domains = [
            ("d_bin[]".to_string(), "text".to_string()),
            ("d_bin".to_string(), "bytea".to_string()),
            ("inet[]".to_string(), "text".to_string()),
        ]
        .into();
        if let Some(now) = now {
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                HashMap::from([("b".to_string(), now)]),
            );
        }
        d
    }

    fn after_of(domains: &Domains, line: &str) -> Vec<RivetValue> {
        parse_test_decoding("0/1", line, domains)
            .unwrap()
            .expect("an insert")
            .after
            .expect("after image")
    }

    /// A server-text array label whose column now holds a list decodes as that list, its elements through their domains' bases; any other column state keeps the server's literal.
    #[test]
    fn a_server_text_array_label_the_column_left_decodes_as_the_array_it_holds_now() {
        let line = "table public.t: INSERT: id[integer]:1 b[d_bin[]]:'{\"\\\\x0102ff\"}'";
        let literal = RivetValue::Bytes(b"{\"\\\\x0102ff\"}".to_vec());
        let list = RivetValue::Array(vec![RivetValue::Bytes(vec![1, 2, 255])]);
        for (now, want) in [
            (column("bytea[]", true, false), &list),
            (column("text", false, true), &literal),
            (column("d_bin[]", false, false), &literal),
            (column("other_dom[]", false, false), &literal),
            (column("cidr[]", false, false), &literal),
            (None, &literal),
        ] {
            assert_eq!(
                after_of(&left_domains(now.clone()), line)[1],
                *want,
                "{now:?}"
            );
        }
        let ips = "table public.t: INSERT: id[integer]:1 b[inet[]]:'{10.0.0.1,\"::1\"}'";
        assert_eq!(
            after_of(&left_domains(column("text[]", true, false)), ips)[1],
            RivetValue::Array(vec![
                RivetValue::Bytes(b"10.0.0.1".to_vec()),
                RivetValue::Bytes(b"::1".to_vec())
            ])
        );
        assert_eq!(
            after_of(&left_domains(column("cidr[]", false, false)), ips)[1],
            RivetValue::Bytes(b"{10.0.0.1,\"::1\"}".to_vec()),
            "a column that is itself a server-text array keeps the literal"
        );
        let plain = "table public.t: INSERT: id[integer]:1 b[integer[]]:'{1,2}'";
        assert_eq!(
            after_of(&left_domains(column("bigint[]", true, false)), plain)[1],
            RivetValue::Array(vec![RivetValue::Int(1), RivetValue::Int(2)]),
            "a label that is not a server-text array keeps its own decoding"
        );
    }

    /// A value under a label no type bears is its server text when its column now holds a type batch delivers as text, and a refusal for any other column state.
    #[test]
    fn a_value_under_a_label_no_type_bears_is_text_only_under_a_text_column() {
        let line = "table public.t: INSERT: id[integer]:1 b[d_t]:'abc'";
        let mut d = Domains::new();
        d.unresolved.insert("d_t".to_string());
        for (now, text) in [
            (column("text", false, true), true),
            (column("mood", false, true), true),
            (column("d_t[]", false, true), true),
            (column("integer", false, false), false),
            (column("bytea", false, false), false),
            (column("text[]", true, false), false),
            (None, false),
        ] {
            d.columns.clear();
            if let Some(n) = now.clone() {
                d.columns.insert(
                    ("public".to_string(), "t".to_string()),
                    HashMap::from([("b".to_string(), n)]),
                );
            }
            let ev = parse_test_decoding("0/1", line, &d)
                .unwrap()
                .expect("an insert");
            assert_eq!(ev.poison.is_none(), text, "{now:?}");
            if text {
                assert_eq!(ev.after.unwrap()[1], RivetValue::Bytes(b"abc".to_vec()));
            }
        }
    }

    /// An array value under a label no type bears is the server's text when its column now holds an array the server prints as text, and a refusal when the column holds a list.
    #[test]
    fn an_array_value_under_a_label_no_type_bears_is_the_server_text_under_a_text_array_column() {
        let line = "table public.t: INSERT: id[integer]:1 b[d_t[]]:'{a,NULL,\"c,d\"}'";
        let mut d = Domains::new();
        d.unresolved.insert("d_t[]".to_string());
        for (now, text) in [
            (column_now("d_t[]".to_string(), 90_001, Some("d")), true),
            (column_now("citext[]".to_string(), 90_003, Some("b")), true),
            (column_now("text[]".to_string(), 1009, Some("b")), false),
            (column_now("integer[]".to_string(), 1007, Some("b")), false),
            (column_now("mood[]".to_string(), 90_000, Some("e")), false),
        ] {
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                HashMap::from([("b".to_string(), now.clone())]),
            );
            let ev = parse_test_decoding("0/1", line, &d)
                .unwrap()
                .expect("an insert");
            if text {
                assert!(ev.poison.is_none(), "{now:?}");
                assert_eq!(
                    ev.after.unwrap()[1],
                    RivetValue::Bytes(b"{a,NULL,\"c,d\"}".to_vec())
                );
            } else if now.text_elems {
                assert!(ev.poison.is_none(), "{now:?}");
            } else {
                assert!(ev.poison.is_some(), "{now:?}");
            }
        }
    }

    /// A list label no type bears is read element-wise as text when its column now holds a list of text elements, and refused under any other column state.
    #[test]
    fn a_list_label_no_type_bears_is_read_as_text_elements_only_under_a_text_list_column() {
        let line = "table public.t: INSERT: id[integer]:1 b[mood[]]:'{a,NULL,\"b c\"}'";
        let elems = |now| {
            let mut d = Domains::new();
            d.unresolved.insert("mood[]".to_string());
            d.columns.insert(
                ("public".to_string(), "t".to_string()),
                HashMap::from([("b".to_string(), now)]),
            );
            parse_test_decoding("0/1", line, &d)
                .unwrap()
                .expect("an insert")
        };
        let text_list = ColumnNow {
            label: "text[]".to_string(),
            base: "text[]".to_string(),
            list: true,
            text: false,
            text_elems: true,
            settled: false,
        };
        let ev = elems(text_list.clone());
        assert!(ev.poison.is_none());
        assert_eq!(
            ev.after.unwrap()[1],
            RivetValue::Array(vec![
                RivetValue::Bytes(b"a".to_vec()),
                RivetValue::Null,
                RivetValue::Bytes(b"b c".to_vec()),
            ])
        );
        let int_list = ColumnNow {
            label: "integer[]".to_string(),
            base: "integer[]".to_string(),
            text_elems: false,
            ..text_list
        };
        assert!(elems(int_list).poison.is_some());
    }

    /// A value under a label no type bears is a deferred coded refusal naming the column and the label; a NULL and an unchanged-TOAST marker under it are not.
    #[test]
    fn a_value_under_a_label_no_type_bears_is_refused_and_a_null_is_not() {
        let mut d = Domains {
            slot: "s1".to_string(),
            ..Domains::new()
        };
        d.unresolved.insert("d_bin".to_string());
        let ev = parse_test_decoding(
            "0/1",
            "table public.t: INSERT: id[integer]:1 b[d_bin]:'\\x0102ff'",
            &d,
        )
        .unwrap()
        .expect("an insert");
        let why = ev.poison.expect("a refusal");
        assert!(
            why.contains("public.t")
                && why.contains("b (type d_bin)")
                && why.contains(
                    "first drop its slot (`SELECT pg_drop_replication_slot('s1')` on the source)"
                )
                && why.contains("resumes from its slot, not from a checkpoint file")
                && why.contains(
                    "refuses again; then delete the checkpoint file if there is one, move every \
                     file out of the export's destination"
                )
                && why.contains("delete the export's `cdc_snapshot` rows")
                && why.contains(
                    "delete the export's `cdc_snapshot` rows, truncate its `<table>__changes` table \
                     if a warehouse load consumes the stream, give it `cdc.initial: snapshot`"
                )
                && why.contains("`cdc.initial: snapshot`")
                && why.contains("If a re-baseline already ran before the slot was dropped")
                && why.contains("RIVET_SOURCE_CDC_LOG_GAP"),
            "{why}"
        );
        assert_eq!(ev.after.unwrap()[0], RivetValue::Int(1));
        let ev = parse_test_decoding(
            "0/2",
            "table public.t: INSERT: id[integer]:2 b[d_bin]:null",
            &d,
        )
        .unwrap()
        .expect("an insert");
        assert!(ev.poison.is_none());
        let ev = parse_test_decoding(
            "0/3",
            "table public.t: UPDATE: old-key: id[integer]:3 b[d_bin]:'\\x01' new-tuple: id[integer]:3 b[bytea]:'\\x02'",
            &d,
        )
        .unwrap()
        .expect("an update");
        assert!(ev.poison.is_none(), "the new image is under a known label");
        assert!(ev.before_poison.is_some(), "the old image is not");
    }

    fn td_ident(n: &str) -> String {
        let bare = n.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
            && n.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if bare {
            n.to_string()
        } else {
            format!("\"{}\"", n.replace('"', "\"\""))
        }
    }

    fn td_ident_strategy() -> impl proptest::strategy::Strategy<Value = String> {
        use proptest::prelude::*;
        let atoms = vec![
            "\"",
            "'",
            " ",
            ":",
            "[",
            "]",
            "]:",
            ": ",
            ".",
            ",",
            "-",
            "é",
            "日",
            "a",
            "Z",
            "0",
            "new-tuple",
            "old-key: ",
            "[text]:",
            "table ",
            "_",
        ];
        prop_oneof![
            "[a-z_][a-z0-9_]{0,6}",
            proptest::collection::vec(proptest::sample::select(atoms), 1..9)
                .prop_map(|v| v.concat()),
        ]
    }

    #[derive(Debug, Clone)]
    enum TdCell {
        Text(String),
        Int(i64),
        Null,
    }

    fn td_cells_strategy()
    -> impl proptest::strategy::Strategy<Value = Vec<(String, String, TdCell)>> {
        use proptest::prelude::*;
        let cell = prop_oneof![
            "[^\u{0}]{0,40}".prop_map(TdCell::Text),
            any::<i64>().prop_map(TdCell::Int),
            Just(TdCell::Null),
        ];
        proptest::collection::vec((td_ident_strategy(), td_ident_strategy(), cell), 1..5)
    }

    fn td_render(cells: &[(String, String, TdCell)]) -> String {
        cells
            .iter()
            .map(|(name, typ, cell)| match cell {
                TdCell::Text(v) => format!(
                    "{}[{}]:'{}'",
                    td_ident(name),
                    td_ident(&format!("t_{typ}")),
                    v.replace('\'', "''")
                ),
                TdCell::Int(i) => format!("{}[integer]:{i}", td_ident(name)),
                TdCell::Null => format!("{}[text]:null", td_ident(name)),
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn td_expect(cells: &[(String, String, TdCell)]) -> (Vec<String>, Vec<RivetValue>) {
        let sql_null = RivetValue::Null;
        (
            cells.iter().map(|(n, _, _)| n.clone()).collect(),
            cells
                .iter()
                .map(|(_, _, c)| match c {
                    TdCell::Text(v) => RivetValue::Bytes(v.clone().into_bytes()),
                    TdCell::Int(i) => RivetValue::Int(*i),
                    TdCell::Null => sql_null.clone(),
                })
                .collect(),
        )
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 512, ..Default::default()
        })]

        #[test]
        fn a_rendered_test_decoding_line_parses_back_to_exactly_what_was_rendered(
            schema in td_ident_strategy(),
            table in td_ident_strategy(),
            old in td_cells_strategy(),
            new in td_cells_strategy(),
            op in 0usize..3,
        ) {
            let rel = format!("{}.{}", td_ident(&schema), td_ident(&table));
            let line = match op {
                0 => format!("table {rel}: INSERT: {}", td_render(&new)),
                1 => format!("table {rel}: DELETE: {}", td_render(&new)),
                _ => format!(
                    "table {rel}: UPDATE: old-key: {} new-tuple: {}",
                    td_render(&old),
                    td_render(&new)
                ),
            };
            let ev = parse_test_decoding("0/1", &line, &Domains::new())
                .unwrap()
                .expect("a rendered line parses to a change");
            proptest::prop_assert_eq!(&ev.schema, &schema, "{}", line);
            proptest::prop_assert_eq!(&ev.table, &table, "{}", line);
            let (names, values) = td_expect(&new);
            proptest::prop_assert_eq!(ev.image_names.as_deref(), Some(&names[..]), "{}", line);
            match op {
                0 => proptest::prop_assert_eq!(ev.after.as_ref(), Some(&values), "{}", line),
                1 => proptest::prop_assert_eq!(ev.before.as_ref(), Some(&values), "{}", line),
                _ => {
                    let (old_names, old_values) = td_expect(&old);
                    proptest::prop_assert_eq!(ev.after.as_ref(), Some(&values), "{}", line);
                    proptest::prop_assert_eq!(ev.before.as_ref(), Some(&old_values), "{}", line);
                    proptest::prop_assert_eq!(
                        ev.before_names.as_deref(),
                        Some(&old_names[..]),
                        "{}",
                        line
                    );
                }
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 256, ..Default::default()
        })]

        #[test]
        fn parse_test_decoding_never_panics(s in ".{0,200}") {
            let _ = parse_test_decoding("0/ABC", &s, &Domains::new());
        }

        #[test]
        fn map_pg_value_never_panics(
            typ in proptest::prop_oneof![
                "[a-z ]{1,20}(\\[\\])?",
                proptest::sample::select(vec![
                    "uuid".to_string(), "bytea".to_string(), "date".to_string(),
                    "timestamp".to_string(), "timestamptz".to_string(),
                    "numeric".to_string(), "json".to_string(), "jsonb".to_string(),
                    "int4".to_string(), "int8".to_string(), "bool".to_string(),
                ]),
            ],
            val in ".{0,120}",
            quoted in proptest::prelude::any::<bool>(),
        ) {
            let _ = map_pg_value(&typ, &val, quoted);
        }

        #[test]
        fn pg_timestamp_parse_total_and_offset_correct(
            h in 0u32..24, mi in 0u32..60, sec in 0u32..60,
            off_h in -12i32..=14, junk in ".{0,40}",
        ) {
            let _ = parse_pg_timestamp(&junk);
            let rendered = format!("2024-06-15 {h:02}:{mi:02}:{sec:02}{off_h:+03}");
            if let Some(RivetValue::DateTime(dt)) = parse_pg_timestamp(&rendered) {
                let wall = chrono::NaiveDate::from_ymd_opt(2024, 6, 15)
                    .unwrap()
                    .and_hms_opt(h, mi, sec)
                    .unwrap();
                let expect = wall - chrono::Duration::hours(i64::from(off_h));
                proptest::prop_assert_eq!(dt, expect);
            } else {
                proptest::prop_assert!(false, "well-formed rendering must parse: {}", rendered);
            }
        }

        #[test]
        fn array_literal_roundtrips_arbitrary_text_elements(
            elems in proptest::collection::vec(
                proptest::option::of("[^\u{0}]{0,24}"), 0..6
            )
        ) {
            let body: Vec<String> = elems
                .iter()
                .map(|e| match e {
                    None => "NULL".to_string(),
                    Some(t) => format!(
                        "\"{}\"",
                        t.replace('\\', "\\\\").replace('"', "\\\"")
                    ),
                })
                .collect();
            let lit = format!("{{{}}}", body.join(","));
            let parsed = parse_pg_array_literal("text", &lit)
                .expect("a rendered literal always parses");
            proptest::prop_assert_eq!(parsed.len(), elems.len());
            for (p, e) in parsed.iter().zip(&elems) {
                match (p, e) {
                    (RivetValue::Null, None) => {}
                    (RivetValue::Bytes(b), Some(t)) => {
                        proptest::prop_assert_eq!(b.as_slice(), t.as_bytes())
                    }
                    other => proptest::prop_assert!(false, "mismatch: {:?}", other),
                }
            }
        }
    }

    #[test]
    fn pk_changing_update_splits_old_key_from_new_tuple() {
        let line = "table public.t: UPDATE: old-key: id[integer]:1 \
                    new-tuple: id[integer]:2 v[text]:'a'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(
            ev.after,
            Some(vec![RivetValue::Int(2), RivetValue::Bytes(b"a".to_vec())]),
            "after-image is the NEW tuple only"
        );
        assert_eq!(
            (ev.before, ev.before_names.as_deref()),
            (
                Some(vec![RivetValue::Int(1)]),
                Some(&["id".to_string()][..])
            ),
            "the old key rides before under its own name; `v` is absent, not NULL"
        );
        let ev = parse_test_decoding(
            "0/ABC",
            "table public.t: UPDATE: old-key: id[integer]:1 new-tuple: v[text]:'a' id[integer]:2",
            &Domains::new(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            (ev.before, ev.before_names.as_deref()),
            (
                Some(vec![RivetValue::Int(1)]),
                Some(&["id".to_string()][..])
            )
        );
        let ev = parse_test_decoding(
            "0/ABC",
            "table public.t: UPDATE: id[integer]:1 v[text]:'b'",
            &Domains::new(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            ev.after,
            Some(vec![RivetValue::Int(1), RivetValue::Bytes(b"b".to_vec())])
        );
        assert_eq!(ev.before, None);
    }

    /// An undecodable old-image cell is a deferred refusal of the OLD image only; the event itself is clean.
    #[test]
    fn an_undecodable_old_image_cell_poisons_the_update() {
        let line = "table public.t: UPDATE: old-key: id[integer]:1 \
                    valid_until[timestamp with time zone]:'infinity' new-tuple: id[integer]:2 \
                    valid_until[timestamp with time zone]:'2025-01-01 00:00:00+00'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(ev.poison, None, "the new row decodes");
        let poison = ev
            .before_poison
            .expect("the old `infinity` is refused where the old image is written");
        assert!(
            poison.contains("column(s) [valid_until] hold a value"),
            "{poison}"
        );
    }

    #[test]
    fn pk_change_split_ignores_new_tuple_literal_inside_a_quoted_key() {
        let line = "table public.t: UPDATE: old-key: k[text]:'a new-tuple: b' \
                    new-tuple: k[text]:'c' v[integer]:9";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(
            ev.before,
            Some(vec![RivetValue::Bytes(b"a new-tuple: b".to_vec())]),
            "the old key keeps its FULL text value, separator substring included"
        );
        assert_eq!(
            ev.after,
            Some(vec![RivetValue::Bytes(b"c".to_vec()), RivetValue::Int(9)]),
            "the after-image is the real new tuple only, not cut mid-value"
        );
    }

    #[test]
    fn a_domain_typed_cell_decodes_as_its_base_type() {
        use crate::source::cdc::value::build_column;
        use arrow::array::{Array, BooleanArray, Date32Array, Int32Array};
        use arrow::datatypes::DataType;
        let domains: Domains = [
            ("posint", "integer"),
            ("flag", "boolean"),
            ("day", "date"),
            ("workday", "day"),
        ]
        .map(|(d, b)| (d.to_string(), b.to_string()))
        .into();
        let line = "table public.t: INSERT: id[integer]:1 qty[posint]:'5' ok[flag]:'t' \
                    d[workday]:'2024-02-29'";
        let ev = parse_test_decoding("0/1", line, &domains).unwrap().unwrap();
        let after = ev.after.unwrap();
        let qty = build_column(&DataType::Int32, &[Some(&after[1])]).unwrap();
        let qty = qty.as_any().downcast_ref::<Int32Array>().unwrap();
        assert!(
            qty.is_valid(0),
            "a domain over integer must not build a NULL"
        );
        assert_eq!(qty.value(0), 5);
        let ok = build_column(&DataType::Boolean, &[Some(&after[2])]).unwrap();
        assert!(ok.as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
        let d = build_column(&DataType::Date32, &[Some(&after[3])]).unwrap();
        let d = d.as_any().downcast_ref::<Date32Array>().unwrap();
        assert!(d.is_valid(0), "a nested date domain must not build a NULL");
        assert_eq!(d.value(0), 19_782, "2024-02-29 is day 19782 of the epoch");
    }

    #[test]
    fn time_parses_to_micros_and_interval_canonicalises_to_iso8601() {
        let line = "table public.t: INSERT: \
                    t1[time without time zone]:'14:30:00.123456' \
                    iv1[interval]:'1 year 2 mons 3 days' \
                    iv2[interval]:'-1 years' \
                    iv3[interval]:'00:00:00' \
                    iv4[interval]:'3 days 04:05:06.789'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        assert_eq!(
            after[0],
            RivetValue::TimeMicros((14 * 3600 + 30 * 60) * 1_000_000 + 123456),
            "TIME must parse to microseconds-since-midnight"
        );
        assert_eq!(after[1], RivetValue::Bytes(b"P1Y2M3D".to_vec()));
        assert_eq!(after[2], RivetValue::Bytes(b"P-1Y".to_vec()));
        assert_eq!(after[3], RivetValue::Bytes(b"PT0S".to_vec()));
        assert_eq!(after[4], RivetValue::Bytes(b"P3DT4H5M6.789000S".to_vec()));
    }

    #[test]
    fn uuid_and_bytea_decode_to_raw_bytes_not_their_text_rendering() {
        let line = "table public.t: INSERT: \
                    u[uuid]:'0b0e0af9-27ec-4c33-b428-a01b27fdd576' \
                    b[bytea]:'\\x48656c6c6f'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        let RivetValue::Bytes(u) = &after[0] else {
            panic!("uuid must be Bytes, got {:?}", after[0]);
        };
        assert_eq!(
            u.len(),
            16,
            "uuid must be the raw 16 bytes, not 36-char text"
        );
        assert_eq!(
            u[..4],
            [0x0b, 0x0e, 0x0a, 0xf9],
            "uuid bytes must match the hyphenated hex"
        );
        assert_eq!(
            after[1],
            RivetValue::Bytes(b"Hello".to_vec()),
            "bytea must decode the \\x hex rendering to raw bytes"
        );
    }

    #[test]
    fn array_literals_parse_to_typed_elements() {
        let line = "table public.t: INSERT: \
                    tags[text[]]:'{alpha,\"with,comma\",\"he said \\\"hi\\\"\",NULL}' \
                    nums[integer[]]:'{1,NULL,3}' \
                    empty[text[]]:'{}'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        assert_eq!(
            after[0],
            RivetValue::Array(vec![
                RivetValue::Bytes(b"alpha".to_vec()),
                RivetValue::Bytes(b"with,comma".to_vec()),
                RivetValue::Bytes(b"he said \"hi\"".to_vec()),
                RivetValue::Null,
            ])
        );
        assert_eq!(
            after[1],
            RivetValue::Array(vec![
                RivetValue::Int(1),
                RivetValue::Null,
                RivetValue::Int(3),
            ])
        );
        assert_eq!(after[2], RivetValue::Array(Vec::new()));
    }

    #[test]
    fn multidim_array_literal_is_refused_not_flattened_to_bogus_nulls() {
        assert_eq!(parse_pg_array_literal("integer", "{{1,2},{3,4}}"), None);
        assert_eq!(parse_pg_array_literal("text", "{{a,b},{c,d}}"), None);
        assert_eq!(
            parse_pg_array_literal("integer", "{1,2,3}"),
            Some(vec![
                RivetValue::Int(1),
                RivetValue::Int(2),
                RivetValue::Int(3),
            ])
        );
        assert_eq!(
            parse_pg_array_literal("text", "{\"{not nested}\"}"),
            Some(vec![RivetValue::Bytes(b"{not nested}".to_vec())])
        );
        let line = "table public.t: INSERT: grid[integer[]]:'{{1,2},{3,4}}'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(
            ev.after.unwrap()[0],
            RivetValue::Bytes(b"{{1,2},{3,4}}".to_vec()),
            "multi-dim literal preserved as text, not flattened to Array([Null; 4])"
        );
    }

    #[test]
    fn parses_typed_columns_from_test_decoding() {
        let line = "table public.t: INSERT: id[integer]:1 name[text]:'alice o''brien' \
                    amount[numeric]:150.05 ts[timestamp without time zone]:'2026-06-23 11:58:01' \
                    flag[boolean]:t maybe[integer]:null";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert_eq!(ev.op, ChangeOp::Insert);
        assert_eq!(ev.table, "t");
        let after = ev.after.unwrap();
        assert_eq!(after[0], RivetValue::Int(1));
        assert_eq!(after[1], RivetValue::Bytes(b"alice o'brien".to_vec()));
        assert_eq!(after[2], RivetValue::Bytes(b"150.05".to_vec()));
        assert!(matches!(after[3], RivetValue::DateTime(_)));
        assert_eq!(after[4], RivetValue::Bool(true));
        assert_eq!(after[5], RivetValue::Null);
    }

    #[test]
    fn unchanged_toast_recovers_from_full_pre_image() {
        let line = "table public.t: UPDATE: \
                    old-key: id[integer]:1 small[text]:'a' big[text]:'REAL-VALUE' \
                    new-tuple: id[integer]:1 small[text]:'b' big[text]:unchanged-toast-datum";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        assert_eq!(after[2], RivetValue::Bytes(b"REAL-VALUE".to_vec()));
        assert_eq!(after[1], RivetValue::Bytes(b"b".to_vec()));
    }

    /// A pre-image that is ITSELF unchanged-TOAST is not a recovery source.
    #[test]
    fn a_pre_image_that_is_also_unchanged_toast_cannot_recover_anything() {
        let line = "table public.t: UPDATE: \
                    old-key: id[integer]:1 big[text]:unchanged-toast-datum \
                    new-tuple: id[integer]:1 big[text]:unchanged-toast-datum";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .expect("the refusal is deferred, never an immediate bail")
            .expect("the event is still produced for commit-boundary tracking");
        let msg = ev.poison.expect(
            "nothing was recovered, so this column must be POISONED — accepting the \
             marker from a pre-image that is itself a marker writes the literal \
             text `unchanged-toast-datum` into the destination and reports success",
        );
        assert!(msg.contains("big"), "must name the column, got: {msg}");

        assert!(
            ev.after.is_some(),
            "the event is still produced; only its consumption is gated"
        );
    }

    #[test]
    fn unchanged_toast_without_pre_image_is_deferred_to_poison_not_an_immediate_bail() {
        let line = "table public.t: UPDATE: \
                    id[integer]:1 small[text]:'b' big[text]:unchanged-toast-datum";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .expect("must NOT bail — the refusal is deferred to the sink")
            .expect("the event is still produced (for commit-boundary tracking)");
        let msg = ev
            .poison
            .expect("an unrecoverable TOAST column must set poison");
        assert!(msg.contains("unchanged-TOAST"), "got: {msg}");
        assert!(msg.contains("big"), "must name the column, got: {msg}");
        assert!(
            msg.contains("REPLICA IDENTITY FULL"),
            "must name the upstream fix, got: {msg}"
        );
    }

    #[test]
    fn recoverable_toast_update_leaves_poison_none() {
        let line = "table public.t: UPDATE: old-key: id[integer]:1 big[text]:'real' \
                    new-tuple: id[integer]:1 small[text]:'b' big[text]:unchanged-toast-datum";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        assert!(
            ev.poison.is_none(),
            "a full pre-image recovers the value → no poison: {:?}",
            ev.poison
        );
    }

    #[test]
    fn hostile_time_and_interval_text_never_panics_returns_none() {
        assert_eq!(parse_pg_time_micros("12:9999999999999999:00"), None);
        assert_eq!(parse_pg_time_micros("12:00:9999999999999999"), None);
        assert_eq!(parse_pg_time_micros("99:00:00"), None);
        assert_eq!(parse_pg_time_micros("01:02:03"), Some(3_723_000_000));
        assert_eq!(
            parse_pg_time_micros_unbounded("9999999999999999:00:00"),
            None
        );
        assert_eq!(
            parse_pg_time_micros_unbounded("25:00:00"),
            Some(90_000_000_000)
        );
        assert_eq!(parse_pg_interval("9999999999 years"), None);
        assert_eq!(parse_pg_interval("2 years 3 mons 4 days"), Some((27, 4, 0)));
        let line = "table public.t: INSERT: id[integer]:1 t[time]:12:9999999999999999:00";
        let _ = parse_test_decoding("0/ABC", line, &Domains::new());
    }

    #[test]
    fn quoted_marker_text_is_real_data_not_the_sentinel() {
        let line = "table public.t: INSERT: id[integer]:1 note[text]:'unchanged-toast-datum'";
        let ev = parse_test_decoding("0/ABC", line, &Domains::new())
            .unwrap()
            .unwrap();
        let after = ev.after.unwrap();
        assert_eq!(
            after[1],
            RivetValue::Bytes(b"unchanged-toast-datum".to_vec())
        );
    }

    /// The class: `test_decoding` prints identifiers through `quote_ident`, rivet consumed them raw, every downstream compare is byte-exact, and the config validator refuses `"`.
    #[test]
    fn quoted_identifiers_are_unquoted_so_routing_can_match_them() {
        let ev = parse_test_decoding(
            "0/1",
            "table app.\"order\": INSERT: id[integer]:1",
            &Domains::new(),
        )
        .expect("parses")
        .expect("an event");
        assert_eq!(ev.schema, "app", "schema must be usable as a plain name");
        assert_eq!(
            ev.table, "order",
            "the table name must be the IDENTIFIER, not its quoted rendering — a byte-exact \
             router cannot match `\"order\"`, and no config string can spell it either"
        );

        let ev = parse_test_decoding(
            "0/2",
            "table public.\"User\": INSERT: id[integer]:7",
            &Domains::new(),
        )
        .expect("parses")
        .expect("an event");
        assert_eq!((ev.schema.as_str(), ev.table.as_str()), ("public", "User"));
    }

    /// A dot INSIDE a quoted part is not a qualifier separator.
    #[test]
    fn a_dot_inside_a_quoted_identifier_is_not_a_qualifier_split() {
        let ev = parse_test_decoding(
            "0/3",
            "table \"my.schema\".t: INSERT: id[integer]:1",
            &Domains::new(),
        )
        .expect("parses")
        .expect("an event");
        assert_eq!((ev.schema.as_str(), ev.table.as_str()), ("my.schema", "t"));
    }

    /// PostgreSQL doubles an embedded quote inside a quoted identifier.
    #[test]
    fn a_doubled_quote_inside_an_identifier_collapses_to_one() {
        assert_eq!(td_line::unquote_ident("\"a\"\"b\""), "a\"b");
        assert_eq!(td_line::unquote_ident("plain"), "plain");
        assert_eq!(td_line::unquote_ident("\"\""), "");
    }

    /// The COLUMN twin.
    #[test]
    fn a_quoted_column_name_is_unquoted_so_a_key_only_delete_maps_by_name() {
        let ev = parse_test_decoding(
            "0/4",
            "table app.t: DELETE: \"userId\"[integer]:7",
            &Domains::new(),
        )
        .expect("parses")
        .expect("an event");
        assert_eq!(
            ev.image_names.as_deref(),
            Some(&["userId".to_string()][..]),
            "the key column must carry its identifier, not its quoted rendering"
        );
    }

    /// The byte walk's ESCAPE branch, which the direct `unquote_ident` cases cannot reach.
    #[test]
    fn the_qualifier_walk_treats_a_doubled_quote_as_an_escape_not_a_terminator() {
        let cases: &[(&str, &str, &str)] = &[
            ("\"a\"\"b\".t", "a\"b", "t"),
            ("app.\"c\"\"d\"", "app", "c\"d"),
            ("\"a\"\".b\".t", "a\".b", "t"),
            ("\"x\"\"\".t", "x\"", "t"),
            ("\"order\"", "", "order"),
        ];
        for (input, schema, table) in cases {
            let ev = parse_test_decoding(
                "0/9",
                &format!("table {input}: INSERT: id[integer]:1"),
                &Domains::new(),
            )
            .expect("parses")
            .expect("an event");
            assert_eq!(
                (ev.schema.as_str(), ev.table.as_str()),
                (*schema, *table),
                "qualifier `{input}` split wrongly — a mis-split yields identifiers that \
                 never existed, and the router then drops every event for the table"
            );
        }
    }

    /// A transaction split between memory and disk carries EXACTLY ONE `committed`, on its true last row.
    #[test]
    fn a_split_transaction_closes_on_its_true_last_row() {
        use crate::source::cdc::TxnFramer;
        const N: usize = 5;
        let commit = Position::new(json!({ "lsn": "0/DEAD" }));
        let row = |i: usize| {
            let mut ev = parse_test_decoding(
                "0/1",
                &format!("table public.t: INSERT: id[integer]:{i}"),
                &Domains::new(),
            )
            .expect("parse")
            .expect("an event");
            ev.committed = true;
            ev
        };
        for head_len in 0..=N {
            let tail_len = N - head_len;
            let mut whole: Vec<ChangeEvent> = (0..head_len).map(row).collect();
            TxnFramer::close_head_of_group(&mut whole, &commit, tail_len);
            for i in 0..tail_len {
                let mut ev = row(i);
                TxnFramer::close_tail_event(&mut ev, &commit, i, tail_len);
                whole.push(ev);
            }
            assert_eq!(whole.len(), N);
            let flags: Vec<bool> = whole.iter().map(|e| e.committed).collect();
            assert_eq!(
                flags.iter().filter(|f| **f).count(),
                1,
                "head={head_len} tail={tail_len}: exactly one row closes the \
                 transaction, got {flags:?}"
            );
            assert!(
                whole.last().expect("N > 0").committed,
                "head={head_len} tail={tail_len}: the LAST row is the one that \
                 closes it — a flag anywhere else lets the sink ack mid-transaction"
            );
            assert!(
                whole.iter().all(|e| e.position == commit),
                "head={head_len} tail={tail_len}: every row of a transaction carries \
                 its COMMIT position, spilled or not"
            );
        }
    }
}

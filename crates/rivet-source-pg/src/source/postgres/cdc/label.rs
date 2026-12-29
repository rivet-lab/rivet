//! What the type label printed beside a column means for its value.

use crate::config::dial::postgres::Pg;
use crate::error::Result;
use crate::source::cdc::value::RivetValue;
use crate::source::postgres::cdc::cell::map_pg_value;
use crate::source::postgres::cdc::routing::routes;
use crate::source::postgres::cdc::types::{ColumnNow, Domains};
use crate::source::postgres::td_line;
use crate::source::postgres::td_line::split_qualified_ident;
use postgres::Client;
use std::collections::HashMap;

/// The type names of the batch the slot holds next, as the server spells them with only `pg_catalog` on the path.
pub(super) fn read_written_names(
    client: &mut Client,
    slot: &str,
    batch_limit: i32,
) -> Result<std::collections::HashSet<String>> {
    let rows = crate::connect::postgres::read_pinned_qualified(client, |c| {
        c.query(
            "SELECT data FROM pg_catalog.pg_logical_slot_peek_changes($1, NULL, $2)",
            &[&slot, &batch_limit],
        )
    })
    .pg()?;
    let mut names = std::collections::HashSet::new();
    for r in &rows {
        let Some(line) = td_line::tokenize(r.get(0)) else {
            continue;
        };
        for c in line.new.into_iter().chain(line.old.into_iter().flatten()) {
            let name = owned_name(&c.typ);
            if !names.contains(name) {
                names.insert(name.to_string());
            }
        }
    }
    Ok(names)
}

/// The names with a schema that the session's own path may have printed as `label`.
pub(super) fn written_as<'a>(label: &str, names: impl Iterator<Item = &'a String>) -> Vec<String> {
    names
        .filter(|n| {
            n.strip_suffix(label)
                .is_some_and(|schema| schema.is_empty() || schema.ends_with('.'))
        })
        .cloned()
        .collect()
}

/// The domain names of a captured change that may have been taken since it was written and are not proven yet.
pub(super) fn names_in_doubt(
    domains: &Domains,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    line: &td_line::Line<'_>,
) -> std::collections::BTreeSet<String> {
    let (schema, table) = split_qualified_ident(line.relations);
    let Some(current) = domains
        .current(&schema, &table)
        .filter(|_| routes(configured, bare_schema, &schema, &table))
    else {
        return std::collections::BTreeSet::new();
    };
    line.new
        .iter()
        .chain(line.old.iter().flatten())
        .filter(|c| {
            let now = current.get(&c.name);
            c.value != "unchanged-toast-datum"
                && unresolved_as_text(c, now).is_none()
                && name_in_doubt(domains, c, now)
        })
        .map(|c| owned_name(&c.typ).to_string())
        .collect()
}

/// The built-in type a (possibly nested) domain label decodes as; any other label as is.
pub(super) fn domain_base<'a>(domains: &'a Domains, mut typ: &'a str) -> &'a str {
    if let Some(base) = domains.proven.get(typ) {
        return base;
    }
    while let Some(base) = domains.get(typ) {
        typ = base;
    }
    typ
}

/// Whether a cell's type label is one no catalog type bears, so its value cannot be read; a NULL and an unchanged-TOAST marker carry no value to misread.
pub(super) fn label_is_unresolved(
    domains: &Domains,
    c: &td_line::RawColumn,
    toast_unchanged: bool,
) -> bool {
    let null = !c.quoted && c.value == "null";
    !toast_unchanged
        && !null
        && !seeded!("pg-cdc-unresolved-label-decoded-as-text", true, false)
        && domains.unresolved.contains(&c.typ)
}

/// A value under a label no type bears, read as text when its column now holds a type batch delivers as text, or as a list of text elements when the label is a list and the column holds one.
pub(super) fn unresolved_as_text(
    c: &td_line::RawColumn,
    now: Option<&ColumnNow>,
) -> Option<RivetValue> {
    let now = now?;
    if now.text
        && !seeded!(
            "pg-cdc-unresolved-label-refused-under-a-text-column",
            true,
            false
        )
    {
        return Some(RivetValue::Bytes(c.value.as_bytes().to_vec()));
    }
    (now.text_elems
        && c.typ.ends_with("[]")
        && !seeded!(
            "pg-cdc-unresolved-list-label-refused-under-a-text-list-column",
            true,
            false
        ))
    .then(|| map_pg_value(&c.typ, &c.value, c.quoted))
    .flatten()
}

/// The name a label's type stands on: an array type is named after its element.
pub(super) fn owned_name(label: &str) -> &str {
    label.strip_suffix("[]").unwrap_or(label)
}

/// A cell read by what its label means, with the base type unless it is read as a list its column left.
pub(super) fn read_by_label<'a>(
    domains: &'a Domains,
    c: &'a td_line::RawColumn,
    now: Option<&ColumnNow>,
) -> (Option<RivetValue>, Option<&'a str>) {
    match left_array_elem(domains, &c.typ, now) {
        Some(elem) => (map_pg_value(&format!("{elem}[]"), &c.value, c.quoted), None),
        None => {
            let base = domain_base(domains, &c.typ);
            (map_pg_value(base, &c.value, c.quoted), Some(base))
        }
    }
}

/// The element type a server-text array label decodes through when its column now holds a list of another type.
fn left_array_elem<'a>(
    domains: &'a Domains,
    label: &'a str,
    now: Option<&ColumnNow>,
) -> Option<&'a str> {
    let elem = label.strip_suffix("[]")?;
    let now = now?;
    let left = domains.get(label).map(String::as_str) == Some("text")
        && now.label != label
        && (now.list
            || seeded!(
                "pg-cdc-left-array-decoded-though-column-is-text",
                true,
                false
            ));
    (left && !seeded!("pg-cdc-left-array-label-decoded-by-label", true, false))
        .then(|| domain_base(domains, elem))
}

/// The name of the type a cell was written under: a domain's base, or `None` for a user type whose name is in doubt or that has none.
pub(super) fn written_label(
    domains: &Domains,
    schema: &str,
    table: &str,
    c: &td_line::RawColumn,
) -> Option<String> {
    if !domains.reads_current(&c.typ) || domains.is_server_text_array(&c.typ) {
        return Some(c.typ.clone());
    }
    let now = domains.current(schema, table).and_then(|m| m.get(&c.name));
    (!domains.unresolved.contains(&c.typ) && !name_in_doubt(domains, c, now))
        .then(|| domain_base(domains, &c.typ).to_string())
}

/// Whether a cell stands under a type name that may have been taken since the write and is not proven.
pub(super) fn name_in_doubt(
    domains: &Domains,
    c: &td_line::RawColumn,
    now: Option<&ColumnNow>,
) -> bool {
    !domains.proven.contains_key(owned_name(&c.typ))
        && name_may_be_taken(domains, c, now, read_by_label(domains, c, now).0.as_ref())
}

/// Whether a value under a domain name its column does not hold now reads otherwise under the type the column holds: the name may since have been taken by another type, and the log cannot tell.
pub(super) fn name_may_be_taken(
    domains: &Domains,
    c: &td_line::RawColumn,
    now: Option<&ColumnNow>,
    mapped: Option<&RivetValue>,
) -> bool {
    let null = !c.quoted && c.value == "null";
    if null
        || !domains.names_user_type(&c.typ)
        || seeded!("pg-cdc-taken-domain-name-decoded-by-name", true, false)
    {
        return false;
    }
    if domains.is_server_text_array(&c.typ) && now.is_none_or(|n| !n.list) {
        return false;
    }
    let Some(now) = now else { return true };
    let base = domain_base(domains, &c.typ);
    now.label != c.typ
        && now.base != base
        && map_pg_value(&now.base, &c.value, c.quoted).as_ref() != mapped
}

/// Whether a type's cells are exactly the server's own text for it, so a cell that is not that text came from another type that bore the same name.
pub(super) fn spells_only_its_own_text(base: &str) -> bool {
    matches!(base, "boolean" | "bytea")
}

#[cfg(test)]
mod tests {
    use crate::source::postgres::cdc::label::domain_base;
    use crate::source::postgres::cdc::test_support::{absorbed, reached};

    /// The map holds each domain at its base label, each server-text array at `text`, and nothing for a mapped array or a plain type.
    #[test]
    fn the_domain_map_holds_domains_and_server_text_arrays_only() {
        use postgres::types::Type;
        let k = absorbed(vec![
            reached(900_010, "money_d", Some("numeric"), None),
            reached(Type::INET_ARRAY.oid(), "inet[]", None, Some("b")),
            reached(Type::INT4_ARRAY.oid(), "integer[]", None, Some("b")),
            reached(900_003, "mood[]", None, Some("e")),
            reached(900_001, "pair[]", None, Some("c")),
            reached(Type::INT4.oid(), "integer", None, None),
        ]);
        let mut got: Vec<_> = k
            .domains
            .base
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        got.sort_unstable();
        assert_eq!(
            got,
            [
                ("inet[]", "text"),
                ("money_d", "numeric"),
                ("pair[]", "text")
            ]
        );
        assert_eq!(domain_base(&k.domains, "inet[]"), "text");
        assert_eq!(domain_base(&k.domains, "integer[]"), "integer[]");
    }
}

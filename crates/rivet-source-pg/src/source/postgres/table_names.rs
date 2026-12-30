//! What a configured table name means in the catalog, asked once per check that needs a fresh answer.

use crate::error::Result;
use crate::source::cdc::identity::{CapturedTable, CatalogMatch, resolve_captured_table};
use postgres::Client;
use postgres::error::SqlState;
use postgres::types::Type;
use std::collections::HashMap;

/// What the catalog says one configured name means.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct NamedTable {
    /// The `(schema, table)` the router reads the name as; `None` when the catalog holds no match.
    pub(crate) elected: Option<(String, String)>,
    /// The schema a BARE name means: the one the `search_path` resolves it in, when that relation can carry a change event.
    pub(crate) search_path_schema: Option<String>,
}

/// The names one open or one check has asked about: a name is looked up once, and the answer lives no longer than this value.
#[derive(Debug, Default)]
pub(crate) struct TableNames {
    /// Whether the note on a passed-over twin is logged.
    pub(crate) say_notes: bool,
    asked: HashMap<String, NamedTable>,
    /// The relations listed ahead for names nobody has asked about yet.
    listed: HashMap<String, Vec<Found>>,
}

impl TableNames {
    /// Names whose notes are left to the open, with `tables` listed ahead.
    pub(crate) fn quiet_of(client: &mut Client, tables: &[String]) -> Self {
        let mut names = Self::default();
        names.list(client, tables);
        names
    }

    /// Names asked by the open, which logs the notes, with `tables` listed ahead.
    pub(crate) fn saying_notes(client: &mut Client, tables: &[String]) -> Self {
        Self {
            say_notes: true,
            ..Self::quiet_of(client, tables)
        }
    }

    /// What `cfg` means, asked of the server the first time.
    pub(crate) fn of(&mut self, client: &mut Client, cfg: &str) -> Result<&NamedTable> {
        use std::collections::hash_map::Entry;
        match self.asked.entry(cfg.to_string()) {
            Entry::Occupied(known) => Ok(known.into_mut()),
            Entry::Vacant(new) => {
                let found = match self.listed.remove(cfg) {
                    Some(found) => found,
                    None => {
                        let found = found_for(client, &[cfg]).map_err(|e| unlisted(cfg, e))?;
                        found.into_iter().map(|(_, f)| f).collect()
                    }
                };
                Ok(new.insert(named(cfg, found, self.say_notes)?))
            }
        }
    }

    /// List the relations of every one of `tables` in one statement; when the server refuses it, [`Self::of`] asks one by one and names the culprit.
    pub(crate) fn list(&mut self, client: &mut Client, tables: &[String]) {
        if tables.is_empty() {
            return;
        }
        let names: Vec<&str> = tables.iter().map(String::as_str).collect();
        let Ok(found) = found_for(client, &names) else {
            return;
        };
        self.listed = tables.iter().map(|t| (t.clone(), Vec::new())).collect();
        for (cfg, relation) in found {
            self.listed.entry(cfg).or_default().push(relation);
        }
    }
}

#[cfg(test)]
thread_local! {
    /// How many names this thread looked up, and in how many statements.
    pub(crate) static LOOKUPS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// One relation the catalog lists for a configured name.
#[derive(Debug)]
struct Found {
    relation: CatalogMatch,
    /// Whether the `search_path` resolves the name to it.
    on_search_path: bool,
}

/// Every relation the catalog lists for each of `names`, beside the name.
fn found_for(
    client: &mut Client,
    names: &[&str],
) -> std::result::Result<Vec<(String, Found)>, postgres::Error> {
    #[cfg(test)]
    LOOKUPS.set((LOOKUPS.get().0 + names.len(), LOOKUPS.get().1 + 1));
    let bare: Vec<&str> = names.iter().map(|n| schema_and_table(n).1).collect();
    let rows = client.query_typed(
        "SELECT t.cfg, (SELECT nspname::pg_catalog.text FROM pg_namespace WHERE oid = c.relnamespace), \
                c.relname::pg_catalog.text, c.relkind::pg_catalog.text, c.relpersistence::pg_catalog.text, \
                coalesce(c.oid = to_regclass(t.cfg), false) AS on_search_path \
           FROM unnest($1::pg_catalog.text[], $2::pg_catalog.text[]) AS t(cfg, bare) \
           CROSS JOIN LATERAL (SELECT oid, relname, relnamespace, relkind, relpersistence FROM pg_class \
                                WHERE oid = to_regclass(t.cfg) OR relname = t.bare OFFSET 0) c",
        &[(&names, Type::TEXT_ARRAY), (&bare, Type::TEXT_ARRAY)],
    )?;
    let found = |r: &postgres::Row| {
        let (cfg, schema, kind): (String, String, String) = (r.get(0), r.get(1), r.get(3));
        let on_search_path: bool = r.get(5);
        let named = schema_and_table(&cfg).0.is_none_or(|s| s == schema);
        let readable = matches!(kind.as_str(), "r" | "p" | "m" | "v" | "f");
        (readable && (named || on_search_path)).then(|| {
            let permanent = r.get::<_, &str>(4) == "p";
            let relation = CatalogMatch {
                table: r.get(2),
                capturable: permanent && matches!(kind.as_str(), "r" | "m"),
                schema,
                kind,
            };
            let found = Found {
                relation,
                on_search_path,
            };
            (cfg, found)
        })
    };
    Ok(rows.iter().filter_map(found).collect())
}

/// The schema and the table a configured name spells; no schema for a bare name.
fn schema_and_table(cfg: &str) -> (Option<&str>, &str) {
    match cfg.split_once('.') {
        Some((schema, table)) => (Some(schema), table),
        None => (None, cfg),
    }
}

/// Whether a schema is the server's own, so no capture may name its tables.
fn is_a_system_schema(schema: &str) -> bool {
    matches!(schema, "pg_catalog" | "information_schema")
        || schema.starts_with("pg_temp")
        || schema.starts_with("pg_toast")
}

/// The refusal for a name whose relations the server would not list.
fn unlisted(cfg: &str, e: postgres::Error) -> anyhow::Error {
    if is_unresolvable_name_error(e.code()) {
        crate::error::coded(
            crate::error::codes::SOURCE_CDC_TABLE_UNRESOLVED,
            format!(
                "pg cdc: `{cfg}` names a relation in another database, or a relation whose name holds a dot ({e}). `table:` takes `table` or `schema.table` of the connected database, and a dotted `table:` is always read as `schema.table`; a relation whose name holds a dot cannot be captured by name: rename it."
            ),
        )
    } else {
        anyhow::Error::met(
            &crate::error::codes::SOURCE_QUERY_FAILED,
            &crate::config::dial::postgres::POSTGRES,
            e,
        )
        .context(format!("pg cdc: listing catalog matches for `{cfg}`"))
    }
}

/// What `cfg` means, given every relation the catalog lists for it.
fn named(cfg: &str, found: Vec<Found>, say_note: bool) -> Result<NamedTable> {
    let mut search_path_schema = None;
    let mut matches = Vec::new();
    for f in found {
        if f.on_search_path
            && f.relation.capturable
            && !crate::source::postgres::cdc::routing::names_its_schema(cfg)
        {
            search_path_schema = Some(f.relation.schema.clone());
        }
        if !is_a_system_schema(&f.relation.schema) {
            matches.push(f.relation);
        }
    }
    if let Some(schema) = &search_path_schema {
        matches.retain(|m| m.schema == *schema);
    }
    let mut elected = None;
    if !matches.is_empty() {
        let CapturedTable {
            schema,
            table,
            note,
            ..
        } = resolve_captured_table(cfg, &matches)?;
        if let Some(note) = election_note_to_say(note.as_ref(), say_note) {
            log::warn!(target: "rivet::source::postgres::cdc", "pg cdc: {note}");
        }
        elected = Some((schema, table));
    }
    Ok(NamedTable {
        elected,
        search_path_schema,
    })
}

/// Whether a catalog-listing error is the server refusing a name that names another database or holds a dot.
pub(crate) fn is_unresolvable_name_error(code: Option<&SqlState>) -> bool {
    seeded!("pg-dotted-relname-catalog-error-uncoded", false, true)
        && code == Some(&SqlState::FEATURE_NOT_SUPPORTED)
}

/// The election note to log: present, and asked for.
pub(crate) fn election_note_to_say(note: Option<&String>, say_note: bool) -> Option<&String> {
    note.filter(|_| say_note)
}

#[cfg(test)]
mod tests {
    use crate::connect::postgres::wire_recorder::{Answer, Script, answering_server, sent};
    use crate::source::postgres::table_names::{
        NamedTable, TableNames, found_for, is_a_system_schema,
    };
    use postgres::Client;
    use postgres::types::Type;

    /// A server that lists `rows` for any names: the configured name, schema, relation, kind, persistence, and whether the `search_path` leads to it.
    fn listing(rows: &[[&str; 6]]) -> (Client, std::sync::mpsc::Receiver<Vec<String>>) {
        let cells = |r: &[&str; 6]| {
            let mut row: Vec<_> = r.iter().map(|c| Some(c.as_bytes().to_vec())).collect();
            row[5] = Some(vec![u8::from(r[5] == "on path")]);
            row
        };
        let mut columns = vec![Type::TEXT.oid(); 5];
        columns.push(Type::BOOL.oid());
        let (url, queries) = answering_server(Answer::Scripted(vec![Script {
            statement: "AS on_search_path",
            params: vec![Type::TEXT_ARRAY.oid(); 2],
            columns,
            rows: rows.iter().map(cells).collect(),
        }]));
        let client = crate::connect::postgres::connect_client(&url, None).unwrap();
        (client, queries)
    }

    /// The names of one check are listed in one statement, each elected from its own rows and only from relations a stream can name.
    #[test]
    fn the_names_of_a_check_are_elected_from_one_listing() {
        let (mut client, queries) = listing(&[
            ["t", "public", "t", "r", "p", "on path"],
            ["t", "other", "t", "r", "p", ""],
            ["s.k", "s", "k", "m", "p", "on path"],
            ["s.k", "z", "k", "r", "p", ""],
            ["i", "public", "i", "i", "p", "on path"],
            ["pg_class", "pg_catalog", "pg_class", "r", "p", "on path"],
            ["far", "other", "far", "r", "p", ""],
        ]);
        let tables = ["t", "s.k", "i", "pg_class", "far", "gone"].map(String::from);
        let mut names = TableNames::quiet_of(&mut client, &tables);
        let found: Vec<NamedTable> = tables
            .iter()
            .map(|t| names.of(&mut client, t).unwrap().clone())
            .collect();
        let named = |elected: Option<(&str, &str)>, path: Option<&str>| NamedTable {
            elected: elected.map(|(s, t)| (s.into(), t.into())),
            search_path_schema: path.map(String::from),
        };
        assert_eq!(
            found,
            [
                named(Some(("public", "t")), Some("public")),
                named(Some(("s", "k")), None),
                named(None, None),
                named(None, Some("pg_catalog")),
                named(Some(("other", "far")), None),
                named(None, None),
            ]
        );
        drop(client);
        let asked = sent(queries);
        let listings = asked.iter().filter(|q| q.contains("AS on_search_path"));
        assert_eq!(listings.count(), 1, "{asked:?}");
    }

    /// A relation that leaves no change events is listed but never read as the one the `search_path` means.
    #[test]
    fn an_unlogged_or_partitioned_relation_is_not_capturable() {
        for (kind, persistence, capturable) in [
            ("r", "p", true),
            ("m", "p", true),
            ("r", "u", false),
            ("p", "p", false),
        ] {
            let (mut client, _queries) =
                listing(&[["t", "public", "t", kind, persistence, "on path"]]);
            let found = found_for(&mut client, &["t"]).unwrap();
            let [(cfg, one)] = found.as_slice() else {
                panic!("one relation: {found:?}");
            };
            assert_eq!(cfg, "t");
            assert_eq!(one.relation.capturable, capturable, "{kind}{persistence}");
        }
    }

    /// Only the server's own schemas are left out; one that merely looks like them is the operator's.
    #[test]
    fn a_system_schema_is_the_servers_own() {
        for own in [
            "pg_catalog",
            "information_schema",
            "pg_temp_3",
            "pg_toast",
            "pg_toast_temp_3",
        ] {
            assert!(is_a_system_schema(own), "{own}");
        }
        for theirs in ["public", "pgatemp1", "pgtoast", "my_pg_temp"] {
            assert!(!is_a_system_schema(theirs), "{theirs}");
        }
    }

    /// Two spellings of one table give its publication one entry, and a name the catalog does not hold is refused.
    #[test]
    fn a_publication_names_each_captured_table_once() {
        use crate::source::postgres::publication::quoted_tables;
        let (mut client, _queries) = listing(&[
            ["t", "public", "t", "r", "p", "on path"],
            ["public.t", "public", "t", "r", "p", "on path"],
            ["s.k", "s", "k", "r", "p", "on path"],
        ]);
        let mut quoted = |tables: &[&str]| {
            let tables: Vec<String> = tables.iter().map(|t| t.to_string()).collect();
            let mut names = TableNames::quiet_of(&mut client, &tables);
            quoted_tables(&mut client, &tables, &mut names)
        };
        let named = quoted(&["t", "public.t", "s.k"]).unwrap();
        assert_eq!(named, [r#""public"."t""#, r#""s"."k""#]);
        assert!(quoted(&["t", "gone"]).is_err());
    }

    /// Only the open says which twin it passed over.
    #[test]
    fn only_the_open_says_the_notes() {
        let (mut client, _queries) = listing(&[]);
        assert!(!TableNames::quiet_of(&mut client, &[]).say_notes);
        assert!(TableNames::saying_notes(&mut client, &[]).say_notes);
    }
}

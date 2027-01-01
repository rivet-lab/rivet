//! What the catalog says of the types and the columns the log prints.

use crate::config::dial::postgres::Pg;
use crate::error::Result;
use crate::source::cdc::DrainMode;
use crate::source::postgres::cdc::cell::array_is_server_text;
use crate::source::postgres::cdc::routing::routes;
use crate::source::postgres::td_line::split_qualified_ident;
use crate::source::postgres::{arrow_convert, td_line};
use postgres::Client;
use postgres::types::Type;
use std::collections::HashMap;

/// The type a column holds now: its label, the label of the type under its domains, whether batch delivers it as a list, whether it delivers it as text, whether it is a list of text elements, and whether it has held that type since before every unread change.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ColumnNow {
    pub(super) label: String,
    pub(super) base: String,
    pub(super) list: bool,
    pub(super) text: bool,
    pub(super) text_elems: bool,
    pub(super) settled: bool,
}

/// What a session decodes a type label by: each domain at its base, each other type someone created, each server-text array at `text`, the labels no catalog type holds, the type each column holds now, the base of each type name proven to mean what it meant at the write, and the slot its refusals name.
#[derive(Default, Clone, Debug)]
pub struct Domains {
    pub(super) base: HashMap<String, String>,
    pub(super) unresolved: std::collections::HashSet<String>,
    pub(super) columns: HashMap<(String, String), HashMap<String, ColumnNow>>,
    pub(super) non_domains: std::collections::HashSet<String>,
    pub(super) proven: HashMap<String, String>,
    pub(in crate::source::postgres) slot: String,
    /// Whether a change says the type each cell was written under: only a run whose columns can change under it needs it.
    pub(super) says_types: bool,
    pub(super) declared_text: crate::source::cdc::DeclaredText,
}

impl Domains {
    pub fn new() -> Self {
        Self::default()
    }

    /// The same knowledge for a run over `slot`: its refusals name the slot, and an unbounded run's changes name their types.
    pub(super) fn on_slot(self, slot: &str, mode: DrainMode) -> Self {
        Self {
            slot: slot.to_string(),
            says_types: !mode.is_bounded(),
            ..self
        }
    }

    pub(super) fn get(&self, label: &str) -> Option<&String> {
        self.base.get(label)
    }

    pub(super) fn insert(&mut self, label: String, base: String) {
        self.base.insert(label, base);
    }

    pub(super) fn is_server_text_array(&self, label: &str) -> bool {
        label.ends_with("[]") && self.get(label).map(String::as_str) == Some("text")
    }

    /// Whether any label met so far is a user's type or one the catalog does not hold.
    pub(super) fn holds_user_types(&self) -> bool {
        !(self.base.is_empty() && self.non_domains.is_empty() && self.unresolved.is_empty())
    }

    /// Whether a label is a type someone created, whose name another type can take.
    pub(super) fn names_user_type(&self, label: &str) -> bool {
        self.base.contains_key(label) || self.non_domains.contains(label)
    }

    pub(super) fn reads_current(&self, label: &str) -> bool {
        self.names_user_type(label) || self.unresolved.contains(label)
    }

    pub(super) fn current(&self, schema: &str, table: &str) -> Option<&HashMap<String, ColumnNow>> {
        self.columns.get(&(schema.to_string(), table.to_string()))
    }
}

impl<const N: usize> From<[(String, String); N]> for Domains {
    fn from(pairs: [(String, String); N]) -> Self {
        Self {
            base: pairs.into(),
            ..Self::default()
        }
    }
}

/// One type the open's catalog read reached from a captured column: its label, the base label when it is a domain, and the element's kind when it is an array.
pub(super) struct ReachedType {
    pub(super) oid: u32,
    pub(super) label: String,
    pub(super) base: Option<String>,
    pub(super) elem_typtype: Option<String>,
}

/// The types a set of captured relations reach, with the types they decode through: a domain's base and an array's element, each read by its oid.
const REACHED_TYPES_SQL: &str = "\
    WITH RECURSIVE \
    w AS (SELECT s, r FROM unnest($1::pg_catalog.text[], $2::pg_catalog.name[]) AS w(s, r)), \
    cap AS ( \
        SELECT c.oid FROM w CROSS JOIN LATERAL ( \
            SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relname = w.r AND (w.s IS NULL OR n.nspname = w.s) AND c.relkind IN ('r','p') OFFSET 0) c \
         WHERE NOT $3::pg_catalog.bool \
        UNION ALL \
        SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE $3::pg_catalog.bool AND c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')), \
    reached(oid) AS ( \
        SELECT a.atttypid FROM cap CROSS JOIN LATERAL ( \
            SELECT a.atttypid FROM pg_attribute a \
             WHERE a.attrelid = cap.oid AND a.attnum > 0 AND NOT a.attisdropped OFFSET 0) a \
        UNION \
        SELECT t.oid FROM pg_type t \
         WHERE pg_catalog.cardinality($5::pg_catalog.text[]) > 0 AND pg_catalog.format_type(t.oid, NULL) = ANY($5::pg_catalog.text[]) \
        UNION \
        SELECT n.oid FROM reached r CROSS JOIN LATERAL ( \
            SELECT CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.typelem END AS oid FROM pg_type t \
             WHERE t.oid = r.oid AND ((t.typtype = 'd' AND t.typbasetype <> 0) OR (t.typcategory = 'A' AND t.typelem <> 0)) OFFSET 0) n) \
    SELECT format_type(a.oid, NULL), \
           CASE WHEN a.typtype = 'd' THEN format_type(a.typbasetype, NULL) END, \
           a.oid, \
           CASE WHEN a.typcategory = 'A' AND a.typelem <> 0 THEN a.elem_typtype END \
      FROM reached r CROSS JOIN LATERAL ( \
            SELECT t.oid, t.typtype, t.typbasetype, t.typcategory, t.typelem, e.typtype::pg_catalog.text AS elem_typtype \
              FROM pg_type t LEFT JOIN pg_type e ON e.oid = t.typelem WHERE t.oid = r.oid OFFSET 0) a \
     WHERE a.oid <> ALL($4::pg_catalog.oid[])";

/// The `(schema, relation)` each configured name means, as `table_matches` reads it: a dotted name by its first dot, a bare name in the schema its search path resolved or in any.
fn captured_relations(
    configured: &[String],
    bare_schema: &HashMap<String, String>,
) -> (Vec<Option<String>>, Vec<String>) {
    configured
        .iter()
        .map(
            |c| match crate::source::cdc::identity::split_configured(c) {
                Some((s, t)) => (Some(s.to_string()), t.to_string()),
                None => (bare_schema.get(c).cloned(), c.clone()),
            },
        )
        .unzip()
}

/// A session names the tables it captures at its open; one with none decodes nothing yet and reads its types at its first captured change.
fn reads_types_at_open(configured: &[String]) -> bool {
    !configured.is_empty() || seeded!("pg-cdc-session-reads-whole-type-catalog", true, false)
}

/// A session with no configured table captures every table, so when it reads it reads every type.
fn reads_whole_catalog(configured: &[String]) -> bool {
    configured.is_empty() || seeded!("pg-cdc-session-reads-whole-type-catalog", true, false)
}

/// The types the captured relations' columns reach that the session has not decided, at the catalog as it is now.
pub(super) fn read_reached_types(
    client: &mut Client,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    decided: &std::collections::HashSet<u32>,
) -> Result<Vec<ReachedType>> {
    let (schemas, relations) = captured_relations(configured, bare_schema);
    let all = reads_whole_catalog(configured);
    run_types_query(client, &schemas, &relations, all, &[], decided)
}

/// The types the catalog holds under these labels, each with the types it decodes through, though no captured column has them now.
pub(super) fn read_named_types(client: &mut Client, labels: &[String]) -> Result<Vec<ReachedType>> {
    run_types_query(
        client,
        &[],
        &[],
        false,
        labels,
        &std::collections::HashSet::new(),
    )
}

/// The labels of a change that the types just read did not decide: a type its column no longer has, or one the catalog does not hold.
pub(super) fn unreached_labels(
    unmet: &[&str],
    known: &std::collections::HashSet<String>,
) -> Vec<String> {
    unmet
        .iter()
        .filter(|l| !known.contains(**l))
        .map(|l| (*l).to_string())
        .collect()
}

/// Whether a change needs the types its table's columns hold now: they are not read yet and a column bears a label read by its column.
pub(super) fn current_columns_wanted(
    domains: &Domains,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
    line: &td_line::Line<'_>,
) -> bool {
    let (schema, table) = split_qualified_ident(line.relations);
    routes(configured, bare_schema, &schema, &table)
        && domains.current(&schema, &table).is_none()
        && line
            .new
            .iter()
            .chain(line.old.iter().flatten())
            .any(|c| domains.reads_current(&c.typ))
}

/// The type each live column holds, and whether neither its row, its table's nor its schema's changed since the slot's catalog horizon, which no unread change precedes.
const COLUMN_TYPES_SQL: &str = "\
    WITH RECURSIVE col AS ( \
        SELECT a.attname::pg_catalog.text AS name, a.atttypid AS top, a.atttypid AS oid, \
               pg_catalog.age(a.xmin) > pg_catalog.age(s.catalog_xmin) \
               AND pg_catalog.age(c.xmin) > pg_catalog.age(s.catalog_xmin) \
               AND pg_catalog.age(n.xmin) > pg_catalog.age(s.catalog_xmin) AS settled \
          FROM pg_namespace n \
          JOIN pg_class c ON c.relnamespace = n.oid \
          JOIN pg_attribute a ON a.attrelid = c.oid \
          LEFT JOIN pg_catalog.pg_replication_slots s ON s.slot_name = $3::pg_catalog.text::pg_catalog.name \
         WHERE n.nspname = $1::pg_catalog.text AND c.relname = $2::pg_catalog.text::pg_catalog.name \
           AND c.relkind IN ('r','p') AND a.attnum > 0 AND NOT a.attisdropped \
        UNION ALL \
        SELECT col.name, col.top, t.typbasetype, col.settled \
          FROM col JOIN pg_type t ON t.oid = col.oid AND t.typtype = 'd') \
    SELECT col.name, pg_catalog.format_type(col.top, NULL), b.oid, \
           CASE WHEN b.typcategory = 'A' AND b.typelem <> 0 THEN e.typtype::pg_catalog.text END, \
           pg_catalog.format_type(b.oid, NULL), col.settled \
      FROM col JOIN pg_type b ON b.oid = col.oid AND b.typtype <> 'd' \
      LEFT JOIN pg_type e ON e.oid = b.typelem";

/// The base type of each named type, and whether neither its row nor its schema's changed since the slot's catalog horizon, which no unread change precedes.
const UNTOUCHED_TYPES_SQL: &str = "\
    WITH RECURSIVE d AS ( \
        SELECT t.oid AS top, t.oid, t.typtype, t.typbasetype, \
               pg_catalog.age(t.xmin) > pg_catalog.age(s.catalog_xmin) \
               AND pg_catalog.age(n.xmin) > pg_catalog.age(s.catalog_xmin) AS untouched \
          FROM pg_catalog.pg_type t \
          JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
          JOIN pg_catalog.pg_replication_slots s ON s.slot_name = $1::pg_catalog.text::pg_catalog.name \
         WHERE pg_catalog.format_type(t.oid, NULL) = ANY($2::pg_catalog.text[]) \
        UNION ALL \
        SELECT d.top, b.oid, b.typtype, b.typbasetype, d.untouched \
          FROM d JOIN pg_catalog.pg_type b ON b.oid = d.typbasetype AND d.typtype = 'd') \
    SELECT pg_catalog.format_type(oid, NULL), untouched FROM d WHERE typtype <> 'd'";

/// The one base type the named domains read by when the catalog holds every one of them untouched since the unread changes began; `None` leaves the name in doubt.
pub(super) fn read_untouched_base(
    client: &mut Client,
    slot: &str,
    names: &[String],
) -> Result<Option<String>> {
    let rows = crate::connect::postgres::read_pinned_qualified(client, |c| {
        c.query(UNTOUCHED_TYPES_SQL, &[&slot, &names])
    })
    .pg()?;
    let found: Vec<(String, Option<bool>)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    Ok(untouched_base(names.len(), &found))
}

/// The base every one of `asked` names shares, when each was found and untouched.
pub(super) fn untouched_base(asked: usize, found: &[(String, Option<bool>)]) -> Option<String> {
    let (first, _) = found.first()?;
    (found.len() == asked
        && found
            .iter()
            .all(|(base, untouched)| base == first && *untouched == Some(true)))
    .then(|| first.clone())
}

/// What a column of this label, wire type and element kind (set for an array) is delivered as: a list, the server's text, or neither.
pub(super) fn column_now(label: String, oid: u32, elem_typtype: Option<&str>) -> ColumnNow {
    let list = elem_typtype.is_some_and(|e| !array_is_server_text(oid, e));
    let text = match elem_typtype {
        None => postgres::types::Type::from_oid(oid)
            .is_none_or(|t| arrow_convert::pg_text_delivered(&t)),
        Some(e) => {
            array_is_server_text(oid, e)
                && !seeded!(
                    "pg-cdc-unresolved-label-refused-under-a-text-array-column",
                    true,
                    false
                )
        }
    };
    let text_elems = list
        && match postgres::types::Type::from_oid(oid)
            .as_ref()
            .map(|t| t.kind())
        {
            Some(postgres::types::Kind::Array(e)) => arrow_convert::pg_text_delivered(e),
            Some(_) => false,
            None => elem_typtype == Some("e"),
        };
    ColumnNow {
        base: label.clone(),
        label,
        list,
        text,
        text_elems,
        settled: false,
    }
}

/// The type each live column of a relation holds now, by column name, settled or not for the unread changes of `slot`.
pub(super) fn read_column_types(
    client: &mut Client,
    slot: &str,
    schema: &str,
    table: &str,
) -> Result<HashMap<String, ColumnNow>> {
    let rows = client
        .query(COLUMN_TYPES_SQL, &[&schema, &table, &slot])
        .pg()?;
    Ok(rows
        .iter()
        .map(|r| {
            let elem: Option<String> = r.get(3);
            let now = ColumnNow {
                base: r.get(4),
                settled: r.get::<_, Option<bool>>(5) == Some(true),
                ..column_now(r.get(1), r.get(2), elem.as_deref())
            };
            (r.get(0), now)
        })
        .collect())
}

/// One run of the types statement over captured relations and type labels.
fn run_types_query(
    client: &mut Client,
    schemas: &[Option<String>],
    relations: &[String],
    all: bool,
    labels: &[String],
    decided: &std::collections::HashSet<u32>,
) -> Result<Vec<ReachedType>> {
    let decided: Vec<u32> = seeded!(
        "pg-cdc-array-map-decided-at-read-time",
        Vec::new(),
        decided.iter().copied().collect()
    );
    let sql = seeded!(
        "pg-cdc-open-casts-unqualified",
        std::borrow::Cow::Owned(REACHED_TYPES_SQL.replace("::pg_catalog.", "::")),
        std::borrow::Cow::Borrowed(REACHED_TYPES_SQL)
    );
    let rows = client
        .query_typed(
            &sql,
            &[
                (&schemas, Type::TEXT_ARRAY),
                (&relations, Type::NAME_ARRAY),
                (&all, Type::BOOL),
                (&decided, Type::OID_ARRAY),
                (&labels, Type::TEXT_ARRAY),
            ],
        )
        .pg()?;
    Ok(rows
        .iter()
        .map(|r| ReachedType {
            label: r.get(0),
            base: r.get(1),
            oid: r.get(2),
            elem_typtype: r.get(3),
        })
        .collect())
}

/// Map each reached domain to its base label and each array label batch delivers as the server's text to `text`, and record every label and oid decided.
pub(super) fn absorb_types(
    domains: &mut Domains,
    known: &mut std::collections::HashSet<String>,
    decided: &mut std::collections::HashSet<u32>,
    reached: Vec<ReachedType>,
) {
    for t in reached {
        match t.base {
            Some(base) => domains.insert(t.label.clone(), base),
            None if t.oid >= FIRST_USER_OID => {
                domains.non_domains.insert(t.label.clone());
            }
            None => {}
        }
        if let Some(elem) = &t.elem_typtype
            && array_is_server_text(t.oid, elem)
        {
            domains.insert(t.label.clone(), "text".to_string());
        }
        decided.insert(t.oid);
        known.insert(t.label);
    }
}

/// Absorb a re-read, mark the labels asked by name that no type bears, and hold the labels that triggered it, so a label the catalog does not hold is asked once per session.
pub(super) fn settle_types(
    domains: &mut Domains,
    known: &mut std::collections::HashSet<String>,
    decided: &mut std::collections::HashSet<u32>,
    reached: Vec<ReachedType>,
    unmet: &[&str],
    asked: &[String],
) {
    let (seen, fresh): (Vec<_>, Vec<_>) =
        reached.into_iter().partition(|t| decided.contains(&t.oid));
    absorb_types(domains, known, decided, fresh);
    for t in seen {
        if let Some(base) = t.base {
            domains.insert(t.label.clone(), base);
        }
        known.insert(t.label);
    }
    domains
        .unresolved
        .extend(asked.iter().filter(|l| !known.contains(*l)).cloned());
    if !seeded!("pg-cdc-unheld-array-label-asked-per-row", true, false) {
        known.extend(unmet.iter().map(|l| (*l).to_string()));
    }
}

/// The session open's one catalog read: the domains and arrays the captured tables' columns use, with every label and oid it decided.
pub(super) fn load_domains(
    client: &mut Client,
    configured: &[String],
    bare_schema: &HashMap<String, String>,
) -> Result<TypeKnowledge> {
    let mut knowledge = TypeKnowledge::default();
    if reads_types_at_open(configured) {
        let reached = read_reached_types(client, configured, bare_schema, &knowledge.decided)?;
        absorb_types(
            &mut knowledge.domains,
            &mut knowledge.known,
            &mut knowledge.decided,
            reached,
        );
    }
    Ok(knowledge)
}

/// What the session knows of the types its captured columns use: the decode map, the labels it has met and the type oids it has decided.
#[derive(Default)]
pub(super) struct TypeKnowledge {
    /// The domains and server-text arrays the captured columns use, so a domain-typed cell decodes as its base type.
    pub(super) domains: Domains,
    /// The type labels the captured columns have shown, so a label met for the first time is asked of the catalog once.
    pub(super) known: std::collections::HashSet<String>,
    /// The type oids the session has decided, so a later read adds only types it has not.
    pub(super) decided: std::collections::HashSet<u32>,
}

/// The first oid PostgreSQL gives to an object someone created.
pub(super) const FIRST_USER_OID: u32 = 16384;

#[cfg(test)]
mod tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::postgres::cdc::cell::{held_defaults, map_pg_value};
    use crate::source::postgres::cdc::test_support::{CONN, absorbed, reached, tokenized};
    use crate::source::postgres::cdc::types::{
        Domains, FIRST_USER_OID, TypeKnowledge, captured_relations, column_now,
        current_columns_wanted, read_named_types, reads_types_at_open, reads_whole_catalog,
        settle_types, unreached_labels,
    };
    use postgres::{Client, NoTls};
    use std::collections::HashMap;

    /// A stored value is read as the stream reads a cell of the type, a bit string and an array the server prints whole included; a column without one keeps none.
    #[test]
    fn a_stored_value_is_read_as_the_stream_reads_a_cell() {
        use crate::source::cdc::value::RivetValue;
        let bytes = |t: &str| Some(RivetValue::Bytes(t.as_bytes().to_vec()));
        let json = r#"[["n","7",23,"integer",null],["b","101",1560,"bit",null],["w","it''s",25,"text",null],
            ["l","{1,NULL}",1007,"integer[]","b"],["r",null,701,"double precision",null]]"#;
        let read = held_defaults(json).unwrap();
        let want = [
            ("n", Some(RivetValue::Int(7))),
            ("b", bytes("101")),
            ("w", bytes("it''s")),
            (
                "l",
                Some(RivetValue::Array(vec![
                    RivetValue::Int(1),
                    RivetValue::Null,
                ])),
            ),
            ("r", None),
        ];
        let got: Vec<_> = read.into_iter().map(|f| (f.column, f.value)).collect();
        assert_eq!(got, want.map(|(c, v)| (c.to_string(), v)));
        assert!(held_defaults("{}").is_err());
    }

    /// A type someone created is kept as a name another type can take; a built-in one is not.
    #[test]
    fn only_a_created_type_is_a_name_another_type_can_take() {
        let k = absorbed(vec![
            reached(FIRST_USER_OID, "mood", None, None),
            reached(FIRST_USER_OID - 1, "built_in", None, None),
        ]);
        assert!(k.domains.names_user_type("mood"));
        assert!(!k.domains.names_user_type("built_in"));
    }

    /// Every label and oid a read returns is decided, mapped or not, so a later read excludes them and a label met again is not asked again.
    #[test]
    fn absorbing_reached_types_decides_every_label_and_oid() {
        let k = absorbed(vec![
            reached(900_010, "money_d", Some("numeric"), None),
            reached(1007, "integer[]", None, Some("b")),
            reached(23, "integer", None, None),
        ]);
        let labels: std::collections::HashSet<String> = ["money_d", "integer[]", "integer"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(k.known, labels);
        let oids: std::collections::HashSet<u32> = [900_010, 1007, 23].into();
        assert_eq!(k.decided, oids);
    }

    /// A session reads its types at the open only when it names the tables it captures.
    #[test]
    fn only_a_session_naming_its_tables_reads_its_types_at_open() {
        for (configured, want) in [(vec![], false), (vec!["public.t".to_string()], true)] {
            assert_eq!(reads_types_at_open(&configured), want, "{configured:?}");
        }
    }

    /// Only a session with no configured table reads the whole type catalog.
    #[test]
    fn only_a_session_with_no_configured_table_reads_the_whole_type_catalog() {
        assert!(reads_whole_catalog(&[]));
        assert!(!reads_whole_catalog(&["public.t".to_string()]));
    }

    /// A table's column types are read once, when a column bears a domain, server-text array or unresolved label.
    #[test]
    fn column_types_are_read_for_a_label_read_by_its_column() {
        let mut domains = Domains::from([
            ("inet[]".to_string(), "text".to_string()),
            ("d_bin".to_string(), "bytea".to_string()),
        ]);
        domains.unresolved.insert("ghost".to_string());
        let wanted = |d: &Domains, tables: &[&str], line: &str| {
            let tables: Vec<String> = tables.iter().map(|t| (*t).to_string()).collect();
            current_columns_wanted(d, &tables, &HashMap::new(), &tokenized(line))
        };
        let ips = "table public.t: INSERT: id[integer]:1 b[inet[]]:'{1.1.1.1}'";
        let ghost = "table public.t: INSERT: id[integer]:1 b[ghost]:'x'";
        let domain = "table public.t: INSERT: id[integer]:1 b[d_bin]:'\\x01'";
        let plain = "table public.t: INSERT: id[integer]:1 b[bytea]:'\\x01'";
        assert!(wanted(&domains, &[], ips));
        assert!(wanted(&domains, &["public.t"], ghost));
        assert!(wanted(&domains, &["public.t"], domain));
        assert!(!wanted(&domains, &["public.t"], plain));
        assert!(!wanted(&domains, &["public.other"], ips));
        let mut read = domains.clone();
        read.columns
            .insert(("public".to_string(), "t".to_string()), HashMap::new());
        assert!(!wanted(&read, &[], ips), "read once, not per row");
    }

    /// A column is a list when batch delivers its array type as a list, and text when batch delivers the column or its array as the server's text.
    #[test]
    fn a_column_type_is_a_list_or_text_by_what_batch_delivers() {
        let now = |oid: u32, elem: Option<&str>| column_now("x".to_string(), oid, elem);
        let (int4_arr, int4) = (1007, 23);
        for (oid, elem, list, text) in [
            (int4_arr, Some("b"), true, false),
            (1041, Some("b"), false, true),
            (1015, Some("b"), true, false),
            (90_000, Some("e"), true, false),
            (90_001, Some("d"), false, true),
            (int4, None, false, false),
            (25, None, false, true),
            (17, None, false, false),
            (90_002, None, false, true),
        ] {
            let c = now(oid, elem);
            assert_eq!((c.list, c.text), (list, text), "{oid} {elem:?}");
        }
    }

    /// A label still unmet after the types a table reaches is asked of the catalog by name; a label already decided is not.
    #[test]
    fn a_label_is_read_by_name_only_while_the_reached_types_left_it_unmet() {
        let known: std::collections::HashSet<String> = ["integer[]", "bytea"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(
            unreached_labels(&["d_bin", "integer[]", "gone"], &known),
            ["d_bin", "gone"]
        );
        assert!(unreached_labels(&["bytea", "integer[]"], &known).is_empty());
        assert!(unreached_labels(&[], &known).is_empty());
    }

    /// A re-read holds the labels that triggered it even when the catalog returned nothing for them.
    #[test]
    fn a_re_read_holds_the_labels_that_triggered_it() {
        let mut k = TypeKnowledge::default();
        settle_types(
            &mut k.domains,
            &mut k.known,
            &mut k.decided,
            vec![reached(1007, "integer[]", None, Some("b"))],
            &["ghost[]", "integer[]"],
            &["ghost[]".to_string(), "integer[]".to_string()],
        );
        let ghost: std::collections::HashSet<String> = ["ghost[]".to_string()].into();
        assert_eq!(k.domains.unresolved, ghost, "only the label no type bears");
        let labels: std::collections::HashSet<String> = ["ghost[]", "integer[]"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(k.known, labels);
        let oids: std::collections::HashSet<u32> = [1007].into();
        assert_eq!(k.decided, oids);
    }

    /// A configured name is read as `table_matches` reads it: a dotted name by its first dot, a bare name in the schema its search path resolved or in any, case kept.
    #[test]
    fn captured_relations_read_a_name_as_table_matches_does() {
        let bare: HashMap<String, String> = [("orders".to_string(), "sales".to_string())].into();
        let configured = [
            "public.Cap2".to_string(),
            "orders".to_string(),
            "Loose".to_string(),
            "s.a.b".to_string(),
        ];
        let (schemas, relations) = captured_relations(&configured, &bare);
        assert_eq!(
            schemas,
            [
                Some("public".to_string()),
                Some("sales".to_string()),
                None,
                Some("s".to_string())
            ]
        );
        assert_eq!(relations, ["Cap2", "orders", "Loose", "a.b"]);
    }

    /// Date, time, timestamp, uuid and bytea arrays parse to the typed elements their list column holds.
    #[test]
    fn temporal_uuid_and_bytea_arrays_parse_to_typed_elements() {
        let day = chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
        assert_eq!(
            map_pg_value("date[]", "{2024-01-01,NULL}", false),
            Some(RivetValue::Array(vec![
                RivetValue::DateTime(day.and_hms_opt(0, 0, 0).unwrap()),
                RivetValue::Null,
            ]))
        );
        assert_eq!(
            map_pg_value(
                "timestamp without time zone[]",
                "{\"2024-01-01 12:00:00.5\"}",
                false
            ),
            Some(RivetValue::Array(vec![RivetValue::DateTime(
                day.and_hms_micro_opt(12, 0, 0, 500_000).unwrap()
            )]))
        );
        assert_eq!(
            map_pg_value(
                "timestamp with time zone[]",
                "{\"2024-01-01 12:00:00+02\"}",
                false
            ),
            Some(RivetValue::Array(vec![RivetValue::DateTime(
                day.and_hms_opt(10, 0, 0).unwrap()
            )]))
        );
        assert_eq!(
            map_pg_value("time without time zone[]", "{01:02:03.25}", false),
            Some(RivetValue::Array(vec![RivetValue::TimeMicros(
                3_723_250_000
            )]))
        );
        assert_eq!(
            map_pg_value(
                "uuid[]",
                "{550e8400-e29b-41d4-a716-446655440000,NULL}",
                false
            ),
            Some(RivetValue::Array(vec![
                RivetValue::Bytes(vec![
                    0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55,
                    0x44, 0x00, 0x00
                ]),
                RivetValue::Null,
            ]))
        );
        assert_eq!(
            map_pg_value("bytea[]", "{\"\\\\x00ff\",\"\\\\x\"}", false),
            Some(RivetValue::Array(vec![
                RivetValue::Bytes(vec![0x00, 0xff]),
                RivetValue::Bytes(Vec::new()),
            ]))
        );
    }

    /// A column holds a list of text elements when it is a builtin array whose element batch delivers as text, or an array of an enum.
    #[test]
    fn column_now_marks_a_list_of_text_elements() {
        for (label, oid, elem, want) in [
            ("text[]", 1009, Some("b"), true),
            ("character varying[]", 1015, Some("b"), true),
            ("integer[]", 1007, Some("b"), false),
            ("bytea[]", 1001, Some("b"), false),
            ("mood2[]", 99_999_999, Some("e"), true),
            ("d_t[]", 99_999_999, Some("d"), false),
            ("text", 25, None, false),
        ] {
            assert_eq!(
                column_now(label.to_string(), oid, elem).text_elems,
                want,
                "{label}"
            );
        }
    }

    /// Live: a label read by name resolves to the type that bears it with the types it decodes through, decided or not, and to nothing for a missing type.
    #[test]
    #[ignore = "live: requires docker compose postgres (wal_level=logical)"]
    fn live_a_label_is_resolved_by_name_to_the_type_that_bears_it() {
        let mut admin = Client::connect(CONN, NoTls).unwrap();
        let db = crate::object_name::unique_name("rivet_pgd_named");
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let conn = format!("{}/{db}", CONN.rsplit_once('/').unwrap().0);
        let mut c = Client::connect(&conn, NoTls).unwrap();
        c.batch_execute("CREATE DOMAIN d_bin AS bytea; CREATE DOMAIN d_chain AS d_bin")
            .unwrap();
        let labels = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let got =
            read_named_types(&mut c, &labels(&["d_chain", "inet[]", "gone", "integer"])).unwrap();
        let mut seen: Vec<(String, Option<String>)> =
            got.into_iter().map(|t| (t.label, t.base)).collect();
        seen.sort();
        assert_eq!(
            seen,
            [
                ("bytea".to_string(), None),
                ("d_bin".to_string(), Some("bytea".to_string())),
                ("d_chain".to_string(), Some("d_bin".to_string())),
                ("inet".to_string(), None),
                ("inet[]".to_string(), None),
                ("integer".to_string(), None),
            ]
        );
        drop(c);
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
    }
}

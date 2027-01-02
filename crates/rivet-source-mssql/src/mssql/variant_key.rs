//! The type of each `sql_variant` key: the server tells int `1`, float `1` and text `1` apart and their text does not, so the rows of a keyed stream carry the type of each such key in a column of its own.

use std::collections::{BTreeMap, BTreeSet};

use tiberius::Row;

use crate::config::load::KeyedTable;
use crate::error::Result;
use crate::mssql::instance_catalog::{instance_objects, literal};
use crate::source::cdc::Position;
use crate::source::cdc::checkpoint_identity::RECOVER;
use crate::sql::Statement;
use crate::sql::dialect::SqlEngine;
use crate::sql::quote_ident;
use crate::types::{KEY_OF_MANY_TYPES, TypeMapping, key_type_native};

/// The checkpoint field that names, for each key column whose rows carry its type, the column that carries it.
const TYPED: &str = "variant_key_types";

/// The checkpoint field that holds the types a stream delivered of each key column whose rows carry none.
const SEEN: &str = "variant_key_seen";

/// `system_type_id` of `sql_variant`.
pub(super) const SQL_VARIANT: i32 = 98;

/// What the name of a column of a poll that carries the type of an untyped key starts with; the server's own columns start so too, and no row delivers them.
const WATCHED: &str = "__$rivet_key_type_";

/// The longest key name whose type column is named after the whole of it: a name holds 128 characters.
const NAMED_WHOLE: usize = 110;

/// What [`type_of`] starts with.
const TYPE_OF: &str = "CASE WHEN SQL_VARIANT_PROPERTY(";

/// The T-SQL type of the `sql_variant` `value`: one name for the types the server compares by value, and a text's with its collation.
fn type_of(value: &str) -> String {
    let base = format!("CONVERT(nvarchar(128), SQL_VARIANT_PROPERTY({value}, 'BaseType'))");
    format!(
        "{TYPE_OF}{value}, 'Collation') IS NOT NULL \
         THEN CONCAT(N'string ', CONVERT(nvarchar(128), SQL_VARIANT_PROPERTY({value}, 'Collation'))) \
         WHEN {base} IN (N'bit', N'tinyint', N'smallint', N'int', N'bigint', N'decimal', N'numeric', \
         N'smallmoney', N'money') THEN N'number' \
         WHEN {base} IN (N'binary', N'varbinary') THEN N'binary' \
         ELSE COALESCE({base}, N'null') END"
    )
}

/// `column` quoted.
fn quoted(column: &str) -> String {
    quote_ident(SqlEngine::Mssql, column)
}

/// The bracketed name `text` starts with, and what follows it.
fn bracketed(text: &str) -> Option<(String, &str)> {
    let mut name = String::new();
    let mut rest = text.strip_prefix('[')?;
    loop {
        let (part, after) = rest.split_once(']')?;
        name.push_str(part);
        match after.strip_prefix(']') {
            Some(more) => {
                name.push(']');
                rest = more;
            }
            None => return Some((name, after)),
        }
    }
}

/// Name among `mappings`, the columns of `query`, each column [`VariantKeys::typed_read`] added by the key whose type it carries.
pub(super) fn label_type_columns(query: &str, mappings: &mut [TypeMapping]) {
    let added = query.split(TYPE_OF).skip(1).filter_map(|piece| {
        let (key, _) = bracketed(piece)?;
        let whole = format!("{TYPE_OF}{piece}");
        let named = whole
            .strip_prefix(&type_of(&quoted(&key)))?
            .strip_prefix(" AS ")?;
        Some((bracketed(named)?.0, key))
    });
    for (column, key) in added {
        for mapping in mappings.iter_mut().filter(|m| m.column_name == column) {
            mapping.source_native_type = key_type_native(&key);
        }
    }
}

/// The captured columns of an instance, and the key of its table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Layout {
    /// Every captured column in its order.
    pub(super) columns: Vec<String>,
    /// Those that are `sql_variant`.
    variants: Vec<String>,
    /// The columns of the table's primary key.
    primary_key: Vec<String>,
}

/// The two reads behind [`Layout::of`].
pub(super) fn layout_sql(capture_instance: &str) -> String {
    format!(
        "{} SELECT name, CAST(system_type_id AS int) FROM sys.columns \
             WHERE object_id = @changes AND LEFT(name, 3) <> N'__$' ORDER BY column_id; \
         SELECT COL_NAME(ic.object_id, ic.column_id), 0 FROM sys.index_columns ic \
           JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id \
          WHERE i.object_id = @source AND i.is_primary_key = 1;",
        instance_objects(&literal(capture_instance)),
    )
}

impl Layout {
    /// The layout the answers of [`layout_sql`] tell.
    pub(super) fn of(sets: &[Vec<Row>]) -> Self {
        let named = |set: &Vec<Row>| -> Vec<(String, i32)> {
            set.iter()
                .filter_map(|r| {
                    let name = r.try_get::<&str, _>(0).ok()??.to_string();
                    Some((name, r.try_get::<i32, _>(1).ok()??))
                })
                .collect()
        };
        let mut sets = sets.iter().map(named);
        Self::from_names(
            sets.next().unwrap_or_default(),
            sets.next().unwrap_or_default(),
        )
    }

    /// The layout of `columns` (name, system type) and the columns of a `primary_key`.
    fn from_names(columns: Vec<(String, i32)>, primary_key: Vec<(String, i32)>) -> Self {
        let variants = columns.iter().filter(|(_, t)| *t == SQL_VARIANT);
        Self {
            variants: variants.map(|(name, _)| name.clone()).collect(),
            columns: columns.into_iter().map(|(name, _)| name).collect(),
            primary_key: primary_key.into_iter().map(|(name, _)| name).collect(),
        }
    }

    /// The `sql_variant` columns of the key a load merges this table by: the one it `keyed`, else the table's own.
    pub(super) fn variant_keys(&self, keyed: Option<&KeyedTable>) -> Vec<String> {
        let key = keyed.and_then(|k| k.written.as_ref());
        let key = key.unwrap_or(&self.primary_key);
        let of_key = |name: &&String| key.iter().any(|k| k.to_lowercase() == name.to_lowercase());
        self.variants.iter().filter(of_key).cloned().collect()
    }

    /// The `sql_variant` columns of the key this table is `keyed` by, each with a free name for the column of its type.
    fn typed(&self, keyed: &KeyedTable) -> BTreeMap<String, String> {
        let mut taken: BTreeSet<String> = self.columns.iter().map(|c| c.to_lowercase()).collect();
        let keys = seeded!(
            "mssql-variant-keys-read-alike",
            Vec::new(),
            self.variant_keys(Some(keyed))
        );
        keys.into_iter()
            .map(|key| {
                let stem: String = key.chars().take(NAMED_WHOLE).collect();
                let mut name = format!("{stem}_type");
                while !taken.insert(name.to_lowercase()) {
                    name.push('_');
                }
                (key, name)
            })
            .collect()
    }
}

/// What a checkpoint records of the `sql_variant` key columns of its stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct VariantKeys {
    /// The column that carries the type of each key, for a stream whose rows do.
    typed: BTreeMap<String, String>,
    /// The types delivered of each key, for a stream whose rows carry none.
    seen: BTreeMap<String, BTreeSet<String>>,
}

/// The field `name` of `checkpoint`, each value as `read` takes it; an absent or unreadable one is left out.
fn recorded<T>(
    checkpoint: &serde_json::Value,
    name: &str,
    read: impl Fn(&serde_json::Value) -> Option<T>,
) -> BTreeMap<String, T> {
    let field = checkpoint.get(name).and_then(serde_json::Value::as_object);
    field
        .into_iter()
        .flatten()
        .filter_map(|(key, value)| Some((key.clone(), read(value)?)))
        .collect()
}

impl VariantKeys {
    /// The record the `position` of a checkpoint holds; none in one of an older rivet.
    pub(crate) fn of(position: Option<&Position>) -> Self {
        position.map_or_else(Self::default, |p| Self {
            typed: recorded(p.json(), TYPED, |v| v.as_str().map(str::to_string)),
            seen: recorded(p.json(), SEEN, |v| {
                let types = v.as_array()?.iter().filter_map(serde_json::Value::as_str);
                Some(types.map(str::to_string).collect())
            }),
        })
    }

    /// The record of a stream whose every row is delivered from now on, of a table `keyed` by a load.
    pub(super) fn anew(layout: &Layout, keyed: &KeyedTable) -> Self {
        Self {
            typed: layout.typed(keyed),
            seen: BTreeMap::new(),
        }
    }

    /// `position` with this record in it; without one it stays as it is.
    pub(super) fn stamped(&self, position: &Position) -> Position {
        let mut json = without_record(position.json());
        if let Some(fields) = json.as_object_mut() {
            if !self.typed.is_empty() {
                fields.insert(TYPED.to_string(), serde_json::json!(self.typed));
            }
            if !self.seen.is_empty() {
                fields.insert(SEEN.to_string(), serde_json::json!(self.seen));
            }
        }
        Position::new(json)
    }

    /// Whether the rows carry the type of the keys.
    pub(crate) fn is_typed(&self) -> bool {
        !self.typed.is_empty()
    }

    /// What reads a table as `select` does and with the type of each of its keys; `None` for a stream whose rows carry none.
    pub(crate) fn typed_read(&self, select: &str) -> Option<Statement> {
        let (columns, from) = select.rsplit_once(" FROM ").filter(|_| self.is_typed())?;
        let types = self.selected(quoted);
        Some(Statement::spelled_by_owner(format!(
            "{columns}{types} FROM {from}"
        )))
    }

    /// What a select list takes to carry the type of each key, whose value `value_of` spells.
    fn selected(&self, value_of: impl Fn(&str) -> String) -> String {
        let typed = self.typed.iter();
        typed
            .map(|(key, name)| format!(", {} AS {}", type_of(&value_of(key)), quoted(name)))
            .collect()
    }

    /// Name each key among `columns` that was delivered in several types and carries none.
    pub(crate) fn label_untold(&self, columns: &mut [TypeMapping]) {
        for column in columns {
            let seen = self.seen.get(&column.column_name);
            if seen.is_some_and(|types| types.len() > 1) {
                column.source_native_type = KEY_OF_MANY_TYPES.to_string();
            }
        }
    }
}

/// `checkpoint` without what it records of the keys.
pub(crate) fn without_record(checkpoint: &serde_json::Value) -> serde_json::Value {
    let mut bare = checkpoint.clone();
    if let Some(fields) = bare.as_object_mut() {
        fields.remove(TYPED);
        fields.remove(SEEN);
    }
    bare
}

/// The `sql_variant` keys of an open stream: what its checkpoint records, and the load that merges its rows by them.
#[derive(Debug, Default)]
pub(super) struct StreamKeys {
    pub(super) recorded: VariantKeys,
    /// The load that merges the captured table by key columns.
    keyed: Option<KeyedTable>,
    /// The captured columns, read for a stream whose rows carry the type of their keys.
    pub(super) layout: Layout,
    /// The keys whose types are followed, since their rows carry none; `None` before the stream looked for them.
    followed: Option<Vec<String>>,
}

impl StreamKeys {
    /// The keys of a stream of the table `keyed` by a load, whose checkpoint holds `recorded` and whose captured columns are `layout`.
    pub(super) fn new(recorded: VariantKeys, keyed: Option<KeyedTable>, layout: Layout) -> Self {
        Self {
            recorded,
            keyed,
            layout,
            followed: None,
        }
    }

    /// Whether the stream has yet to look for keys whose rows carry no type.
    pub(super) fn to_look_for(&self) -> bool {
        self.followed.is_none() && !self.recorded.is_typed()
    }

    /// Follow the `sql_variant` keys of `layout` from now on; those whose types the checkpoint does not record yet.
    pub(super) fn follow(&mut self, layout: &Layout) -> Vec<String> {
        let keys = layout.variant_keys(self.keyed.as_ref());
        self.recorded.seen.retain(|key, _| keys.contains(key));
        let unread = |key: &&String| !self.recorded.seen.contains_key(*key);
        let unread = keys.iter().filter(unread).cloned().collect();
        self.followed = Some(keys);
        unread
    }

    /// The select list `columns` of a poll with the type of each key, whose value in the change table `value_of` spells.
    pub(super) fn with_types(&self, columns: &str, value_of: impl Fn(&str) -> String) -> String {
        let followed = self.followed.iter().flatten().enumerate();
        let followed: String = followed
            .map(|(i, key)| format!(", {} AS {}", type_of(&value_of(key)), quoted(&watched(i))))
            .collect();
        let typed = self.recorded.selected(&value_of);
        format!("{columns}{typed}{followed}")
    }

    /// Add the types `told` of the followed keys; a second one of a key a load merges by is refused.
    pub(super) fn admit(&mut self, told: &KeyTypesSeen, table: &str) -> Result<()> {
        for (i, key) in self.followed.iter().flatten().enumerate() {
            if let Some(types) = told.0.get(&watched(i)) {
                let seen = self.recorded.seen.entry(key.clone()).or_default();
                seen.extend(types.iter().cloned());
            }
            let seen = self.recorded.seen.get(key).filter(|t| t.len() > 1);
            if let Some(types) = seen
                && self.keyed.is_some()
                && seeded!("mssql-variant-key-types-unguarded", false, true)
            {
                return Err(mixed_refusal(table, key, types));
            }
        }
        Ok(())
    }
}

/// The name a poll gives the type of the followed key at place `i`.
fn watched(i: usize) -> String {
    format!("{WATCHED}{i}")
}

/// The types some rows carry of each followed key, by the name their read gives it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct KeyTypesSeen(BTreeMap<String, BTreeSet<String>>);

impl KeyTypesSeen {
    /// Take the types `row` carries.
    pub(super) fn take(&mut self, row: &Row) {
        for (i, column) in row.columns().iter().enumerate() {
            if !column.name().starts_with(WATCHED) {
                continue;
            }
            if let Ok(Some(told)) = row.try_get::<&str, _>(i) {
                self.add(column.name(), told);
            }
        }
    }

    /// Add `told`, the type a row carries under `name`.
    fn add(&mut self, name: &str, told: &str) {
        if self.0.get(name).is_some_and(|types| types.contains(told)) {
            return;
        }
        let types = self.0.entry(name.to_string()).or_default();
        types.insert(told.to_string());
    }
}

/// The reads of the types the table `schema.table` holds now of each of the followed `keys` that is `unread`, one read a key.
pub(super) fn held_types_sql(
    (schema, table): (&str, &str),
    followed: &StreamKeys,
    unread: &[String],
) -> String {
    let keys = followed.followed.iter().flatten().enumerate();
    keys.filter(|(_, key)| unread.contains(key))
        .map(|(i, key)| {
            format!(
                "SELECT DISTINCT {} AS {} FROM {}.{};",
                type_of(&quoted(key)),
                quoted(&watched(i)),
                quoted(schema),
                quoted(table)
            )
        })
        .collect()
}

/// The refusal of a second type of `key` in a stream whose rows carry none.
fn mixed_refusal(table: &str, key: &str, types: &BTreeSet<String>) -> anyhow::Error {
    let types: Vec<&str> = types.iter().map(String::as_str).collect();
    crate::error::coded(
        crate::error::codes::SOURCE_ID_TYPES_MIXED,
        format!(
            "sqlserver table `{table}` holds `{key}` values of more than one type ({}), and this \
             stream delivers only the text of the `sql_variant` column `{key}` its `load:` block \
             keys the table on, in which values of different types read alike (int 1 and \
             varchar '1' both become \"1\"): the load would merge distinct rows and a delete of \
             one would remove the other. This run wrote no change of a second type. A baseline \
             taken now delivers the type of each `{key}` in a column of its own and the load \
             keys on both: drop the tables `{table}` and `{table}__changes` in the warehouse, \
             then re-baseline. {RECOVER} Or load the table with `mode: full` under a \
             `destination.prefix` of its own.",
            types.join(", "),
        ),
    )
}

#[cfg(test)]
mod tests {
    use crate::config::load::KeyedTable;
    use crate::mssql::variant_key::{
        KeyTypesSeen, Layout, SQL_VARIANT, StreamKeys, VariantKeys, bracketed, held_types_sql,
        label_type_columns, type_of, without_record,
    };
    use crate::source::cdc::Position;
    use crate::types::{RivetType, SourceColumn, TypeMapping};
    use serde_json::json;

    /// The layout of `columns`, those named with `*` of `sql_variant`, and the primary key `key`.
    fn layout(columns: &[&str], key: &[&str]) -> Layout {
        let columns = columns.iter().map(|c| match c.strip_suffix('*') {
            Some(variant) => (variant.to_string(), SQL_VARIANT),
            None => (c.to_string(), 56),
        });
        let key = key.iter().map(|k| (k.to_string(), 0));
        Layout::from_names(columns.collect(), key.collect())
    }

    /// The table `t` keyed by a load that writes `columns`, or takes the source's key.
    fn keyed(columns: Option<&[&str]>) -> KeyedTable {
        KeyedTable {
            name: "t".into(),
            written: columns.map(|c| c.iter().map(ToString::to_string).collect()),
            capture_instance: Some("dbo_t".into()),
        }
    }

    fn mapping(name: &str) -> TypeMapping {
        TypeMapping::from_source(
            &SourceColumn::simple(name, "ssvariant", false),
            RivetType::String,
        )
    }

    /// Only the `sql_variant` columns of the key are typed, the written key in any case, each under a name no column has.
    #[test]
    fn each_variant_column_of_the_key_gets_a_column_of_its_type() {
        let typed = |columns: &[&str], key: &[&str], written: Option<&[&str]>| {
            let record = VariantKeys::anew(&layout(columns, key), &keyed(written));
            let pairs = record.typed.into_iter();
            pairs
                .map(|(k, name)| format!("{k}:{name}"))
                .collect::<Vec<_>>()
        };
        assert_eq!(typed(&["id", "v*"], &["id"], None), Vec::<String>::new());
        assert_eq!(typed(&["k*", "v*"], &["k"], None), ["k:k_type"]);
        assert_eq!(typed(&["K*", "v*"], &["v"], Some(&["k"])), ["K:K_type"]);
        assert_eq!(
            typed(&["k*", "K_Type", "k_type_*"], &["k", "k_type_"], None),
            ["k:k_type__", "k_type_:k_type__type"]
        );
        let long = "k".repeat(128);
        let named = typed(&[&format!("{long}*")], &[&long], None);
        assert_eq!(named, [format!("{long}:{}_type", "k".repeat(110))]);
    }

    /// The record survives the checkpoint, leaves the rest of it as it was, and is not in the position of a row; a checkpoint without one holds none.
    #[test]
    fn the_record_round_trips_through_the_checkpoint() {
        let bare = Position::new(json!({"lsn": "0a", "family_guid": "f"}));
        assert_eq!(VariantKeys::of(Some(&bare)), VariantKeys::default());
        assert_eq!(VariantKeys::of(None), VariantKeys::default());
        assert_eq!(VariantKeys::default().stamped(&bare).json(), bare.json());
        let typed = VariantKeys::anew(&layout(&["k*"], &["k"]), &keyed(None));
        let untold = VariantKeys {
            seen: [("k".to_string(), ["number".to_string()].into())].into(),
            ..VariantKeys::default()
        };
        for (record, field, value) in [
            (typed, "variant_key_types", json!({"k": "k_type"})),
            (untold, "variant_key_seen", json!({"k": ["number"]})),
        ] {
            let stamped = record.stamped(&bare);
            assert_eq!(stamped.json()[field], value);
            assert_eq!(without_record(stamped.json()), *bare.json());
            assert_eq!(VariantKeys::of(Some(&stamped)), record);
            assert_eq!(VariantKeys::default().stamped(&stamped).json(), bare.json());
        }
        let broken =
            Position::new(json!({"variant_key_types": {"k": 1}, "variant_key_seen": {"k": "n"}}));
        assert_eq!(VariantKeys::of(Some(&broken)), VariantKeys::default());
    }

    /// The typed read keeps the select it is given, and the columns it adds are named by their keys, whatever brackets they hold; no other column is.
    #[test]
    fn a_typed_read_names_the_column_it_adds() {
        let record = VariantKeys::anew(&layout(&["a]b*", "k*"], &["a]b", "k"]), &keyed(None));
        assert_eq!(
            VariantKeys::default().typed_read("SELECT * FROM [dbo].[t]"),
            None
        );
        let read = record
            .typed_read("SELECT * FROM [dbo].[t]")
            .expect("a typed stream");
        let want = format!(
            "SELECT *, {} AS [a]]b_type], {} AS [k_type] FROM [dbo].[t]",
            type_of("[a]]b]"),
            type_of("[k]")
        );
        assert_eq!(&*read, want);
        let mut mappings = ["a]b", "k", "a]b_type", "k_type"].map(mapping);
        label_type_columns(&read, &mut mappings);
        let natives = mappings.map(|m| m.source_native_type);
        assert_eq!(
            natives,
            ["ssvariant", "ssvariant", "type of a]b", "type of k"]
        );
        let mut other = [mapping("x")];
        let altered = read.replace("N'number'", "N'other'").replace("k_type", "x");
        label_type_columns(&altered, &mut other);
        label_type_columns("SELECT k AS x FROM t", &mut other);
        assert_eq!(other.map(|m| m.source_native_type), ["ssvariant"]);
        assert_eq!(bracketed("k]"), None);
        assert_eq!(bracketed("[k"), None);
        assert_eq!(bracketed("[a]] b] c"), Some(("a] b".into(), " c")));
    }

    /// A stream without types follows its keys, asks the table for those its checkpoint does not know, and refuses a second type only where a load is keyed on it.
    #[test]
    fn a_second_type_of_an_untold_key_is_refused_under_a_keyed_load() {
        let held = layout(&["k*", "v*"], &["k"]);
        let follow = |of: Option<KeyedTable>| {
            let mut keys = StreamKeys::new(VariantKeys::default(), of, Layout::default());
            assert!(keys.to_look_for());
            assert_eq!(keys.follow(&held), ["k"]);
            assert!(!keys.to_look_for());
            keys
        };
        let told = |types: &[&str]| {
            let mut seen = KeyTypesSeen::default();
            for t in types {
                seen.add("__$rivet_key_type_0", t);
            }
            seen
        };
        let mut guarded = follow(Some(keyed(None)));
        let list = guarded.with_types("*", |k| format!("({k})"));
        assert_eq!(
            list,
            format!("*, {} AS [__$rivet_key_type_0]", type_of("(k)"))
        );
        let sql = held_types_sql(("dbo", "t"), &guarded, &["k".to_string()]);
        let want = format!(
            "SELECT DISTINCT {} AS [__$rivet_key_type_0] FROM [dbo].[t];",
            type_of("[k]")
        );
        assert_eq!(sql, want);
        assert_eq!(held_types_sql(("dbo", "t"), &guarded, &[]), "");
        guarded.admit(&told(&["number", "number"]), "t").unwrap();
        guarded.admit(&told(&[]), "t").unwrap();
        let refused = guarded.admit(&told(&["date"]), "t").unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
        let said = refused.to_string();
        assert!(
            said.contains("`k` values of more than one type (date, number)"),
            "{said}"
        );
        let mut free = follow(None);
        free.admit(&told(&["number", "date"]), "t").unwrap();
        let mut columns = [mapping("k"), mapping("v")];
        free.recorded.label_untold(&mut columns);
        assert_eq!(
            columns.map(|m| m.source_native_type),
            ["mixed", "ssvariant"]
        );
        let mut later = StreamKeys::new(free.recorded, Some(keyed(None)), Layout::default());
        assert_eq!(later.follow(&held), Vec::<String>::new());
        assert!(later.admit(&told(&[]), "t").is_err());
    }

    /// A stream whose rows carry the types follows nothing and selects them in every poll.
    #[test]
    fn a_typed_stream_selects_the_types_of_its_keys() {
        let record = VariantKeys::anew(&layout(&["k*"], &["k"]), &keyed(None));
        let keys = StreamKeys::new(record, Some(keyed(None)), Layout::default());
        assert!(!keys.to_look_for());
        let want = format!("*, {} AS [k_type]", type_of("[k]"));
        assert_eq!(keys.with_types("*", |k| format!("[{k}]")), want);
    }
}

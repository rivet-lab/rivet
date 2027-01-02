//! The `_id` BSON types a keyed MongoDB CDC collection has delivered, persisted in the checkpoint.

use crate::source::mongo::errors::Mongo as _;
use std::collections::{BTreeMap, BTreeSet};

use mongodb::bson::{Bson, Document, RawDocumentBuf, doc};

use crate::error::Result;
use crate::source::cdc::Position;
use crate::source::mongo::broken_text::{Reader, document};
use crate::source::mongo::{MongoSession, id_bracket};
use crate::types::{RivetType, TypeFidelity, TypeMapping};

/// The checkpoint key holding the seen `_id` brackets per collection.
pub(crate) const CHECKPOINT_KEY: &str = "idt";

/// The checkpoint key holding the `_id` brackets a stream delivered of collections no load merged by `_id`.
const UNKEYED_KEY: &str = "idu";

/// The brackets of the two values every other `_id` sorts between, and of a type that has no other bracket.
const MIN_KEY: u8 = 11;
const MAX_KEY: u8 = 12;
const UNPLACED: u8 = 13;

/// What an older rivet recorded for an `_id` without a keyset bracket, `minKey` and `maxKey` alike: it names no type.
const UNNAMED: u8 = u8::MAX;

/// The `_id` brackets of each collection; numeric types share one bracket.
type Brackets = BTreeMap<String, BTreeSet<u8>>;

/// The `_id` brackets a stream delivered per collection: of those a load merges by `_id`, and of the others.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdTypes {
    keyed: Brackets,
    unkeyed: Brackets,
}

/// The place of one `_id` value in the order of BSON types.
fn place_of(id: &Bson) -> u8 {
    if *id == Bson::MinKey {
        return MIN_KEY;
    }
    if *id == Bson::MaxKey {
        return seeded!("mongo-id-ends-read-as-one-type", MIN_KEY, MAX_KEY);
    }
    id_bracket(id).unwrap_or(UNPLACED)
}

/// The bracket of one `_id` value.
fn bracket_of(id: &Bson) -> u8 {
    seeded!("mongo-id-types-mixed-under-a-keyed-view", 0, place_of(id))
}

/// The `rivet.native_type` and fidelity of the flat `_id` column of a collection whose lowest and highest `_id` are `lo` and `hi`.
pub(super) fn flat_id_label(lo: &Bson, hi: &Bson) -> (&'static str, TypeFidelity) {
    if seeded!("mongo-flat-id-label-fixed-objectid", true, false) {
        return ("objectid", TypeFidelity::Exact);
    }
    label_of(&BTreeSet::from([lo, hi].map(place_of)))
}

/// The `rivet.native_type` and fidelity of a flat `_id` column over values of the types `brackets` names.
fn label_of(brackets: &BTreeSet<u8>) -> (&'static str, TypeFidelity) {
    match brackets.first() {
        Some(6) if brackets.len() == 1 => ("objectid", TypeFidelity::Exact),
        Some(one) if brackets.len() == 1 => (bracket_name(*one), TypeFidelity::LogicalString),
        Some(_) | None => MIXED_LABEL,
    }
}

/// The label of a flat `_id` column over values of more than one type.
pub(super) const MIXED_LABEL: (&str, TypeFidelity) =
    (crate::types::KEY_OF_MANY_TYPES, TypeFidelity::LogicalString);

/// The column that carries the BSON type of each `_id` of a collection that holds more than one.
pub(super) const ID_TYPE: &str = "_id_type";

/// What the `SELECT` of a collection read with [`ID_TYPE`] starts with.
const TYPED_SELECT: &str = "SELECT _id, _id_type, document FROM ";

/// The collection a read names, and whether its rows carry the type of each `_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CollectionRead<'a> {
    pub(super) collection: &'a str,
    pub(super) typed: bool,
}

impl<'a> CollectionRead<'a> {
    /// The read `query` asks for, or `None` when it is not a whole collection.
    pub(super) fn of(query: &'a str) -> Option<Self> {
        let plain = crate::sql::strip_select_star_from(query).map(|collection| Self {
            collection,
            typed: false,
        });
        plain.or_else(|| {
            crate::sql::strip_simple_projection_from(query)
                .filter(|_| query.starts_with(TYPED_SELECT))
                .map(|collection| Self {
                    collection,
                    typed: true,
                })
        })
    }
}

/// The `SELECT` that reads `collection` with the type of each `_id`.
fn typed_select(collection: &str) -> crate::sql::Statement {
    crate::sql::Statement::spelled_by_owner(format!("{TYPED_SELECT}{collection}"))
}

/// Whether the server may hold two `_id` values that differ here equal: numbers of two types, a missing one and null, texts where they are `collated`, and documents and arrays of such.
pub(super) fn may_be_one(a: &Bson, b: &Bson, collated: bool) -> bool {
    let none = |id: &Bson| matches!(id, Bson::Null | Bson::Undefined);
    match (a, b) {
        (Bson::String(_) | Bson::Symbol(_), Bson::String(_) | Bson::Symbol(_)) => {
            collated || text(a) == text(b)
        }
        (Bson::Int32(_), Bson::Int32(_)) | (Bson::Int64(_), Bson::Int64(_)) => a == b,
        (Bson::Document(a), Bson::Document(b)) => {
            let one =
                |((m, x), (n, y)): ((&String, &Bson), _)| m == n && may_be_one(x, y, collated);
            a.len() == b.len() && a.iter().zip(b).all(one)
        }
        (Bson::Array(a), Bson::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| may_be_one(x, y, collated))
        }
        _ => a == b || (none(a) && none(b)) || one_number(number(a), number(b)),
    }
}

/// Whether two numbers are equal to the server, which holds NaN equal to itself.
fn one_number(a: Option<f64>, b: Option<f64>) -> bool {
    a.zip(b).is_some_and(|(a, b)| {
        a.partial_cmp(&b)
            .map_or(a.is_nan() && b.is_nan(), std::cmp::Ordering::is_eq)
    })
}

/// The text of a string or a symbol.
fn text(id: &Bson) -> Option<&str> {
    id.as_str().or_else(|| id.as_symbol())
}

/// The nearest double of a number: two numbers the server holds equal have the same one.
fn number(id: &Bson) -> Option<f64> {
    let whole = id.as_i32().map(i64::from).or_else(|| id.as_i64());
    if let Bson::Decimal128(n) = id {
        return n.to_string().parse().ok();
    }
    whole.map(crate::scalar::to_f64).or_else(|| id.as_f64())
}

/// The value of [`ID_TYPE`] for `id`: the `$type` alias of its BSON type, numbers under one.
pub(super) fn type_alias(id: Option<&Bson>) -> &'static str {
    match id.map_or(UNPLACED, place_of) {
        0 => "number",
        3 => "object",
        other => bracket_name(other),
    }
}

/// The name of a bracket as the operator knows the BSON type.
fn bracket_name(bracket: u8) -> &'static str {
    match bracket {
        0 => "number (int, long, double or decimal)",
        1 => "null",
        2 => "string",
        3 => "document",
        4 => "array",
        5 => "binData",
        6 => "objectId",
        7 => "bool",
        8 => "date",
        9 => "timestamp",
        10 => "regex",
        MIN_KEY => "minKey",
        MAX_KEY => "maxKey",
        _ => "other",
    }
}

impl IdTypes {
    /// The set a checkpoint holds; a checkpoint without the key (or an unreadable one) holds none.
    pub fn from_checkpoint(v: &serde_json::Value) -> Self {
        Self {
            keyed: recorded_under(v, CHECKPOINT_KEY),
            unkeyed: recorded_under(v, UNKEYED_KEY),
        }
    }

    /// `v` with this set under its checkpoint keys; an empty set leaves `v` byte-identical.
    pub(crate) fn stamp_checkpoint(&self, mut v: serde_json::Value) -> serde_json::Value {
        for (key, brackets) in [(CHECKPOINT_KEY, &self.keyed), (UNKEYED_KEY, &self.unkeyed)] {
            if !brackets.is_empty()
                && let Some(obj) = v.as_object_mut()
            {
                obj.insert(key.to_string(), serde_json::json!(brackets));
            }
        }
        v
    }

    /// Whether the rows of `collection` carry the type of each `_id`: a stream records more than one type only for such a collection.
    pub fn is_typed(&self, collection: &str) -> bool {
        self.keyed.get(collection).is_some_and(|set| set.len() > 1)
    }

    /// The `SELECT` that reads a typed `table` as `select` does and with the type of each `_id`; `None` for one that is not typed.
    pub(super) fn typed_read(&self, table: &str, select: &str) -> Option<crate::sql::Statement> {
        CollectionRead::of(select)
            .filter(|_| self.is_typed(table))
            .map(|read| typed_select(read.collection))
    }

    /// Name the flat `_id` of `mappings`, the columns of `collection`, by every type the stream delivered of it so far.
    pub(super) fn label(&self, collection: &str, mappings: &mut [TypeMapping]) {
        let recorded = [&self.keyed, &self.unkeyed].map(|of| of.get(collection));
        let seen: BTreeSet<u8> = recorded.into_iter().flatten().flatten().copied().collect();
        let flat = mappings
            .iter_mut()
            .find(|m| m.column_name == "_id" && m.rivet_type == RivetType::String);
        if let Some(id) = flat.filter(|_| !seen.is_empty())
            && seeded!("mongo-id-labelled-by-what-is-left", false, true)
        {
            let (native, fidelity) = label_of(&seen);
            id.source_native_type = native.to_string();
            id.fidelity = fidelity;
        }
    }

    /// Record the brackets of `ids` of a `collection` no load merges by `_id`; they join a typed one's.
    fn note(&mut self, collection: &str, ids: &[&Bson]) {
        let of = match self.is_typed(collection) {
            true => &mut self.keyed,
            false => &mut self.unkeyed,
        };
        if !ids.is_empty() {
            let brackets = ids.iter().map(|id| bracket_of(id));
            of.entry(collection.to_string())
                .or_default()
                .extend(brackets);
        }
    }

    /// Add `id`'s bracket to `collection` unless that mixes a collection whose rows carry no type, which refuses.
    pub fn admit(&mut self, collection: &str, id: &Bson) -> Result<()> {
        self.take(collection, &[id], false)
    }

    /// Add the brackets of `ids` to `collection`; a second one is refused unless the collection is typed or read `anew`.
    fn take(&mut self, collection: &str, ids: &[&Bson], anew: bool) -> Result<()> {
        let mut set = self.keyed.get(collection).cloned().unwrap_or_default();
        if !anew {
            set.extend(self.unkeyed.get(collection).into_iter().flatten());
        }
        set.extend(ids.iter().map(|id| bracket_of(id)));
        if set.len() > 1 && !anew && !self.is_typed(collection) {
            return Err(mixed_refusal(collection, &set));
        }
        self.unkeyed.remove(collection);
        self.keyed.insert(collection.to_string(), set);
        Ok(())
    }

    /// The brackets seen for `collection`, for tests.
    #[cfg(test)]
    pub fn brackets(&self, collection: &str) -> Vec<u8> {
        self.keyed
            .get(collection)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }
}

/// The brackets the checkpoint `v` records under `key`.
fn recorded_under(v: &serde_json::Value, key: &str) -> Brackets {
    let recorded = v.get(key).and_then(serde_json::Value::as_object);
    recorded
        .into_iter()
        .flatten()
        .map(|(collection, list)| {
            let brackets = list
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_u64)
                .filter_map(|b| u8::try_from(b).ok())
                .filter(|b| *b != UNNAMED)
                .collect();
            (collection.clone(), brackets)
        })
        .collect()
}

/// The refusal of a second `_id` type in a keyed collection whose rows carry no type.
fn mixed_refusal(collection: &str, brackets: &BTreeSet<u8>) -> anyhow::Error {
    let types = brackets
        .iter()
        .map(|b| bracket_name(*b))
        .collect::<Vec<_>>()
        .join(", ");
    crate::error::coded(
        crate::error::codes::SOURCE_ID_TYPES_MIXED,
        format!(
            "mongodb collection `{collection}` holds `_id` values of more than one BSON type \
             ({types}), and this stream delivers only the flat `_id` its `load:` block keys the \
             current-state view on, which renders different types to the same text (int 1 and \
             string \"1\" both become \"1\"): the view would merge distinct documents and a \
             delete of one would remove the other. This run wrote no change of a second type. \
             A baseline taken now delivers the type of each `_id` in the column `{ID_TYPE}` and \
             the load keys on both: drop the tables `{collection}` and `{collection}__changes` \
             in the warehouse, then re-baseline. {} Or \
             load the collection with `mode: full` under a `destination.prefix` of its own.",
            crate::source::cdc::checkpoint_identity::RECOVER
        ),
    )
}

/// `checkpoint` as it stands before any `_id` type is recorded in it.
pub(crate) fn without_types(checkpoint: &serde_json::Value) -> serde_json::Value {
    let mut bare = checkpoint.clone();
    if let Some(fields) = bare.as_object_mut() {
        fields.remove(CHECKPOINT_KEY);
        fields.remove(UNKEYED_KEY);
    }
    bare
}

/// Whether a `load:` block's `pk` keys a Mongo table's view.
fn pk_keys_the_view(pk: &crate::config::load::KeyColumns) -> bool {
    use crate::config::load::KeyColumns;
    match pk {
        KeyColumns::Auto => seeded!("mongo-id-types-guard-skips-the-default-pk", false, true),
        KeyColumns::Columns(cols) => !cols.is_empty(),
        KeyColumns::None => false,
    }
}

/// The export's tables whose `load:` block merges the view by key columns, declared or the source's `_id`.
pub fn keyed_tables(
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
) -> Vec<String> {
    crate::config::cdc_captured_tables(export)
        .into_iter()
        .filter(|t| {
            crate::config::load::effective_load(config, export, Some(t))
                .is_some_and(|l| pk_keys_the_view(&l.pk))
        })
        .collect()
}

/// The min and max `_id` of `collection` by BSON order, or `None` for an empty one.
pub(crate) fn id_span_on(
    session: &MongoSession,
    collection: &str,
) -> Result<Option<(Document, Document)>> {
    let coll = session
        .client()
        .database(session.db())
        .collection::<RawDocumentBuf>(collection);
    session.block_on(async {
        let lo = coll
            .find_one(doc! {})
            .projection(doc! { "_id": 1 })
            .sort(doc! { "_id": 1 })
            .await
            .mongo()?;
        let hi = coll
            .find_one(doc! {})
            .projection(doc! { "_id": 1 })
            .sort(doc! { "_id": -1 })
            .await
            .mongo()?;
        let read = |raw: RawDocumentBuf| document(&raw, Reader::Collection(collection));
        Ok::<_, anyhow::Error>(lo.map(read).transpose()?.zip(hi.map(read).transpose()?))
    })
}

/// The persisted set of a checkpoint file; an absent file holds none.
pub fn persisted(checkpoint: Option<&std::path::Path>) -> Result<IdTypes> {
    Ok(match checkpoint {
        Some(p) => Position::load(p)?
            .map(|pos| IdTypes::from_checkpoint(pos.json()))
            .unwrap_or_default(),
        None => IdTypes::default(),
    })
}

/// Admit one change's `_id` into `types`: one of a keyed collection may be refused, one of another is recorded.
pub(crate) fn admit_change(
    types: &mut IdTypes,
    keyed: &[String],
    collection: Option<&str>,
    document_key: Option<&Document>,
) -> Result<()> {
    match (collection, document_key.and_then(|k| k.get("_id"))) {
        (Some(coll), Some(id)) if keyed.iter().any(|k| k == coll) => types.admit(coll, id),
        (Some(coll), Some(id)) => {
            types.note(coll, &[id]);
            Ok(())
        }
        _ => Ok(()),
    }
}

/// The `_id`s at both ends of a collection, by BSON order.
fn ends(span: Option<&(Document, Document)>) -> Vec<&Bson> {
    span.into_iter()
        .flat_map(|(lo, hi)| [lo.get("_id"), hi.get("_id")])
        .flatten()
        .collect()
}

/// `known` with the types each of the `keyed` collections holds, read through `span_of`; a second type is refused unless the collection is typed or the stream starts `anew`.
pub(crate) fn guard_keyed(
    mut known: IdTypes,
    keyed: &[String],
    anew: bool,
    mut span_of: impl FnMut(&str) -> Result<Option<(Document, Document)>>,
) -> Result<IdTypes> {
    for collection in keyed {
        let span = match span_of(collection) {
            Ok(span) => span,
            Err(e) if anew => return Err(e),
            Err(e) => {
                log::warn!(target: "rivet::source::mongo::id_types",
                    "mongodb cdc: could not read the `_id` range of `{collection}` to check it \
                     for mixed `_id` types ({e:#}); every change of the stream is still checked"
                );
                None
            }
        };
        known.take(collection, &ends(span.as_ref()), anew)?;
    }
    Ok(known)
}

/// `known` with the types each of `tables` outside the `keyed` ones holds, read through `span_of`; one that cannot be read adds none.
pub(crate) fn note_unkeyed(
    mut known: IdTypes,
    tables: &[String],
    keyed: &[String],
    mut span_of: impl FnMut(&str) -> Result<Option<(Document, Document)>>,
) -> IdTypes {
    for collection in tables.iter().filter(|t| !keyed.contains(t)) {
        match span_of(collection) {
            Ok(span) => known.note(collection, &ends(span.as_ref())),
            Err(e) => log::warn!(target: "rivet::source::mongo::id_types",
                "mongodb cdc: could not read the `_id` range of `{collection}` to record its \
                 `_id` types ({e:#}); those of its changes are still recorded"
            ),
        }
    }
    known
}

/// Record in the `checkpoint` file the types each of the `owed` collections, whose baseline is taken next, holds now.
pub(super) fn record_owed(
    url: &str,
    tls: Option<&crate::config::TlsConfig>,
    checkpoint: &std::path::Path,
    owed: &[String],
) -> Result<()> {
    let Some(position) = Position::load(checkpoint)?.filter(|_| !owed.is_empty()) else {
        return Ok(());
    };
    let known = IdTypes::from_checkpoint(position.json());
    let session = MongoSession::connect(url, tls)?;
    let now = guard_keyed(known, owed, true, |c| id_span_on(&session, c))?;
    Position::new(now.stamp_checkpoint(position.json().clone())).save(checkpoint)
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::mongo::id_types::{
        CHECKPOINT_KEY, CollectionRead, IdTypes, admit_change, bracket_name, bracket_of,
        flat_id_label, guard_keyed, keyed_tables, note_unkeyed, type_alias, without_types,
    };
    use crate::types::TypeFidelity;
    use mongodb::bson::oid::ObjectId;
    use mongodb::bson::{Bson, Document, doc};
    use serde_json::json;

    #[test]
    fn a_checkpoint_without_the_key_holds_no_types() {
        let old = json!({"_data": "82", "rt": "0e", "ct": 7, "ord": 3});
        assert_eq!(IdTypes::from_checkpoint(&old), IdTypes::default());
        assert_eq!(IdTypes::default().stamp_checkpoint(old.clone()), old);
    }

    #[test]
    fn the_set_round_trips_through_the_checkpoint_and_leaves_the_resume_fields() {
        let mut t = IdTypes::default();
        t.admit("orders", &Bson::Int32(1)).unwrap();
        t.admit("orders", &Bson::Int64(2)).unwrap();
        t.admit("logs", &Bson::ObjectId(ObjectId::new())).unwrap();
        let bare = json!({"_data": "82", "rt": "0e", "ct": 7, "ord": 3});
        let ckpt = t.stamp_checkpoint(bare.clone());
        assert_eq!(without_types(&ckpt), bare);
        assert_eq!(ckpt["_data"], "82");
        assert_eq!(ckpt["ct"], 7);
        assert_eq!(ckpt[CHECKPOINT_KEY]["orders"], json!([0]));
        assert_eq!(ckpt[CHECKPOINT_KEY]["logs"], json!([6]));
        assert_eq!(IdTypes::from_checkpoint(&ckpt), t);
        assert_eq!(
            crate::source::mongo::cdc::OrdinalClock::from_checkpoint(&ckpt),
            crate::source::mongo::cdc::OrdinalClock::from_checkpoint(&json!({"ct": 7, "ord": 3}))
        );
    }

    #[test]
    fn a_malformed_key_reads_as_no_types() {
        for bad in [
            json!({"idt": 5}),
            json!({"idt": {"a": "x"}}),
            json!({"idt": []}),
        ] {
            let t = IdTypes::from_checkpoint(&bad);
            assert!(t.brackets("a").is_empty(), "{bad}");
        }
    }

    #[test]
    fn a_second_type_is_refused_and_not_recorded() {
        let mut t = IdTypes::default();
        t.admit("c", &Bson::Int32(1)).unwrap();
        let err = t.admit("c", &Bson::String("1".into())).unwrap_err();
        assert_eq!(t.brackets("c"), vec![0]);
        assert_eq!(
            crate::error::code_of(&err).map(|c| c.id),
            Some(crate::error::codes::SOURCE_ID_TYPES_MIXED.id)
        );
        let said = err.to_string();
        for want in [
            "collection `c` holds `_id` values of more than one BSON type (number (int, long, \
             double or decimal), string)",
            "drop the tables `c` and `c__changes` in the warehouse, then re-baseline. ",
            crate::source::cdc::checkpoint_identity::RECOVER,
            "Or load the collection with `mode: full` under a `destination.prefix` of its own.",
        ] {
            assert!(said.contains(want), "{want}: {said}");
        }
    }

    fn span(lo: Bson, hi: Bson) -> Result<Option<(Document, Document)>> {
        Ok(Some((doc! { "_id": lo }, doc! { "_id": hi })))
    }

    #[test]
    fn a_keyed_collection_whose_ends_differ_in_type_is_refused() {
        let keyed = vec!["c".to_string()];
        let err = guard_keyed(IdTypes::default(), &keyed, false, |_| {
            span(Bson::Int32(1), Bson::String("1".into()))
        })
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
    }

    #[test]
    fn a_uniform_empty_or_unreadable_collection_is_admitted_and_recorded() {
        let keyed = vec!["c".to_string()];
        let uniform = guard_keyed(IdTypes::default(), &keyed, false, |_| {
            span(Bson::Int32(1), Bson::Int64(9))
        })
        .unwrap();
        assert_eq!(uniform.brackets("c"), vec![0]);
        let empty = guard_keyed(IdTypes::default(), &keyed, false, |_| Ok(None)).unwrap();
        assert!(empty.brackets("c").is_empty());
        let unreadable = guard_keyed(IdTypes::default(), &keyed, false, |_| {
            Err(test_anyhow!("down"))
        })
        .unwrap();
        assert!(unreadable.brackets("c").is_empty());
    }

    #[test]
    fn a_type_known_from_the_checkpoint_joins_the_server_ends() {
        let mut known = IdTypes::default();
        known.admit("c", &Bson::String("a".into())).unwrap();
        let keyed = vec!["c".to_string()];
        let err = guard_keyed(known, &keyed, false, |_| {
            span(Bson::Int32(1), Bson::Int32(2))
        })
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
    }

    /// A stream that starts over records both types of a collection, whose rows then carry them and take a third; one it cannot read fails it.
    #[test]
    fn a_collection_mixed_when_its_stream_starts_over_is_typed() {
        let keyed = vec!["c".to_string()];
        let typed = guard_keyed(IdTypes::default(), &keyed, true, |_| {
            span(Bson::Int32(1), Bson::String("1".into()))
        })
        .unwrap();
        assert!(typed.is_typed("c") && !typed.is_typed("other"));
        let back = IdTypes::from_checkpoint(&typed.stamp_checkpoint(json!({"_data": "82"})));
        let mut later = guard_keyed(back, &keyed, false, |_| {
            span(Bson::Int32(1), Bson::String("1".into()))
        })
        .unwrap();
        later.admit("c", &Bson::Boolean(true)).unwrap();
        assert_eq!(later.brackets("c"), vec![0, 2, 7]);
        let down = guard_keyed(IdTypes::default(), &keyed, true, |_| {
            Err(test_anyhow!("down"))
        });
        assert_eq!(down.unwrap_err().to_string(), "down");
    }

    /// The two end keys are two types, so a collection that holds both is typed; what an older rivet recorded for either names none.
    #[test]
    fn a_collection_between_the_end_keys_holds_more_than_one_type() {
        let keyed = vec!["c".to_string()];
        let ends = |_: &str| span(Bson::MinKey, Bson::MaxKey);
        let typed = guard_keyed(IdTypes::default(), &keyed, true, ends).unwrap();
        assert!(typed.is_typed("c"));
        let old = IdTypes::from_checkpoint(&json!({"idt": {"c": [255]}}));
        assert!(old.brackets("c").is_empty());
        let one = guard_keyed(old.clone(), &keyed, false, |_| {
            span(Bson::MinKey, Bson::MinKey)
        });
        assert_eq!(one.unwrap().brackets("c"), vec![11]);
        let err = guard_keyed(old, &keyed, false, ends).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
    }

    /// The types of a collection no load merges are recorded apart and refuse nothing; a load keyed on it later is refused, a stream that starts over is not.
    #[test]
    fn the_types_of_an_unkeyed_collection_are_kept_for_a_load_keyed_later() {
        let tables = vec!["c".to_string()];
        let text = || span(Bson::String("a".into()), Bson::String("b".into()));
        let mut free = note_unkeyed(IdTypes::default(), &tables, &[], |_| text());
        let key = doc! { "_id": 1_i32 };
        admit_change(&mut free, &[], Some("c"), Some(&key)).unwrap();
        let ckpt = free.stamp_checkpoint(json!({"_data": "82"}));
        assert_eq!(ckpt, json!({"_data": "82", "idu": {"c": [0, 2]}}));
        assert_eq!(without_types(&ckpt), json!({"_data": "82"}));
        let free = IdTypes::from_checkpoint(&ckpt);
        assert!(!free.is_typed("c"));
        let err = guard_keyed(free.clone(), &tables, false, |_| text()).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
        let anew = guard_keyed(free.clone(), &tables, true, |_| text()).unwrap();
        assert_eq!(anew.brackets("c"), vec![2]);
        let same = note_unkeyed(free.clone(), &tables, &[], |_| Err(test_anyhow!("down")));
        assert_eq!(same, free);
        assert_eq!(
            note_unkeyed(free.clone(), &tables, &tables, |_| text()),
            free
        );
    }

    /// The `_id` is named by every type the stream delivered, not by what the collection holds now; an overridden one and a collection not recorded keep their name.
    #[test]
    fn the_flat_id_is_named_by_what_was_delivered() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let named = |types: &IdTypes, collection: &str, of: RivetType| {
            let column = SourceColumn::simple("_id", "objectid", false);
            let mut mappings = [TypeMapping::from_source(&column, of)];
            types.label(collection, &mut mappings);
            let [id] = mappings;
            (id.source_native_type, id.fidelity)
        };
        let of = |ids: &[i32], texts: &[&str]| {
            let mut t = IdTypes::default();
            for id in ids {
                t.note("c", &[&Bson::Int32(*id)]);
            }
            for id in texts {
                t.note("c", &[&Bson::String((*id).into())]);
            }
            t
        };
        let ls = TypeFidelity::LogicalString;
        let number = "number (int, long, double or decimal)";
        let string = || RivetType::String;
        assert_eq!(
            named(&of(&[1], &["1"]), "c", string()),
            ("mixed".into(), ls)
        );
        assert_eq!(named(&of(&[1, 2], &[]), "c", string()), (number.into(), ls));
        let kept = named(&IdTypes::default(), "c", string());
        assert_eq!(named(&of(&[1], &[]), "other", string()), kept);
        assert_eq!(kept.0, "objectid");
        assert_eq!(named(&of(&[1], &[]), "c", RivetType::Json).0, "objectid");
    }

    /// A typed collection is read with the type of each `_id` from where its own read goes, and any other as it is.
    #[test]
    fn a_read_names_its_collection_and_whether_it_carries_the_type() {
        let keyed = vec!["c".to_string()];
        let types = guard_keyed(IdTypes::default(), &keyed, true, |_| {
            span(Bson::Int32(1), Bson::String("1".into()))
        })
        .unwrap();
        let typed = types.typed_read("c", "SELECT * FROM c_view").unwrap();
        let read = |collection, typed| Some(CollectionRead { collection, typed });
        assert_eq!(CollectionRead::of(&typed), read("c_view", true));
        assert_eq!(CollectionRead::of("SELECT * FROM c"), read("c", false));
        for other in [
            "SELECT _id, document FROM c",
            "SELECT _id, _id_type, document FROM c WHERE 1",
            "SELECT a FROM c",
        ] {
            assert_eq!(CollectionRead::of(other), None, "{other}");
        }
        assert_eq!(types.typed_read("other", "SELECT * FROM other"), None);
    }

    /// The type a row carries is the alias MongoDB's `$type` takes, one for every number.
    #[test]
    fn a_row_names_the_type_of_its_id_as_the_server_does() {
        for (id, alias) in [
            (Some(Bson::Int32(1)), "number"),
            (Some(Bson::Double(1.5)), "number"),
            (Some(Bson::String("1".into())), "string"),
            (Some(Bson::Document(doc! {"k": 1})), "object"),
            (Some(Bson::ObjectId(ObjectId::new())), "objectId"),
            (Some(Bson::Null), "null"),
            (Some(Bson::MinKey), "minKey"),
            (Some(Bson::MaxKey), "maxKey"),
            (None, "other"),
        ] {
            assert_eq!(type_alias(id.as_ref()), alias, "{id:?}");
        }
    }

    #[test]
    fn a_change_is_refused_only_for_a_keyed_collection() {
        let keyed = vec!["c".to_string()];
        let mut t = IdTypes::default();
        let key = |id: Bson| doc! { "_id": id };
        admit_change(&mut t, &keyed, Some("c"), Some(&key(Bson::Int32(1)))).unwrap();
        assert_eq!(t.brackets("c"), vec![0]);
        let err = admit_change(
            &mut t,
            &keyed,
            Some("c"),
            Some(&key(Bson::String("1".into()))),
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
        admit_change(
            &mut t,
            &keyed,
            Some("other"),
            Some(&key(Bson::String("x".into()))),
        )
        .unwrap();
        assert!(t.brackets("other").is_empty());
        admit_change(&mut t, &keyed, None, Some(&key(Bson::Null))).unwrap();
        admit_change(&mut t, &keyed, Some("c"), None).unwrap();
        admit_change(&mut t, &keyed, Some("c"), Some(&doc! { "x": 1 })).unwrap();
        assert_eq!(t.brackets("c"), vec![0]);
    }

    /// The tables `keyed_tables` returns for a Mongo CDC export of `orders` and `audit` under the given top-level and export-level `load:` text.
    fn keyed_with(load: &str, export_load: &str) -> Vec<String> {
        let yaml = format!(
            "source:\n  type: mongo\n  url: \"mongodb://u@127.0.0.1:1/app?serverSelectionTimeoutMS=300\"\n{load}\
             exports:\n  - name: o\n    tables: [orders, audit]\n    mode: cdc\n    format: parquet\n    \
             cdc:\n      checkpoint: ./o.ckpt\n    destination: {{ type: local, path: ./out }}\n{export_load}"
        );
        let config = crate::config::Config::from_yaml(&yaml).unwrap();
        keyed_tables(&config, &config.exports[0])
    }

    fn load_block(pk: &str) -> String {
        format!(
            "load: {{ target: clickhouse, url: \"http://127.0.0.1:1\", database: d, user: u, password_env: P{pk} }}\n"
        )
    }

    #[test]
    fn a_load_keys_a_table_by_default_by_columns_and_not_under_none() {
        let both = vec!["orders".to_string(), "audit".to_string()];
        for pk in ["", ", pk: auto", ", pk: [_id]", ", pk: [other]"] {
            assert_eq!(keyed_with(&load_block(pk), ""), both, "pk{pk}");
        }
        for pk in [", pk: none", ", pk: []"] {
            assert!(keyed_with(&load_block(pk), "").is_empty(), "pk{pk}");
        }
        assert!(keyed_with("", "").is_empty(), "no load block");
    }

    #[test]
    fn a_per_table_pk_decides_for_its_table_only() {
        let audit_unkeyed = "    load: { tables: { audit: { pk: none } } }\n";
        assert_eq!(
            keyed_with(&load_block(""), audit_unkeyed),
            vec!["orders".to_string()]
        );
        let orders_keyed = "    load: { pk: none, tables: { orders: { pk: auto } } }\n";
        assert_eq!(
            keyed_with(&load_block(", pk: none"), orders_keyed),
            vec!["orders".to_string()]
        );
    }

    #[test]
    fn every_bracket_is_named_for_the_type_it_holds() {
        use mongodb::bson::spec::BinarySubtype;
        use mongodb::bson::{Binary, DateTime, Regex, Timestamp};
        let cases: Vec<(Bson, &str)> = vec![
            (Bson::Int32(1), "number (int, long, double or decimal)"),
            (Bson::Null, "null"),
            (Bson::String("s".into()), "string"),
            (Bson::Document(doc! {"k": 1}), "document"),
            (Bson::Array(vec![Bson::Int32(1)]), "array"),
            (
                Bson::Binary(Binary {
                    subtype: BinarySubtype::Generic,
                    bytes: vec![1],
                }),
                "binData",
            ),
            (Bson::ObjectId(ObjectId::new()), "objectId"),
            (Bson::Boolean(true), "bool"),
            (Bson::DateTime(DateTime::from_millis(0)), "date"),
            (
                Bson::Timestamp(Timestamp {
                    time: 1,
                    increment: 1,
                }),
                "timestamp",
            ),
            (
                Bson::RegularExpression(Regex {
                    pattern: "a".into(),
                    options: String::new(),
                }),
                "regex",
            ),
            (Bson::MinKey, "minKey"),
            (Bson::MaxKey, "maxKey"),
            (Bson::Undefined, "other"),
        ];
        for (id, name) in cases {
            assert_eq!(bracket_name(bracket_of(&id)), name, "{id:?}");
        }
    }

    #[test]
    fn the_flat_id_label_follows_the_types_the_collection_holds() {
        let oid = Bson::ObjectId(ObjectId::new());
        let s = |v: &str| Bson::String(v.into());
        let ls = TypeFidelity::LogicalString;
        let number = "number (int, long, double or decimal)";
        let cases = [
            (&oid, &oid, ("objectid", TypeFidelity::Exact)),
            (&Bson::Int32(1), &Bson::Int64(9), (number, ls)),
            (&Bson::Double(1.5), &Bson::Int32(2), (number, ls)),
            (&s("a"), &s("z"), ("string", ls)),
            (&Bson::Int32(1), &s("1"), ("mixed", ls)),
            (&s("1"), &oid, ("mixed", ls)),
            (&Bson::MinKey, &Bson::MinKey, ("minKey", ls)),
            (&Bson::MinKey, &Bson::MaxKey, ("mixed", ls)),
        ];
        for (lo, hi, want) in cases {
            assert_eq!(flat_id_label(lo, hi), want, "{lo:?} .. {hi:?}");
        }
    }

    #[test]
    fn numeric_types_are_one_bracket() {
        let mut t = IdTypes::default();
        for id in [
            Bson::Int32(1),
            Bson::Int64(2),
            Bson::Double(3.5),
            Bson::Decimal128("4".parse().unwrap()),
        ] {
            t.admit("c", &id).unwrap();
        }
        assert_eq!(t.brackets("c"), vec![0]);
    }

    #[test]
    fn collections_are_kept_apart() {
        let mut t = IdTypes::default();
        t.admit("a", &Bson::Int32(1)).unwrap();
        t.admit("b", &Bson::String("1".into())).unwrap();
        assert_eq!(t.brackets("a").len(), 1);
        assert_eq!(t.brackets("b").len(), 1);
        assert_ne!(t.brackets("a"), t.brackets("b"));
    }
}

//! The `_id` BSON types a keyed MongoDB CDC collection has delivered, persisted in the checkpoint.

use crate::source::mongo::errors::Mongo as _;
use std::collections::{BTreeMap, BTreeSet};

use mongodb::bson::{Bson, Document, RawDocumentBuf, doc};

use crate::error::Result;
use crate::source::cdc::Position;
use crate::source::mongo::broken_text::{Reader, document};
use crate::source::mongo::{MongoSession, id_bracket};
use crate::types::TypeFidelity;

/// The checkpoint key holding the seen `_id` brackets per collection.
pub(crate) const CHECKPOINT_KEY: &str = "idt";

/// The bracket recorded for an `_id` type no keyset bracket covers.
const UNPLACED: u8 = u8::MAX;

/// The `_id` brackets seen per collection; numeric types share one bracket.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdTypes(BTreeMap<String, BTreeSet<u8>>);

/// The bracket of one `_id` value.
fn bracket_of(id: &Bson) -> u8 {
    id_bracket(id)
        .map(|b| seeded!("mongo-id-types-mixed-under-a-keyed-view", 0, b))
        .unwrap_or(UNPLACED)
}

/// The `rivet.native_type` and fidelity of the flat `_id` column of a collection whose lowest and highest `_id` are `lo` and `hi`.
pub(super) fn flat_id_label(lo: &Bson, hi: &Bson) -> (&'static str, TypeFidelity) {
    if seeded!("mongo-flat-id-label-fixed-objectid", true, false) {
        return ("objectid", TypeFidelity::Exact);
    }
    match (id_bracket(lo), id_bracket(hi)) {
        (Some(6), Some(6)) => ("objectid", TypeFidelity::Exact),
        (a, b) if a == b => (
            bracket_name(a.unwrap_or(UNPLACED)),
            TypeFidelity::LogicalString,
        ),
        _ => ("mixed", TypeFidelity::LogicalString),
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
        _ => "other",
    }
}

impl IdTypes {
    /// The set a checkpoint holds; a checkpoint without the key (or an unreadable one) holds none.
    pub fn from_checkpoint(v: &serde_json::Value) -> Self {
        let Some(map) = v.get(CHECKPOINT_KEY).and_then(serde_json::Value::as_object) else {
            return Self::default();
        };
        Self(
            map.iter()
                .map(|(coll, list)| {
                    let brackets = list
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(serde_json::Value::as_u64)
                        .filter_map(|b| u8::try_from(b).ok())
                        .collect();
                    (coll.clone(), brackets)
                })
                .collect(),
        )
    }

    /// `v` with this set under the checkpoint key; an empty set leaves `v` byte-identical.
    pub(crate) fn stamp_checkpoint(&self, mut v: serde_json::Value) -> serde_json::Value {
        if self.0.is_empty() {
            return v;
        }
        if let Some(obj) = v.as_object_mut() {
            obj.insert(
                CHECKPOINT_KEY.to_string(),
                serde_json::json!(
                    self.0
                        .iter()
                        .map(|(coll, set)| (coll.clone(), set.iter().collect::<Vec<_>>()))
                        .collect::<BTreeMap<_, _>>()
                ),
            );
        }
        v
    }

    /// Add `id`'s bracket to `collection` unless that makes the collection mixed, which refuses.
    pub fn admit(&mut self, collection: &str, id: &Bson) -> Result<()> {
        let mut set = self.0.get(collection).cloned().unwrap_or_default();
        set.insert(bracket_of(id));
        if set.len() > 1 {
            return Err(mixed_refusal(collection, &set));
        }
        self.0.insert(collection.to_string(), set);
        Ok(())
    }

    /// Add the brackets of `ids` to `collection`, refusing if the collection is then mixed.
    fn absorb(&mut self, collection: &str, ids: &[&Bson]) -> Result<()> {
        let set = self.0.entry(collection.to_string()).or_default();
        set.extend(ids.iter().map(|id| bracket_of(id)));
        match set.len() > 1 {
            true => Err(mixed_refusal(collection, set)),
            false => Ok(()),
        }
    }

    /// Refuse when the set already holds more than one bracket for `collection`.
    pub fn refuse_if_mixed(&self, collection: &str) -> Result<()> {
        match self.0.get(collection) {
            Some(set) if set.len() > 1 => Err(mixed_refusal(collection, set)),
            _ => Ok(()),
        }
    }

    /// The brackets seen for `collection`, for tests.
    #[cfg(test)]
    pub fn brackets(&self, collection: &str) -> Vec<u8> {
        self.0
            .get(collection)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }
}

/// The refusal of a keyed collection that holds `_id` values of more than one BSON type.
fn mixed_refusal(collection: &str, brackets: &BTreeSet<u8>) -> anyhow::Error {
    let types = brackets
        .iter()
        .map(|b| bracket_name(*b))
        .collect::<Vec<_>>()
        .join(", ");
    anyhow::Error::new(crate::error::CodedError::new(
        crate::error::codes::SOURCE_ID_TYPES_MIXED,
        format!(
            "mongodb collection `{collection}` holds `_id` values of more than one BSON type \
             ({types}), and its `load:` block keys the current-state view on the flat `_id` \
             column, which renders different types to the same text (int 1 and string \"1\" \
             both become \"1\"): the view would merge distinct documents and a delete of one \
             would remove the other. This run wrote no change of a second type. Load the \
             collection with `mode: full`, or make its `_id` values one BSON type, drop the \
             change-log table, delete the CDC checkpoint and re-run for a fresh snapshot \
             (loading mixed-type `_id` under a keyed load is tracked in #926)"
        ),
    ))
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

/// Admit one change's `_id` into `types` when its collection is keyed; other collections and keyless events pass.
pub(crate) fn admit_change(
    types: &mut IdTypes,
    keyed: &[String],
    collection: Option<&str>,
    document_key: Option<&Document>,
) -> Result<()> {
    match (collection, document_key.and_then(|k| k.get("_id"))) {
        (Some(coll), Some(id)) if keyed.iter().any(|k| k == coll) => types.admit(coll, id),
        _ => Ok(()),
    }
}

/// Refuse when a keyed collection already holds more than one `_id` type, read through `span_of` and from `known`.
pub(crate) fn guard_keyed(
    mut known: IdTypes,
    keyed: &[String],
    mut span_of: impl FnMut(&str) -> Result<Option<(Document, Document)>>,
) -> Result<IdTypes> {
    for collection in keyed {
        let span = match span_of(collection) {
            Ok(span) => span,
            Err(e) => {
                log::warn!(target: "rivet::source::mongo::id_types",
                    "mongodb cdc: could not read the `_id` range of `{collection}` to check it \
                     for mixed `_id` types ({e:#}); every change of the stream is still checked"
                );
                None
            }
        };
        let ends: Vec<&Bson> = span
            .iter()
            .flat_map(|(lo, hi)| [lo.get("_id"), hi.get("_id")])
            .flatten()
            .collect();
        known.absorb(collection, &ends)?;
    }
    Ok(known)
}

#[cfg(test)]
mod tests {
    use crate::error::Result;
    use crate::source::mongo::id_types::{
        CHECKPOINT_KEY, IdTypes, admit_change, bracket_name, bracket_of, flat_id_label,
        guard_keyed, keyed_tables,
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
        let ckpt = t.stamp_checkpoint(json!({"_data": "82", "rt": "0e", "ct": 7, "ord": 3}));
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
        assert_eq!(
            err.to_string(),
            "mongodb collection `c` holds `_id` values of more than one BSON type (number (int, \
             long, double or decimal), string), and its `load:` block keys the current-state \
             view on the flat `_id` column, which renders different types to the same text \
             (int 1 and string \"1\" both become \"1\"): the view would merge distinct \
             documents and a delete of one would remove the other. This run wrote no change of \
             a second type. Load the collection with `mode: full`, or make its `_id` values one \
             BSON type, drop the change-log table, delete the CDC checkpoint and re-run for a \
             fresh snapshot (loading mixed-type `_id` under a keyed load is tracked in #926)"
        );
    }

    fn span(lo: Bson, hi: Bson) -> Result<Option<(Document, Document)>> {
        Ok(Some((doc! { "_id": lo }, doc! { "_id": hi })))
    }

    #[test]
    fn a_keyed_collection_whose_ends_differ_in_type_is_refused() {
        let keyed = vec!["c".to_string()];
        let err = guard_keyed(IdTypes::default(), &keyed, |_| {
            span(Bson::Int32(1), Bson::String("1".into()))
        })
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
    }

    #[test]
    fn a_uniform_empty_or_unreadable_collection_is_admitted_and_recorded() {
        let keyed = vec!["c".to_string()];
        let uniform = guard_keyed(IdTypes::default(), &keyed, |_| {
            span(Bson::Int32(1), Bson::Int64(9))
        })
        .unwrap();
        assert_eq!(uniform.brackets("c"), vec![0]);
        let empty = guard_keyed(IdTypes::default(), &keyed, |_| Ok(None)).unwrap();
        assert!(empty.brackets("c").is_empty());
        let unreadable =
            guard_keyed(IdTypes::default(), &keyed, |_| Err(test_anyhow!("down"))).unwrap();
        assert!(unreadable.brackets("c").is_empty());
    }

    #[test]
    fn a_type_known_from_the_checkpoint_joins_the_server_ends() {
        let mut known = IdTypes::default();
        known.admit("c", &Bson::String("a".into())).unwrap();
        let keyed = vec!["c".to_string()];
        let err = guard_keyed(known, &keyed, |_| span(Bson::Int32(1), Bson::Int32(2))).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_ID_TYPES_MIXED", 5);
    }

    #[test]
    fn a_change_is_admitted_only_for_a_keyed_collection() {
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
            (Bson::MinKey, "other"),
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
            (&Bson::MinKey, &Bson::MinKey, ("other", ls)),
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

//! **Layer: Execution** — documents and change events as the server stores them.
//!
//! The driver reads a sub-document such as `{"$numberLong": "5"}` into a `Document` as the typed value it would name in extended JSON; its raw form does not.

use mongodb::bson::{Document, RawArrayBuf, RawDocument, RawDocumentBuf, Timestamp};
use mongodb::change_stream::event::{ChangeNamespace, OperationType, ResumeToken};
use serde::Deserialize;

use crate::source::mongo::broken_text::{Reader, document};

/// The document of `raw` field by field, a sub-document of `$` keys left a sub-document.
pub(crate) fn document_of(raw: &RawDocument) -> mongodb::error::Result<Document> {
    seeded!(
        "mongo-dollar-keys-read-as-types",
        mongodb::bson::from_slice(raw.as_bytes()).map_err(mongodb::error::Error::from),
        Document::try_from(raw).map_err(mongodb::error::Error::from)
    )
}

/// What rivet reads of a change event.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredEvent {
    #[serde(rename = "_id")]
    pub(crate) id: ResumeToken,
    pub(crate) operation_type: OperationType,
    pub(crate) ns: Option<ChangeNamespace>,
    pub(crate) to: Option<ChangeNamespace>,
    pub(crate) document_key: Option<RawDocumentBuf>,
    pub(crate) update_description: Option<Updated>,
    pub(crate) cluster_time: Option<Timestamp>,
    pub(crate) full_document: Option<RawDocumentBuf>,
    pub(crate) full_document_before_change: Option<RawDocumentBuf>,
}

impl StoredEvent {
    /// The collection that changed.
    pub(crate) fn collection(&self) -> &str {
        let ns = self.ns.as_ref();
        ns.and_then(|ns| ns.coll.as_deref()).unwrap_or_default()
    }

    /// The key of the document that changed, refused when its text is not UTF-8.
    pub(crate) fn key(&self) -> crate::error::Result<Option<Document>> {
        let key = self.document_key.as_ref();
        key.map(|raw| document(raw, Reader::Changes(self.collection())))
            .transpose()
    }
}

/// Which fields an update touched.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Updated {
    pub(crate) updated_fields: RawDocumentBuf,
    pub(crate) removed_fields: RawArrayBuf,
    pub(crate) truncated_arrays: Option<Vec<RawDocumentBuf>>,
}

#[cfg(test)]
mod tests {
    use mongodb::bson::{Bson, Document, RawDocumentBuf, doc};

    use crate::source::mongo::stored::{StoredEvent, document_of};

    /// Sub-documents whose first key names a type of extended JSON, well formed or not, alone or beside other fields.
    fn dollar_keys() -> Document {
        doc! {
            "int": { "$numberInt": "5" },
            "long": { "$numberLong": "5" },
            "long_beside": { "$numberLong": "5", "extra": "kept" },
            "beside_long": { "extra": "kept", "$numberLong": "5" },
            "long_bad": { "$numberLong": 5_i32 },
            "double": { "$numberDouble": "1.5" },
            "decimal": { "$numberDecimal": "1.50" },
            "decimal_bytes": { "$numberDecimalBytes": "x" },
            "oid": { "$oid": "507f1f77bcf86cd799439011" },
            "oid_bad": { "$oid": "zz" },
            "symbol": { "$symbol": "s" },
            "date": { "$date": "2020-01-01T00:00:00Z" },
            "date_long": { "$date": { "$numberLong": "5" } },
            "date_bad": { "$date": "no" },
            "binary": { "$binary": { "base64": "AAE=", "subType": "00" } },
            "uuid": { "$uuid": "00112233-4455-6677-8899-aabbccddeeff" },
            "code": { "$code": "f()", "$scope": { "a": 1_i32 } },
            "scope": { "$scope": { "a": 1_i32 } },
            "timestamp": { "$timestamp": { "t": 1_i32, "i": 2_i32 } },
            "regex": { "$regularExpression": { "pattern": "a", "options": "i" } },
            "pointer": { "$dbPointer": { "$ref": "a.b", "$id": { "$oid": "507f1f77bcf86cd799439011" } } },
            "max": { "$maxKey": 1_i32 },
            "min": { "$minKey": 1_i32 },
            "undefined": { "$undefined": true },
            "listed": [{ "$numberLong": "5" }, { "x": { "$date": "no" } }],
        }
    }

    /// `doc` as the bytes of the wire.
    fn raw(doc: &Document) -> RawDocumentBuf {
        RawDocumentBuf::from_document(doc).expect("its bytes")
    }

    #[test]
    fn a_sub_document_of_dollar_keys_is_read_as_the_sub_document_it_is() {
        for (key, value) in dollar_keys() {
            let nested = doc! { "_id": 1_i32, "v": value.clone() };
            assert_eq!(document_of(&raw(&nested)).expect(&key), nested, "{key}");
            if let Bson::Document(top) = value {
                assert_eq!(document_of(&raw(&top)).expect(&key), top, "{key}");
            }
        }
    }

    #[test]
    fn a_change_event_carries_its_documents_as_stored_and_ignores_what_an_update_set() {
        let stored = dollar_keys();
        let event = doc! {
            "_id": { "_data": "8200000001000000012B" },
            "operationType": "update",
            "ns": { "db": "shop", "coll": "orders" },
            "documentKey": { "_id": 7_i32 },
            "updateDescription": { "updatedFields": stored.clone(), "removedFields": ["gone"] },
            "fullDocument": stored.clone(),
            "fullDocumentBeforeChange": stored.clone(),
        };
        let event: StoredEvent =
            mongodb::bson::from_slice(raw(&event).as_bytes()).expect("an event");
        assert_eq!(event.collection(), "orders");
        assert_eq!(event.key().expect("it reads"), Some(doc! { "_id": 7_i32 }));
        assert_eq!(event.full_document, Some(raw(&stored)));
        assert_eq!(event.full_document_before_change, Some(raw(&stored)));
        let updated = event.update_description.expect("what it set");
        assert!(!updated.removed_fields.is_empty());
        assert!(!updated.updated_fields.is_empty() && updated.truncated_arrays.is_none());
    }
}

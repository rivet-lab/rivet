//! A stored text that is not UTF-8: where it is, and the refusal of the value.

use mongodb::bson::raw::ErrorKind::Utf8EncodingError;
use mongodb::bson::{Document, RawBsonRef, RawDocument};

use crate::error::{Code, Result, codes};
use crate::source::mongo::document_text::bson_of;
use crate::source::mongo::errors::Mongo as _;
use crate::source::mongo::id_to_string;
use crate::source::mongo::stored::document_of;

/// Where a document holds a text that is not UTF-8; a path names its fields without the places in a list, as the server's paths do.
#[derive(Debug, PartialEq, Eq)]
enum Broken {
    /// The value of the field at this path.
    Value(String),
    /// The name of a field of the document at this path, empty for the whole one.
    Name(String),
}

/// `name` under the document at `path`.
fn under(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_string()
    } else {
        format!("{path}.{name}")
    }
}

/// The first text inside `value`, which is at `path` and reads as a value, that is not UTF-8.
fn first_inside(value: RawBsonRef<'_>, path: &str) -> Option<Broken> {
    let scope = value.as_javascript_with_scope().map(|code| code.scope);
    let inner = value.as_document().or(scope);
    let in_document = inner.and_then(|doc| first_broken(doc, path));
    in_document.or_else(|| value.as_array().and_then(|list| first_listed(list, path)))
}

/// The first text of `doc`, which is at `path`, that is not UTF-8.
fn first_broken(doc: &RawDocument, path: &str) -> Option<Broken> {
    let broken = |e: &mongodb::bson::raw::Error| matches!(e.kind, Utf8EncodingError(_));
    for element in doc.iter_elements() {
        let element = match element {
            Ok(element) => element,
            Err(e) if !broken(&e) => return None,
            Err(e) => {
                return Some(match e.key() {
                    Some(key) => Broken::Value(under(path, key)),
                    None => Broken::Name(path.to_string()),
                });
            }
        };
        let at = under(path, element.key());
        let inner = match element.value() {
            Ok(value) => first_inside(value, &at),
            Err(e) => broken(&e).then_some(Broken::Value(at)),
        };
        if inner.is_some() {
            return inner;
        }
    }
    None
}

/// The first text of the list `items`, which is at `path`, that is not UTF-8.
fn first_listed(items: &mongodb::bson::RawArray, path: &str) -> Option<Broken> {
    for item in items {
        let inner = match item {
            Ok(value) => first_inside(value, path),
            Err(e) => {
                return matches!(e.kind, Utf8EncodingError(_))
                    .then(|| Broken::Value(path.to_string()));
            }
        };
        if inner.is_some() {
            return inner;
        }
    }
    None
}

/// Who refuses a text that is not UTF-8.
#[derive(Clone, Copy)]
pub(super) enum Reader<'a> {
    /// An export of this collection.
    Collection(&'a str),
    /// A change stream.
    Changes,
}

impl Reader<'_> {
    fn code(self) -> Code {
        match self {
            Self::Collection(_) => codes::SOURCE_VALUE_UNREPRESENTABLE,
            Self::Changes => codes::SOURCE_CDC_CELL_UNSUPPORTED,
        }
    }

    /// What delivers the rest of the document, or all of it once `broken` is corrected.
    fn remedy(self, broken: &Broken) -> String {
        match (self, broken) {
            (Self::Changes, _) => format!(
                "Correct the document at the source. The oplog still holds the old one: {}",
                crate::source::cdc::checkpoint_identity::RECOVER
            ),
            (Self::Collection(collection), Broken::Value(path)) if path != "_id" => format!(
                "Correct the document at the source, or export a view without the field: \
                 `db.createView(\"{collection}_readable\", \"{collection}\", [{{ $unset: \"{path}\" }}])`."
            ),
            (Self::Collection(_), _) => "Correct the document at the source.".to_string(),
        }
    }
}

/// `read`, its failure told as the refusal of the value of `raw` when a text in it is not UTF-8.
pub(super) fn readable<T>(raw: &RawDocument, reading: Reader<'_>, read: Result<T>) -> Result<T> {
    read.map_err(|e| {
        let found = seeded!("mongo-broken-text-unnamed", None, first_broken(raw, ""));
        let Some(broken) = found else {
            return e;
        };
        let place = match &broken {
            Broken::Value(path) => format!("field `{path}` holds a text that is not valid UTF-8"),
            Broken::Name(path) if path.is_empty() => {
                "the name of a field is not valid UTF-8".to_string()
            }
            Broken::Name(path) => format!("the name of a field of `{path}` is not valid UTF-8"),
        };
        let of = match raw.get("_id").map(|id| id.map(bson_of)) {
            Ok(Some(Ok(id))) => format!("document _id={}: ", id_to_string(Some(&id))),
            Ok(Some(Err(_)) | None) | Err(_) => String::new(),
        };
        crate::error::coded(
            reading.code(),
            format!(
                "mongodb: {of}{place}, so it has no JSON form, and rivet does not replace \
                 characters. {}",
                reading.remedy(&broken)
            ),
        )
    })
}

/// The document of `raw`, refused when a text in it is not UTF-8.
pub(super) fn document(raw: &RawDocument, reading: Reader<'_>) -> Result<Document> {
    readable(raw, reading, document_of(raw).mongo())
}

#[cfg(test)]
mod tests {
    use mongodb::bson::{RawDocument, doc};

    use crate::error::retry::{PERMANENT, classify_error};
    use crate::source::mongo::broken_text::{Reader, document};
    use crate::source::mongo::document_text::DocumentText;

    /// The bytes of `doc` with every `ZZ` made two bytes no UTF-8 text holds.
    fn broken(doc: &mongodb::bson::Document) -> Vec<u8> {
        let mut bytes = mongodb::bson::to_vec(doc).expect("its bytes");
        for at in 1..bytes.len() {
            if bytes[at - 1..=at] == *b"ZZ" {
                bytes[at - 1..=at].copy_from_slice(b"\xc3\x28");
            }
        }
        bytes
    }

    /// A text that is not UTF-8 is refused by the path of its field and the id of its document, wherever it is stored.
    #[test]
    fn a_text_that_is_not_utf8_is_refused_by_its_field() {
        use mongodb::bson::{Bson, JavaScriptCodeWithScope, Regex};
        let regex = |pattern: &str| {
            Bson::RegularExpression(Regex {
                pattern: pattern.into(),
                options: String::new(),
            })
        };
        let code = |code: &str, scope| {
            Bson::JavaScriptCodeWithScope(JavaScriptCodeWithScope {
                code: code.into(),
                scope,
            })
        };
        for (value, place) in [
            (doc! { "a": "ZZ" }, "field `a` holds"),
            (doc! { "a": { "b": "ZZ" } }, "field `a.b` holds"),
            (doc! { "a": ["x", { "b": "ZZ" }] }, "field `a.b` holds"),
            (doc! { "a": [["ZZ"]] }, "field `a` holds"),
            (doc! { "a": regex("ZZ") }, "field `a` holds"),
            (doc! { "a": Bson::Symbol("ZZ".into()) }, "field `a` holds"),
            (doc! { "a": code("ZZ", doc! {}) }, "field `a` holds"),
            (
                doc! { "a": code("f", doc! { "b": "ZZ" }) },
                "field `a.b` holds",
            ),
            (doc! { "ZZ": 1_i32 }, "the name of a field is not"),
            (
                doc! { "a": { "ZZ": 1_i32 } },
                "the name of a field of `a` is not",
            ),
        ] {
            let mut stored = doc! { "_id": 7_i32, "good": "x" };
            stored.extend(value);
            let bytes = broken(&stored);
            let raw = RawDocument::from_bytes(&bytes).expect("a document");
            let read = DocumentText::default().render(raw);
            for (reading, code) in [
                (
                    Reader::Collection("orders"),
                    "RIVET_SOURCE_VALUE_UNREPRESENTABLE",
                ),
                (Reader::Changes, "RIVET_SOURCE_CDC_CELL_UNSUPPORTED"),
            ] {
                assert!(read.is_err(), "{stored}");
                let refused = document(raw, reading).expect_err(place);
                crate::error::assert_coded(&refused, code, 5);
                assert_eq!(classify_error(&refused), PERMANENT);
                let said = format!("{refused:#}");
                assert!(said.contains("document _id=7: "), "{said}");
                assert!(said.contains(place), "{said}");
            }
        }
    }

    /// An id that is not UTF-8 offers no view, and a document that reads is read.
    #[test]
    fn a_broken_id_is_only_corrected_and_a_good_document_is_read() {
        let bytes = broken(&doc! { "_id": "ZZ" });
        let raw = RawDocument::from_bytes(&bytes).expect("a document");
        let said = format!("{:#}", document(raw, Reader::Collection("c")).unwrap_err());
        assert!(said.contains("mongodb: field `_id` holds"), "{said}");
        assert!(!said.contains("createView"), "{said}");
        let good = doc! { "_id": "a", "b": ["c"] };
        let bytes = mongodb::bson::to_vec(&good).expect("its bytes");
        let raw = RawDocument::from_bytes(&bytes).expect("a document");
        assert_eq!(document(raw, Reader::Changes).expect("it reads"), good);
    }
}

//! The extended JSON a document is delivered as, and the check that it reads back as the document.

use std::borrow::Cow;

use anyhow::OrCode as _;
use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, SchemaRef, i256};
use mongodb::bson::{Bson, Document, RawBsonRef, RawDocument, RawDocumentBuf};
use serde_json::Value;

use crate::config::{MongoConfig, MongoJsonMode};
use crate::error::{Result, codes};
use crate::source::mongo::errors::Mongo as _;
use crate::source::mongo::id_to_string;
use crate::source::mongo::stored::document_of;
use crate::source::value_checksum::{self, CellSource, ListElem};

/// The bytes a document's text starts with room for.
const TEXT_ROOM: usize = 1024;

/// How a document is written as text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DocumentText {
    /// Every value carries its type, where the relaxed form writes plain numbers.
    pub(crate) canonical: bool,
    /// Every text is read back and compared with its document.
    pub(crate) verify: bool,
}

impl DocumentText {
    /// What `source.mongo:` asks for.
    pub(crate) fn of(cfg: &MongoConfig) -> Self {
        Self {
            canonical: matches!(cfg.json, MongoJsonMode::Canonical),
            verify: cfg.verify_json,
        }
    }

    /// The text of `raw`, made from its bytes; the driver's reading of them is asked for a repeated key alone.
    pub(crate) fn render(self, raw: &RawDocument) -> Result<String> {
        let written = seeded!("mongo-dollar-keys-read-as-types", None, self.written(raw)?);
        let text = match written {
            Some(text) => text,
            None => {
                let kept = RawDocumentBuf::from_document(&document_of(raw).mongo()?);
                self.written(&kept.or_code(&codes::INTERNAL_SOURCE_INVARIANT)?)?
                    .ok_or_else(|| {
                        crate::error::coded(
                            codes::INTERNAL_SOURCE_INVARIANT,
                            "a document that was read repeats a key",
                        )
                    })?
            }
        };
        let text = seeded!(
            "mongo-document-text-altered",
            text.replace("true", "false"),
            text
        );
        if self.verify {
            self.reads_back(&document_of(raw).mongo()?, &text)?;
        }
        Ok(text)
    }

    /// The text of `raw` with every field it holds, or `None` when a document in it repeats a key.
    fn written(self, raw: &RawDocument) -> Result<Option<String>> {
        let mut text = Vec::with_capacity(TEXT_ROOM);
        if !self.write_document(raw, &mut text)? {
            return Ok(None);
        }
        let text = String::from_utf8(text).or_code(&codes::INTERNAL_SOURCE_INVARIANT)?;
        Ok(Some(text))
    }

    /// Appends the text of `doc` to `out`, its fields in their stored order; `false` when a key repeats.
    fn write_document(self, doc: &RawDocument, out: &mut Vec<u8>) -> Result<bool> {
        let mut keys = Vec::new();
        out.push(b'{');
        for field in doc {
            let (key, value) = field.map_err(mongodb::error::Error::from).mongo()?;
            if !keys.is_empty() {
                out.push(b',');
            }
            keys.push(key);
            json(key, out)?;
            out.push(b':');
            if !self.write_value(value, out)? {
                return Ok(false);
            }
        }
        out.push(b'}');
        let fields = keys.len();
        keys.sort_unstable();
        keys.dedup();
        Ok(keys.len() == fields)
    }

    /// Appends the text of `value` to `out`; a type JSON has no form for is written as the driver writes it.
    fn write_value(self, value: RawBsonRef<'_>, out: &mut Vec<u8>) -> Result<bool> {
        match value {
            RawBsonRef::Document(doc) => return self.write_document(doc, out),
            RawBsonRef::Array(items) => {
                out.push(b'[');
                for (i, item) in items.into_iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    let item = item.map_err(mongodb::error::Error::from).mongo()?;
                    if !self.write_value(item, out)? {
                        return Ok(false);
                    }
                }
                out.push(b']');
            }
            RawBsonRef::String(text) => json(text, out)?,
            RawBsonRef::Boolean(flag) => json(&flag, out)?,
            RawBsonRef::Null => json(&(), out)?,
            RawBsonRef::Int32(n) => self.write_number(n, true, value, out)?,
            RawBsonRef::Int64(n) => self.write_number(n, true, value, out)?,
            RawBsonRef::Double(n) => self.write_number(n, n.is_finite(), value, out)?,
            RawBsonRef::Decimal128(_)
            | RawBsonRef::ObjectId(_)
            | RawBsonRef::DateTime(_)
            | RawBsonRef::Timestamp(_)
            | RawBsonRef::Binary(_)
            | RawBsonRef::RegularExpression(_)
            | RawBsonRef::JavaScriptCode(_)
            | RawBsonRef::JavaScriptCodeWithScope(_)
            | RawBsonRef::Symbol(_)
            | RawBsonRef::DbPointer(_)
            | RawBsonRef::Undefined
            | RawBsonRef::MinKey
            | RawBsonRef::MaxKey => self.write_driver_form(value, out)?,
        }
        Ok(true)
    }

    /// Appends the number `n` of `value`: as JSON has it when it is `finite` and the text is relaxed, else as the driver writes it.
    fn write_number(
        self,
        n: impl serde::Serialize,
        finite: bool,
        value: RawBsonRef<'_>,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        if self.canonical || !finite {
            return self.write_driver_form(value, out);
        }
        json(&n, out)
    }

    /// Appends `value` to `out` as the driver writes it.
    fn write_driver_form(self, value: RawBsonRef<'_>, out: &mut Vec<u8>) -> Result<()> {
        json(&self.driver_form(bson_of(value)?), out)
    }

    /// `value` in the form the driver gives it.
    fn driver_form(self, value: Bson) -> Value {
        if self.canonical {
            value.into_canonical_extjson()
        } else {
            value.into_relaxed_extjson()
        }
    }

    /// Refuses `text` when an extended JSON reader takes another document from it than `doc`.
    fn reads_back(self, doc: &Document, text: &str) -> Result<()> {
        let read = serde_json::from_str(text).unwrap_or(Value::Null);
        let Some(place) = self.first_difference(doc, &read) else {
            return Ok(());
        };
        let id = id_to_string(doc.get("_id"));
        crate::rivet_bail!(
            codes::INTERNAL_VALUE_CONVERTER,
            "mongodb: document _id={id}: {place} reads back from its JSON text as another value"
        );
    }

    /// Where `read` differs from `doc`, or `None` when they are the same document; a stored field named like a type (`$numberLong`) is a field.
    fn first_difference(self, doc: &Document, read: &Value) -> Option<String> {
        let Value::Object(read) = read else {
            return Some("the document".to_string());
        };
        let same = |key: &str, value| read.get(key).is_some_and(|r| self.same(value, r));
        if let Some((key, _)) = doc.iter().find(|(key, value)| !same(key, value)) {
            return Some(format!("field '{key}'"));
        }
        (read.len() != doc.len()).then(|| "the document".to_string())
    }

    /// Whether `read` is the text of `source`.
    fn same(self, source: &Bson, read: &Value) -> bool {
        match (source, read) {
            (Bson::Document(a), b) => self.first_difference(a, b).is_none(),
            (Bson::Array(a), Value::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| self.same(a, b))
            }
            (Bson::JavaScriptCodeWithScope(a), Value::Object(b)) => {
                let scope = b.get("$scope").unwrap_or(&Value::Null);
                b.get("$code").and_then(Value::as_str) == Some(a.code.as_str())
                    && self.first_difference(&a.scope, scope).is_none()
            }
            (a, b) => Bson::try_from(b.clone()).is_ok_and(|b| self.same_scalar(a, &b)),
        }
    }

    /// Whether `read` is the value `source`; the relaxed form does not keep the width of an integer.
    fn same_scalar(self, source: &Bson, read: &Bson) -> bool {
        match (source, read) {
            (Bson::Double(a), Bson::Double(b)) => {
                a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan())
            }
            (Bson::Int64(a), Bson::Int32(b)) => !self.canonical && *a == i64::from(*b),
            (Bson::Decimal128(a), Bson::Decimal128(b)) => a.to_string() == b.to_string(),
            (Bson::RegularExpression(a), Bson::RegularExpression(b)) => {
                a.pattern == b.pattern && sorted(&a.options) == sorted(&b.options)
            }
            (a, b) => a == b,
        }
    }
}

/// The driver's value of `raw`.
pub(super) fn bson_of(raw: RawBsonRef<'_>) -> Result<Bson> {
    let read = Bson::try_from(raw.to_raw_bson());
    read.map_err(mongodb::error::Error::from).mongo()
}

/// Appends `value` as JSON to `out`.
fn json<T: serde::Serialize + ?Sized>(value: &T, out: &mut Vec<u8>) -> Result<()> {
    serde_json::to_writer(out, value).or_code(&codes::INTERNAL_SOURCE_INVARIANT)
}

/// The option letters of a regular expression in order, as its text lists them.
fn sorted(options: &str) -> Vec<char> {
    let mut letters: Vec<char> = options.chars().collect();
    letters.sort_unstable();
    letters
}

/// One document a batch holds.
pub(super) struct Row {
    /// The text of the `_id`.
    pub(super) id: String,
    /// The type of the `_id`, for a read whose rows carry it.
    pub(super) id_type: Option<&'static str>,
    pub(super) document: String,
}

impl Row {
    /// The cells of the row, in the order of the columns.
    pub(super) fn cells(&self) -> impl Iterator<Item = &str> {
        let id_type = self.id_type.into_iter();
        std::iter::once(self.id.as_str())
            .chain(id_type)
            .chain(std::iter::once(self.document.as_str()))
    }
}

/// The rows a batch was built from, as the value checksum reads them.
pub(super) struct MongoCellSource<'a>(pub(super) &'a [Row]);

impl MongoCellSource<'_> {
    /// Refuses `batch` when a column of it holds another text than the one held.
    pub(super) fn verify(&self, batch: &RecordBatch, schema: &SchemaRef) -> Result<()> {
        let source = value_checksum::source_checksums(schema, self);
        let built = value_checksum::arrow_batch_checksums(batch);
        value_checksum::verify(&source, &built, schema)
    }
}

impl CellSource for MongoCellSource<'_> {
    fn num_rows(&self) -> usize {
        self.0.len()
    }

    fn utf8(&self, col: usize, row: usize) -> Option<Cow<'_, [u8]>> {
        let cell = self.0.get(row)?.cells().nth(col)?;
        Some(Cow::Borrowed(cell.as_bytes()))
    }

    fn int16(&self, _col: usize, _row: usize) -> Option<i16> {
        None
    }

    fn int32(&self, _col: usize, _row: usize) -> Option<i32> {
        None
    }

    fn int64(&self, _col: usize, _row: usize) -> Option<i64> {
        None
    }

    fn uint64(&self, _col: usize, _row: usize) -> Option<u64> {
        None
    }

    fn float32(&self, _col: usize, _row: usize) -> Option<f32> {
        None
    }

    fn float64(&self, _col: usize, _row: usize) -> Option<f64> {
        None
    }

    fn decimal128(&self, _col: usize, _row: usize, _scale: i8) -> Option<i128> {
        None
    }

    fn date32(&self, _col: usize, _row: usize) -> Option<i32> {
        None
    }

    fn ts_micros(&self, _col: usize, _row: usize) -> Option<i64> {
        None
    }

    fn boolean(&self, _col: usize, _row: usize) -> Option<bool> {
        None
    }

    fn binary(&self, _col: usize, _row: usize) -> Option<Cow<'_, [u8]>> {
        None
    }

    fn time64_micros(&self, _col: usize, _row: usize) -> Option<i64> {
        None
    }

    fn fixed_binary(&self, _col: usize, _row: usize) -> Option<Cow<'_, [u8]>> {
        None
    }

    fn decimal256(&self, _col: usize, _row: usize, _scale: i8) -> Option<i256> {
        None
    }

    fn list(&self, _col: usize, _row: usize, _elem: &DataType) -> Option<Vec<ListElem>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use crate::source::mongo::stored::document_of;
    use mongodb::bson::RawDocumentBuf;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{Field, Schema};
    use mongodb::bson::oid::ObjectId;
    use mongodb::bson::spec::BinarySubtype;
    use mongodb::bson::{Binary, DateTime, JavaScriptCodeWithScope, Regex, Timestamp, bson, doc};

    use crate::config::{MongoConfig, MongoJsonMode};
    use crate::error::Result;
    use crate::source::mongo::document_text::{DocumentText, MongoCellSource, Row};
    use crate::source::value_checksum::CellSource;
    use arrow::array::RecordBatch;
    use arrow::datatypes::{DataType, SchemaRef};
    use mongodb::bson::{Bson, Document};
    use serde_json::Value;

    const RELAXED: DocumentText = DocumentText {
        canonical: false,
        verify: true,
    };
    const CANONICAL: DocumentText = DocumentText {
        canonical: true,
        verify: true,
    };

    impl DocumentText {
        /// The text of `doc` as the server stores it.
        fn of_document(self, doc: &Document) -> Result<String> {
            self.render(&RawDocumentBuf::from_document(doc).expect("its bytes"))
        }
    }

    /// The code `outcome` refuses with, or `None`.
    fn refusal<T>(outcome: Result<T>) -> Option<&'static str> {
        crate::error::error_code(&outcome.err()?)
    }

    /// A value of every BSON type, the numbers at their edges.
    fn every_type() -> Document {
        let doubles = [0.1, -0.0, 5.0, 1e300, 5e-324, f64::MAX, 0.1 + 0.2];
        let specials = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
        let dates = [-62_135_596_800_000, -1, 0, 1_709_209_815_123, i64::MAX];
        let decimals = ["1E+3", "0.10", "-1.5E-6143", "NaN", "Infinity"];
        let decimals = decimals.map(|d| Bson::Decimal128(d.parse().expect("a Decimal128")));
        doc! {
            "_id": ObjectId::from_bytes([7; 12]),
            "doubles": doubles.to_vec(),
            "specials": specials.to_vec(),
            "ints": [i32::MIN, 0, i32::MAX],
            "longs": [i64::MIN, 0_i64, 5_i64, 9_007_199_254_740_993_i64, i64::MAX],
            "decimals": decimals.to_vec(),
            "dates": dates.map(DateTime::from_millis).to_vec(),
            "texts": ["", "a\"\\\u{0}\u{1F600}\u{2028}", "$date"],
            "flags": [true, false, Bson::Null, Bson::Undefined, Bson::MinKey, Bson::MaxKey],
            "raw": Binary { subtype: BinarySubtype::Uuid, bytes: vec![9; 16] },
            "own": Binary { subtype: BinarySubtype::UserDefined(0x81), bytes: vec![] },
            "regex": Regex { pattern: "a/b".into(), options: "xi".into() },
            "code": Bson::JavaScriptCode("f()".into()),
            "scoped": JavaScriptCodeWithScope { code: "g()".into(), scope: doc! { "n": 5_i64 } },
            "symbol": Bson::Symbol("s".into()),
            "at": Timestamp { time: u32::MAX, increment: 1 },
            "nested": { "deep": [{ "n": 1_i64 }, []], "": 1 },
            "ref": { "$ref": "users", "$id": 5_i64 },
        }
    }

    #[test]
    fn a_document_of_every_type_reads_back_in_both_forms() {
        for text in [RELAXED, CANONICAL] {
            assert_eq!(refusal(text.of_document(&every_type())), None, "{text:?}");
        }
    }

    /// The written text is, byte for byte, what the driver's own JSON tree of the document prints.
    #[test]
    fn the_text_is_the_one_the_driver_makes() {
        let dollar = doc! { "z": { "$numberLong": "5" }, "a": { "$date": "no", "x": [{}] } };
        for doc in [every_type(), dollar, doc! {}] {
            for text in [RELAXED, CANONICAL] {
                let tree = text.driver_form(Bson::Document(doc.clone()));
                assert_eq!(text.of_document(&doc).expect("a text"), tree.to_string());
            }
        }
    }

    /// Bytes that repeat a key, at the top or deeper, give the text of the document the driver reads from them.
    #[test]
    fn a_repeated_key_is_delivered_once() {
        let twice = |first: i32, last: i32| {
            let mut raw = RawDocumentBuf::new();
            for (key, n) in [("a", first), ("b", 0), ("a", last)] {
                raw.append(key, n);
            }
            raw
        };
        let mut nested = RawDocumentBuf::new();
        nested.append("in", twice(1, 2));
        let mut listed = mongodb::bson::RawArrayBuf::new();
        listed.push(twice(3, 4));
        nested.append("list", listed);
        for text in [RELAXED, CANONICAL] {
            for raw in [twice(5, 6), nested.clone()] {
                let read = document_of(&raw).expect("a document");
                let tree = text.driver_form(Bson::Document(read));
                assert_eq!(text.render(&raw).expect("a text"), tree.to_string());
            }
        }
        assert_eq!(
            RELAXED.render(&twice(5, 6)).expect("a text"),
            r#"{"a":6,"b":0}"#
        );
    }

    #[test]
    fn a_stored_field_named_like_a_type_reads_back_as_a_field() {
        let doc = doc! {
            "_id": 1,
            "long": { "$numberLong": "5" },
            "beside": { "$numberLong": "5", "extra": "kept" },
            "broken": { "$date": "no" },
            "listed": [{ "$oid": "zz" }],
            "scoped": JavaScriptCodeWithScope { code: "f()".into(), scope: doc! { "$date": "no" } },
        };
        for text in [RELAXED, CANONICAL] {
            assert_eq!(refusal(text.of_document(&doc)), None, "{text:?}");
        }
        let lost = r#"{"_id":1,"beside":{"$numberLong":"5"}}"#;
        let beside = doc! { "_id": 1, "beside": { "$numberLong": "5", "extra": "kept" } };
        assert!(RELAXED.reads_back(&beside, lost).is_err());
    }

    #[test]
    fn doubles_of_every_length_read_back_to_the_last_bit() {
        let mut bits = 0x3ff0_0000_0000_0001_u64;
        for _ in 0..20_000 {
            bits = bits.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let value = f64::from_bits(bits);
            RELAXED
                .of_document(&doc! { "_id": 1, "v": value })
                .unwrap_or_else(|e| panic!("{value:e}: {e}"));
        }
    }

    #[test]
    fn a_text_of_another_document_is_refused_and_names_the_field() {
        let doc = doc! { "_id": 7, "v": 1, "s": "x", "l": [1, 2] };
        for (text, place) in [
            (r#"{"_id":7,"v":2,"s":"x","l":[1,2]}"#, "field 'v'"),
            (r#"{"_id":7,"v":"1","s":"x","l":[1,2]}"#, "field 'v'"),
            (r#"{"_id":7,"v":1.0,"s":"x","l":[1,2]}"#, "field 'v'"),
            (r#"{"_id":7,"v":1,"l":[1,2]}"#, "field 's'"),
            (r#"{"_id":7,"v":1,"s":"x","l":[2,1]}"#, "field 'l'"),
            (r#"{"_id":7,"v":1,"s":"x","l":[1]}"#, "field 'l'"),
            (r#"{"_id":7,"v":1,"s":"x","l":[1,2],"n":0}"#, "the document"),
            ("[]", "the document"),
            ("{", "the document"),
        ] {
            let refused = RELAXED.reads_back(&doc, text).expect_err(text);
            let code = crate::error::error_code(&refused);
            assert_eq!(code, Some("RIVET_INTERNAL_VALUE_CONVERTER"), "{text}");
            let said = refused.to_string();
            assert!(said.contains("_id=7") && said.contains(place), "{said}");
        }
    }

    #[test]
    fn the_width_of_an_integer_counts_in_the_canonical_form_only() {
        let long = Bson::Int64(5);
        assert!(RELAXED.same(&long, &Value::from(5)));
        assert!(!RELAXED.same(&long, &Value::from(6)));
        assert!(!CANONICAL.same(&long, &Value::from(5)));
    }

    #[test]
    fn values_that_only_look_alike_are_told_apart() {
        let code = |code: &str, n: i32| {
            let (code, scope) = (code.to_string(), doc! { "n": n });
            Bson::JavaScriptCodeWithScope(JavaScriptCodeWithScope { code, scope })
        };
        let regex = |pattern: &str, options: &str| {
            let (pattern, options) = (pattern.to_string(), options.to_string());
            Bson::RegularExpression(Regex { pattern, options })
        };
        let decimal = |text: &str| Bson::Decimal128(text.parse().expect("a Decimal128"));
        for (a, b) in [
            (Bson::Double(0.0), Bson::Double(-0.0)),
            (Bson::Double(f64::NAN), Bson::Double(1.0)),
            (Bson::Double(1.0), Bson::Double(f64::NAN)),
            (decimal("1.0"), decimal("1.00")),
            (code("f", 1), code("g", 1)),
            (code("f", 1), code("f", 2)),
            (regex("a", "i"), regex("b", "i")),
            (regex("a", "i"), regex("a", "m")),
            (bson!({ "a": 1 }), bson!({ "b": 1 })),
        ] {
            let text = b.clone().into_canonical_extjson();
            assert!(!RELAXED.same(&a, &text), "{a:?} {b:?}");
        }
    }

    #[test]
    fn the_setting_and_the_form_are_taken_from_the_config() {
        let canonical = MongoConfig {
            json: MongoJsonMode::Canonical,
            ..MongoConfig::default()
        };
        let verify = MongoConfig {
            verify_json: true,
            ..MongoConfig::default()
        };
        let of = |cfg: &MongoConfig| {
            let text = DocumentText::of(cfg);
            (text.canonical, text.verify)
        };
        assert_eq!(of(&MongoConfig::default()), (false, false));
        assert_eq!(of(&canonical), (true, false));
        assert_eq!(of(&verify), (false, true));
    }

    /// A held row of these cells.
    fn row(id: &str, id_type: Option<&'static str>, document: &str) -> Row {
        Row {
            id: id.to_string(),
            id_type,
            document: document.to_string(),
        }
    }

    /// The type of an `_id` stands between it and the document, where the row carries one.
    #[test]
    fn a_row_gives_its_cells_in_the_order_of_the_columns() {
        let cells = |row: Row| row.cells().map(str::to_string).collect::<Vec<_>>();
        assert_eq!(cells(row("1", None, "{}")), ["1", "{}"]);
        assert_eq!(cells(row("1", Some("string"), "{}")), ["1", "string", "{}"]);
    }

    #[test]
    fn a_document_has_no_cell_of_another_type_or_place() {
        let held = [row("1", None, "{}")];
        let cells = MongoCellSource(&held);
        assert!(cells.utf8(1, 0).is_some_and(|text| *text == *b"{}"));
        assert!(cells.utf8(2, 0).is_none() && cells.utf8(0, 1).is_none());
        assert!(cells.int16(0, 0).is_none() && cells.int32(0, 0).is_none());
        assert!(cells.int64(0, 0).is_none() && cells.uint64(0, 0).is_none());
        assert!(cells.float32(0, 0).is_none() && cells.float64(0, 0).is_none());
        assert!(cells.decimal128(0, 0, 0).is_none() && cells.decimal256(0, 0, 0).is_none());
        assert!(cells.date32(0, 0).is_none() && cells.ts_micros(0, 0).is_none());
        assert!(cells.boolean(0, 0).is_none() && cells.time64_micros(0, 0).is_none());
        assert!(cells.binary(0, 0).is_none() && cells.fixed_binary(0, 0).is_none());
        assert!(cells.list(0, 0, &DataType::Utf8).is_none());
    }

    #[test]
    fn a_batch_is_refused_beside_other_ids_or_texts() {
        let held = [row("1", None, "{}"), row("2", None, "[]")];
        let field = |name| Field::new(name, DataType::Utf8, false);
        let schema: SchemaRef = Arc::new(Schema::new(vec![field("_id"), field("document")]));
        let said = |ids: [&str; 2], docs: [&str; 2]| {
            let column = |c: [&str; 2]| -> ArrayRef { Arc::new(StringArray::from(c.to_vec())) };
            let columns = vec![column(ids), column(docs)];
            let batch = RecordBatch::try_new(schema.clone(), columns).expect("a batch");
            refusal(MongoCellSource(&held).verify(&batch, &schema))
        };
        let changed = Some("RIVET_INTERNAL_VALUE_CONVERTER");
        assert_eq!(said(["1", "2"], ["{}", "[]"]), None);
        assert_eq!(said(["1", "3"], ["{}", "[]"]), changed);
        assert_eq!(said(["1", "2"], ["{}", "{}"]), changed);
    }
}

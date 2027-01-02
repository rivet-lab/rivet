//! Avro object container files, as far as Iceberg uses them: records written and read by the schema in the file's header.

use std::io::{Read as _, Write as _};

use anyhow::{Context as _, OrCode as _, Result};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

use crate::error::codes;

/// The four bytes a container begins with.
const MAGIC: &[u8; 4] = b"Obj\x01";

/// The length of the marker between blocks.
const SYNC: usize = 16;

/// How deep a schema may nest before it is refused.
const DEEPEST: usize = 16;

/// The refusal of a file that is not what its format says.
fn broken<T>(why: &str) -> Result<T> {
    rivet_bail!(
        codes::LOAD_MANIFEST_INCONSISTENT,
        "a manifest file of the Iceberg table cannot be read: {why}"
    )
}

/// The error of a record the schema has no form for.
fn unwritable<T>(schema: &Value) -> Result<T> {
    rivet_bail!(
        codes::INTERNAL_LOAD_INVARIANT,
        "a manifest field does not fit its Avro type {schema}"
    )
}

/// Append `n` as Avro writes an integer: its sign moved to the lowest bit, seven bits a byte.
fn put_long(out: &mut Vec<u8>, n: i64) {
    let mut left = (n.cast_unsigned() << 1) ^ (n >> 63).cast_unsigned();
    loop {
        let [low, ..] = (left & 0x7f).to_le_bytes();
        left >>= 7;
        if left == 0 {
            return out.push(low);
        }
        out.push(low | 0x80);
    }
}

/// Append `bytes` after their length.
fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    put_long(
        out,
        i64::try_from(bytes.len()).or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED)?,
    );
    out.extend_from_slice(bytes);
    Ok(())
}

/// Append `value` in the form `schema` gives it.
fn put(out: &mut Vec<u8>, schema: &Value, value: &Value) -> Result<()> {
    if let Some(branches) = schema.as_array() {
        let fits = |b: &&Value| (b.as_str() == Some("null")) == value.is_null();
        let found = (0_i64..).zip(branches).find(|(_, b)| fits(b));
        let Some((nth, branch)) = found else {
            return unwritable(schema);
        };
        put_long(out, nth);
        return put(out, branch, value);
    }
    let kind = schema.as_str().or_else(|| schema["type"].as_str());
    match (kind, value) {
        (Some("null"), Value::Null) => {}
        (Some("int" | "long"), Value::Number(n)) => match n.as_i64() {
            Some(n) => put_long(out, n),
            None => return unwritable(schema),
        },
        (Some("string"), Value::String(s)) => put_bytes(out, s.as_bytes())?,
        (Some("fixed"), Value::String(s)) => {
            let size = schema["size"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok());
            let bytes: std::result::Result<Vec<u8>, _> = s.chars().map(u8::try_from).collect();
            let bytes = bytes.or_code(&codes::INTERNAL_LOAD_INVARIANT)?;
            let negative = bytes.first().is_some_and(|b| b & 0x80 != 0);
            let fill = if negative { 0xff } else { 0 };
            let missing = size.unwrap_or(0).checked_sub(bytes.len());
            let Some(missing) = missing else {
                return unwritable(schema);
            };
            out.extend(std::iter::repeat_n(fill, missing));
            out.extend_from_slice(&bytes);
        }
        (Some("boolean"), Value::Bool(b)) => out.push(u8::from(*b)),
        (Some("bytes"), Value::String(s)) => {
            let bytes: std::result::Result<Vec<u8>, _> = s.chars().map(u8::try_from).collect();
            put_bytes(out, &bytes.or_code(&codes::INTERNAL_LOAD_INVARIANT)?)?;
        }
        (Some("array"), Value::Array(items)) => {
            if !items.is_empty() {
                put_long(
                    out,
                    i64::try_from(items.len()).or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED)?,
                );
            }
            for item in items {
                put(out, &schema["items"], item)?;
            }
            put_long(out, 0);
        }
        (Some("record"), Value::Object(record)) => {
            for field in schema["fields"].as_array().into_iter().flatten() {
                let name = field["name"].as_str().unwrap_or_default();
                let held = record.get(name).unwrap_or(&Value::Null);
                put(out, &field["type"], held).with_context(|| format!("field `{name}`"))?;
            }
        }
        _ => return unwritable(schema),
    }
    Ok(())
}

/// `records` as a container of `schema` with `notes` in its header.
pub(super) fn write<T: Serialize>(
    schema: &str,
    notes: &[(&str, &str)],
    records: &[T],
) -> Result<Vec<u8>> {
    let tree: Value = serde_json::from_str(schema).or_code(&codes::INTERNAL_LOAD_INVARIANT)?;
    let mut block = Vec::new();
    for record in records {
        let record = serde_json::to_value(record).or_code(&codes::INTERNAL_LOAD_INVARIANT)?;
        put(&mut block, &tree, &record)?;
    }
    let size = |n: usize| i64::try_from(n).or_code(&codes::LOAD_FILE_LIMIT_EXCEEDED);
    let mut out = MAGIC.to_vec();
    let own = [("avro.schema", schema), ("avro.codec", "deflate")];
    put_long(&mut out, size(own.len() + notes.len())?);
    for (key, value) in own.iter().chain(notes) {
        put_bytes(&mut out, key.as_bytes())?;
        put_bytes(&mut out, value.as_bytes())?;
    }
    put_long(&mut out, 0);
    let sync = uuid::Uuid::new_v4().into_bytes();
    out.extend_from_slice(&sync);
    if !records.is_empty() {
        let level = flate2::Compression::default();
        let mut packed = flate2::write::DeflateEncoder::new(Vec::new(), level);
        let packed = packed
            .write_all(&block)
            .and_then(|()| packed.finish())
            .or_code(&codes::RUN_PART_NOT_WRITTEN)?;
        put_long(&mut out, size(records.len())?);
        put_bytes(&mut out, &packed)?;
        out.extend_from_slice(&sync);
    }
    Ok(out)
}

/// The bytes not read yet.
struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    /// The next `n` bytes.
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        match self.0.split_at_checked(n) {
            Some((taken, rest)) => {
                self.0 = rest;
                Ok(taken)
            }
            None => broken("it ends inside a value"),
        }
    }

    /// The next integer.
    fn long(&mut self) -> Result<i64> {
        let mut n: u64 = 0;
        for shift in (0..64).step_by(7) {
            let byte = u64::from(self.take(1)?.first().copied().unwrap_or_default());
            n |= (byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok((n >> 1).cast_signed() ^ -(n & 1).cast_signed());
            }
        }
        broken("an integer is longer than ten bytes")
    }

    /// The next value written after its length.
    fn bytes(&mut self) -> Result<&'a [u8]> {
        match usize::try_from(self.long()?) {
            Ok(n) => self.take(n),
            Err(_) => broken("a length is negative"),
        }
    }

    /// The next text.
    fn text(&mut self) -> Result<String> {
        Ok(std::str::from_utf8(self.bytes()?)
            .or_code(&codes::LOAD_MANIFEST_INCONSISTENT)?
            .to_string())
    }

    /// `each` for every item of an array or a map.
    fn items(&mut self, mut each: impl FnMut(&mut Self) -> Result<()>) -> Result<()> {
        loop {
            let count = self.long()?;
            if count == 0 {
                return Ok(());
            }
            if count < 0 {
                self.long()?;
            }
            for _ in 0..count.unsigned_abs() {
                each(self)?;
            }
        }
    }

    /// The next value of type `schema`; one no field of rivet reads comes as NULL.
    fn value(&mut self, schema: &Value, depth: usize) -> Result<Value> {
        if depth > DEEPEST {
            return broken("its schema nests too deep");
        }
        if let Some(branches) = schema.as_array() {
            let nth = usize::try_from(self.long()?).ok();
            return match nth.and_then(|n| branches.get(n)) {
                Some(branch) => self.value(branch, depth + 1),
                None => broken("a value is of no branch of its union"),
            };
        }
        let Some(kind) = schema.as_str() else {
            return self.nested(schema, depth);
        };
        Ok(match kind {
            "null" => Value::Null,
            "boolean" => json!(self.take(1)? != [0]),
            "int" | "long" => json!(self.long()?),
            "string" => Value::String(self.text()?),
            "float" => self.take(4).map(|_| Value::Null)?,
            "double" => self.take(8).map(|_| Value::Null)?,
            "bytes" => Value::String(self.bytes()?.iter().map(|b| char::from(*b)).collect()),
            _ => return broken("its schema names a type rivet does not read"),
        })
    }

    /// The next value of a type written as an object.
    fn nested(&mut self, schema: &Value, depth: usize) -> Result<Value> {
        match schema["type"].as_str() {
            Some("record") => {
                let mut record = Map::new();
                for field in schema["fields"].as_array().into_iter().flatten() {
                    let name = field["name"].as_str().unwrap_or_default().to_string();
                    record.insert(name, self.value(&field["type"], depth + 1)?);
                }
                Ok(Value::Object(record))
            }
            Some("array") => {
                let mut items = Vec::new();
                self.items(|i| {
                    items.push(i.value(&schema["items"], depth + 1)?);
                    Ok(())
                })?;
                Ok(Value::Array(items))
            }
            Some("map") => {
                self.items(|i| {
                    i.bytes()?;
                    i.value(&schema["values"], depth + 1).map(drop)
                })?;
                Ok(Value::Null)
            }
            Some("fixed") => {
                let size = schema["size"]
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok());
                let bytes = self.take(size.unwrap_or(usize::MAX))?;
                Ok(Value::String(
                    bytes.iter().map(|b| char::from(*b)).collect(),
                ))
            }
            _ => self.value(&schema["type"], depth + 1),
        }
    }
}

/// The records of the container `file`.
pub(super) fn read<T: DeserializeOwned>(file: &[u8]) -> Result<Vec<T>> {
    let mut input = Input(file);
    if input.take(MAGIC.len())? != MAGIC {
        return broken("it is not an Avro file");
    }
    let mut notes = std::collections::HashMap::new();
    input.items(|i| {
        let key = i.text()?;
        notes.insert(key, i.bytes()?);
        Ok(())
    })?;
    let schema: Value = serde_json::from_slice(notes.get("avro.schema").copied().unwrap_or(b""))
        .or_code(&codes::LOAD_MANIFEST_INCONSISTENT)?;
    let packed = match notes.get("avro.codec").copied() {
        None | Some(b"null") => false,
        Some(b"deflate") => true,
        Some(_) => return broken("it is compressed by a codec rivet does not read"),
    };
    let sync = input.take(SYNC)?;
    let mut out = Vec::new();
    while !input.0.is_empty() {
        let count = input.long()?;
        let body = input.bytes()?;
        let mut plain = Vec::new();
        if packed {
            flate2::read::DeflateDecoder::new(body)
                .read_to_end(&mut plain)
                .or_code(&codes::LOAD_MANIFEST_INCONSISTENT)?;
        }
        let mut block = Input(if packed { &plain } else { body });
        for _ in 0..count {
            let record = block.value(&schema, 0)?;
            out.push(serde_json::from_value(record).or_code(&codes::LOAD_MANIFEST_INCONSISTENT)?);
        }
        if input.take(SYNC)? != sync || !block.0.is_empty() {
            return broken("a block does not end where it says");
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::iceberg::avro::container::{
        DEEPEST, Input, MAGIC, SYNC, put_bytes, put_long, read, write,
    };

    /// An integer is read back over the whole range, in the bytes the Avro specification gives.
    #[test]
    fn an_integer_is_read_back() {
        for (n, bytes) in [
            (0, &[0][..]),
            (-1, &[1]),
            (1, &[2]),
            (-64, &[0x7f]),
            (64, &[0x80, 1]),
        ] {
            let mut out = Vec::new();
            put_long(&mut out, n);
            assert_eq!(out, bytes, "{n}");
        }
        for n in [i64::MIN, i64::MAX, -12_345_678_901] {
            let mut out = Vec::new();
            put_long(&mut out, n);
            assert_eq!(Input(&out).long().unwrap(), n);
        }
    }

    /// A file cut short or with a changed marker is refused, never read as fewer records.
    #[test]
    fn a_damaged_file_is_refused() {
        let schema = r#"{"type":"record","name":"r","fields":[{"name":"a","type":["null","long"]},{"name":"b","type":"string"}]}"#;
        let records = [json!({"a": null, "b": "x"}), json!({"a": 7, "b": ""})];
        let file = write(schema, &[("k", "v")], &records).unwrap();
        assert_eq!(read::<Value>(&file).unwrap(), records);
        let mut marker = file.clone();
        *marker.last_mut().unwrap() ^= 1;
        assert!(read::<Value>(&marker).is_err());
        let ends = 1..file.len();
        let whole = ends.filter(|&n| read::<Value>(&file[..n]).is_ok_and(|r| r.len() == 2));
        assert_eq!(whole.count(), 0);
    }

    /// A container of one record of `schema` whose bytes are `body`, not compressed.
    fn container(schema: &Value, body: &[u8]) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        put_long(&mut out, 1);
        put_bytes(&mut out, b"avro.schema").unwrap();
        put_bytes(&mut out, schema.to_string().as_bytes()).unwrap();
        out.push(0);
        out.extend_from_slice(&[7; SYNC]);
        put_long(&mut out, 1);
        put_bytes(&mut out, body).unwrap();
        out.extend_from_slice(&[7; SYNC]);
        out
    }

    /// The fields another writer adds are passed over in every type, so the ones after them are read right.
    #[test]
    fn a_field_of_any_type_is_passed_over() {
        let field = |name: &str, ty: &Value| json!({"name": name, "type": ty});
        for (ty, bytes, value) in [
            (json!("boolean"), &[1][..], json!(true)),
            (json!("boolean"), &[0], json!(false)),
            (json!("float"), &[1; 4], Value::Null),
            (json!("double"), &[1; 8], Value::Null),
            (json!("bytes"), &[4, 1, 1], json!("\u{1}\u{1}")),
            (json!({"type": "long"}), &[8], json!(4)),
            (
                json!({"type": "fixed", "size": 3}),
                &[1; 3],
                json!("\u{1}\u{1}\u{1}"),
            ),
            (
                json!({"type": "array", "items": "int"}),
                &[4, 1, 1, 0],
                json!([-1, -1]),
            ),
            (
                json!({"type": "array", "items": "int"}),
                &[1, 2, 5, 0],
                json!([-3]),
            ),
            (
                json!({"type": "map", "values": "int"}),
                &[2, 2, 9, 5, 0],
                Value::Null,
            ),
        ] {
            let fields = [field("a", &ty), field("b", &json!("int"))];
            let schema = json!({"type": "record", "name": "r", "fields": fields});
            let file = container(&schema, &[bytes, &[14]].concat());
            let read = read::<Value>(&file).unwrap();
            assert_eq!(read, [json!({"a": value, "b": 7})], "{ty}");
        }
    }

    /// A schema nested as deep as is allowed is read, and one level more is refused, whatever nests.
    #[test]
    fn a_schema_nested_too_deep_is_refused() {
        type Nest = fn(Value) -> Value;
        let kinds: [(Nest, &[u8], &[u8]); 5] = [
            (|t| json!({"type": t}), &[], &[]),
            (|t| json!([t]), &[0], &[]),
            (|t| json!({"type": "array", "items": t}), &[2], &[0]),
            (|t| json!({"type": "map", "values": t}), &[2, 0], &[0]),
            (
                |t| json!({"type": "record", "fields": [{"name": "a", "type": t}]}),
                &[],
                &[],
            ),
        ];
        for (nest, open, close) in kinds {
            let read = |levels: usize| {
                let schema = (0..levels).fold(json!("null"), |t, _| nest(t));
                let body = [open.repeat(levels), close.repeat(levels)].concat();
                read::<Value>(&container(&schema, &body))
            };
            assert!(read(DEEPEST).is_ok(), "{}", nest(json!("null")));
            assert!(read(DEEPEST + 1).is_err(), "{}", nest(json!("null")));
        }
    }
}

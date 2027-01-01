//! A binlog JSON document as the text MySQL prints of it, and the partial updates that change one.

use mysql::binlog::jsonb::{
    Array, ComplexValue, JsonDom, JsonNumber, JsonScalar, JsonbString, Object, OpaqueValue,
    StorageFormat, Value,
};
use mysql::binlog::jsondiff::{JsonDiff, JsonDiffOperation};
use mysql::consts::ColumnType;
use mysql_common::io::ParseBuf;
use std::io::Write as _;

/// The characters of a line of base64 before MySQL breaks it.
const BASE64_LINE: usize = 76;

/// The text MySQL prints of the document, `None` when its bytes are no document.
pub(super) fn json_text(document: Value<'_>) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    write_value(&mut out, document)?;
    Some(out)
}

/// The text of `before` after the partial update `diffs`, `None` when a step does not fit the document.
pub(super) fn updated_json_text(before: &Value<'_>, diffs: &[JsonDiff<'_>]) -> Option<Vec<u8>> {
    let diffs = seeded!("mysql-cdc-partial-json-not-applied", &[][..], diffs);
    let mut root = Node::Kept(before.clone());
    for diff in diffs {
        let path = parse_path(std::str::from_utf8(diff.path()).ok()?)?;
        apply(&mut root, &path, diff.operation(), diff.value().cloned())?;
    }
    let mut out = Vec::new();
    write_node(&mut out, root)?;
    Some(out)
}

/// Prints the JSON document in `data` and a partial update of it, whether they are ones or not: the first byte is the length of the document, the rest after it the update; for the fuzz target.
pub fn read_any_json(data: &[u8]) -> Option<Vec<u8>> {
    let (length, rest) = data.split_first()?;
    let (document, update) = rest.split_at_checked(usize::from(*length))?;
    let document: Value<'_> = ParseBuf(document).parse(()).ok()?;
    let mut update = ParseBuf(update);
    let mut diffs = Vec::new();
    while !update.is_empty() {
        diffs.push(update.parse(()).ok()?);
    }
    match diffs.as_slice() {
        [] => json_text(document),
        diffs => updated_json_text(&document, diffs),
    }
}

/// A part of a document: as it was read, or opened for a change inside it.
enum Node<'a> {
    Kept(Value<'a>),
    Array(Vec<Node<'a>>),
    Object(Vec<(String, Node<'a>)>),
}

/// One step of a path into a document.
#[derive(Debug, PartialEq)]
enum Leg {
    Member(String),
    Cell(usize),
    CellFromEnd(usize),
}

impl Leg {
    /// The step of the text between the brackets: `3`, `last` or `last-3`.
    fn cell(text: &str) -> Option<Self> {
        let Some(back) = text.strip_prefix("last") else {
            return text.parse().ok().map(Self::Cell);
        };
        let back = match back.strip_prefix('-') {
            Some(back) => back.parse().ok()?,
            None if back.is_empty() => 0,
            None => return None,
        };
        Some(Self::CellFromEnd(back))
    }

    /// The position this step names among `len` cells, `None` when it names a member or no cell of them.
    fn among(&self, len: usize) -> Option<usize> {
        let at = match self {
            Self::Member(_) => return None,
            Self::Cell(at) => *at,
            Self::CellFromEnd(back) => len.checked_sub(back.checked_add(1)?)?,
        };
        (at < len).then_some(at)
    }
}

/// The steps of a path as MySQL logs it, such as `$.a[1]."b c"`.
fn parse_path(path: &str) -> Option<Vec<Leg>> {
    let mut rest = path.strip_prefix('$')?;
    let mut legs = Vec::new();
    while !rest.is_empty() {
        let (leg, after) = if let Some(cell) = rest.strip_prefix('[') {
            let (at, after) = cell.split_once(']')?;
            (Leg::cell(at)?, after)
        } else {
            let member = rest.strip_prefix('.')?;
            if member.starts_with('"') {
                let mut quoted = serde_json::Deserializer::from_str(member).into_iter::<String>();
                let name = quoted.next()?.ok()?;
                (Leg::Member(name), member.get(quoted.byte_offset()..)?)
            } else {
                let end = member.find(['.', '[']).unwrap_or(member.len());
                let (name, after) = member.split_at_checked(end)?;
                (Leg::Member(name.to_string()), after)
            }
        };
        legs.push(leg);
        rest = after;
    }
    Some(legs)
}

/// Makes one change of a partial update.
fn apply<'a>(
    root: &mut Node<'a>,
    path: &[Leg],
    operation: JsonDiffOperation,
    value: Option<Value<'a>>,
) -> Option<()> {
    let Some((last, parents)) = path.split_last() else {
        *root = match operation {
            JsonDiffOperation::REPLACE => Node::Kept(value?),
            JsonDiffOperation::INSERT | JsonDiffOperation::REMOVE => return None,
        };
        return Some(());
    };
    let mut parent = root;
    for leg in parents {
        parent = child(parent, leg)?;
    }
    match operation {
        JsonDiffOperation::REPLACE => *child(parent, last)? = Node::Kept(value?),
        JsonDiffOperation::INSERT => insert(parent, last, Node::Kept(value?))?,
        JsonDiffOperation::REMOVE => remove(parent, last)?,
    }
    Some(())
}

/// Opens an array or an object that is still as it was read.
fn open(node: &mut Node<'_>) -> Option<()> {
    if let Node::Kept(value) = node {
        *node = match value {
            Value::SmallArray(a) => Node::Array(cells_of(a)?),
            Value::LargeArray(a) => Node::Array(cells_of(a)?),
            Value::SmallObject(o) => Node::Object(members_of(o)?),
            Value::LargeObject(o) => Node::Object(members_of(o)?),
            Value::Null
            | Value::Bool(_)
            | Value::I16(_)
            | Value::U16(_)
            | Value::I32(_)
            | Value::U32(_)
            | Value::I64(_)
            | Value::U64(_)
            | Value::F64(_)
            | Value::String(_)
            | Value::Opaque(_) => return None,
        };
    }
    Some(())
}

/// The elements of an array, each as it was read.
fn cells_of<'a, T: StorageFormat>(array: &ComplexValue<'_, T, Array>) -> Option<Vec<Node<'a>>> {
    array
        .iter()
        .map(|v| Some(Node::Kept(v.ok()?.into_owned())))
        .collect()
}

/// The members of an object, each as it was read.
fn members_of<'a, T: StorageFormat>(
    object: &ComplexValue<'_, T, Object>,
) -> Option<Vec<(String, Node<'a>)>> {
    object
        .iter()
        .map(|member| {
            let (key, value) = member.ok()?;
            let key = std::str::from_utf8(key.value_raw()).ok()?.to_string();
            Some((key, Node::Kept(value.into_owned())))
        })
        .collect()
}

/// The part `leg` names inside `node`.
fn child<'n, 'a>(node: &'n mut Node<'a>, leg: &Leg) -> Option<&'n mut Node<'a>> {
    open(node)?;
    match (node, leg) {
        (Node::Array(cells), _) => {
            let at = leg.among(cells.len())?;
            cells.get_mut(at)
        }
        (Node::Object(members), Leg::Member(name)) => members
            .iter_mut()
            .find_map(|(key, value)| (key == name).then_some(value)),
        (Node::Object(_) | Node::Kept(_), _) => None,
    }
}

/// Puts a new part where `leg` names it: before that cell or after the last, or under that key in the order MySQL keeps keys.
fn insert<'a>(parent: &mut Node<'a>, leg: &Leg, value: Node<'a>) -> Option<()> {
    open(parent)?;
    match (parent, leg) {
        (Node::Array(cells), Leg::Cell(at)) => cells.insert((*at).min(cells.len()), value),
        (Node::Array(cells), Leg::CellFromEnd(_)) => {
            cells.insert(leg.among(cells.len()).unwrap_or(0), value);
        }
        (Node::Object(members), Leg::Member(name)) => {
            let at = members
                .binary_search_by(|(key, _)| (key.len(), key).cmp(&(name.len(), name)))
                .err()?;
            members.insert(at, (name.clone(), value));
        }
        (Node::Array(_), Leg::Member(_))
        | (Node::Object(_), Leg::Cell(_) | Leg::CellFromEnd(_))
        | (Node::Kept(_), _) => return None,
    }
    Some(())
}

/// Takes out the part `leg` names.
fn remove(parent: &mut Node<'_>, leg: &Leg) -> Option<()> {
    open(parent)?;
    match (parent, leg) {
        (Node::Array(cells), _) => {
            cells.remove(leg.among(cells.len())?);
        }
        (Node::Object(members), Leg::Member(name)) => {
            let at = members.iter().position(|(key, _)| key == name)?;
            members.remove(at);
        }
        (Node::Object(_) | Node::Kept(_), _) => return None,
    }
    Some(())
}

/// Writes a part of an updated document.
fn write_node(out: &mut Vec<u8>, node: Node<'_>) -> Option<()> {
    match node {
        Node::Kept(value) => write_value(out, value),
        Node::Array(cells) => write_list(out, *b"[]", cells.into_iter().map(Some), write_node),
        Node::Object(members) => {
            write_list(out, *b"{}", members.into_iter().map(Some), |out, (k, v)| {
                write_key(out, k.as_bytes())?;
                write_node(out, v)
            })
        }
    }
}

/// Writes one value as MySQL prints it.
fn write_value(out: &mut Vec<u8>, value: Value<'_>) -> Option<()> {
    match value {
        Value::Null => out.write_all(b"null").ok(),
        Value::Bool(v) => write!(out, "{v}").ok(),
        Value::I16(v) => write!(out, "{v}").ok(),
        Value::U16(v) => write!(out, "{v}").ok(),
        Value::I32(v) => write!(out, "{v}").ok(),
        Value::U32(v) => write!(out, "{v}").ok(),
        Value::I64(v) => write!(out, "{v}").ok(),
        Value::U64(v) => write!(out, "{v}").ok(),
        Value::F64(v) if !v.is_finite() => None,
        Value::F64(v) => out
            .write_all(
                seeded!(
                    "mysql-cdc-json-double-respelled",
                    serde_json::Value::from(v).to_string(),
                    mysql_json_double(v)
                )
                .as_bytes(),
            )
            .ok(),
        Value::String(s) => write_string(out, &s),
        Value::SmallArray(a) => write_array(out, &a),
        Value::LargeArray(a) => write_array(out, &a),
        Value::SmallObject(o) => write_object(out, &o),
        Value::LargeObject(o) => write_object(out, &o),
        Value::Opaque(o) => write_opaque(out, o),
    }
}

/// Writes `items` between the two `brackets`, a comma and a space apart.
fn write_list<T>(
    out: &mut Vec<u8>,
    brackets: [u8; 2],
    items: impl Iterator<Item = Option<T>>,
    mut write: impl FnMut(&mut Vec<u8>, T) -> Option<()>,
) -> Option<()> {
    let [open, close] = brackets;
    out.push(open);
    for (i, item) in items.enumerate() {
        if i > 0 {
            out.extend_from_slice(b", ");
        }
        write(out, item?)?;
    }
    out.push(close);
    Some(())
}

/// Writes an array.
fn write_array<T: StorageFormat>(
    out: &mut Vec<u8>,
    array: &ComplexValue<'_, T, Array>,
) -> Option<()> {
    write_list(out, *b"[]", array.iter().map(Result::ok), write_value)
}

/// Writes an object, its members in the order they are stored.
fn write_object<T: StorageFormat>(
    out: &mut Vec<u8>,
    object: &ComplexValue<'_, T, Object>,
) -> Option<()> {
    write_list(out, *b"{}", object.iter().map(Result::ok), |out, (k, v)| {
        write_key(out, k.value_raw())?;
        write_value(out, v)
    })
}

/// Writes the key of a member and the colon after it.
fn write_key(out: &mut Vec<u8>, key: &[u8]) -> Option<()> {
    write_quoted(out, std::str::from_utf8(key).ok()?)?;
    out.write_all(b": ").ok()
}

/// Writes a string value.
fn write_string(out: &mut Vec<u8>, text: &JsonbString<'_>) -> Option<()> {
    write_quoted(out, std::str::from_utf8(text.str_raw()).ok()?)
}

/// Writes `text` in quotes, escaped as JSON.
fn write_quoted(out: &mut Vec<u8>, text: &str) -> Option<()> {
    serde_json::to_writer(out, text).ok()
}

/// Writes a value MySQL keeps in its own type: a number for a DECIMAL, a quoted text for a date, a time or bytes.
fn write_opaque(out: &mut Vec<u8>, value: OpaqueValue<'_>) -> Option<()> {
    let whole = is_whole(value.value_type(), value.data_raw());
    if seeded!("mysql-cdc-json-opaque-leaf-refused", true, !whole) {
        return None;
    }
    let JsonDom::Scalar(scalar) = Value::Opaque(value).parse().ok()? else {
        return None;
    };
    match scalar {
        JsonScalar::Number(JsonNumber::Decimal(d)) => write_decimal(out, &d.to_string()),
        JsonScalar::DateTime(t) => write!(out, "\"{t:.6}\"").ok(),
        JsonScalar::Opaque(bytes) => write_bytes(out, &bytes.to_string()),
        JsonScalar::Boolean(_)
        | JsonScalar::Null
        | JsonScalar::Number(JsonNumber::Double(_) | JsonNumber::Int(_) | JsonNumber::Uint(_))
        | JsonScalar::String(_) => None,
    }
}

/// Writes the digits of a DECIMAL, `None` when its bytes held something else.
fn write_decimal(out: &mut Vec<u8>, text: &str) -> Option<()> {
    let digits = text.strip_prefix('-').unwrap_or(text);
    let number = digits.bytes().all(|b| b.is_ascii_digit() || b == b'.');
    number.then(|| out.extend_from_slice(text.as_bytes()))
}

/// Whether `data` can be read as a value of `kind`, which the driver takes for granted.
fn is_whole(kind: ColumnType, data: &[u8]) -> bool {
    match (kind, data) {
        (ColumnType::MYSQL_TYPE_NEWDECIMAL, [precision, scale, ..]) => precision >= scale,
        (ColumnType::MYSQL_TYPE_NEWDECIMAL, _) => false,
        _ => data != i64::MIN.to_le_bytes(),
    }
}

/// Writes `base64:type<N>:<base64>` in quotes, its base64 broken into lines as MySQL breaks it.
fn write_bytes(out: &mut Vec<u8>, text: &str) -> Option<()> {
    let base64 = text.rfind(':')?.checked_add(1)?;
    let (head, base64) = text.split_at_checked(base64)?;
    write!(out, "\"{head}").ok()?;
    for (i, line) in base64.as_bytes().chunks(BASE64_LINE).enumerate() {
        if i > 0 {
            out.extend_from_slice(b"\\n");
        }
        out.extend_from_slice(line);
    }
    out.push(b'"');
    Some(())
}

/// A JSON double as MySQL prints it: plain digits up to 15 places either side of the point, else an exponent with no plus sign.
fn mysql_json_double(v: f64) -> String {
    let scientific = format!("{v:e}");
    let point = scientific
        .split_once('e')
        .and_then(|(_, exp)| exp.parse::<i32>().ok())
        .map_or(1, |exp| exp + 1);
    if !(-14..=15).contains(&point) {
        return scientific;
    }
    let plain = v.to_string();
    if plain.contains('.') {
        plain
    } else {
        format!("{plain}.0")
    }
}

#[cfg(test)]
mod tests {
    use crate::mysql::cdc::json_text::{Leg, parse_path, read_any_json};

    const DECIMAL: u8 = 246;
    const TIME: u8 = 11;

    /// A document to lay out as MySQL stores it.
    #[derive(Clone)]
    enum Doc {
        Scalar(u8, Vec<u8>),
        Opaque(u8, Vec<u8>),
        Array(Vec<Doc>),
        Object(Vec<(&'static str, Doc)>),
    }

    impl Doc {
        /// The type byte of the value.
        fn kind(&self) -> u8 {
            match self {
                Self::Scalar(kind, _) => *kind,
                Self::Opaque(..) => 15,
                Self::Array(_) => 2,
                Self::Object(_) => 0,
            }
        }

        /// The bytes of the value after its type byte.
        fn body(&self) -> Vec<u8> {
            let (members, keys): (Vec<&Doc>, Vec<&str>) = match self {
                Self::Scalar(_, bytes) => return bytes.clone(),
                Self::Opaque(kind, bytes) => {
                    let length = u8::try_from(bytes.len()).unwrap();
                    return [&[*kind], &sized(length)[..], bytes].concat();
                }
                Self::Array(cells) => (cells.iter().collect(), Vec::new()),
                Self::Object(members) => (
                    members.iter().map(|(_, v)| v).collect(),
                    members.iter().map(|(k, _)| *k).collect(),
                ),
            };
            let half = |n: usize| u16::try_from(n).unwrap().to_le_bytes();
            let (mut entries, mut heap) = (Vec::new(), Vec::new());
            let start = 4 + keys.len() * 4 + members.len() * 3;
            for key in &keys {
                entries.extend(half(start + heap.len()));
                entries.extend(half(key.len()));
                heap.extend(key.as_bytes());
            }
            for member in &members {
                entries.push(member.kind());
                match member.kind() {
                    4..=6 => entries.extend(member.body()),
                    _ => {
                        entries.extend(half(start + heap.len()));
                        heap.extend(member.body());
                    }
                }
            }
            let size = half(4 + entries.len() + heap.len());
            [&half(members.len()), &size, &entries[..], &heap].concat()
        }

        /// The value as the binlog holds it.
        fn bytes(&self) -> Vec<u8> {
            [vec![self.kind()], self.body()].concat()
        }
    }

    /// A length as MySQL stores it before text or bytes.
    fn sized(length: u8) -> Vec<u8> {
        match length {
            0..=127 => vec![length],
            128.. => vec![length, 1],
        }
    }

    fn int(v: i16) -> Doc {
        Doc::Scalar(5, v.to_le_bytes().to_vec())
    }

    fn text(v: &str) -> Doc {
        let length = sized(u8::try_from(v.len()).unwrap());
        Doc::Scalar(12, [&length[..], v.as_bytes()].concat())
    }

    /// The text of `doc` after `update`, each change an operation, a path and a value.
    fn after(doc: &Doc, update: &[(u8, &str, Option<Doc>)]) -> Option<String> {
        let document = doc.bytes();
        let mut data = vec![u8::try_from(document.len()).unwrap()];
        data.extend(document);
        for (operation, path, value) in update {
            data.extend([*operation, u8::try_from(path.len()).unwrap()]);
            data.extend(path.as_bytes());
            if let Some(value) = value {
                data.push(u8::try_from(value.bytes().len()).unwrap());
                data.extend(value.bytes());
            }
        }
        read_any_json(&data).map(|out| String::from_utf8(out).unwrap())
    }

    /// `doc` as it was printed.
    fn printed(doc: &Doc) -> Option<String> {
        after(doc, &[])
    }

    const REPLACE: u8 = 0;
    const INSERT: u8 = 1;
    const REMOVE: u8 = 2;

    /// Every kind of value prints as MySQL 8.0 to 9.7 print it, the texts taken from the server.
    #[test]
    fn a_json_value_of_each_kind_prints_as_mysql_prints_it() {
        let clock = |h: i64, m: i64, s: i64| (h * 64 + m) * 64 + s;
        let time = |packed: i64| Doc::Opaque(TIME, packed.to_le_bytes().to_vec());
        let date = |kind: u8, ymd: i64, hms: i64, fraction: i64| {
            Doc::Opaque(
                kind,
                ((((ymd << 17) | hms) << 24) + fraction)
                    .to_le_bytes()
                    .to_vec(),
            )
        };
        let (leap, noon) = ((2024 * 13 + 2) * 32 + 29, clock(13, 14, 15));
        for (doc, want) in [
            (Doc::Opaque(DECIMAL, vec![3, 2, 0x81, 50]), "1.50"),
            (Doc::Opaque(DECIMAL, vec![3, 2, 0x7e, 205]), "-1.50"),
            (Doc::Opaque(DECIMAL, vec![2, 2, 0x80]), "0.00"),
            (date(10, leap, 0, 0), "\"2024-02-29\""),
            (
                date(12, leap, noon, 500_000),
                "\"2024-02-29 13:14:15.500000\"",
            ),
            (date(7, leap, noon, 0), "\"2024-02-29 13:14:15.000000\""),
            (time(clock(838, 59, 59) << 24), "\"838:59:59.000000\""),
            (time(-500_000), "\"-00:00:00.500000\""),
            (Doc::Opaque(252, vec![0, 255]), "\"base64:type252:AP8=\""),
            (Doc::Opaque(15, vec![]), "\"base64:type15:\""),
            (Doc::Scalar(4, vec![0]), "null"),
            (Doc::Scalar(4, vec![1]), "true"),
            (int(-7), "-7"),
            (Doc::Scalar(6, vec![255, 255]), "65535"),
            (
                Doc::Scalar(7, (-70_000_i32).to_le_bytes().to_vec()),
                "-70000",
            ),
            (
                Doc::Scalar(8, u32::MAX.to_le_bytes().to_vec()),
                "4294967295",
            ),
            (
                Doc::Scalar(9, i64::MIN.to_le_bytes().to_vec()),
                "-9223372036854775808",
            ),
            (
                Doc::Scalar(10, u64::MAX.to_le_bytes().to_vec()),
                "18446744073709551615",
            ),
            (Doc::Scalar(11, 1e19_f64.to_le_bytes().to_vec()), "1e19"),
            (
                text("a\"\\\n\u{1}\u{e9}/"),
                "\"a\\\"\\\\\\n\\u0001\u{e9}/\"",
            ),
            (Doc::Array(vec![]), "[]"),
            (Doc::Array(vec![int(1), text("x")]), "[1, \"x\"]"),
            (
                Doc::Object(vec![("b", int(1)), ("a\"a", Doc::Array(vec![int(2)]))]),
                "{\"b\": 1, \"a\\\"a\": [2]}",
            ),
        ] {
            assert_eq!(printed(&doc).as_deref(), Some(want));
        }
    }

    /// The base64 of bytes is broken every 76 characters, and a line that ends there brings no empty one.
    #[test]
    fn long_bytes_are_broken_into_lines_as_mysql_breaks_them() {
        let line = "YWFh".repeat(19);
        for (length, tail) in [
            (57, String::new()),
            (58, "\\nYQ==".into()),
            (114, format!("\\n{line}")),
        ] {
            let doc = Doc::Opaque(15, vec![b'a'; length]);
            assert_eq!(
                printed(&doc).unwrap(),
                format!("\"base64:type15:{line}{tail}\"")
            );
        }
    }

    /// A value whose bytes are not one of its type makes the document unreadable.
    #[test]
    fn a_json_value_that_is_cut_short_is_not_printed() {
        for (kind, bytes) in [
            (DECIMAL, vec![]),
            (DECIMAL, vec![3]),
            (DECIMAL, vec![2, 3, 0x80, 0]),
            (DECIMAL, vec![3, 2, 0x81]),
            (DECIMAL, vec![3, 2, 0x81, 0xff]),
            (TIME, vec![0; 7]),
            (TIME, i64::MIN.to_le_bytes().to_vec()),
        ] {
            assert_eq!(printed(&Doc::Array(vec![Doc::Opaque(kind, bytes)])), None);
        }
        let infinite = f64::INFINITY.to_le_bytes().to_vec();
        assert_eq!(printed(&Doc::Scalar(11, infinite)), None);
        assert_eq!(printed(&Doc::Scalar(12, vec![1, 0xff])), None);
        assert_eq!(printed(&Doc::Scalar(3, vec![0])), None);
    }

    /// Each step of a partial update lands where MySQL puts it.
    #[test]
    fn a_partial_update_changes_the_document_as_mysql_does() {
        let cells = || Doc::Array(vec![int(1), int(2), int(3)]);
        let doc = Doc::Object(vec![("b", int(0)), ("aa", cells())]);
        for (operation, path, value, want) in [
            (REPLACE, "$", Some(int(9)), "9"),
            (
                REPLACE,
                "$.b",
                Some(cells()),
                r#"{"b": [1, 2, 3], "aa": [1, 2, 3]}"#,
            ),
            (
                REPLACE,
                "$.aa[1]",
                Some(int(9)),
                r#"{"b": 0, "aa": [1, 9, 3]}"#,
            ),
            (
                REPLACE,
                "$.aa[last]",
                Some(int(9)),
                r#"{"b": 0, "aa": [1, 2, 9]}"#,
            ),
            (
                REPLACE,
                "$.aa[last-2]",
                Some(int(9)),
                r#"{"b": 0, "aa": [9, 2, 3]}"#,
            ),
            (
                INSERT,
                "$.aa[1]",
                Some(int(9)),
                r#"{"b": 0, "aa": [1, 9, 2, 3]}"#,
            ),
            (
                INSERT,
                "$.aa[7]",
                Some(int(9)),
                r#"{"b": 0, "aa": [1, 2, 3, 9]}"#,
            ),
            (
                INSERT,
                "$.aa[last-7]",
                Some(int(9)),
                r#"{"b": 0, "aa": [9, 1, 2, 3]}"#,
            ),
            (
                INSERT,
                "$.c",
                Some(int(9)),
                r#"{"b": 0, "c": 9, "aa": [1, 2, 3]}"#,
            ),
            (
                INSERT,
                "$.\"\"",
                Some(int(9)),
                r#"{"": 9, "b": 0, "aa": [1, 2, 3]}"#,
            ),
            (
                INSERT,
                "$.\"z.\\\"[\"",
                Some(int(9)),
                r#"{"b": 0, "aa": [1, 2, 3], "z.\"[": 9}"#,
            ),
            (REMOVE, "$.b", None, r#"{"aa": [1, 2, 3]}"#),
            (REMOVE, "$.aa[0]", None, r#"{"b": 0, "aa": [2, 3]}"#),
            (REMOVE, "$.aa[last]", None, r#"{"b": 0, "aa": [1, 2]}"#),
        ] {
            assert_eq!(
                after(&doc, &[(operation, path, value)]).as_deref(),
                Some(want),
                "{path}"
            );
        }
        let both = [(INSERT, "$.c", Some(cells())), (REMOVE, "$.c[0]", None)];
        assert_eq!(
            after(&doc, &both).as_deref(),
            Some(r#"{"b": 0, "c": [2, 3], "aa": [1, 2, 3]}"#)
        );
    }

    /// A step that does not fit the document makes the update unreadable, never a guess.
    #[test]
    fn a_partial_update_that_does_not_fit_is_not_applied() {
        let doc = Doc::Object(vec![("b", int(0)), ("aa", Doc::Array(vec![int(1)]))]);
        for (operation, path) in [
            (INSERT, "$"),
            (REPLACE, "$.zz"),
            (REPLACE, "$[0]"),
            (REPLACE, "$.aa[1]"),
            (REPLACE, "$.aa[last-1]"),
            (REPLACE, "$.aa.k"),
            (REPLACE, "$.b.k"),
            (INSERT, "$.b"),
            (INSERT, "$[0]"),
            (INSERT, "$.aa.k"),
            (INSERT, "$.b.k"),
            (REPLACE, "b"),
        ] {
            assert_eq!(
                after(&doc, &[(operation, path, Some(int(9)))]),
                None,
                "{path}"
            );
        }
        for path in ["$", "$.zz", "$[0]", "$.aa[1]", "$.aa.k", "$.b[0]"] {
            assert_eq!(after(&doc, &[(REMOVE, path, None)]), None, "{path}");
        }
    }

    /// A path reads into its steps, and a text that is no path is none.
    #[test]
    fn a_json_path_is_read_into_its_steps() {
        let member = |name: &str| Leg::Member(name.to_string());
        assert_eq!(
            parse_path("$.a[1].\u{e9}[last][last-2].\"b \\\"c].\".d"),
            Some(vec![
                member("a"),
                Leg::Cell(1),
                member("\u{e9}"),
                Leg::CellFromEnd(0),
                Leg::CellFromEnd(2),
                member("b \"c]."),
                member("d"),
            ])
        );
        for no_path in [
            "",
            "a",
            "$a",
            "$[1",
            "$[x]",
            "$[lastly]",
            "$[last-]",
            "$.\"a",
        ] {
            assert_eq!(parse_path(no_path), None, "{no_path}");
        }
    }

    proptest::proptest! {
        /// Any bytes are printed as JSON or refused, never a panic.
        #[test]
        fn any_json_bytes_are_printed_or_refused(
            data in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..96),
            head in 0_u8..16,
            path in ".{0,24}",
        ) {
            let whole = [&[95, head], &data[..]].concat();
            for text in [&data, &whole].into_iter().filter_map(|bytes| read_any_json(bytes)) {
                let read = serde_json::from_slice::<serde::de::IgnoredAny>(&text);
                proptest::prop_assert_eq!(read.err().map(|e| e.to_string()), None);
            }
            parse_path(&path);
            parse_path(&format!("$.{path}"));
            parse_path(&format!("$[{path}]"));
        }
    }

    /// A JSON double prints as MySQL prints it in a query, so the stream and the batch export hold one text.
    #[test]
    fn a_json_double_prints_as_mysql_prints_it() {
        for (value, want) in [
            (1.5, "1.5"),
            (1.0, "1.0"),
            (0.0, "0.0"),
            (-2.0, "-2.0"),
            (1e14, "100000000000000.0"),
            (1e15, "1e15"),
            (1e-7, "0.0000001"),
            (1e-15, "0.000000000000001"),
            (1e-16, "1e-16"),
            (18446744073709551616.0, "1.8446744073709552e19"),
        ] {
            let stored = Doc::Scalar(11, f64::to_le_bytes(value).to_vec());
            assert_eq!(printed(&stored).as_deref(), Some(want));
        }
    }
}

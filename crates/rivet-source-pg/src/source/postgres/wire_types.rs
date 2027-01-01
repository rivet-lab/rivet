//! How a binary `pgoutput` cell is read: natively, or as the text the server itself prints for it.

use crate::config::dial::postgres::Pg as _;
use crate::source::postgres::arrow_convert;
use std::borrow::Cow;
use std::collections::HashMap;

use postgres::Client;
use postgres::types::{FromSql, IsNull, Kind, ToSql, Type};

use crate::connect::postgres::read_pinned_text;
use crate::error::Result;
use crate::source::cdc::value::RivetValue;
use crate::source::postgres::pgoutput::{Cell, Column, Message, value_from_binary};

/// What the reader does with a cell of one type OID, a domain read as its base.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WireType {
    /// `value_from_binary` reads the OID.
    Native(u32),
    /// An enum: its binary form is its label.
    Label,
    /// A one-dimensional array batch delivers as a list; anything else in it is the server's literal.
    List { array: u32, elem: Box<WireType> },
    /// Batch delivers the server's text, so the server is asked for it.
    ServerText(u32),
    /// No catalog type bears the OID now.
    Gone,
}

/// What one cell holds.
#[derive(Debug, PartialEq)]
pub(crate) enum CellRead {
    Value(RivetValue),
    /// The value of this base OID is wanted as the server's text and was not rendered yet.
    NeedsServer(u32),
    /// A value no destination type holds (`infinity`, `24:00:00`).
    Unrepresentable,
    /// A text whose bytes are not UTF-8.
    BrokenText,
    /// The type was dropped after the change was written.
    Gone,
}

/// The types met on the stream, and the server's text of the cells that need it.
#[derive(Debug, Default)]
pub(crate) struct WireTypes {
    met: HashMap<u32, WireType>,
    rendered: HashMap<(u32, Vec<u8>), Vec<u8>>,
    declared_text: crate::source::cdc::DeclaredText,
}

/// One `pg_type` row a user type is classified from.
struct CatalogType {
    oid: u32,
    typtype: String,
    base: u32,
    elem: u32,
}

/// The type of `oid` when it is built in, so no catalog read is needed for it.
fn built_in(oid: u32) -> Option<WireType> {
    let ty = Type::from_oid(oid)?;
    if ty == Type::NUMERIC {
        return Some(WireType::Native(oid));
    }
    if arrow_convert::pg_server_text(&ty) {
        return Some(WireType::ServerText(oid));
    }
    let Kind::Array(elem) = ty.kind() else {
        return Some(WireType::Native(oid));
    };
    if *elem == Type::NUMERIC {
        return Some(WireType::ServerText(oid));
    }
    Some(WireType::List {
        array: oid,
        elem: Box::new(WireType::Native(elem.oid())),
    })
}

/// The type of `oid` from the catalog rows read for it, domains followed to their base.
fn classify(oid: u32, rows: &HashMap<u32, CatalogType>) -> WireType {
    let mut oid = oid;
    for _ in 0..=rows.len() {
        if let Some(t) = built_in(oid) {
            return t;
        }
        let Some(row) = rows.get(&oid) else {
            return WireType::Gone;
        };
        match (row.typtype.as_str(), row.elem) {
            ("d", _) => oid = row.base,
            ("e", _) => return WireType::Label,
            (_, elem) if rows.get(&elem).is_some_and(|e| e.typtype == "e") => {
                return WireType::List {
                    array: oid,
                    elem: Box::new(WireType::Label),
                };
            }
            _ => return WireType::ServerText(oid),
        }
    }
    WireType::Gone
}

/// The user types reached from `$1` through a domain's base and an array's element.
const USER_TYPES_SQL: &str = "\
    WITH RECURSIVE r(oid) AS ( \
        SELECT unnest($1::pg_catalog.oid[]) \
        UNION \
        SELECT CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.typelem END \
          FROM r JOIN pg_catalog.pg_type t ON t.oid = r.oid \
         WHERE t.typtype = 'd' OR (t.typcategory = 'A' AND t.typelem <> 0)) \
    SELECT t.oid, t.typtype::pg_catalog.text, t.typbasetype, \
           CASE WHEN t.typcategory = 'A' THEN t.typelem ELSE 0::pg_catalog.oid END \
      FROM r JOIN pg_catalog.pg_type t ON t.oid = r.oid";

/// A cell's own bytes, bound under the type it was sent as.
#[derive(Debug)]
pub(crate) struct RawCell<'a>(pub(crate) &'a [u8]);

impl ToSql for RawCell<'_> {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut postgres_types::private::BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0);
        Ok(IsNull::No)
    }
    fn accepts(_: &Type) -> bool {
        true
    }
    postgres_types::to_sql_checked!();
}

impl<'a> FromSql<'a> for RawCell<'a> {
    fn from_sql(
        _: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw))
    }
    fn accepts(_: &Type) -> bool {
        true
    }
}

/// The most cells one rendering statement carries.
const RENDER_CHUNK: usize = 1_000;

/// The array elements of a binary array value: `None` when it is not one-dimensional.
fn list_elements(raw: &[u8]) -> Option<Vec<Option<&[u8]>>> {
    let word = |at: usize| -> Option<i32> {
        let b = raw.get(at..at.checked_add(4)?)?;
        Some(i32::from_be_bytes(b.try_into().ok()?))
    };
    match word(0)? {
        0 => return Some(Vec::new()),
        1 => {}
        _ => return None,
    }
    let n = usize::try_from(word(12)?).ok()?;
    let mut at = 20usize;
    let mut out = Vec::new();
    for _ in 0..n {
        let len = word(at)?;
        at = at.checked_add(4)?;
        if len == -1 {
            out.push(None);
            continue;
        }
        let end = at.checked_add(usize::try_from(len).ok()?)?;
        out.push(Some(raw.get(at..end)?));
        at = end;
    }
    Some(out)
}

/// The number of types with a binary decoder that read `raw` as a value, after it was read as a message and as a list; for the fuzz target.
pub fn read_any_bytes(raw: &[u8]) -> usize {
    std::hint::black_box((
        crate::source::postgres::pgoutput::decode(raw).is_ok(),
        list_elements(raw).is_some(),
    ));
    (16..=3802)
        .filter(|oid| value_from_binary(*oid, raw).is_ok())
        .count()
}

/// A one-dimensional array as a list, or `None` when it or an element has no list form.
fn read_list(elem: &WireType, raw: &[u8]) -> Option<RivetValue> {
    list_elements(raw)?
        .into_iter()
        .map(|cell| match cell {
            None => Some(RivetValue::Null),
            Some(cell) => read_plain(elem, cell),
        })
        .collect::<Option<Vec<_>>>()
        .map(RivetValue::Array)
}

/// A cell of a native or enum type; `None` for a value the type's Rust form cannot hold.
fn read_plain(ty: &WireType, raw: &[u8]) -> Option<RivetValue> {
    match ty {
        WireType::Native(oid) => value_from_binary(*oid, raw).ok(),
        WireType::Label => Some(RivetValue::Bytes(std::str::from_utf8(raw).ok()?.into())),
        WireType::List { .. } | WireType::ServerText(_) | WireType::Gone => None,
    }
}

/// The cell the server wrote as `text`, or the refusal of one that is not UTF-8.
pub(crate) fn text_cell(text: &[u8]) -> CellRead {
    match std::str::from_utf8(text) {
        Ok(_) => CellRead::Value(RivetValue::Bytes(text.to_vec())),
        Err(_) => CellRead::BrokenText,
    }
}

/// Whether a value of `ty` fails to read only for the bytes of its text.
fn holds_text(ty: &WireType) -> bool {
    match ty {
        WireType::Label => true,
        WireType::Native(oid) => [
            Type::NAME,
            Type::TEXT,
            Type::BPCHAR,
            Type::VARCHAR,
            Type::JSON,
            Type::JSONB,
        ]
        .iter()
        .any(|t| t.oid() == *oid),
        WireType::List { .. } | WireType::ServerText(_) | WireType::Gone => false,
    }
}

/// The catalog's vectors: lists of integers the server prints with spaces between, whose empty value it sends but does not take back.
pub(crate) const VECTORS: [Type; 2] = [Type::INT2_VECTOR, Type::OID_VECTOR];

/// Whether `oid` is a catalog vector.
fn is_vector(oid: u32) -> bool {
    VECTORS.iter().any(|t| t.oid() == oid)
}

/// A vector's list as the server prints it, its numbers with spaces between; any other cell untouched.
fn vector_text(cell: RivetValue) -> RivetValue {
    let RivetValue::Array(items) = cell else {
        return cell;
    };
    let numbers: Vec<String> = items
        .iter()
        .filter_map(|v| {
            if let RivetValue::Int(n) = v {
                Some(n.to_string())
            } else {
                None
            }
        })
        .collect();
    RivetValue::Bytes(numbers.join(" ").into_bytes())
}

/// The base OID a date, time, timestamp or array cell of a column declared text is printed under; `None` for a type whose typed form is already the batch text.
fn declared_text_oid(ty: &WireType) -> Option<u32> {
    match ty {
        WireType::Native(oid) => [Type::DATE, Type::TIME, Type::TIMESTAMP, Type::TIMESTAMPTZ]
            .iter()
            .any(|t| t.oid() == *oid)
            .then_some(*oid),
        WireType::List { array, .. } => (!is_vector(*array)).then_some(*array),
        WireType::Label | WireType::ServerText(_) | WireType::Gone => None,
    }
}

impl WireTypes {
    /// Read the columns of `declared` as the server's own text.
    pub(crate) fn declare_text(&mut self, declared: crate::source::cdc::DeclaredText) {
        self.declared_text = declared;
    }

    /// Which `columns` of `table` are declared text, by position.
    pub(crate) fn declared_text_of(&self, table: &str, columns: &[Column]) -> Vec<bool> {
        let declared = self.declared_text.columns(table);
        columns
            .iter()
            .map(|c| {
                declared.is_some_and(|d| d.contains(&c.name))
                    && seeded!("cdc-declared-text-reprinted", false, true)
            })
            .collect()
    }

    /// Whether a cell of `oid` may arrive as text although the slot is read in binary: a type with no binary output.
    pub(crate) fn may_arrive_as_text(&self, oid: u32) -> bool {
        matches!(self.type_of(oid).as_ref(), WireType::ServerText(_))
    }

    /// The type of `oid`; a user type not learned reads as gone.
    fn type_of(&self, oid: u32) -> Cow<'_, WireType> {
        match self.met.get(&oid) {
            Some(t) => Cow::Borrowed(t),
            None => Cow::Owned(built_in(oid).unwrap_or(WireType::Gone)),
        }
    }

    /// The base OID to print a cell under when only the server can print it.
    fn needs_server(&self, oid: u32, raw: &[u8], as_text: bool) -> Option<u32> {
        let ty = self.type_of(oid);
        if as_text && let Some(printed) = declared_text_oid(&ty) {
            return Some(printed);
        }
        match ty.as_ref() {
            WireType::Native(_) | WireType::Label | WireType::Gone => None,
            WireType::ServerText(oid) => Some(*oid),
            WireType::List { array, elem } => read_list(elem, raw).is_none().then_some(*array),
        }
    }

    /// The cells of a batch only the server can print, each under the columns in force where it stands.
    pub(crate) fn cells_for_the_server(&self, batch: &[(String, Message)]) -> Vec<(u32, Vec<u8>)> {
        let mut out = Vec::new();
        let mut relations: HashMap<u32, (&[Column], Vec<bool>)> = HashMap::new();
        for (_, msg) in batch {
            let (relation_id, images) = match msg {
                Message::Relation {
                    relation_id,
                    name,
                    columns,
                    ..
                } => {
                    let as_text = self.declared_text_of(name, columns);
                    relations.insert(*relation_id, (columns, as_text));
                    continue;
                }
                Message::Insert { relation_id, after } => (relation_id, [Some(after), None]),
                Message::Update {
                    relation_id,
                    before,
                    after,
                } => (relation_id, [Some(after), before.as_ref()]),
                Message::Delete {
                    relation_id,
                    before,
                } => (relation_id, [Some(before), None]),
                Message::Begin { .. }
                | Message::Commit { .. }
                | Message::Truncate { .. }
                | Message::Logical { .. }
                | Message::Other(_) => continue,
            };
            let Some((columns, as_text)) = relations.get(relation_id) else {
                continue;
            };
            for ((cell, col), as_text) in images
                .into_iter()
                .flatten()
                .flat_map(|i| i.iter().zip(*columns).zip(as_text))
            {
                if let Cell::Binary(raw) = cell
                    && let Some(oid) = self.needs_server(col.type_oid, raw, *as_text)
                {
                    out.push((oid, raw.clone()));
                }
            }
        }
        out
    }

    /// Read one binary cell, `as_text` when its column is declared text.
    pub(crate) fn read(&self, oid: u32, raw: &[u8], as_text: bool) -> CellRead {
        let ty = self.type_of(oid);
        if as_text && let Some(printed) = declared_text_oid(&ty) {
            return self.printed(printed, raw);
        }
        let server = match ty.as_ref() {
            WireType::Native(_) | WireType::Label => {
                return match read_plain(&ty, raw) {
                    Some(v) => CellRead::Value(v),
                    None if holds_text(&ty) && std::str::from_utf8(raw).is_err() => {
                        CellRead::BrokenText
                    }
                    None => CellRead::Unrepresentable,
                };
            }
            WireType::Gone => return CellRead::Gone,
            WireType::List { array, elem } => match read_list(elem, raw) {
                Some(v) if as_text => return CellRead::Value(vector_text(v)),
                Some(v) => return CellRead::Value(v),
                None => *array,
            },
            WireType::ServerText(oid) => *oid,
        };
        self.printed(server, raw)
    }

    /// The server's text of a cell of base type `oid`, when it was asked for.
    fn printed(&self, oid: u32, raw: &[u8]) -> CellRead {
        match self.rendered.get(&(oid, raw.to_vec())) {
            Some(text) => text_cell(text),
            None => CellRead::NeedsServer(oid),
        }
    }

    /// Read the catalog for the user types among `oids` the session has not met.
    pub(crate) fn learn(
        &mut self,
        client: &mut Client,
        oids: impl Iterator<Item = u32>,
    ) -> Result<()> {
        let mut unmet: Vec<u32> = oids.filter(|o| !self.met.contains_key(o)).collect();
        unmet.sort_unstable();
        unmet.dedup();
        unmet.retain(|oid| match built_in(*oid) {
            Some(t) => self.met.insert(*oid, t).is_some(),
            None => true,
        });
        if unmet.is_empty() {
            return Ok(());
        }
        let rows: HashMap<u32, CatalogType> = client
            .query(USER_TYPES_SQL, &[&unmet])
            .pg()?
            .iter()
            .map(|r| {
                let row = CatalogType {
                    oid: r.get(0),
                    typtype: r.get(1),
                    base: r.get(2),
                    elem: r.get(3),
                };
                (row.oid, row)
            })
            .collect();
        for oid in unmet {
            self.met.insert(oid, classify(oid, &rows));
        }
        Ok(())
    }

    /// Replace the rendered texts with the server's text of `cells`, one statement per [`RENDER_CHUNK`] distinct values.
    pub(crate) fn render(&mut self, client: &mut Client, cells: Vec<(u32, Vec<u8>)>) -> Result<()> {
        self.rendered.clear();
        let mut cells = cells;
        cells.sort_unstable();
        cells.dedup();
        for chunk in cells.chunks(RENDER_CHUNK) {
            let raw: Vec<(RawCell<'_>, Type)> = chunk
                .iter()
                .map(|(oid, raw)| (RawCell(raw), bound_type(*oid)))
                .collect();
            let params: Vec<(&(dyn ToSql + Sync), Type)> = raw
                .iter()
                .map(|(cell, ty)| {
                    let cell: &(dyn ToSql + Sync) = cell;
                    (cell, ty.clone())
                })
                .collect();
            let sql = render_statement(chunk.len());
            let row = read_pinned_text(client, |c| c.query_typed_one(&sql, &params)).pg()?;
            let texts: Vec<RawCell<'_>> = row.try_get(0).pg()?;
            self.rendered.extend(
                chunk
                    .iter()
                    .cloned()
                    .zip(texts.iter().map(|t| t.0.to_vec())),
            );
        }
        Ok(())
    }
}

/// `oid` as a parameter type; a user type needs only its OID on the wire.
pub(crate) fn bound_type(oid: u32) -> Type {
    Type::from_oid(oid)
        .unwrap_or_else(|| Type::new(String::new(), oid, Kind::Simple, String::new()))
}

/// The statement that prints `n` parameters through their types' output functions.
fn render_statement(n: usize) -> String {
    let cells: Vec<String> = (1..=n)
        .map(|i| format!("pg_catalog.format('%s', ${i})"))
        .collect();
    format!("SELECT ARRAY[{}]", cells.join(", "))
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::value::RivetValue;
    use crate::source::postgres::wire_types::{
        CatalogType, CellRead, VECTORS, WireType, WireTypes, built_in, classify, declared_text_oid,
        read_any_bytes, render_statement,
    };
    use postgres::types::Type;
    use std::collections::HashMap;

    /// The fuzz entry reads its bytes as every type: eight bytes are a value of more types than none are.
    #[test]
    fn the_fuzz_entry_counts_the_types_that_read_the_bytes() {
        assert_eq!([read_any_bytes(&[0; 8]), read_any_bytes(&[])], [12, 6]);
    }

    /// A binary array: dimensions, then each element's length and bytes.
    fn array(dims: &[i32], elem: u32, cells: &[Option<&[u8]>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&i32::try_from(dims.len()).unwrap().to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes());
        out.extend_from_slice(&elem.to_be_bytes());
        for d in dims {
            out.extend_from_slice(&d.to_be_bytes());
            out.extend_from_slice(&1i32.to_be_bytes());
        }
        for c in cells {
            match c {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(c) => {
                    out.extend_from_slice(&i32::try_from(c.len()).unwrap().to_be_bytes());
                    out.extend_from_slice(c);
                }
            }
        }
        out
    }

    fn row(oid: u32, typtype: &str, base: u32, elem: u32) -> (u32, CatalogType) {
        let typtype = typtype.to_string();
        (
            oid,
            CatalogType {
                oid,
                typtype,
                base,
                elem,
            },
        )
    }

    /// A text, a label, a JSON and the server's own print of a list are refused as broken text when their bytes are not UTF-8; another type is not.
    #[test]
    fn a_cell_whose_text_is_not_utf8_is_broken_text() {
        let mut t = WireTypes::default();
        t.met.insert(90_000, WireType::Label);
        for oid in [90_000, 19, 25, 1042, 1043, 114] {
            assert_eq!(t.read(oid, b"a\xe9", false), CellRead::BrokenText, "{oid}");
        }
        assert_eq!(t.read(3802, b"\x01\"\xe9\"", false), CellRead::BrokenText);
        assert_eq!(t.read(3802, b"\x02{}", false), CellRead::Unrepresentable);
        assert_eq!(t.read(23, b"\xe9", false), CellRead::Unrepresentable);
        let list = array(&[1], 25, &[Some(b"\xe9")]);
        assert_eq!(t.read(1009, &list, false), CellRead::NeedsServer(1009));
        t.rendered.insert((1009, list.clone()), b"{\xe9}".to_vec());
        assert_eq!(t.read(1009, &list, false), CellRead::BrokenText);
    }

    /// The texts of the last batch are forgotten before the next one is printed, and no cell to print asks nothing.
    #[test]
    fn printing_no_cell_forgets_the_last_texts_and_asks_nothing() {
        let (url, queries) = crate::connect::postgres::wire_recorder::recording_server();
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        let mut t = WireTypes::default();
        let list = array(&[1], 25, &[Some(b"\xe9")]);
        t.rendered.insert((1009, list.clone()), b"{\xe9}".to_vec());
        t.render(&mut client, Vec::new()).unwrap();
        assert_eq!(t.read(1009, &list, false), CellRead::NeedsServer(1009));
        drop(client);
        assert_eq!(
            crate::connect::postgres::wire_recorder::sent(queries),
            Vec::<String>::new()
        );
    }

    /// The server prints a list of a column declared text again, and a vector never.
    #[test]
    fn a_vector_is_not_printed_again_for_a_declared_text_column() {
        let printed = |t: &Type| declared_text_oid(&built_in(t.oid()).unwrap());
        assert_eq!(
            printed(&Type::INT4_ARRAY),
            Some(Type::INT4_ARRAY.oid()),
            "a list"
        );
        assert_eq!(VECTORS.each_ref().map(printed), [None, None]);
    }

    /// A domain chain reads as its base, an enum as its label, an enum array as a list, a missing or cyclic type as gone.
    #[test]
    fn a_user_type_is_read_as_what_it_is_built_on() {
        let rows = HashMap::from([
            row(90_001, "d", 90_002, 0),
            row(90_002, "d", 23, 0),
            row(90_003, "e", 0, 0),
            row(90_004, "b", 0, 90_003),
            row(90_005, "c", 0, 0),
            row(90_006, "d", 90_006, 0),
            row(90_007, "d", 90_404, 0),
            row(90_008, "b", 0, 90_002),
        ]);
        assert_eq!(classify(90_001, &rows), WireType::Native(23));
        assert_eq!(classify(90_003, &rows), WireType::Label);
        assert_eq!(
            classify(90_004, &rows),
            WireType::List {
                array: 90_004,
                elem: Box::new(WireType::Label)
            }
        );
        assert_eq!(classify(90_005, &rows), WireType::ServerText(90_005));
        assert_eq!(classify(90_008, &rows), WireType::ServerText(90_008));
        for gone in [90_006, 90_007, 90_404] {
            assert_eq!(classify(gone, &rows), WireType::Gone, "{gone}");
        }
    }

    /// A one-dimensional array is a list with its NULLs; a two-dimensional one and one holding `infinity` go to the server.
    #[test]
    fn an_array_is_a_list_only_when_every_element_has_a_value() {
        let t = WireTypes::default();
        let one = 1i32.to_be_bytes();
        let list = array(&[2], 23, &[Some(&one), None]);
        assert_eq!(
            t.read(1007, &list, false),
            CellRead::Value(RivetValue::Array(vec![
                RivetValue::Int(1),
                RivetValue::Null
            ]))
        );
        assert_eq!(
            t.read(1007, &array(&[], 23, &[]), false),
            CellRead::Value(RivetValue::Array(Vec::new()))
        );
        let square = array(&[1, 1], 23, &[Some(&one)]);
        assert_eq!(t.read(1007, &square, false), CellRead::NeedsServer(1007));
        let forever = array(&[1], 1114, &[Some(&i64::MAX.to_be_bytes())]);
        assert_eq!(t.read(1115, &forever, false), CellRead::NeedsServer(1115));
        assert_eq!(
            t.read(1007, &list[..22], false),
            CellRead::NeedsServer(1007)
        );
    }

    /// A scalar with no representable value is said so, never NULL; an unlearned user type is gone.
    #[test]
    fn a_scalar_out_of_range_is_unrepresentable_and_an_unknown_type_is_gone() {
        let t = WireTypes::default();
        assert_eq!(
            t.read(1114, &i64::MAX.to_be_bytes(), false),
            CellRead::Unrepresentable
        );
        assert_eq!(t.read(90_404, b"x", false), CellRead::Gone);
        assert_eq!(t.read(869, b"x", false), CellRead::NeedsServer(869));
        assert_eq!(
            t.read(1700, &[0, 1, 0, 0, 0, 0, 0, 0, 0, 7], false),
            CellRead::Value(RivetValue::Bytes(b"7".to_vec())),
            "a numeric needs no round trip"
        );
        assert!(t.may_arrive_as_text(869) && !t.may_arrive_as_text(23));
    }

    /// The rendering statement prints each parameter once, in order.
    #[test]
    fn the_rendering_statement_prints_every_parameter() {
        assert_eq!(
            render_statement(2),
            "SELECT ARRAY[pg_catalog.format('%s', $1), pg_catalog.format('%s', $2)]"
        );
    }
}

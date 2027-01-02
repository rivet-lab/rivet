//! The Iceberg schema of a table whose files rivet wrote: column types, ids that never change, and the name mapping.

use std::collections::HashMap;

use anyhow::Result;
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde::{Deserialize, Serialize};

use crate::error::codes;
use crate::iceberg::names::Names;

/// A column of the table, by the id readers match it on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Column {
    pub(crate) id: i32,
    pub(crate) name: String,
    pub(crate) required: bool,
    #[serde(rename = "type")]
    pub(crate) ty: Type,
}

/// An Iceberg type as the metadata spells it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum Type {
    Primitive(String),
    List(ListType),
}

/// A list and the id of its element.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct ListType {
    #[serde(rename = "type")]
    pub(crate) kind: ListKind,
    pub(crate) element_id: i32,
    pub(crate) element_required: bool,
    pub(crate) element: String,
}

/// The one spelling of a list's `type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ListKind {
    List,
}

/// One schema of the table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Schema {
    #[serde(rename = "type")]
    pub(crate) kind: StructKind,
    pub(crate) schema_id: i32,
    pub(crate) fields: Vec<Column>,
}

/// The one spelling of a schema's `type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum StructKind {
    Struct,
}

/// Whether the readers of a table take `a` and `b` for one column: DuckDB, Spark and Trino match names in any letter case.
pub(crate) fn one_name(a: &str, b: &str) -> bool {
    seeded!(
        "iceberg-tells-columns-apart-by-case",
        a == b,
        a.eq_ignore_ascii_case(b)
    )
}

/// Hands out column ids above every id the table has used.
#[derive(Debug)]
pub(crate) struct Ids {
    pub(crate) last: i32,
}

impl Ids {
    /// The next free id.
    fn next(&mut self) -> Result<i32> {
        match self.last.checked_add(1) {
            Some(id) => {
                self.last = id;
                Ok(id)
            }
            None => rivet_bail!(
                codes::LOAD_COLUMN_TYPE_UNSUPPORTED,
                "the Iceberg table has used every column id there is"
            ),
        }
    }
}

/// The refusal of a column whose type an Iceberg v3 table cannot hold.
fn unsupported<T>(name: &str, dt: &DataType) -> Result<T> {
    rivet_bail!(
        codes::LOAD_COLUMN_TYPE_UNSUPPORTED,
        "column '{name}' ({dt}) has no type in an Iceberg v3 table"
    )
}

/// Whether `field` is marked a uuid by its Arrow extension name.
fn is_uuid(field: &Field) -> bool {
    field.extension_type_name() == Some("arrow.uuid")
}

/// The Iceberg primitive `field`'s Parquet column is read as.
fn primitive(name: &str, field: &Field) -> Result<String> {
    let dt = field.data_type();
    Ok(match dt {
        DataType::Boolean => "boolean".into(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => "int".into(),
        DataType::Int64 => "long".into(),
        DataType::Float32 => "float".into(),
        DataType::Float64 => "double".into(),
        DataType::Decimal128(p, s) if *s >= 0 => format!("decimal({p}, {s})"),
        DataType::Date32 => "date".into(),
        DataType::Time64(TimeUnit::Microsecond) => "time".into(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => "timestamp".into(),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => "timestamptz".into(),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => "timestamp_ns".into(),
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => "timestamptz_ns".into(),
        DataType::Utf8 | DataType::LargeUtf8 => "string".into(),
        DataType::Binary | DataType::LargeBinary => "binary".into(),
        DataType::FixedSizeBinary(16) if is_uuid(field) => "uuid".into(),
        DataType::FixedSizeBinary(n) => format!("fixed[{n}]"),
        DataType::Null
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Timestamp(..)
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::BinaryView
        | DataType::Utf8View
        | DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_)
        | DataType::Struct(_)
        | DataType::Union(..)
        | DataType::Dictionary(..)
        | DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..)
        | DataType::Map(..)
        | DataType::RunEndEncoded(..) => return unsupported(name, dt),
    })
}

/// The Arrow type a column of the Iceberg primitive `ty` is written as.
fn arrow_of(ty: &str) -> Option<DataType> {
    let utc = || Some("UTC".into());
    let whole = |n: u32| u8::try_from(n).ok();
    if let Some((p, s)) = decimal_of(ty) {
        return Some(DataType::Decimal128(whole(p)?, i8::try_from(s).ok()?));
    }
    if let Some(n) = ty.strip_prefix("fixed[") {
        return Some(DataType::FixedSizeBinary(
            n.strip_suffix(']')?.parse().ok()?,
        ));
    }
    Some(match ty {
        "boolean" => DataType::Boolean,
        "int" => DataType::Int32,
        "long" => DataType::Int64,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, utc()),
        "timestamp_ns" => DataType::Timestamp(TimeUnit::Nanosecond, None),
        "timestamptz_ns" => DataType::Timestamp(TimeUnit::Nanosecond, utc()),
        "string" => DataType::Utf8,
        "binary" => DataType::Binary,
        "uuid" => DataType::FixedSizeBinary(16),
        _ => return None,
    })
}

/// A field `name` of the Iceberg primitive `ty` whose Parquet column carries the id `id`.
pub(crate) fn field_with_id(name: &str, ty: &str, id: i32) -> Result<Field> {
    let Some(arrow) = arrow_of(ty) else {
        rivet_bail!(
            codes::LOAD_COLUMN_TYPE_UNSUPPORTED,
            "column '{name}' of the Iceberg table is {ty}, which rivet cannot write"
        );
    };
    let mut notes = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
    if ty == "uuid" {
        notes.insert("ARROW:extension:name".to_string(), "arrow.uuid".to_string());
    }
    Ok(Field::new(name, arrow, true).with_metadata(notes))
}

/// The Arrow field a column of the table is written as.
pub(crate) fn field_of(column: &Column) -> Result<Field> {
    match &column.ty {
        Type::Primitive(ty) => field_with_id(&column.name, ty, column.id),
        Type::List(list) => {
            let item = field_with_id("element", &list.element, list.element_id)?;
            let id = (PARQUET_FIELD_ID_META_KEY.to_string(), column.id.to_string());
            let field = Field::new(&column.name, DataType::List(item.into()), true);
            Ok(field.with_metadata(HashMap::from([id])))
        }
    }
}

/// The type of `field`, its list element under the id `held` had or a new one.
fn type_of(field: &Field, held: Option<&Type>, ids: &mut Ids) -> Result<Type> {
    let (DataType::List(item) | DataType::LargeList(item)) = field.data_type() else {
        return Ok(Type::Primitive(primitive(field.name(), field)?));
    };
    let element = primitive(field.name(), item)?;
    let element_id = match held {
        Some(Type::List(list)) => list.element_id,
        Some(Type::Primitive(_)) | None => ids.next()?,
    };
    Ok(Type::List(ListType {
        kind: ListKind::List,
        element_id,
        element_required: false,
        element,
    }))
}

/// The precision and scale of a decimal's spelling.
pub(crate) fn decimal_of(ty: &str) -> Option<(u32, u32)> {
    let (p, s) = ty
        .strip_prefix("decimal(")?
        .strip_suffix(')')?
        .split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

/// The type that reads files of both `a` and `b`, when Iceberg lets a column be promoted to it.
fn widest(a: &str, b: &str) -> Option<String> {
    if a == b {
        return Some(a.to_string());
    }
    for (narrow, wide) in [("int", "long"), ("float", "double")] {
        if [a, b] == [narrow, wide] || [a, b] == [wide, narrow] {
            return Some(wide.to_string());
        }
    }
    let ((p, s), (q, t)) = (decimal_of(a)?, decimal_of(b)?);
    (s == t).then(|| format!("decimal({}, {s})", p.max(q)))
}

/// The type a column that held `held` has once files of `new` join it.
fn joined(name: &str, held: &Type, new: Type) -> Result<Type> {
    let ty = match (held, &new) {
        (Type::Primitive(a), Type::Primitive(b)) => widest(a, b).map(Type::Primitive),
        (Type::List(a), Type::List(b)) => widest(&a.element, &b.element).map(|element| {
            Type::List(ListType {
                element,
                ..b.clone()
            })
        }),
        (Type::Primitive(_), Type::List(_)) | (Type::List(_), Type::Primitive(_)) => None,
    };
    match ty {
        Some(ty) => Ok(ty),
        None => rivet_bail!(
            codes::LOAD_COLUMN_TYPE_UNSUPPORTED,
            "column '{name}' is {} in the Iceberg table and {} in the new files, and Iceberg \
             cannot read both as one column",
            spelled(held),
            spelled(&new)
        ),
    }
}

/// `ty` as a message names it.
pub(crate) fn spelled(ty: &Type) -> String {
    match ty {
        Type::Primitive(p) => p.clone(),
        Type::List(l) => format!("list<{}>", l.element),
    }
}

/// The refusal text for new files with the columns `a` and `b`, which older files hold as one.
fn both_names_of_one(a: &str, b: &str) -> String {
    format!(
        "the new files have the columns `{a}` and `{b}`, and the Iceberg table has one column that \
         was renamed from one of these names to the other: its older files would read as the wrong \
         one. Nothing was written. To go on, set a new `destination.prefix` for the export, run \
         `rivet state reset` for it (a `cdc` export also needs `cdc.initial: snapshot`), then \
         `rivet run` and `rivet load`"
    )
}

/// The column of `held` that files name `name`: the one of that name now, or the one `names` says had it.
fn held_as<'a>(name: &str, held: &'a [Column], names: &Names) -> Option<&'a Column> {
    let now = held.iter().find(|c| c.name == name);
    let now = now.or_else(|| held.iter().find(|c| one_name(&c.name, name)));
    now.or_else(|| {
        let id = names.id_of(name)?;
        held.iter().find(|c| c.id == id)
    })
}

/// The columns of the files, each under the id `held` and `names` know it by, or a new one.
pub(crate) fn columns_of(
    files: &ArrowSchema,
    held: &[Column],
    (names, keep_rows): (&Names, bool),
    ids: &mut Ids,
) -> Result<Vec<Column>> {
    let mut out: Vec<Column> = Vec::with_capacity(files.fields().len());
    for field in files.fields() {
        let before = held_as(field.name(), held, names);
        let id = match before {
            Some(c) => c.id,
            None => ids.next()?,
        };
        if let Some(other) = out.iter().find(|c| c.id == id) {
            return Err(crate::load::refused(
                codes::LOAD_ADOPTION_COLUMN_MISMATCH,
                both_names_of_one(&other.name, field.name()),
            ));
        }
        let new = type_of(field, before.map(|c| &c.ty), ids)?;
        let ty = match before.filter(|_| keep_rows) {
            Some(c) => joined(field.name(), &c.ty, new)?,
            None => new,
        };
        out.push(Column {
            id,
            name: field.name().clone(),
            required: false,
            ty,
        });
    }
    if keep_rows {
        let gone = |c: &&Column| {
            !out.iter()
                .any(|n| n.id == c.id || one_name(&n.name, &c.name))
        };
        let gone: Vec<Column> = held.iter().filter(gone).cloned().collect();
        out.extend(gone);
    }
    Ok(out)
}

#[cfg(test)]
mod tests;

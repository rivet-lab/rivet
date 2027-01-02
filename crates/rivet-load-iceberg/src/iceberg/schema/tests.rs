//! The Iceberg types of Arrow columns, and which of them one column may hold.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

use crate::error::{codes, registered_code};
use crate::iceberg::names::Names;
use crate::iceberg::schema::{Ids, Type, columns_of, field_with_id, primitive, spelled};

/// A column `c` of type `ty`, marked `mark` when it has an extension name.
fn column(ty: DataType, mark: Option<&str>) -> Field {
    let name = mark.map(|m| ("ARROW:extension:name".to_string(), m.to_string()));
    Field::new("c", ty, true).with_metadata(name.into_iter().collect())
}

/// Sixteen bytes are a uuid only when marked as one, and a decimal needs a scale of its own digits.
#[test]
fn sixteen_bytes_are_a_uuid_only_when_marked() {
    let bytes = |mark| column(DataType::FixedSizeBinary(16), mark);
    let spell = |f: &Field| primitive("c", f).unwrap();
    assert_eq!(spell(&bytes(Some("arrow.uuid"))), "uuid");
    assert_eq!(spell(&bytes(Some("arrow.other"))), "fixed[16]");
    assert_eq!(spell(&bytes(None)), "fixed[16]");
    let money = |scale| column(DataType::Decimal128(9, scale), None);
    assert_eq!(spell(&money(0)), "decimal(9, 0)");
    let refused = primitive("c", &money(-1)).unwrap_err();
    assert_eq!(
        registered_code(&refused).unwrap().id,
        codes::LOAD_COLUMN_TYPE_UNSUPPORTED.id
    );
}

/// A list's element widens as a column does, and a refusal spells both types.
#[test]
fn a_list_widens_by_its_element() {
    let list = |item: DataType| {
        let item = Arc::new(Field::new("item", item, true));
        ArrowSchema::new(vec![column(DataType::List(item), None)])
    };
    let mut ids = Ids { last: 0 };
    let held = columns_of(
        &list(DataType::Int32),
        &[],
        (&Names::default(), true),
        &mut ids,
    )
    .unwrap();
    let wide = columns_of(
        &list(DataType::Int64),
        &held,
        (&Names::default(), true),
        &mut ids,
    )
    .unwrap();
    assert_eq!(spelled(&wide[0].ty), "list<long>");
    let Type::List(kept) = &wide[0].ty else {
        panic!("a list stays a list: {wide:?}");
    };
    assert_eq!((wide[0].id, kept.element_id, ids.last), (1, 2, 2));
    let narrow = columns_of(
        &list(DataType::Int32),
        &wide,
        (&Names::default(), true),
        &mut ids,
    )
    .unwrap();
    assert_eq!(spelled(&narrow[0].ty), "list<long>");
    let text = columns_of(
        &list(DataType::Utf8),
        &wide,
        (&Names::default(), true),
        &mut ids,
    )
    .unwrap_err();
    let text = text.to_string();
    assert!(
        text.contains("list<long>") && text.contains("list<string>"),
        "{text}"
    );
    let flat = ArrowSchema::new(vec![column(DataType::Int64, None)]);
    let flat = columns_of(&flat, &wide, (&Names::default(), true), &mut ids).unwrap_err();
    assert!(
        flat.to_string()
            .contains("is list<long> in the Iceberg table and long")
    );
}

/// Every type a table can hold is written as the Arrow type that is read back as it; another is refused.
#[test]
fn a_type_is_written_as_it_is_read() {
    for ty in [
        "boolean",
        "int",
        "long",
        "float",
        "double",
        "decimal(20, 4)",
        "date",
        "time",
        "timestamp",
        "timestamptz",
        "timestamp_ns",
        "timestamptz_ns",
        "string",
        "binary",
        "uuid",
        "fixed[16]",
    ] {
        let field = field_with_id("c", ty, 3).unwrap();
        assert_eq!(primitive("c", &field).unwrap(), ty);
    }
    assert!(field_with_id("c", "geometry", 3).is_err());
}

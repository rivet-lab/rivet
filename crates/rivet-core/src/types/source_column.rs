//! Native database column metadata captured before mapping to a [`RivetType`].

use serde::Serialize;

/// Metadata of one source column; an optional field is set only when the driver provides it, never invented.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourceColumn {
    /// Column name as reported by the source database.
    pub name: String,
    /// Native database type identifier, vendor-specific (`"numeric"`, `"timestamptz"`, `"jsonb"`).
    pub native_type: String,
    /// True when the column may hold NULL; every driver passes `true` today (ADR-0016), so source `NOT NULL` is not propagated.
    pub nullable: bool,
    /// Decimal precision (total significant digits), only when the source declared one.
    pub precision: Option<u8>,
    /// Decimal scale (digits right of the point); PostgreSQL allows a negative one.
    pub scale: Option<i8>,
    /// Length of a variable-length character/binary type when the source declares one.
    pub length: Option<u64>,
    /// Fractional-second precision of a temporal type when declared.
    pub(crate) datetime_precision: Option<u8>,
    /// The number the source's catalog gives the column for as long as it lives; `None` where it gives none or the read does not tell it.
    pub number: Option<i64>,
}

impl SourceColumn {
    /// A column whose native type carries no length or precision metadata.
    pub fn simple(name: impl Into<String>, native_type: impl Into<String>, nullable: bool) -> Self {
        Self {
            name: name.into(),
            native_type: native_type.into(),
            nullable,
            precision: None,
            scale: None,
            length: None,
            datetime_precision: None,
            number: None,
        }
    }

    /// This column under the `number` its catalog gives it.
    pub fn numbered(self, number: Option<i64>) -> Self {
        Self { number, ..self }
    }

    /// Convenience constructor for declared decimal columns.
    pub fn decimal(
        name: impl Into<String>,
        native_type: impl Into<String>,
        nullable: bool,
        precision: u8,
        scale: i8,
    ) -> Self {
        Self {
            name: name.into(),
            native_type: native_type.into(),
            nullable,
            precision: Some(precision),
            scale: Some(scale),
            length: None,
            datetime_precision: None,
            number: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::types::source_column::SourceColumn;

    #[test]
    fn simple_constructor_leaves_optional_metadata_blank() {
        let c = SourceColumn::simple("id", "int8", false);
        assert_eq!(c.name, "id");
        assert_eq!(c.native_type, "int8");
        assert!(!c.nullable);
        assert_eq!(c.precision, None);
        assert_eq!(c.scale, None);
        assert_eq!(c.length, None);
        assert_eq!(c.datetime_precision, None);
    }

    /// A column has no number until its catalog gives one, and keeps all else it was told.
    #[test]
    fn a_column_takes_the_number_of_its_catalog() {
        let plain = SourceColumn::simple("id", "int8", false);
        assert_eq!(plain.number, None);
        let numbered = plain.clone().numbered(Some(3));
        assert_eq!(numbered.number, Some(3));
        assert_eq!(numbered.numbered(None), plain);
    }

    #[test]
    fn decimal_constructor_sets_precision_scale() {
        let c = SourceColumn::decimal("amount", "numeric", true, 18, 2);
        assert_eq!(c.precision, Some(18));
        assert_eq!(c.scale, Some(2));
        assert!(c.nullable);
    }

    #[test]
    fn negative_scale_is_supported_for_postgres_numeric() {
        let c = SourceColumn::decimal("rough", "numeric", false, 5, -2);
        assert_eq!(c.scale, Some(-2));
    }

    #[test]
    fn source_column_serializes_nullable_optional_fields() {
        let c = SourceColumn::decimal("amount", "numeric", true, 18, 2);
        let json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&c).expect("serialize")).expect("parse");
        assert_eq!(json["name"], "amount");
        assert_eq!(json["native_type"], "numeric");
        assert_eq!(json["nullable"], true);
        assert_eq!(json["precision"], 18);
        assert_eq!(json["scale"], 2);
        assert!(json["length"].is_null());
        assert!(json["datetime_precision"].is_null());
    }
}

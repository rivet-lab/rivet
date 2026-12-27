//! One classification of an Oracle column's driver type.

use oracledb::Metadata;

rivet_core::enum_with_all! {
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OraKind {
    Number,
    BinaryFloat,
    BinaryDouble,
    Boolean,
    Date,
    Timestamp,
    TimestampTz,
    TimestampLtz,
    IntervalDs,
    IntervalYm,
    /// VARCHAR2 / NVARCHAR2 / CHAR / NCHAR / LONG.
    Text,
    /// CLOB / NCLOB.
    Clob,
    Blob,
    /// RAW / LONG RAW.
    Raw,
    /// ROWID / UROWID.
    Rowid,
    Json,
    /// XMLTYPE or an object type, which older drivers describe alike.
    Object,
    Vector,
    Other,
}
}

/// Every driver type rivet decides on, with its kind; any other is `OraKind::Other`.
pub(super) const DRIVER_TYPES: [(&str, OraKind); 27] = [
    ("DB_TYPE_NUMBER", OraKind::Number),
    ("DB_TYPE_BINARY_FLOAT", OraKind::BinaryFloat),
    ("DB_TYPE_BINARY_DOUBLE", OraKind::BinaryDouble),
    ("DB_TYPE_BOOLEAN", OraKind::Boolean),
    ("DB_TYPE_DATE", OraKind::Date),
    ("DB_TYPE_TIMESTAMP", OraKind::Timestamp),
    ("DB_TYPE_TIMESTAMP_TZ", OraKind::TimestampTz),
    ("DB_TYPE_TIMESTAMP_LTZ", OraKind::TimestampLtz),
    ("DB_TYPE_INTERVAL_DS", OraKind::IntervalDs),
    ("DB_TYPE_INTERVAL_YM", OraKind::IntervalYm),
    ("DB_TYPE_VARCHAR", OraKind::Text),
    ("DB_TYPE_NVARCHAR", OraKind::Text),
    ("DB_TYPE_CHAR", OraKind::Text),
    ("DB_TYPE_NCHAR", OraKind::Text),
    ("DB_TYPE_LONG", OraKind::Text),
    ("DB_TYPE_LONG_NVARCHAR", OraKind::Text),
    ("DB_TYPE_CLOB", OraKind::Clob),
    ("DB_TYPE_NCLOB", OraKind::Clob),
    ("DB_TYPE_BLOB", OraKind::Blob),
    ("DB_TYPE_RAW", OraKind::Raw),
    ("DB_TYPE_LONG_RAW", OraKind::Raw),
    ("DB_TYPE_ROWID", OraKind::Rowid),
    ("DB_TYPE_UROWID", OraKind::Rowid),
    ("DB_TYPE_JSON", OraKind::Json),
    ("DB_TYPE_OBJECT", OraKind::Object),
    ("DB_TYPE_XMLTYPE", OraKind::Object),
    ("DB_TYPE_VECTOR", OraKind::Vector),
];

impl OraKind {
    pub(super) fn of(meta: &Metadata) -> Self {
        Self::from_driver_name(meta.db_type().name())
    }

    fn from_driver_name(name: &str) -> Self {
        DRIVER_TYPES
            .iter()
            .find(|(driver, _)| *driver == name)
            .filter(|_| seeded!("oracle-xmltype-refused", name != "DB_TYPE_XMLTYPE", true))
            .map_or(Self::Other, |(_, kind)| *kind)
    }

    /// The server-side expression a column of this kind is fetched through, or `None` to fetch it as is.
    pub(super) fn projection(self, quoted: &str) -> Option<String> {
        Some(match self {
            Self::TimestampTz | Self::TimestampLtz => format!("SYS_EXTRACT_UTC({quoted})"),
            Self::Rowid => format!("ROWIDTOCHAR({quoted})"),
            Self::Json => format!("JSON_SERIALIZE({quoted} RETURNING CLOB)"),
            Self::Object => format!("XMLSERIALIZE(CONTENT {quoted} AS CLOB)"),
            Self::Vector => format!("FROM_VECTOR({quoted} RETURNING CLOB)"),
            Self::Number
            | Self::BinaryFloat
            | Self::BinaryDouble
            | Self::Boolean
            | Self::Date
            | Self::Timestamp
            | Self::IntervalDs
            | Self::IntervalYm
            | Self::Text
            | Self::Clob
            | Self::Blob
            | Self::Raw
            | Self::Other => return None,
        })
    }

    /// Fetched as a LOB (natively, or re-projected to CLOB), so a row's width is unknowable up front.
    pub(super) fn fetched_as_lob(self) -> bool {
        matches!(
            self,
            Self::Clob | Self::Blob | Self::Json | Self::Object | Self::Vector
        )
    }

    /// The driver returns a zero-length LOB as NULL; these kinds carry a server-side flag.
    pub(super) fn needs_empty_flag(self) -> bool {
        matches!(self, Self::Clob | Self::Blob)
    }
}

/// The lowercase native label (`number`, `timestamp_tz`, …) of a driver type name.
pub(super) fn native_label(meta: &Metadata) -> String {
    label_of(meta.db_type().name())
}

/// The lowercase native label of the driver type `name`: an NCLOB is fetched as `LONG_NVARCHAR`, an XMLTYPE keeps the label `object`.
pub(super) fn label_of(name: &str) -> String {
    match name.trim_start_matches("DB_TYPE_") {
        "LONG_NVARCHAR" => "nclob".into(),
        "XMLTYPE" => "object".into(),
        described => described.to_lowercase(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_driver_name_rivet_decides_on_has_its_kind() {
        let k = OraKind::from_driver_name;
        assert_eq!(k("DB_TYPE_NUMBER"), OraKind::Number);
        assert_eq!(k("DB_TYPE_BINARY_FLOAT"), OraKind::BinaryFloat);
        assert_eq!(k("DB_TYPE_BINARY_DOUBLE"), OraKind::BinaryDouble);
        assert_eq!(k("DB_TYPE_BOOLEAN"), OraKind::Boolean);
        assert_eq!(k("DB_TYPE_DATE"), OraKind::Date);
        assert_eq!(k("DB_TYPE_TIMESTAMP"), OraKind::Timestamp);
        assert_eq!(k("DB_TYPE_TIMESTAMP_TZ"), OraKind::TimestampTz);
        assert_eq!(k("DB_TYPE_TIMESTAMP_LTZ"), OraKind::TimestampLtz);
        assert_eq!(k("DB_TYPE_INTERVAL_DS"), OraKind::IntervalDs);
        assert_eq!(k("DB_TYPE_INTERVAL_YM"), OraKind::IntervalYm);
        for t in [
            "VARCHAR",
            "NVARCHAR",
            "CHAR",
            "NCHAR",
            "LONG",
            "LONG_NVARCHAR",
        ] {
            assert_eq!(k(&format!("DB_TYPE_{t}")), OraKind::Text, "{t}");
        }
        assert_eq!(k("DB_TYPE_CLOB"), OraKind::Clob);
        assert_eq!(k("DB_TYPE_NCLOB"), OraKind::Clob);
        assert_eq!(k("DB_TYPE_BLOB"), OraKind::Blob);
        assert_eq!(k("DB_TYPE_RAW"), OraKind::Raw);
        assert_eq!(k("DB_TYPE_LONG_RAW"), OraKind::Raw);
        assert_eq!(k("DB_TYPE_ROWID"), OraKind::Rowid);
        assert_eq!(k("DB_TYPE_UROWID"), OraKind::Rowid);
        assert_eq!(k("DB_TYPE_JSON"), OraKind::Json);
        assert_eq!(k("DB_TYPE_OBJECT"), OraKind::Object);
        assert_eq!(k("DB_TYPE_XMLTYPE"), OraKind::Object);
        assert_eq!(k("DB_TYPE_VECTOR"), OraKind::Vector);
        assert_eq!(k("DB_TYPE_BFILE"), OraKind::Other);
    }

    #[test]
    fn a_driver_type_is_labelled_by_the_column_type_it_is_fetched_from() {
        assert_eq!(label_of("DB_TYPE_LONG_NVARCHAR"), "nclob");
        assert_eq!(label_of("DB_TYPE_XMLTYPE"), "object");
        assert_eq!(label_of("DB_TYPE_LONG"), "long");
        assert_eq!(label_of("DB_TYPE_TIMESTAMP_TZ"), "timestamp_tz");
    }

    #[test]
    fn only_undecodable_kinds_are_reprojected() {
        let q = "\"C\"";
        assert_eq!(
            OraKind::TimestampTz.projection(q).as_deref(),
            Some("SYS_EXTRACT_UTC(\"C\")")
        );
        assert_eq!(
            OraKind::TimestampLtz.projection(q).as_deref(),
            Some("SYS_EXTRACT_UTC(\"C\")")
        );
        assert_eq!(
            OraKind::Rowid.projection(q).as_deref(),
            Some("ROWIDTOCHAR(\"C\")")
        );
        assert_eq!(
            OraKind::Json.projection(q).as_deref(),
            Some("JSON_SERIALIZE(\"C\" RETURNING CLOB)")
        );
        assert_eq!(
            OraKind::Object.projection(q).as_deref(),
            Some("XMLSERIALIZE(CONTENT \"C\" AS CLOB)")
        );
        assert_eq!(
            OraKind::Vector.projection(q).as_deref(),
            Some("FROM_VECTOR(\"C\" RETURNING CLOB)")
        );
        for k in [
            OraKind::Number,
            OraKind::Timestamp,
            OraKind::Clob,
            OraKind::IntervalDs,
        ] {
            assert_eq!(k.projection(q), None, "{k:?}");
        }
        assert!(OraKind::Clob.needs_empty_flag() && OraKind::Blob.needs_empty_flag());
        assert!(!OraKind::Raw.needs_empty_flag() && !OraKind::Text.needs_empty_flag());
        for k in [
            OraKind::Clob,
            OraKind::Blob,
            OraKind::Json,
            OraKind::Object,
            OraKind::Vector,
        ] {
            assert!(k.fetched_as_lob(), "{k:?}");
        }
        assert!(!OraKind::Text.fetched_as_lob() && !OraKind::Raw.fetched_as_lob());
    }
}

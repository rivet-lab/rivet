//! What MySQL knows about its own column types, as the override table asks it.

use crate::answer::Answer;
use crate::config::SourceType;
use crate::mysql::arrow_convert;
use crate::types::kind::CommonKind;
use crate::types::override_table::{Kind, is_bit_native};
use crate::types::{EngineTypes, OrderBreak, RivetType, TypeMapping, listed_order};

use crate::mysql::MysqlEngine;

impl EngineTypes for MysqlEngine {
    fn engine_name(&self) -> &dyn std::fmt::Debug {
        &SourceType::Mysql
    }

    fn common_kinds(&self) -> Vec<CommonKind> {
        arrow_convert::common_kinds()
    }

    fn seek_order(&self, mapping: &TypeMapping) -> Answer<(), OrderBreak> {
        listed_order(self, mapping)
    }

    fn declares_types(&self) -> bool {
        true
    }

    fn native_types(&self) -> Vec<String> {
        arrow_convert::native_types()
    }

    fn cdc_common_kinds(&self) -> Vec<CommonKind> {
        self.common_kinds()
    }

    fn reads(&self, native: &str, src: Kind, tgt: Kind) -> bool {
        mysql_reads(is_bit_native(native), src, tgt)
    }

    fn reads_unmapped(&self, native: &str) -> bool {
        !(is_spatial(native) && seeded!("mysql-spatial-override-raw-bytes", false, true))
    }

    fn refuses_time_over_time(&self) -> bool {
        true
    }

    fn decimal_ceiling(&self) -> Option<u8> {
        None
    }

    fn is_never_json_bytes(&self, native: &str, t: &RivetType) -> bool {
        *t == RivetType::Binary || is_bit_native(native)
    }

    fn is_never_json_unmapped(&self, _t: &RivetType) -> bool {
        false
    }

    fn is_xml_document(&self, _native: &str) -> bool {
        false
    }

    fn own_refusal(
        &self,
        native: &str,
        detected: &RivetType,
        target: &RivetType,
    ) -> Option<(&'static str, &'static str)> {
        if matches!(
            (detected, target),
            (RivetType::Time { .. }, RivetType::Time { .. })
        ) {
            return Some((
                "and a MySQL TIME is a signed duration to 838:59:59 that no time of day holds",
                "Remove the override: the column is delivered as `[-]hh:mm:ss.ffffff` text on \
                 batch and on CDC.",
            ));
        }
        is_spatial(native).then_some((
            "and would deliver MySQL's internal SRID and WKB bytes, not that type",
            "Instead: declare `text` (the standard WKB as lowercase hex, the form an undeclared \
             column has) or `binary` (MySQL's internal bytes), or remove the override.",
        ))
    }

    fn native_label<'a>(&self, native: &'a str) -> &'a str {
        native
    }

    fn stream_refuses_unread_text(&self, _src: &RivetType) -> bool {
        false
    }

    fn unordered_text_cursor(&self) -> Option<fn(&RivetType) -> bool> {
        None
    }

    fn keeps_values(&self, from: &str, to: &str) -> bool {
        from == to || crate::mysql::column_alters::keeps_values(from, to)
    }

    fn stopped_delete(&self, _columns: &[TypeMapping]) -> Option<String> {
        None
    }
}

/// Whether a native type is MySQL `geometry`.
fn is_spatial(native: &str) -> bool {
    native.eq_ignore_ascii_case("geometry")
}

/// The kinds a MySQL column of kind `src`, a `bit` or not, is read as.
fn mysql_reads(bit: bool, src: Kind, tgt: Kind) -> bool {
    use Kind::{
        Binary, Bool, Date, Dec, Enum, F32, F64, I16, I32, I64, Interval, Json, List, Naive,
        NaiveNs, Text, Time, U64, Unsupported, Utc, UtcNs, Uuid,
    };
    let allowed: &[Kind] = match src {
        Bool if bit => &[Bool, I64, Binary, Text],
        I16 | I32 | I64 | U64 if bit => &[I64, Binary, Text],
        Bool => &[Bool, I16, I32, I64, F32, F64, Dec, Text, Json],
        I16 | I32 | I64 | U64 => &[Bool, I16, I32, I64, F32, F64, Dec, Text, Json],
        F32 => &[F32, F64, Text, Json],
        F64 => &[F64, Text, Json],
        Dec => &[I16, I32, I64, F64, Dec, Text, Json],
        Text => &[
            I16, I32, I64, F32, F64, Dec, Date, Naive, Utc, Uuid, Text, Json,
        ],
        Unsupported => &[Binary, Text],
        Enum | Json => &[Binary, Text, Json],
        Binary => &[Bool, Uuid, Binary, Text],
        Date => &[Date, Naive, Utc, Text],
        Naive | Utc => {
            if seeded!("override-without-builder-internal-stop", true, false) {
                &[Naive, Utc, NaiveNs, UtcNs, Text]
            } else {
                &[Naive, Utc, Text]
            }
        }
        Time | NaiveNs | UtcNs | Interval | Uuid | List => &[],
    };
    allowed.contains(&tgt)
}

#[cfg(test)]
mod tests {
    use crate::mysql::MysqlEngine;
    use crate::types::override_table::{override_is_read, resolve_column};
    use crate::types::{ColumnOverrides, EngineTypes, RivetType, TimeUnit};

    /// The text of the refusal `resolve_column` raises for a pair the table does not read.
    fn refusal_message(
        types: &dyn EngineTypes,
        column: &str,
        native: &str,
        detected: &RivetType,
        target: &RivetType,
    ) -> String {
        let overrides = ColumnOverrides::from([(column.to_string(), target.clone())]);
        resolve_column(types, &overrides, column, native, || detected.clone())
            .unwrap_err()
            .to_string()
    }

    fn ts(unit: TimeUnit, utc: bool) -> RivetType {
        RivetType::Timestamp {
            unit,
            timezone: utc.then(|| "UTC".into()),
        }
    }

    fn us_stamp() -> RivetType {
        ts(TimeUnit::Microsecond, false)
    }

    fn unsupported(native: &str) -> RivetType {
        RivetType::Unsupported {
            native_type: native.into(),
            reason: "no mapping".into(),
        }
    }

    /// A MySQL TIME reads neither `time` nor `time_ns`, and the refusal says how it is delivered.
    #[test]
    fn a_mysql_time_reads_no_time_declaration() {
        let time = |unit| RivetType::Time { unit };
        let us = time(TimeUnit::Microsecond);
        for target in [us.clone(), time(TimeUnit::Nanosecond)] {
            assert!(!override_is_read(&MysqlEngine, "time", &us, &target));
            assert_eq!(
                refusal_message(&MysqlEngine, "c", "time", &us, &target),
                format!(
                    "column `c` is time (read as {}) and `columns:` declares it {} — Mysql does not \
                     convert that pair, and a MySQL TIME is a signed duration to 838:59:59 that no \
                     time of day holds. Remove the override: the column is delivered as \
                     `[-]hh:mm:ss.ffffff` text on batch and on CDC.",
                    us.label(),
                    target.label()
                )
            );
        }
    }

    #[test]
    fn mysql_reads_a_date_and_a_datetime_as_the_stamps_and_text_it_can_build() {
        let us = |utc| ts(TimeUnit::Microsecond, utc);
        let read = [
            ("date", RivetType::Date, RivetType::Date),
            ("date", RivetType::Date, us(false)),
            ("date", RivetType::Date, us(true)),
            ("date", RivetType::Date, RivetType::Text),
            ("datetime", us(false), us(true)),
            ("datetime", us(true), us(false)),
            ("datetime", us(false), RivetType::Text),
        ];
        for (native, src, tgt) in read {
            assert!(
                override_is_read(&MysqlEngine, native, &src, &tgt),
                "mysql {native} -> {}",
                tgt.label()
            );
        }
    }

    #[test]
    fn mysql_refuses_a_stamp_or_date_override_it_cannot_build() {
        let us = |utc| ts(TimeUnit::Microsecond, utc);
        let ns = |utc| ts(TimeUnit::Nanosecond, utc);
        let refused = [
            ("date", RivetType::Date, RivetType::Int64),
            ("date", RivetType::Date, ns(false)),
            ("datetime", us(false), RivetType::Date),
            ("datetime", us(false), ns(false)),
            ("datetime", us(false), ns(true)),
            ("datetime", us(true), ns(true)),
            ("datetime", us(false), RivetType::Int64),
        ];
        for (native, src, tgt) in refused {
            assert!(
                !override_is_read(&MysqlEngine, native, &src, &tgt),
                "mysql {native} -> {}",
                tgt.label()
            );
        }
    }

    #[test]
    fn mysql_reads_a_spatial_column_as_text_or_bytes_only() {
        let geometry = unsupported("geometry");
        for tgt in [RivetType::Text, RivetType::String, RivetType::Binary] {
            assert!(
                override_is_read(&MysqlEngine, "geometry", &geometry, &tgt),
                "mysql geometry -> {}",
                tgt.label()
            );
        }
        for tgt in [
            RivetType::Json,
            RivetType::Int64,
            RivetType::Float64,
            RivetType::Bool,
            RivetType::Date,
            RivetType::Uuid,
        ] {
            assert!(
                !override_is_read(&MysqlEngine, "geometry", &geometry, &tgt),
                "mysql geometry -> {}",
                tgt.label()
            );
        }
    }

    #[test]
    fn a_json_refusal_names_the_text_remedy_and_not_the_null_it_never_writes() {
        let text = refusal_message(
            &MysqlEngine,
            "created",
            "datetime",
            &us_stamp(),
            &RivetType::Json,
        );
        assert_eq!(
            text,
            "column `created` is datetime (read as timestamp(microsecond)) and `columns:` declares it json — Mysql does \
             not convert that pair, and its text is never JSON. Instead: declare `created: text` to deliver the \
             column as text, or remove the override."
        );
    }

    #[test]
    fn a_mysql_time_is_not_read_as_text_by_the_batch_table() {
        let time = RivetType::Time {
            unit: TimeUnit::Microsecond,
        };
        assert!(!override_is_read(
            &MysqlEngine,
            "time",
            &time,
            &RivetType::String,
        ));
    }

    /// MySQL refuses a time over a time, keeps a spatial column back from a raw read and never reads a bit or binary as JSON.
    #[test]
    fn mysql_states_its_column_facts() {
        let types = MysqlEngine;
        assert_eq!(format!("{:?}", types.engine_name()), "Mysql");
        assert!(types.reads_unmapped("year"));
        assert!(!types.reads_unmapped("GEOMETRY"));
        assert!(types.refuses_time_over_time());
        assert_eq!(types.decimal_ceiling(), None);
        assert!(types.is_never_json_bytes("varbinary", &RivetType::Binary));
        assert!(types.is_never_json_bytes("bit(8)", &RivetType::Int64));
        assert!(!types.is_never_json_bytes("bigint", &RivetType::Int64));
        assert!(!types.is_xml_document("xml"));
        assert_eq!(types.native_label("datetimen"), "datetimen");
    }

    /// The stream raises no refusal of its own for a text declaration.
    #[test]
    fn a_mysql_stream_raises_no_text_refusal_of_its_own() {
        for src in [RivetType::Date, RivetType::Uuid, RivetType::Int64] {
            assert!(!MysqlEngine.stream_refuses_unread_text(&src), "{src:?}");
        }
        assert!(MysqlEngine.unordered_text_cursor().is_none());
        assert_eq!(MysqlEngine.stopped_delete(&[]), None);
    }

    /// The order of a type the engine delivers is a fact, its length aside; a type of another server is not known.
    #[test]
    fn only_a_type_of_the_engine_has_a_known_order() {
        use crate::answer::{Evidence, Fact, No, Why};
        use crate::types::{SourceColumn, TypeMapping};
        let told = |native: &str| {
            let column = SourceColumn::simple("k", native, false);
            let mapping = TypeMapping::from_source(&column, RivetType::String);
            let told = MysqlEngine.seek_order(&mapping).settle(|no| no);
            told.map(|proof| proof.evidence())
        };
        assert_eq!(
            told("VARCHAR(40)"),
            Ok(Evidence::Fact(Fact::SortsAsItCompares))
        );
        assert_eq!(
            told("bigint unsigned"),
            Ok(Evidence::Fact(Fact::SortsAsItCompares))
        );
        let other = No::NotKnown(Why::NotListed("inet6".to_string()));
        assert_eq!(told("inet6"), Err(other));
    }

    /// The native types MySQL delivers, named as a mapping reports them.
    #[test]
    fn the_native_types_are_the_ones_a_column_is_delivered_from() {
        assert_eq!(
            MysqlEngine.native_types(),
            [
                "bigint",
                "bigint unsigned",
                "binary",
                "bit",
                "bit(1)",
                "blob",
                "char",
                "date",
                "datetime",
                "decimal",
                "double",
                "enum",
                "float",
                "geometry",
                "int",
                "int unsigned",
                "json",
                "set",
                "smallint",
                "smallint unsigned",
                "time",
                "timestamp",
                "tinyint",
                "tinyint unsigned",
                "tinyint(1)",
                "varbinary",
                "varchar",
                "year"
            ]
        );
    }
}

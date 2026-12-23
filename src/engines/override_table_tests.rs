//! The override table over every engine's own type facts: one body for all engines.

use crate::config::SourceType;
use crate::error::codes;
use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
use crate::types::override_table as table;
use crate::types::{ColumnOverrides, EngineTypes, RivetType, TimeUnit, TypeMapping, UnreadTypes};

/// The type facts of `engine`, from the engine assembly.
fn of(engine: SourceType) -> &'static dyn EngineTypes {
    crate::engines::of(engine).types()
}

/// [`table::override_is_read`] asked of `engine`.
fn override_is_read(engine: SourceType, native: &str, src: &RivetType, tgt: &RivetType) -> bool {
    table::override_is_read(of(engine), native, src, tgt)
}

/// [`table::resolve_column`] asked of `engine`.
fn resolve_column(
    engine: SourceType,
    overrides: &ColumnOverrides,
    column: &str,
    native: &str,
    autodetect: impl FnOnce() -> RivetType,
) -> crate::error::Result<RivetType> {
    table::resolve_column(of(engine), overrides, column, native, autodetect)
}

/// The text of the refusal `resolve_column` raises for a pair the table does not read.
fn refusal_message(
    engine: SourceType,
    column: &str,
    native: &str,
    detected: &RivetType,
    target: &RivetType,
) -> String {
    let overrides = one(column, target.clone());
    resolve_column(engine, &overrides, column, native, || detected.clone())
        .unwrap_err()
        .to_string()
}

/// [`table::is_never_json_mapping`] asked of `engine`, or of an engine that claims no fact.
#[cfg(test)]
fn is_never_json_mapping(engine: Option<SourceType>, m: &TypeMapping) -> bool {
    let unread: &dyn EngineTypes = &UnreadTypes(SourceType::Mongo);
    table::is_never_json_mapping(engine.map_or(unread, of), m)
}

fn one(column: &str, t: RivetType) -> ColumnOverrides {
    ColumnOverrides::from([(column.to_string(), t)])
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

fn decimal(precision: u8, scale: i8) -> RivetType {
    RivetType::Decimal { precision, scale }
}

fn dec(precision: u8, scale: i8) -> RivetType {
    RivetType::Decimal { precision, scale }
}

fn unsupported(native: &str) -> RivetType {
    RivetType::Unsupported {
        native_type: native.into(),
        reason: "no mapping".into(),
    }
}

/// `time` reads a time of either unit; `time_ns` only one the source already holds at nanoseconds.
#[test]
fn time_ns_is_read_only_over_a_nanosecond_time() {
    let time = |unit| RivetType::Time { unit };
    let (us, ns) = (time(TimeUnit::Microsecond), time(TimeUnit::Nanosecond));
    for engine in [SourceType::Mssql, SourceType::Postgres] {
        assert!(!override_is_read(engine, "time", &us, &ns), "{engine:?}");
        assert!(override_is_read(engine, "time", &us, &us), "{engine:?}");
        assert!(override_is_read(engine, "time", &ns, &ns), "{engine:?}");
        assert!(override_is_read(engine, "time", &ns, &us), "{engine:?}");
    }
}

#[test]
fn postgres_reads_a_date_time_timestamp_or_array_as_text_and_nothing_wider() {
    let ts = |tz| RivetType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: tz,
    };
    let time = RivetType::Time {
        unit: TimeUnit::Microsecond,
    };
    let list = RivetType::List {
        inner: Box::new(RivetType::Int32),
    };
    for (native, src) in [
        ("date", RivetType::Date),
        ("time", time.clone()),
        ("timestamp", ts(None)),
        ("timestamptz", ts(Some("UTC".into()))),
        ("_int4", list.clone()),
    ] {
        assert!(
            override_is_read(SourceType::Postgres, native, &src, &RivetType::String),
            "{native}"
        );
        assert!(
            !override_is_read(SourceType::Postgres, native, &src, &RivetType::Json),
            "{native} json"
        );
        assert!(
            !override_is_read(SourceType::Postgres, native, &src, &RivetType::Int64),
            "{native} int"
        );
    }
    assert!(!override_is_read(
        SourceType::Postgres,
        "date",
        &RivetType::Date,
        &ts(None)
    ));
    assert!(!override_is_read(
        SourceType::Postgres,
        "time",
        &time,
        &RivetType::Date
    ));
    assert!(!override_is_read(
        SourceType::Mssql,
        "date",
        &RivetType::Date,
        &RivetType::String
    ));
}

#[test]
fn text_is_read_over_the_typed_columns_whose_server_text_the_stream_writes() {
    let admitted = [
        (SourceType::Postgres, "bool", RivetType::Bool),
        (SourceType::Postgres, "int2", RivetType::Int16),
        (SourceType::Postgres, "int4", RivetType::Int32),
        (SourceType::Postgres, "int8", RivetType::Int64),
        (SourceType::Postgres, "oid", RivetType::Int64),
        (SourceType::Postgres, "rivet_posint", RivetType::Int32),
        (SourceType::Mssql, "bigint", RivetType::Int64),
        (SourceType::Mssql, "int", RivetType::Int32),
        (SourceType::Mssql, "smallint", RivetType::Int16),
        (SourceType::Mssql, "tinyint", RivetType::Int16),
        (SourceType::Mssql, "decimal", decimal(18, 4)),
        (SourceType::Mssql, "money", decimal(19, 4)),
        (SourceType::Mssql, "smallmoney", decimal(10, 4)),
    ];
    for (engine, native, src) in admitted {
        for tgt in [RivetType::String, RivetType::Text] {
            assert!(
                override_is_read(engine, native, &src, &tgt),
                "{engine:?} {native} {tgt:?}"
            );
        }
    }
}

#[test]
fn text_is_still_refused_over_the_columns_the_stream_spells_otherwise_and_the_neighbours_keep_their_verdict()
 {
    let time = RivetType::Time {
        unit: TimeUnit::Microsecond,
    };
    let refused = [
        (SourceType::Postgres, "bytea", RivetType::Binary),
        (SourceType::Postgres, "float4", RivetType::Float32),
        (SourceType::Postgres, "float8", RivetType::Float64),
        (SourceType::Mssql, "bitn", RivetType::Bool),
        (SourceType::Mssql, "float8", RivetType::Float64),
        (SourceType::Mssql, "float4", RivetType::Float32),
        (SourceType::Mssql, "timen", time),
        (SourceType::Mssql, "bigbinary", RivetType::Binary),
        (SourceType::Mssql, "bigvarbin", RivetType::Binary),
        (SourceType::Mssql, "image", RivetType::Binary),
    ];
    for (engine, native, src) in refused {
        assert!(
            !override_is_read(engine, native, &src, &RivetType::String),
            "{engine:?} {native}"
        );
    }
    let neighbours = [
        (
            SourceType::Postgres,
            "int4",
            RivetType::Int32,
            RivetType::Json,
            false,
        ),
        (
            SourceType::Postgres,
            "int4",
            RivetType::Int32,
            RivetType::Float64,
            false,
        ),
        (
            SourceType::Postgres,
            "int4",
            RivetType::Int32,
            RivetType::Int64,
            true,
        ),
        (
            SourceType::Postgres,
            "bool",
            RivetType::Bool,
            RivetType::Int64,
            false,
        ),
        (
            SourceType::Postgres,
            "bool",
            RivetType::Bool,
            RivetType::Json,
            false,
        ),
        (
            SourceType::Postgres,
            "numeric",
            decimal(18, 4),
            RivetType::String,
            true,
        ),
        (
            SourceType::Postgres,
            "numeric",
            decimal(18, 4),
            RivetType::Json,
            true,
        ),
        (
            SourceType::Mssql,
            "int",
            RivetType::Int32,
            RivetType::Json,
            false,
        ),
        (
            SourceType::Mssql,
            "int",
            RivetType::Int32,
            RivetType::Int64,
            false,
        ),
        (
            SourceType::Mssql,
            "int",
            RivetType::Int32,
            decimal(18, 4),
            true,
        ),
        (
            SourceType::Mssql,
            "bigint",
            RivetType::Int64,
            decimal(18, 4),
            true,
        ),
        (
            SourceType::Mssql,
            "decimal",
            decimal(18, 4),
            RivetType::Json,
            false,
        ),
        (
            SourceType::Mssql,
            "decimal",
            decimal(18, 4),
            RivetType::Float64,
            false,
        ),
        (
            SourceType::Mssql,
            "money",
            decimal(19, 4),
            RivetType::Float64,
            true,
        ),
        (
            SourceType::Mssql,
            "bitn",
            RivetType::Bool,
            RivetType::Int64,
            false,
        ),
        (
            SourceType::Mysql,
            "int",
            RivetType::Int32,
            RivetType::String,
            true,
        ),
        (
            SourceType::Mysql,
            "decimal",
            decimal(18, 4),
            RivetType::String,
            true,
        ),
        (
            SourceType::Mysql,
            "double",
            RivetType::Float64,
            RivetType::String,
            true,
        ),
        (
            SourceType::Oracle,
            "number",
            decimal(18, 4),
            RivetType::String,
            true,
        ),
        (
            SourceType::Oracle,
            "binary_double",
            RivetType::Float64,
            RivetType::String,
            true,
        ),
    ];
    for (engine, native, src, tgt, read) in neighbours {
        assert_eq!(
            override_is_read(engine, native, &src, &tgt),
            read,
            "{engine:?} {native} -> {tgt:?}"
        );
    }
}

#[test]
fn a_column_without_an_override_keeps_its_detected_type_on_every_engine() {
    for e in SourceType::ALL {
        let got = resolve_column(e, &one("other", RivetType::Int64), "c", "x", || {
            RivetType::Date
        });
        assert_eq!(got.unwrap(), RivetType::Date, "{e:?}");
    }
}

#[test]
fn an_override_to_the_detected_type_is_read_on_every_engine() {
    for e in SourceType::ALL {
        let got = resolve_column(e, &one("c", RivetType::Json), "c", "document", || {
            RivetType::Json
        });
        assert_eq!(got.unwrap(), RivetType::Json, "{e:?}");
    }
}

#[test]
fn a_decimal_wider_than_38_digits_is_refused_where_the_wire_cannot_carry_it() {
    let wide = RivetType::Decimal {
        precision: 60,
        scale: 2,
    };
    let src = RivetType::Decimal {
        precision: 18,
        scale: 2,
    };
    assert!(!override_is_read(SourceType::Mssql, "decimal", &src, &wide));
    assert!(!override_is_read(SourceType::Oracle, "number", &src, &wide));
    assert!(override_is_read(
        SourceType::Postgres,
        "numeric",
        &src,
        &wide
    ));
}

#[test]
fn a_pair_that_narrows_by_type_is_refused_on_every_engine() {
    for e in SourceType::ALL {
        assert!(
            !override_is_read(e, "decimal", &dec(18, 2), &RivetType::Int64),
            "{e:?}"
        );
        assert!(
            !override_is_read(e, "double", &RivetType::Float64, &RivetType::Float32),
            "{e:?}"
        );
        assert!(
            !override_is_read(e, "decimal", &dec(18, 2), &RivetType::Float32),
            "{e:?}"
        );
        assert!(
            !override_is_read(e, "decimal", &dec(18, 2), &dec(18, -2)),
            "{e:?}"
        );
    }
}

#[test]
fn the_pairs_main_delivered_whole_stay_read() {
    let read = [
        (
            SourceType::Mysql,
            "binary",
            RivetType::Binary,
            RivetType::Bool,
        ),
        (SourceType::Mysql, "decimal", dec(18, 0), RivetType::Int64),
        (SourceType::Mssql, "decimal", dec(18, 4), dec(38, 10)),
        (
            SourceType::Oracle,
            "NUMBER(9)",
            RivetType::Int32,
            RivetType::Int64,
        ),
        (
            SourceType::Oracle,
            "NUMBER(18)",
            RivetType::Int64,
            dec(38, 10),
        ),
        (
            SourceType::Mssql,
            "nvarchar",
            RivetType::String,
            RivetType::Uuid,
        ),
        (SourceType::Mssql, "int", RivetType::Int32, dec(10, 2)),
        (SourceType::Mssql, "bigint", RivetType::Int64, dec(19, 0)),
        (
            SourceType::Oracle,
            "BINARY_DOUBLE",
            RivetType::Float64,
            RivetType::Text,
        ),
        (SourceType::Mssql, "smallint", RivetType::Int16, dec(10, 2)),
        (
            SourceType::Oracle,
            "DATE",
            RivetType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None,
            },
            RivetType::Date,
        ),
        (
            SourceType::Oracle,
            "BOOLEAN",
            RivetType::Bool,
            RivetType::Text,
        ),
        (
            SourceType::Oracle,
            "INTERVAL DAY TO SECOND",
            RivetType::Interval,
            RivetType::String,
        ),
        (
            SourceType::Oracle,
            "NUMBER(38,10)",
            dec(38, 10),
            RivetType::String,
        ),
        (
            SourceType::Postgres,
            "cidr",
            RivetType::Unsupported {
                native_type: "cidr".into(),
                reason: String::new(),
            },
            RivetType::String,
        ),
    ];
    for (e, native, src, tgt) in read {
        assert!(
            override_is_read(e, native, &src, &tgt),
            "{e:?} {native} -> {}",
            tgt.label()
        );
    }
}

#[test]
fn a_pair_an_engine_does_not_convert_is_refused() {
    assert!(!override_is_read(
        SourceType::Mssql,
        "int",
        &RivetType::Int32,
        &RivetType::Json
    ));
    assert!(!override_is_read(
        SourceType::Oracle,
        "RAW",
        &RivetType::Binary,
        &RivetType::Bool
    ));
}

#[test]
fn an_integer_is_read_as_a_flag_only_where_the_engine_checks_each_value() {
    for (native, ty) in [
        ("tinyint", RivetType::Int16),
        ("int", RivetType::Int32),
        ("bigint", RivetType::Int64),
        ("bigint unsigned", RivetType::Int64),
    ] {
        assert!(
            override_is_read(SourceType::Mysql, native, &ty, &RivetType::Bool),
            "mysql {native}"
        );
        for engine in [SourceType::Postgres, SourceType::Mssql, SourceType::Oracle] {
            assert!(
                !override_is_read(engine, native, &ty, &RivetType::Bool),
                "{engine:?} {native}"
            );
        }
    }
}

#[test]
fn a_wider_bit_or_an_unmapped_postgres_type_is_not_read_as_what_it_is_not() {
    assert!(!override_is_read(
        SourceType::Mysql,
        "bit",
        &RivetType::Int64,
        &RivetType::Bool
    ));
    assert!(override_is_read(
        SourceType::Mysql,
        "bit",
        &RivetType::Bool,
        &RivetType::Bool
    ));
    let cidr = RivetType::Unsupported {
        native_type: "cidr".into(),
        reason: String::new(),
    };
    assert!(!override_is_read(
        SourceType::Postgres,
        "cidr",
        &cidr,
        &RivetType::Uuid
    ));
    assert!(!override_is_read(
        SourceType::Mysql,
        "datetime",
        &RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None
        },
        &RivetType::Date
    ));
}

#[test]
fn a_type_whose_text_is_never_json_is_not_read_as_json_on_every_engine() {
    let us = |utc| ts(TimeUnit::Microsecond, utc);
    let never = [
        RivetType::Date,
        RivetType::Time {
            unit: TimeUnit::Microsecond,
        },
        us(false),
        us(true),
        ts(TimeUnit::Nanosecond, false),
        ts(TimeUnit::Nanosecond, true),
        RivetType::Uuid,
        RivetType::Interval,
    ];
    for e in [
        SourceType::Postgres,
        SourceType::Mysql,
        SourceType::Mssql,
        SourceType::Oracle,
        SourceType::Mongo,
    ] {
        for src in &never {
            assert!(
                !override_is_read(e, "native", src, &RivetType::Json),
                "{e:?} {} -> json",
                src.label()
            );
        }
    }
}

#[test]
fn an_xml_document_is_not_read_as_json_on_postgresql_and_oracle_and_is_read_as_text() {
    let xml = |native: &str| RivetType::Unsupported {
        native_type: native.into(),
        reason: "no mapping".into(),
    };
    for (engine, native) in [
        (SourceType::Postgres, "xml"),
        (SourceType::Oracle, "xmltype"),
        (SourceType::Oracle, "XMLTYPE"),
        (SourceType::Oracle, "object"),
    ] {
        let src = xml(native);
        assert!(
            !override_is_read(engine, native, &src, &RivetType::Json),
            "{engine:?} {native} -> json"
        );
        assert!(
            override_is_read(engine, native, &src, &RivetType::Text),
            "{engine:?} {native} -> text"
        );
    }
    assert!(
        !override_is_read(
            SourceType::Oracle,
            "object",
            &RivetType::String,
            &RivetType::Json
        ),
        "an Oracle XMLTYPE re-read as text is still an XML document"
    );
    assert!(
        override_is_read(
            SourceType::Oracle,
            "clob",
            &RivetType::String,
            &RivetType::Json
        ),
        "an Oracle CLOB is not an XML document"
    );
}

#[test]
fn an_xml_refusal_names_the_text_remedy_and_says_its_text_is_never_json() {
    for (engine, native) in [
        (SourceType::Postgres, "xml"),
        (SourceType::Oracle, "xmltype"),
    ] {
        let src = RivetType::Unsupported {
            native_type: native.into(),
            reason: "no mapping".into(),
        };
        let said = refusal_message(engine, "doc", native, &src, &RivetType::Json);
        assert!(
            said.ends_with(
                "and its text is never JSON. Instead: declare `doc: text` to deliver the column as text, or remove the override."
            ),
            "{engine:?}: {said}"
        );
    }
}

#[test]
fn the_pairs_next_to_an_xml_document_keep_the_answer_main_gave() {
    let text_like = [
        (SourceType::Postgres, "text", RivetType::Text),
        (SourceType::Postgres, "varchar", RivetType::String),
        (SourceType::Postgres, "jsonb", RivetType::Json),
        (SourceType::Mssql, "nvarchar", RivetType::String),
        (SourceType::Oracle, "clob", RivetType::Text),
        (SourceType::Oracle, "varchar2", RivetType::String),
        (SourceType::Mysql, "longtext", RivetType::Text),
    ];
    for (engine, native, src) in text_like {
        assert!(
            override_is_read(engine, native, &src, &RivetType::Json),
            "{engine:?} {native} -> json"
        );
    }
}

#[test]
fn a_json_override_over_text_that_can_hold_json_is_read_where_main_read_it() {
    for native in [
        "nvarchar", "varchar", "nchar", "char", "text", "ntext", "xmlx", "udtx",
    ] {
        assert!(
            override_is_read(
                SourceType::Mssql,
                native,
                &RivetType::String,
                &RivetType::Json
            ),
            "{native}"
        );
    }
    for engine in [SourceType::Postgres, SourceType::Mysql, SourceType::Oracle] {
        for native in ["xml", "udt", "ssvariant"] {
            if native == "xml" && matches!(engine, SourceType::Postgres | SourceType::Oracle) {
                continue;
            }
            assert_eq!(
                override_is_read(engine, native, &RivetType::String, &RivetType::Json),
                override_is_read(engine, "text", &RivetType::String, &RivetType::Json),
                "{engine:?} {native}"
            );
        }
    }
}

#[test]
fn a_json_refusal_names_the_text_remedy_only_where_both_cdc_legs_spell_it_alike() {
    let time = RivetType::Time {
        unit: TimeUnit::Microsecond,
    };
    let named = |engine, native: &str, detected: &RivetType| {
        refusal_message(engine, "v", native, detected, &RivetType::Json)
            .contains("declare `v: text`")
    };
    for (native, src) in [
        ("date", RivetType::Date),
        ("time", time),
        ("timestamp", us_stamp()),
        ("timestamptz", ts(TimeUnit::Microsecond, true)),
    ] {
        assert!(
            !named(SourceType::Postgres, native, &src),
            "postgres {native}"
        );
    }
    for (native, src) in [
        ("datetime2", us_stamp()),
        ("datetime2", ts(TimeUnit::Nanosecond, false)),
        ("datetimeoffset", ts(TimeUnit::Microsecond, true)),
        ("datetimeoffset", ts(TimeUnit::Nanosecond, true)),
    ] {
        assert!(!named(SourceType::Mssql, native, &src), "mssql {native}");
    }
    assert!(named(SourceType::Postgres, "uuid", &RivetType::Uuid));
    assert!(named(
        SourceType::Postgres,
        "interval",
        &RivetType::Interval
    ));
    assert!(named(SourceType::Mysql, "datetime", &us_stamp()));
    assert!(named(SourceType::Oracle, "TIMESTAMP", &us_stamp()));
}

#[test]
fn a_json_refusal_over_a_never_json_type_without_the_text_remedy_says_remove_the_override() {
    for (engine, native, src) in [
        (SourceType::Postgres, "date", RivetType::Date),
        (SourceType::Mssql, "datetime2", us_stamp()),
        (
            SourceType::Mssql,
            "datetimeoffset",
            ts(TimeUnit::Microsecond, true),
        ),
    ] {
        let said = refusal_message(engine, "v", native, &src, &RivetType::Json);
        assert!(
            said.ends_with("and its text is never JSON. Instead: remove the override."),
            "{engine:?} {native}: {said}"
        );
        assert!(!said.contains("CAST"), "{engine:?} {native}: {said}");
    }
}

#[test]
fn a_json_override_over_raw_bytes_or_a_bit_is_refused_on_mysql_and_oracle() {
    let bytes = [
        (SourceType::Mysql, "bit(1)", RivetType::Bool),
        (SourceType::Mysql, "bit", RivetType::Int64),
        (SourceType::Mysql, "bit", RivetType::UInt64),
        (SourceType::Mysql, "binary", RivetType::Binary),
        (SourceType::Mysql, "varbinary", RivetType::Binary),
        (SourceType::Mysql, "blob", RivetType::Binary),
        (SourceType::Mysql, "tinyblob", RivetType::Binary),
        (SourceType::Oracle, "RAW", RivetType::Binary),
        (SourceType::Oracle, "BLOB", RivetType::Binary),
    ];
    for (engine, native, src) in bytes {
        assert!(
            !override_is_read(engine, native, &src, &RivetType::Json),
            "{engine:?} {native} json"
        );
        assert!(
            override_is_read(engine, native, &src, &RivetType::Text),
            "{engine:?} {native} text"
        );
        let said = refusal_message(engine, "v", native, &src, &RivetType::Json);
        assert!(said.contains("and its text is never JSON"), "{said}");
    }
}

#[test]
fn a_json_override_over_bytes_or_a_bit_keeps_its_answer_where_main_gave_it() {
    for (engine, native, src) in [
        (SourceType::Postgres, "bytea", RivetType::Binary),
        (SourceType::Mssql, "varbinary", RivetType::Binary),
        (SourceType::Mssql, "binary", RivetType::Binary),
        (SourceType::Mssql, "image", RivetType::Binary),
        (SourceType::Mssql, "bit", RivetType::Bool),
    ] {
        assert!(
            !override_is_read(engine, native, &src, &RivetType::Json),
            "{engine:?} {native}"
        );
        let said = refusal_message(engine, "v", native, &src, &RivetType::Json);
        assert!(
            said.contains("and writing it as NULL would lose every value"),
            "{engine:?} {native}: {said}"
        );
        assert!(!said.contains("never JSON"), "{engine:?} {native}: {said}");
    }
    for (native, src) in [
        ("varchar", RivetType::String),
        ("text", RivetType::Text),
        ("json", RivetType::Json),
        ("enum", RivetType::String),
    ] {
        assert!(
            override_is_read(SourceType::Mysql, native, &src, &RivetType::Json),
            "mysql {native}"
        );
    }
    assert!(override_is_read(
        SourceType::Oracle,
        "CLOB",
        &RivetType::String,
        &RivetType::Json
    ));
}

/// A text remedy is printed for the byte columns no CDC stream reaches or whose legs spell alike, and withheld for a MySQL BIT and an Oracle RAW.
#[test]
fn the_text_remedy_is_withheld_only_where_the_cdc_legs_spell_the_text_differently() {
    let remedy = |engine: SourceType, native: &str, src: &RivetType| {
        refusal_message(engine, "v", native, src, &RivetType::Json)
            .contains("declare `v: text` to deliver the column as text")
    };
    assert!(!remedy(SourceType::Mysql, "bit(1)", &RivetType::Bool));
    assert!(!remedy(SourceType::Mysql, "bit(8)", &RivetType::Int64));
    assert!(remedy(SourceType::Mysql, "varbinary", &RivetType::Binary));
    assert!(remedy(SourceType::Mysql, "blob", &RivetType::Binary));
    assert!(!remedy(SourceType::Oracle, "RAW", &RivetType::Binary));
    assert!(remedy(SourceType::Oracle, "BLOB", &RivetType::Binary));
    assert!(remedy(SourceType::Oracle, "LONG RAW", &RivetType::Binary));
    assert!(remedy(SourceType::Mysql, "date", &RivetType::Date));
}

/// The CDC routing names bytes on every engine and a bit on MySQL only.
#[test]
fn the_cdc_routing_names_bytes_on_every_engine_and_a_bit_on_mysql_only() {
    let m = |native: &str, t: RivetType| {
        crate::types::TypeMapping::from_source(
            &crate::types::SourceColumn::simple("v", native, true),
            t,
        )
    };
    let bytes = m("varbinary", RivetType::Binary);
    let bit = m("bit", RivetType::Bool);
    for engine in [
        Some(SourceType::Mysql),
        Some(SourceType::Oracle),
        Some(SourceType::Mssql),
        Some(SourceType::Postgres),
        Some(SourceType::Mongo),
        None,
    ] {
        assert!(is_never_json_mapping(engine, &bytes), "{engine:?}");
        assert_eq!(
            is_never_json_mapping(engine, &bit),
            engine == Some(SourceType::Mysql),
            "{engine:?} bit"
        );
    }
}

#[test]
fn a_spatial_refusal_names_the_wkb_hex_remedy_and_no_other_refusal_does() {
    let geometry = unsupported("geometry");
    let spatial = refusal_message(
        SourceType::Mysql,
        "g",
        "GEOMETRY",
        &geometry,
        &RivetType::Json,
    );
    assert!(
        spatial.contains(
            "Instead: declare `text` (the standard WKB as lowercase hex, the form an \
             undeclared column has) or `binary` (MySQL's internal bytes), or remove the override."
        ),
        "{spatial}"
    );
    assert!(!spatial.contains("NULL"), "{spatial}");
    for engine in [SourceType::Mssql, SourceType::Postgres] {
        let detected = unsupported("geometry");
        assert_eq!(
            of(engine).own_refusal("geometry", &detected, &RivetType::Json),
            None,
            "{engine:?}"
        );
    }
    for (engine, native, detected, target) in [
        (
            SourceType::Mysql,
            "bigint",
            RivetType::Int64,
            RivetType::Binary,
        ),
        (
            SourceType::Postgres,
            "geometry",
            unsupported("geometry"),
            RivetType::Int64,
        ),
    ] {
        let other = refusal_message(engine, "c", native, &detected, &target);
        assert!(
            other.contains("CAST the column"),
            "{engine:?} {native}: {other}"
        );
        assert!(
            !other.contains("lowercase hex"),
            "{engine:?} {native}: {other}"
        );
        assert!(
            other.contains("writing it as NULL would lose every value"),
            "{other}"
        );
    }
}

#[test]
fn a_column_of_no_mapping_that_is_not_mysql_spatial_keeps_the_override_it_was_read_under() {
    let other = unsupported("other");
    assert!(override_is_read(
        SourceType::Mysql,
        "year",
        &other,
        &RivetType::Json
    ));
    assert!(override_is_read(
        SourceType::Mssql,
        "geometry",
        &other,
        &RivetType::Json
    ));
    assert!(override_is_read(
        SourceType::Postgres,
        "geometry",
        &unsupported("geometry"),
        &RivetType::Json
    ));
    assert!(!override_is_read(
        SourceType::Postgres,
        "geometry",
        &unsupported("geometry"),
        &RivetType::Int64
    ));
}

#[test]
fn a_native_name_is_classified_once_whatever_its_case() {
    for native in ["money", "MONEY", "Money4", "smallmoney"] {
        assert!(
            override_is_read(SourceType::Mssql, native, &dec(19, 4), &RivetType::Float64),
            "{native}"
        );
    }
    for native in ["decimal", "moneyx", "xmoney", "money "] {
        assert!(
            !override_is_read(SourceType::Mssql, native, &dec(19, 4), &RivetType::Float64),
            "{native}"
        );
    }
    for native in ["NUMBER(9)", "number(9)", "Number", "numbers"] {
        assert!(
            override_is_read(
                SourceType::Oracle,
                native,
                &RivetType::Int32,
                &RivetType::Int64
            ),
            "{native}"
        );
    }
    for native in ["INTEGER", "numb", "xnumber"] {
        assert!(
            !override_is_read(
                SourceType::Oracle,
                native,
                &RivetType::Int32,
                &RivetType::Int64
            ),
            "{native}"
        );
    }
    for native in ["bit", "BIT", "Bit(1)", "bit(64)"] {
        assert!(
            !override_is_read(
                SourceType::Mysql,
                native,
                &RivetType::Int64,
                &RivetType::Bool
            ),
            "{native}"
        );
        assert!(
            !override_is_read(
                SourceType::Mysql,
                native,
                &RivetType::Bool,
                &RivetType::Int16
            ),
            "{native}"
        );
    }
    for native in ["bi", "tinyint", "xbit"] {
        assert!(
            override_is_read(
                SourceType::Mysql,
                native,
                &RivetType::Int64,
                &RivetType::Bool
            ),
            "{native}"
        );
        assert!(
            override_is_read(
                SourceType::Mysql,
                native,
                &RivetType::Bool,
                &RivetType::Int16
            ),
            "{native}"
        );
    }
}

#[test]
fn a_nanosecond_stamp_is_never_read_as_the_other_zone_on_any_engine() {
    for e in SourceType::ALL {
        let ns = |utc| ts(TimeUnit::Nanosecond, utc);
        assert!(
            !override_is_read(e, "datetime2", &ns(false), &ns(true)),
            "{e:?}"
        );
        assert!(
            !override_is_read(e, "datetime2", &ns(true), &ns(false)),
            "{e:?}"
        );
        assert!(
            override_is_read(e, "datetime2", &ns(false), &ns(false)),
            "{e:?}"
        );
        assert!(
            override_is_read(e, "datetime2", &ns(true), &ns(true)),
            "{e:?}"
        );
    }
}

/// A json override over raw bytes goes to the batch table on every source, and over a bit on a MySQL source only.
#[test]
fn a_json_override_over_bytes_is_the_batch_tables_pair_and_over_a_bit_on_mysql_only() {
    use SourceType as S;
    let routed_on = |engine: Option<S>, m: TypeMapping| {
        let mappings = vec![m.clone()];
        let catalog = ScriptedCatalog::default().mapping_with(move |_, overrides| {
            if overrides.is_empty() {
                return Ok(mappings.clone());
            }
            crate::rivet_bail!(
                codes::SOURCE_OVERRIDE_WIRE_MISMATCH,
                "the batch table refuses this pair"
            )
        });
        let mut src = ScriptedSource::over(catalog);
        if let Some(engine) = engine {
            src = src.typed(of(engine));
        }
        let declared = one("v", RivetType::Json);
        crate::source::cdc::refuse_by_override_table(&mut src, "q", &[m], &declared).is_err()
    };
    for (engine, native, t, want) in [
        (Some(S::Mysql), "varbinary", RivetType::Binary, true),
        (Some(S::Mysql), "bit", RivetType::Bool, true),
        (Some(S::Oracle), "RAW", RivetType::Binary, true),
        (Some(S::Mssql), "varbinary", RivetType::Binary, true),
        (Some(S::Postgres), "bytea", RivetType::Binary, true),
        (None, "varbinary", RivetType::Binary, true),
        (Some(S::Mssql), "bit", RivetType::Bool, false),
        (Some(S::Postgres), "bit", RivetType::Bool, false),
        (None, "bit", RivetType::Bool, false),
    ] {
        let column = crate::types::SourceColumn::simple("v", native, true);
        assert_eq!(
            routed_on(engine, TypeMapping::from_source(&column, t)),
            want,
            "{engine:?} {native}"
        );
    }
}

use arrow::datatypes::{DataType, TimeUnit};
use chrono::NaiveDateTime;

use crate::config::SourceType;
use crate::engines::without_oracle::OracleFeatureMissing;
use crate::source::cdc::value::{CellRules, RivetValue, prints_stamp_text, stamp_text};
use crate::source::cdc::{ChangeEvent, ChangeOp, Position};
use crate::source::engine_interface::EngineInterface as _;
use crate::types::{RivetType, SourceColumn, TypeMapping};

/// The rules `engine` answers with.
fn rules(engine: SourceType) -> &'static CellRules {
    crate::engines::of(engine).cdc_cell_rules()
}

/// The engines that answer `true` to `asked`.
fn engines_where(asked: impl Fn(&CellRules) -> bool) -> Vec<SourceType> {
    SourceType::ALL
        .into_iter()
        .filter(|&e| asked(rules(e)))
        .collect()
}

/// A stream date-time.
fn at(s: &str) -> RivetValue {
    RivetValue::DateTime(s.parse::<NaiveDateTime>().expect("a stamp"))
}

/// A text cell.
fn text(s: &str) -> RivetValue {
    RivetValue::Bytes(s.as_bytes().to_vec())
}

/// A PostgreSQL uuid in a text column prints as the server prints it; a binary column, a cell that is not 16 bytes and every other engine are untouched.
#[test]
fn a_postgres_uuid_in_a_text_column_prints_as_the_server_prints_it() {
    let canonical = "00112233-4455-6677-8899-aabbccddeeff";
    let bytes: Vec<u8> = (0..16u8).map(|i| i * 0x11).collect();
    let cell = |b: &[u8]| RivetValue::Bytes(b.to_vec());
    let pg = rules(SourceType::Postgres);
    for dt in [DataType::Utf8, DataType::LargeUtf8] {
        assert_eq!(
            stamp_text(pg, &dt, cell(&bytes)),
            cell(canonical.as_bytes())
        );
        for native in ["uuid", "UUID", "Uuid"] {
            assert!(prints_stamp_text(pg, native, &dt), "{native}");
        }
        for native in ["bytea", "uuid[]", "uniqueidentifier"] {
            assert_eq!(
                engines_where(|r| prints_stamp_text(r, native, &dt)),
                [],
                "{native}"
            );
        }
        for other in SourceType::ALL {
            if other != SourceType::Postgres {
                assert_eq!(stamp_text(rules(other), &dt, cell(&bytes)), cell(&bytes));
            }
        }
        assert_eq!(stamp_text(pg, &dt, cell(&bytes[..15])), cell(&bytes[..15]));
        assert_eq!(
            stamp_text(pg, &dt, at("2024-02-29T13:14:15")),
            at("2024-02-29T13:14:15")
        );
    }
    let binary = DataType::FixedSizeBinary(16);
    assert!(!prints_stamp_text(pg, "uuid", &binary));
    assert_eq!(stamp_text(pg, &binary, cell(&bytes)), cell(&bytes));
}

/// A MySQL or Oracle date or timestamp in a text column prints as the batch export prints it, and every other engine and target is untouched.
#[test]
fn an_oracle_or_mysql_stamp_in_a_text_column_prints_as_the_batch_prints_it() {
    let oracle_built = cfg!(feature = "oracle");
    let (mysql, oracle) = (rules(SourceType::Mysql), rules(SourceType::Oracle));
    for (cell, as_mysql, as_oracle) in [
        (
            "2024-02-29T13:14:15.500",
            "2024-02-29 13:14:15.500000",
            "2024-02-29T13:14:15.500000",
        ),
        (
            "2024-02-29T13:14:15",
            "2024-02-29 13:14:15.000000",
            "2024-02-29T13:14:15.000000",
        ),
        (
            "9999-12-31T23:59:59.999999",
            "9999-12-31 23:59:59.999999",
            "9999-12-31T23:59:59.999999",
        ),
        (
            "0001-01-01T00:00:00.000001",
            "0001-01-01 00:00:00.000001",
            "0001-01-01T00:00:00.000001",
        ),
        (
            "2024-02-29T13:14:15.123456789",
            "2024-02-29 13:14:15.123456",
            "2024-02-29T13:14:15.123456789",
        ),
    ] {
        for dt in [DataType::Utf8, DataType::LargeUtf8] {
            assert_eq!(stamp_text(mysql, &dt, at(cell)), text(as_mysql), "{cell}");
            let want = if oracle_built {
                text(as_oracle)
            } else {
                at(cell)
            };
            assert_eq!(stamp_text(oracle, &dt, at(cell)), want, "{cell}");
        }
    }
    for dt in [DataType::Utf8, DataType::LargeUtf8] {
        for native in ["DATE", "date"] {
            let mut want = vec![SourceType::Mysql];
            want.extend(oracle_built.then_some(SourceType::Oracle));
            assert_eq!(
                engines_where(|r| prints_stamp_text(r, native, &dt)),
                want,
                "{native}"
            );
        }
        for native in ["DATETIME", "datetime(6)"] {
            assert_eq!(
                engines_where(|r| prints_stamp_text(r, native, &dt)),
                [SourceType::Mysql],
                "{native}"
            );
        }
        for native in [
            "TIMESTAMP(9)",
            "TIMESTAMP(6) WITH TIME ZONE",
            "timestamp(9) with local time zone",
        ] {
            let want: &[SourceType] = if oracle_built {
                &[SourceType::Oracle]
            } else {
                &[]
            };
            assert_eq!(
                engines_where(|r| prints_stamp_text(r, native, &dt)),
                want,
                "{native}"
            );
        }
        for native in ["VARCHAR2(30)", "NUMBER(9)", "CLOB"] {
            assert_eq!(
                engines_where(|r| prints_stamp_text(r, native, &dt)),
                [],
                "{native}"
            );
        }
    }
    let typed = DataType::Timestamp(TimeUnit::Microsecond, None);
    for engine in SourceType::ALL {
        assert_eq!(
            stamp_text(rules(engine), &typed, at("2024-02-29T13:14:15.5")),
            at("2024-02-29T13:14:15.5")
        );
        assert!(!prints_stamp_text(rules(engine), "TIMESTAMP(9)", &typed));
        assert_eq!(
            stamp_text(rules(engine), &DataType::Utf8, RivetValue::Null),
            RivetValue::Null
        );
    }
    for engine in [SourceType::Postgres, SourceType::Mssql, SourceType::Mongo] {
        assert_eq!(
            stamp_text(rules(engine), &DataType::Utf8, at("2024-02-29T13:14:15.5")),
            at("2024-02-29T13:14:15.5")
        );
    }
}

/// Whether `rules` fix the cells of a column of the source type `native` built as `dt`.
fn fixes(rules: &CellRules, native: &str, dt: &DataType) -> bool {
    let event = ChangeEvent {
        op: ChangeOp::Insert,
        schema: "s".into(),
        table: "t".into(),
        before: None,
        after: None,
        position: Position::new(serde_json::json!({})),
        committed: true,
        image_names: None,
        seq: 0,
        poison: None,
        row_id: None,
        before_names: None,
        before_poison: None,
        image_labels: None,
        image_types: None,
    };
    let column = SourceColumn::simple("c", native, true);
    let mapping = TypeMapping::from_source(&column, RivetType::Int64);
    (rules.fix)(&event, &mapping, dt).is_some()
}

/// Only one engine's stream delivers cells that need a wire fix; every other stores them as read.
#[test]
fn only_the_engine_with_wire_quirks_fixes_a_cell() {
    let number = DataType::Int64;
    for (native, dt) in [
        ("bit(1)", number.clone()),
        ("timestamp", number.clone()),
        ("date", number.clone()),
        ("datetime(6)", number.clone()),
        ("year", number.clone()),
        ("enum('a')", number),
        ("float", DataType::Utf8),
    ] {
        assert_eq!(
            engines_where(|r| fixes(r, native, &dt)),
            [SourceType::Mysql],
            "{native}"
        );
    }
    assert_eq!(
        engines_where(|r| fixes(r, "varbinary(4)", &DataType::Binary)),
        []
    );
}

/// A build without the `oracle` feature opens no Oracle stream, so its Oracle engine prints and fixes nothing.
#[test]
fn an_engine_without_its_driver_leaves_every_cell_as_read() {
    let rules = OracleFeatureMissing.cdc_cell_rules();
    for native in ["DATE", "TIMESTAMP(9)", "bit(1)", "uuid"] {
        assert!(!fixes(rules, native, &DataType::Int64), "{native}");
        assert!(
            !prints_stamp_text(rules, native, &DataType::Utf8),
            "{native}"
        );
    }
    assert_eq!(
        stamp_text(rules, &DataType::Utf8, at("2024-02-29T13:14:15")),
        at("2024-02-29T13:14:15")
    );
}

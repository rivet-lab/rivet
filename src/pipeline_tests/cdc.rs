//! The CDC capture's column-denial coding, graded over real PostgreSQL and MySQL denials.

use crate::config::{SourceConfig, SourceType};
use crate::error::{code_of, codes};
use crate::pipeline::cdc::{CaptureMeta, schema_resolver};
use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
use crate::source::cdc::ReadableColumns;
use crate::types::{ColumnOverrides, RivetType, SourceColumn, TypeMapping};

/// A maker of one server's typed denial.
type Denial = fn() -> anyhow::Error;

/// A real `postgres::Error` with SQLSTATE 42501, from a server that refuses every statement.
fn postgres_denied() -> anyhow::Error {
    use crate::connect::postgres::wire_recorder::{Answer, answering_server};
    let (url, _queries) = answering_server(Answer::Error("42501"));
    let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
    anyhow::Error::new(client.query("SELECT 1", &[]).expect_err("refused"))
}

/// The MySQL server's ER_TABLEACCESS_DENIED_ERROR (1142).
fn mysql_denied() -> anyhow::Error {
    anyhow::Error::new(::mysql::Error::MySqlError(::mysql::MySqlError {
        state: "42000".into(),
        message: "SELECT command denied to user 'u' for table 't'".into(),
        code: 1142,
    }))
}

/// On every source type under `columns_from: grants`, a PostgreSQL or a MySQL denial is coded by the batch seam and by the CDC schema resolver.
#[test]
fn a_denial_any_server_raised_is_coded_on_every_source_type() {
    let denials: [(&str, Denial); 2] = [("postgres", postgres_denied), ("mysql", mysql_denied)];
    for t in SourceType::ALL {
        let cfg: SourceConfig = serde_yaml_ng::from_str(&format!(
            "type: {}\nurl: \"x://h/d\"\ncolumns_from: grants\n",
            t.key_name()
        ))
        .unwrap();
        for (server, denied) in denials {
            for (cdc_leg, code) in [
                (false, codes::SOURCE_COLUMNS_UNREADABLE),
                (true, codes::SOURCE_CDC_GRANTS_CHANGED),
            ] {
                let coded = crate::source::column_grants::code_a_revoked_column(
                    denied(),
                    "s",
                    crate::engines::ENGINES.grants_of(&cfg),
                    cdc_leg,
                );
                assert_eq!(
                    code_of(&coded),
                    Some(code),
                    "{t:?} source, {server} denial, cdc leg {cdc_leg}: {coded:#}"
                );
            }
            let mut once = Some(denied());
            let mut src =
                ScriptedSource::over(ScriptedCatalog::default().mapping_with(move |_, _| {
                    Err(once.take().unwrap_or_else(|| test_anyhow!("asked twice")))
                }))
                .typed(crate::engines::of(t).types());
            let readable = ReadableColumns {
                columns: vec!["id".to_string()],
                select: "SELECT id FROM d.t".to_string(),
            };
            let moved = schema_resolver(
                crate::engines::ENGINES,
                CaptureMeta::Lent(&mut src),
                (crate::engines::ENGINES.of)(t),
                "",
                None,
            )
            .and_then(|mut r| {
                r.resolve(
                    "d.t",
                    &crate::types::ColumnOverrides::new(),
                    Some(&readable),
                )
            })
            .expect_err("the schema read is denied");
            assert_eq!(
                code_of(&moved),
                Some(codes::SOURCE_CDC_GRANTS_CHANGED),
                "{t:?} source, {server} denial, CDC schema read: {moved:#}"
            );
        }
    }
}

/// A detected column `v` of the native type `native`, read as `t`.
fn text_column(native: &str, t: RivetType) -> TypeMapping {
    TypeMapping::from_source(&SourceColumn::simple("v", native, true), t)
}

/// The overrides that declare `v` as `t`.
fn declared_as(t: RivetType) -> ColumnOverrides {
    ColumnOverrides::from([("v".to_string(), t)])
}

/// The stream's `columns:` verdict on `m` declared `target`, asked of a source of `engine`.
fn stream_verdict(
    engine: SourceType,
    m: TypeMapping,
    target: RivetType,
) -> crate::error::Result<()> {
    let mut src = ScriptedSource::over(ScriptedCatalog::default().mapping(vec![m]))
        .typed(crate::engines::of(engine).types());
    crate::source::cdc::stream_override_refusal(&mut src, "q", &declared_as(target))
}

fn stream_text_refused(engine: SourceType, m: TypeMapping) -> Option<String> {
    let err = stream_verdict(engine, m, RivetType::Text).err()?;
    crate::error::assert_coded(&err, "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
    Some(format!("{err:#}"))
}

/// A stream export declaring text over a column the batch reader delivers as the server's text is refused by code with the baseline's remedy, and a column the stream renders as the batch does is not.
#[test]
fn a_stream_text_declaration_is_refused_over_the_columns_the_baseline_refuses() {
    use crate::types::{RivetType as T, TimeUnit};
    let stamp = |zone: Option<&str>| T::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: zone.map(Into::into),
    };
    let stamp_ns = |zone: Option<&str>| T::Timestamp {
        unit: TimeUnit::Nanosecond,
        timezone: zone.map(Into::into),
    };
    let list = |inner: T| T::List {
        inner: Box::new(inner),
    };
    let numeric = |precision, scale| T::Decimal { precision, scale };
    for (engine, native, t) in [
        (SourceType::Postgres, "date", T::Date),
        (SourceType::Postgres, "timestamp", stamp(None)),
        (SourceType::Postgres, "timestamptz", stamp(Some("UTC"))),
        (SourceType::Postgres, "_int4", list(T::Int32)),
        (SourceType::Mssql, "date", T::Date),
        (SourceType::Mssql, "guid", T::Uuid),
        (SourceType::Mssql, "datetime2", stamp(None)),
        (SourceType::Mssql, "datetime2", stamp_ns(None)),
        (SourceType::Mssql, "datetimen", stamp(None)),
        (SourceType::Mssql, "datetime4", stamp(None)),
        (SourceType::Mssql, "datetimeoffsetn", stamp(Some("UTC"))),
        (SourceType::Mssql, "datetimeoffsetn", stamp_ns(Some("UTC"))),
    ] {
        let said = stream_text_refused(engine, text_column(native, t))
            .unwrap_or_else(|| panic!("{engine:?} {native} was admitted"));
        assert!(said.contains("`v`") || said.contains("'v'"), "{said}");
    }
    let said = stream_text_refused(SourceType::Postgres, text_column("date", T::Date)).unwrap();
    assert!(
        said.contains("column 'v' is declared text over a `date` column, which a batch export delivers as the server's own text while the change stream renders the same cell in its own form")
            && said.contains("no row was delivered. Remove `v` from `columns:`"),
        "{said}"
    );
    for (native, t, range) in [
        ("datetime2", stamp_ns(None), "timestamp"),
        ("datetimeoffsetn", stamp_ns(Some("UTC")), "timestamp_tz"),
    ] {
        let said = stream_text_refused(SourceType::Mssql, text_column(native, t)).unwrap();
        assert!(
            said.contains("and the baseline and the stream both deliver the `")
                && said.contains(&format!(
                    "; if the column holds a value outside 1677-09-21..2262-04-11, declare `v: {range}` instead, which delivers the full range at microseconds on both."
                )),
            "{said}"
        );
    }
    let said =
        stream_text_refused(SourceType::Mssql, text_column("datetimen", stamp(None))).unwrap();
    assert!(!said.contains("1677-09-21"), "{said}");
    for (engine, native, t) in [
        (SourceType::Postgres, "uuid", T::Uuid),
        (SourceType::Postgres, "varchar", T::String),
        (SourceType::Postgres, "numeric", numeric(10, 2)),
        (SourceType::Postgres, "_numeric", list(numeric(10, 2))),
        (
            SourceType::Postgres,
            "_numeric",
            list(T::Unsupported {
                native_type: "numeric".into(),
                reason: String::new(),
            }),
        ),
        (SourceType::Mssql, "nvarchar", T::String),
        (SourceType::Mssql, "intn", T::Int32),
        (SourceType::Mysql, "date", T::Date),
        (SourceType::Oracle, "DATE", stamp(None)),
        (SourceType::Mongo, "date", T::Date),
    ] {
        assert_eq!(
            stream_text_refused(engine, text_column(native, t)),
            None,
            "{engine:?} {native}"
        );
    }
    assert!(stream_verdict(SourceType::Postgres, text_column("date", T::Date), T::Date).is_ok());
}

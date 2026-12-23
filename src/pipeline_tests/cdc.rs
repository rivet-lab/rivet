//! The CDC capture's column-denial coding, graded over real PostgreSQL and MySQL denials.

use crate::config::{SourceConfig, SourceType};
use crate::error::{code_of, codes};
use crate::pipeline::cdc::{CaptureMeta, schema_resolver};
use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
use crate::source::cdc::ReadableColumns;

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

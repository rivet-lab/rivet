//! What `rivet init` reads from and writes for each engine, answered once per [`SourceType`] by one exhaustive match.

use crate::config::{SourceType, TlsConfig};
use crate::error::Result;

use super::{TableFilter, TableInfo};

/// One `--table` request as an engine's introspection reads it.
pub(super) struct TableRequest<'a> {
    /// The `--tls` posture the connection takes.
    pub(super) tls: Option<&'a TlsConfig>,
    /// The source URL.
    pub(super) url: &'a str,
    /// `--table` as typed.
    pub(super) table: &'a str,
    /// `--schema` as typed.
    pub(super) schema_flag: Option<&'a str>,
    /// The effective schema.
    pub(super) schema: Option<&'a str>,
    /// The table name without its schema.
    pub(super) name: &'a str,
    /// Whether the scaffold asks what CDC can mine.
    pub(super) cdc: bool,
}

/// One whole-schema scan request as an engine's catalog listing reads it.
pub(super) struct ScanRequest<'a> {
    /// The `--tls` posture the connection takes.
    pub(super) tls: Option<&'a TlsConfig>,
    /// The source URL.
    pub(super) url: &'a str,
    /// `--schema` as typed.
    pub(super) schema: Option<&'a str>,
    /// The `--include` / `--exclude` globs.
    pub(super) filter: &'a TableFilter,
    /// Whether the scaffold asks what CDC can mine.
    pub(super) cdc: bool,
}

/// How a name written unquoted resolves in the engine's catalog.
#[derive(Clone, Copy)]
pub(super) enum Unquoted {
    /// Folds to lower case, and only a simple identifier stays itself (PostgreSQL).
    FoldsLower,
    /// Folds to upper case (Oracle).
    FoldsUpper,
    /// Resolves as written.
    AsWritten,
}

/// Where a multi-table CDC stream takes its baseline from.
#[derive(Clone, Copy)]
pub(super) enum CdcBaseline {
    /// The batch exports as paged recipes.
    Recipes,
    /// The batch exports as paged recipes when every table is in `public`.
    RecipesInPublic,
    /// A snapshot of its own.
    Snapshot,
}

/// The stream object a scaffolded CDC export names, with the source prerequisite it states.
#[derive(Clone, Copy)]
pub(super) enum CdcStream {
    /// A binlog replica `server_id`.
    ServerId,
    /// A logical replication slot.
    Slot,
    /// A CDC capture instance.
    CaptureInstance,
    /// LogMiner over supplemental logging.
    LogMiner,
    /// A change stream, which needs no named object.
    ChangeStream,
}

/// The per-engine answers `rivet init` reads: the introspection adapter and the scaffold facts.
#[derive(Clone, Copy)]
pub(super) struct InitEngine {
    /// Reads one `--table`.
    pub(super) introspect_table: fn(&TableRequest<'_>) -> Result<TableInfo>,
    /// Reads every table of a schema scan, collecting the tables whose types could not be read.
    pub(super) scan: fn(&ScanRequest<'_>, &mut Vec<String>) -> Result<Vec<TableInfo>>,
    /// The namespace a schema scan reports, from the URL and `--schema`.
    pub(super) schema_scope: fn(&str, Option<&str>) -> Result<String>,
    /// The scope a single-table discovery reports.
    pub(super) table_scope: fn(&TableInfo) -> String,
    /// The scaffold header names a table outside `public` with its schema.
    pub(super) header_names_schema: bool,
    /// An export addresses a table outside `public` with its schema.
    pub(super) relation_names_schema: bool,
    /// An export path segment of a table outside `public` carries its schema.
    pub(super) path_names_schema: bool,
    /// How an unquoted name resolves.
    pub(super) unquoted: Unquoted,
    /// Where a multi-table CDC stream takes its baseline from.
    pub(super) cdc_baseline: CdcBaseline,
    /// The stream object a CDC export names.
    pub(super) cdc_stream: CdcStream,
    /// A `full` export reads through the `table:` form when the name allows it.
    pub(super) full_reads_table: bool,
    /// `table:` is the only export form.
    pub(super) table_only: bool,
    /// A bounded CDC drain is refused on a standby, so the scaffold drains unbounded there.
    pub(super) standby_drains_unbounded: bool,
    /// Wide rows are read by one worker.
    pub(super) wide_rows_one_worker: bool,
}

/// The answers of `engine`.
pub(super) fn of(engine: SourceType) -> InitEngine {
    match engine {
        SourceType::Postgres => InitEngine {
            introspect_table: super::postgres::introspect_table,
            scan: super::postgres::scan,
            schema_scope: super::postgres::schema_scope,
            table_scope: quoted_schema_table,
            header_names_schema: true,
            relation_names_schema: true,
            path_names_schema: true,
            unquoted: Unquoted::FoldsLower,
            cdc_baseline: CdcBaseline::RecipesInPublic,
            cdc_stream: CdcStream::Slot,
            full_reads_table: true,
            table_only: false,
            standby_drains_unbounded: true,
            wide_rows_one_worker: false,
        },
        SourceType::Mysql => InitEngine {
            introspect_table: super::mysql::introspect_table,
            scan: super::mysql::scan,
            schema_scope: super::mysql::schema_scope,
            table_scope: super::mysql::table_scope,
            header_names_schema: false,
            relation_names_schema: false,
            path_names_schema: false,
            unquoted: Unquoted::AsWritten,
            cdc_baseline: CdcBaseline::Recipes,
            cdc_stream: CdcStream::ServerId,
            full_reads_table: false,
            table_only: false,
            standby_drains_unbounded: false,
            wide_rows_one_worker: true,
        },
        SourceType::Mssql => InitEngine {
            introspect_table: super::mssql::introspect_table,
            scan: super::mssql::scan,
            schema_scope: super::mssql::schema_scope,
            table_scope: super::mssql::table_scope,
            header_names_schema: true,
            relation_names_schema: true,
            path_names_schema: false,
            unquoted: Unquoted::AsWritten,
            cdc_baseline: CdcBaseline::Snapshot,
            cdc_stream: CdcStream::CaptureInstance,
            full_reads_table: false,
            table_only: false,
            standby_drains_unbounded: false,
            wide_rows_one_worker: false,
        },
        SourceType::Oracle => InitEngine {
            #[cfg(feature = "oracle")]
            introspect_table: super::oracle::introspect_table,
            #[cfg(not(feature = "oracle"))]
            introspect_table: |req| {
                let _ = req.cdc;
                Err(crate::source::oracle_feature_missing())
            },
            #[cfg(feature = "oracle")]
            scan: super::oracle::scan,
            #[cfg(not(feature = "oracle"))]
            scan: |req, _| {
                let _ = req.cdc;
                Err(crate::source::oracle_feature_missing())
            },
            schema_scope: oracle_schema_scope,
            table_scope: quoted_schema_table,
            header_names_schema: true,
            relation_names_schema: true,
            path_names_schema: false,
            unquoted: Unquoted::FoldsUpper,
            cdc_baseline: CdcBaseline::Snapshot,
            cdc_stream: CdcStream::LogMiner,
            full_reads_table: false,
            table_only: false,
            standby_drains_unbounded: false,
            wide_rows_one_worker: false,
        },
        SourceType::Mongo => InitEngine {
            introspect_table: super::mongo::introspect_table,
            scan: super::mongo::scan,
            schema_scope: super::mongo::schema_scope,
            table_scope: super::mongo::table_scope,
            header_names_schema: true,
            relation_names_schema: false,
            path_names_schema: false,
            unquoted: Unquoted::AsWritten,
            cdc_baseline: CdcBaseline::Snapshot,
            cdc_stream: CdcStream::ChangeStream,
            full_reads_table: true,
            table_only: true,
            standby_drains_unbounded: false,
            wide_rows_one_worker: false,
        },
    }
}

/// `table "<schema>"."<table>"`, the discovery scope of one table on an engine that quotes with double quotes.
fn quoted_schema_table(info: &TableInfo) -> String {
    format!("table \"{}\".\"{}\"", info.schema, info.table)
}

/// The discovery scope of an Oracle schema scan; needs no connection, so it stands without the `oracle` feature.
fn oracle_schema_scope(_url: &str, schema: Option<&str>) -> Result<String> {
    let owner = super::named_schema(schema).unwrap_or("(current schema)");
    Ok(format!("Oracle schema \"{owner}\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(schema: &str, name: &str) -> TableInfo {
        TableInfo {
            cdc_capture_instance: None,
            cdc_unmineable: None,
            density: None,
            schema: schema.into(),
            table: name.into(),
            row_estimate: 0,
            total_bytes: None,
            columns: Vec::new(),
        }
    }

    #[test]
    fn every_engine_names_its_discovery_scope_in_its_own_words() {
        let info = table("sales", "orders");
        for engine in SourceType::ALL {
            let (url, named, defaulted, one) = match engine {
                SourceType::Postgres => (
                    "postgresql://u:p@h/d",
                    "PostgreSQL schema \"sales\"",
                    "PostgreSQL schema \"public\"",
                    "table \"sales\".\"orders\"",
                ),
                SourceType::Mysql => (
                    "mysql://u:p@h/shop",
                    "MySQL database \"sales\"",
                    "MySQL database \"shop\"",
                    "table `orders`",
                ),
                SourceType::Mssql => (
                    "sqlserver://u:p@h/db",
                    "SQL Server schema \"sales\"",
                    "SQL Server schema \"dbo\"",
                    "table [sales].[orders]",
                ),
                SourceType::Oracle => (
                    "oracle://u:p@h/ORCL",
                    "Oracle schema \"sales\"",
                    "Oracle schema \"(current schema)\"",
                    "table \"sales\".\"orders\"",
                ),
                SourceType::Mongo => (
                    "mongodb://u:p@h/appdb?x=1",
                    "MongoDB database \"appdb\"",
                    "MongoDB database \"appdb\"",
                    "collection orders",
                ),
            };
            let answers = of(engine);
            assert_eq!(
                (answers.schema_scope)(url, Some(" sales ")).unwrap(),
                named,
                "{engine:?}"
            );
            assert_eq!(
                (answers.schema_scope)(url, Some("  ")).unwrap(),
                defaulted,
                "{engine:?}"
            );
            assert_eq!((answers.table_scope)(&info), one, "{engine:?}");
        }
        assert_eq!(
            super::super::mongo::schema_scope("mongodb+srv://u:p@h", None).unwrap(),
            "MongoDB database \"(default)\""
        );
    }

    fn scan(engine: SourceType, url: &str, schema: Option<&str>) -> Result<Vec<TableInfo>> {
        let filter = TableFilter::default();
        let request = ScanRequest {
            tls: None,
            url,
            schema,
            filter: &filter,
            cdc: false,
        };
        (of(engine).scan)(&request, &mut Vec::new())
    }

    #[test]
    fn a_schema_scan_of_a_server_that_does_not_answer_is_an_error_not_an_empty_list() {
        for (engine, url) in [
            (SourceType::Postgres, "postgresql://u:p@127.0.0.1:1/d"),
            (SourceType::Mysql, "mysql://u:p@127.0.0.1:1/shop"),
            (SourceType::Mssql, "sqlserver://u:p@127.0.0.1:1/db"),
        ] {
            let got = scan(engine, url, Some("  "));
            assert!(got.is_err(), "{engine:?}: {got:?}");
        }
    }

    #[test]
    fn a_mysql_schema_scan_refuses_a_schema_that_is_not_the_urls_database_before_it_connects() {
        let url = "mysql://u:p@127.0.0.1:1/shop";
        let other = scan(SourceType::Mysql, url, Some(" other ")).unwrap_err();
        assert_eq!(
            crate::error::code_of(&other),
            Some(crate::error::codes::CLI_OPTION_UNSUPPORTED),
            "{other:#}"
        );
        assert!(
            format!("{other:#}").contains("--schema 'other'"),
            "{other:#}"
        );
        let same = scan(SourceType::Mysql, url, Some("shop")).unwrap_err();
        assert_ne!(
            crate::error::code_of(&same),
            Some(crate::error::codes::CLI_OPTION_UNSUPPORTED),
            "{same:#}"
        );
    }
}

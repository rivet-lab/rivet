//! The engine assembly (ADR-0044 rule 7): the one place a `SourceType` becomes the engine that answers for it.

use crate::config::{MongoConfig, SourceConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::engine_interface::{EngineInterface, Engines};

/// The engine that answers for `source_type`.
pub fn of(source_type: SourceType) -> &'static dyn EngineInterface {
    match source_type {
        SourceType::Postgres => &rivet_source_pg::facade::source::postgres::PostgresEngine,
        SourceType::Mysql => &rivet_source_mysql::facade::mysql::MysqlEngine,
        SourceType::Mssql => &rivet_source_mssql::facade::mssql::MssqlEngine,
        #[cfg(feature = "oracle")]
        SourceType::Oracle => &rivet_source_oracle::facade::source::oracle::OracleEngine,
        #[cfg(not(feature = "oracle"))]
        SourceType::Oracle => &without_oracle::OracleFeatureMissing,
        SourceType::Mongo => &rivet_source_mongo::facade::source::mongo::MongoEngine,
    }
}

/// Every engine, in `SourceType::ALL` order.
pub fn all() -> &'static [&'static dyn EngineInterface] {
    static ALL: std::sync::LazyLock<Vec<&'static dyn EngineInterface>> =
        std::sync::LazyLock::new(|| SourceType::ALL.into_iter().map(of).collect());
    &ALL
}

/// The engine assembly as the value shared code receives.
pub const ENGINES: Engines = Engines { of, all };

/// A reader of the source `config` names, its URL resolved.
pub fn create_source(config: &SourceConfig) -> Result<Box<dyn Source>> {
    ENGINES.create_source(config)
}

/// Connect to a `source_type` source at a resolved `url`: every connection goes through its engine.
pub fn connect(
    source_type: SourceType,
    url: &str,
    tls: Option<&TlsConfig>,
    mongo: Option<&MongoConfig>,
) -> Result<Box<dyn Source>> {
    of(source_type).connect(url, tls, mongo)
}

#[cfg(not(feature = "oracle"))]
mod without_oracle {
    use std::collections::HashMap;
    use std::path::Path;

    use crate::config::{MongoConfig, SourceType, TlsConfig};
    use crate::error::Result;
    use crate::source::Source;
    use crate::source::cdc::{
        CdcConfig, ChangeStream, DrainMode, PeekBound, ensure_checkpoint_anchor,
    };
    use crate::source::engine_interface::{CdcAnchor, ColumnGrants, EngineInterface};
    use crate::source::init::InitEngine;
    use crate::source::oracle_feature_missing;

    /// `source.type: oracle` in a build without the `oracle` feature: every read refuses.
    pub(super) struct OracleFeatureMissing;

    impl EngineInterface for OracleFeatureMissing {
        fn source_type(&self) -> SourceType {
            SourceType::Oracle
        }

        fn init(&self) -> InitEngine {
            crate::source::init::oracle_without_driver()
        }

        fn connect(
            &self,
            _url: &str,
            _tls: Option<&TlsConfig>,
            _mongo: Option<&MongoConfig>,
        ) -> Result<Box<dyn Source>> {
            Err(oracle_feature_missing())
        }

        fn columns_from_grants_boundary(&self) -> &'static str {
            crate::source::mysql::MysqlEngine.columns_from_grants_boundary()
        }

        fn resolve_column_grants(
            &self,
            _url: &str,
            _tls: Option<&TlsConfig>,
            _tables: &[String],
            _declared: &HashMap<String, Vec<String>>,
            _capture_instance: Option<&str>,
        ) -> Result<ColumnGrants> {
            Err(oracle_feature_missing())
        }

        fn column_denied_by_server(&self, _err: &anyhow::Error) -> Option<String> {
            None
        }

        fn refuse_unmet_cdc_prerequisites(
            &self,
            _url: &str,
            _tls: Option<&TlsConfig>,
            _tables: &[String],
            _drain: DrainMode,
            _capture_instance: Option<&str>,
            _columns_from_grants: bool,
        ) -> Result<()> {
            Err(oracle_feature_missing())
        }

        fn ensure_cdc_anchor(&self, anchor: &CdcAnchor<'_>) -> Result<()> {
            ensure_checkpoint_anchor(SourceType::Oracle, anchor.checkpoint, anchor.prior, |_| {
                Err(oracle_feature_missing())
            })
        }

        fn open_change_stream(
            &self,
            _url: &str,
            _cfg: &CdcConfig,
            _peek: PeekBound,
        ) -> Result<Box<dyn ChangeStream>> {
            Err(oracle_feature_missing())
        }

        fn refuse_unloadable_checkpoint_keys(
            &self,
            _checkpoint: Option<&str>,
            _config_dir: &Path,
            _collection: &str,
        ) -> Result<()> {
            Ok(())
        }
    }
}

#[cfg(test)]
mod column_grants_dispatch_tests {
    use crate::config::SourceType;
    use std::collections::HashMap;

    fn refusal(engine: SourceType, url: &str) -> String {
        let tables = vec!["orders".to_string()];
        let err = super::of(engine)
            .resolve_column_grants(url, None, &tables, &HashMap::new(), None)
            .expect_err("an unreachable source refuses");
        format!("{err:#}").to_lowercase()
    }

    /// The grants of each engine are read by that engine's reader, so an unreachable server is named by its own driver.
    #[test]
    fn the_grants_are_read_by_the_engine_that_enforces_them() {
        let mysql = refusal(SourceType::Mysql, "mysql://u:p@127.0.0.1:1/app");
        assert!(!mysql.contains("driver: oracle"), "{mysql}");
        let oracle = refusal(SourceType::Oracle, "oracle://u:p@127.0.0.1:1/app");
        assert!(oracle.contains("driver: oracle"), "{oracle}");
        let postgres = refusal(SourceType::Postgres, "postgresql://u:p@127.0.0.1:1/app");
        assert!(
            postgres.contains("error connecting to server"),
            "{postgres}"
        );
        let mssql = refusal(SourceType::Mssql, "sqlserver://u:p@127.0.0.1:1/app");
        assert!(mssql.contains("driver: mssql"), "{mssql}");
    }

    /// Each engine says its own boundary, and PostgreSQL's names the change stream as a client-side projection.
    #[test]
    fn each_engine_says_its_own_boundary() {
        let say = |e| super::of(e).columns_from_grants_boundary();
        assert!(say(SourceType::Postgres).contains("PostgreSQL change stream"));
        assert_ne!(say(SourceType::Postgres), say(SourceType::Mysql));
        assert_ne!(say(SourceType::Postgres), say(SourceType::Mongo));
        assert!(say(SourceType::Mssql).contains("SQL Server change stream"));
        assert_ne!(say(SourceType::Mssql), say(SourceType::Mysql));
    }
}

#[cfg(test)]
mod grants_boundary_tests {
    use crate::config::SourceType;

    /// The boundary a MongoDB source states is its own, and each engine states one.
    #[test]
    fn each_engine_that_enforces_grants_states_its_own_boundary() {
        let mongo = super::of(SourceType::Mongo).columns_from_grants_boundary();
        let mysql = super::of(SourceType::Mysql).columns_from_grants_boundary();
        assert!(
            mongo.contains("view") && !mysql.contains("view"),
            "{mongo}\n{mysql}"
        );
        assert!(!mysql.is_empty() && mongo != mysql && !mongo.contains("xyzzy"));
    }
}

#[cfg(test)]
mod denial_breadth_tests {
    use crate::config::SourceType;

    /// A real `postgres::Error` with SQLSTATE 42501, from a server that refuses every statement.
    fn pg_denied() -> anyhow::Error {
        use crate::connect::postgres::wire_recorder::{Answer, answering_server};
        let (url, queries) = answering_server(Answer::Error("42501"));
        let mut client = crate::connect::postgres::connect_client(&url, None).unwrap();
        let err = client.query("SELECT 1", &[]).expect_err("refused");
        drop(client);
        drop(queries);
        anyhow::Error::new(err)
    }

    /// Under `columns_from: grants` the typed denial of every server is coded, whatever the source engine: a state backend on PostgreSQL can raise one beside a MySQL source.
    #[test]
    fn the_denial_judges_are_every_engine_so_a_denial_from_any_server_is_coded() {
        let mysql = anyhow::Error::new(::mysql::Error::MySqlError(::mysql::MySqlError {
            state: "42000".into(),
            message: "SELECT command denied".into(),
            code: 1143,
        }));
        for (server, err) in [("postgres", pg_denied()), ("mysql", mysql)] {
            let coded = crate::source::column_grants::code_a_revoked_column(
                err,
                "e",
                Some(super::all()),
                false,
            );
            assert_eq!(
                crate::error::error_code(&coded),
                Some("RIVET_SOURCE_COLUMNS_UNREADABLE"),
                "{server}"
            );
        }
        assert_eq!(super::all().len(), SourceType::ALL.len());
    }
}

#[cfg(test)]
mod init_answers_tests {
    use crate::config::SourceType;
    use crate::error::Result;
    use crate::source::init::{ScanRequest, TableFilter, TableInfo};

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
            let answers = super::of(engine).init();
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
            (super::of(SourceType::Mongo).init().schema_scope)("mongodb+srv://u:p@h", None)
                .unwrap(),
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
        (super::of(engine).init().scan)(&request, &mut Vec::new())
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

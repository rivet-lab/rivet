//! The engine assembly (ADR-0044 rule 7): the one place a `SourceType` becomes the engine that answers for it.

use crate::config::{MongoConfig, SourceConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::engine_interface::EngineInterface;

/// The engine that answers for `source_type`.
pub fn of(source_type: SourceType) -> &'static dyn EngineInterface {
    match source_type {
        SourceType::Postgres => &crate::source::postgres::PostgresEngine,
        SourceType::Mysql => &crate::source::mysql::MysqlEngine,
        SourceType::Mssql => &crate::source::mssql::MssqlEngine,
        #[cfg(feature = "oracle")]
        SourceType::Oracle => &crate::source::oracle::OracleEngine,
        #[cfg(not(feature = "oracle"))]
        SourceType::Oracle => &without_oracle::OracleFeatureMissing,
        SourceType::Mongo => &crate::source::mongo::MongoEngine,
    }
}

/// The engine that judges a column denial for `config`, when its `columns_from: grants` policy is on.
pub fn grants_of(config: &SourceConfig) -> Option<&'static dyn EngineInterface> {
    config.columns_from_grants().then(|| of(config.source_type))
}

/// A reader of the source `config` names, its URL resolved.
pub fn create_source(config: &SourceConfig) -> Result<Box<dyn Source>> {
    crate::source::create_source(of(config.source_type), config)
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

    use crate::config::{MongoConfig, SourceType, TlsConfig};
    use crate::error::Result;
    use crate::source::Source;
    use crate::source::cdc::{
        CdcConfig, ChangeStream, DrainMode, PeekBound, ensure_checkpoint_anchor,
    };
    use crate::source::engine_interface::{CdcAnchor, ColumnGrants, EngineInterface};
    use crate::source::oracle_feature_missing;

    /// `source.type: oracle` in a build without the `oracle` feature: every read refuses.
    pub(super) struct OracleFeatureMissing;

    impl EngineInterface for OracleFeatureMissing {
        fn source_type(&self) -> SourceType {
            SourceType::Oracle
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

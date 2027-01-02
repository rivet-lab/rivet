//! The engine assembly (ADR-0044 rule 7): the one place a `SourceType` becomes the engine that answers for it.

use crate::config::{MongoConfig, SourceConfig, SourceType, TlsConfig};
use crate::error::Result;
use crate::source::Source;
use crate::source::engine_interface::{EngineInterface, Engines};
use crate::source::preflight::EngineDoctor;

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

/// The engine that answers `rivet doctor` for `source_type`.
pub fn doctor_of(source_type: SourceType) -> &'static dyn EngineDoctor {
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

/// The Oracle engine of a build without the `oracle` feature; every build compiles it, so every test run grades its answers.
pub mod without_oracle {
    use crate::source::cdc::ReadableColumns;
    use crate::source::preflight::{
        DoctorCheck, EngineDoctor, ExportProbe, HarmNote, ProbedSource,
    };
    use std::collections::HashMap;
    use std::path::Path;

    use crate::config::{Config, ExportConfig, MongoConfig, SourceType, TlsConfig};
    use crate::error::Result;
    use crate::source::Source;
    use crate::source::cdc::value::CellRules;
    use crate::source::cdc::{
        CdcConfig, ChangeStream, DrainMode, PeekBound, ensure_checkpoint_anchor,
    };
    use crate::source::engine_interface::{
        CdcAnchor, CdcSlots, ColumnGrants, EngineInterface, NoKeyTypes, RecordedKeyTypes,
        SourceLink, UnresolvedCapture,
    };
    use crate::source::init::InitEngine;
    use crate::source::server_stats::ServerStats;
    use crate::types::{EngineTypes, UnreadTypes};

    /// The refusal of every read of an Oracle source.
    fn oracle_feature_missing() -> anyhow::Error {
        crate::source::feature_missing(SourceType::Oracle)
    }

    /// `source.type: oracle` in a build without the `oracle` feature: every read refuses.
    pub struct OracleFeatureMissing;

    impl EngineDoctor for OracleFeatureMissing {
        fn check_source_auth(
            &self,
            _url: &str,
            _tls: Option<&TlsConfig>,
            _mongo: Option<&MongoConfig>,
        ) -> Result<()> {
            Err(oracle_feature_missing())
        }

        fn harm_permission_note(&self) -> Option<HarmNote> {
            None
        }

        fn cdc_health_checks(
            &self,
            _config: &Config,
            _url: &str,
            _exports: &[&ExportConfig],
            _config_dir: &Path,
            _checks: &mut Vec<DoctorCheck>,
        ) -> Result<()> {
            Err(oracle_feature_missing())
        }
    }

    impl EngineInterface for OracleFeatureMissing {
        fn source_type(&self) -> SourceType {
            SourceType::Oracle
        }

        fn types(&self) -> &dyn EngineTypes {
            &UnreadTypes(SourceType::Oracle)
        }

        fn init(&self) -> InitEngine {
            InitEngine {
                introspect_table: |req| {
                    let _ = req.cdc;
                    Err(oracle_feature_missing())
                },
                scan: |req, _| {
                    let _ = req.cdc;
                    Err(oracle_feature_missing())
                },
                schema_scope: |_, schema| {
                    let owner =
                        crate::source::init::named_schema(schema).unwrap_or("(current schema)");
                    Ok(format!("Oracle schema \"{owner}\""))
                },
                table_scope: crate::source::init::quoted_schema_table,
                header_names_schema: true,
                relation_names_schema: true,
                path_names_schema: false,
                unquoted: crate::source::init::Unquoted::FoldsUpper,
                cdc_baseline: crate::source::init::CdcBaseline::Snapshot,
                cdc_stream: crate::source::init::CdcStream::LogMiner,
                full_reads_table: false,
                table_only: false,
                standby_drains_unbounded: false,
                wide_rows_one_worker: false,
            }
        }

        fn connect(
            &self,
            _url: &str,
            _tls: Option<&TlsConfig>,
            _mongo: Option<&MongoConfig>,
        ) -> Result<Box<dyn Source>> {
            Err(oracle_feature_missing())
        }

        fn server_stats(&self, _source: SourceLink<'_>) -> Result<Box<dyn ServerStats>> {
            Err(oracle_feature_missing())
        }

        fn columns_from_grants_boundary(&self) -> &'static str {
            crate::source::mysql::MysqlEngine.columns_from_grants_boundary()
        }

        fn resolve_column_grants(
            &self,
            _source: SourceLink<'_>,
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
            _source: SourceLink<'_>,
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

        fn refuse_a_lost_cdc_position(&self, _at: &CdcAnchor<'_>) -> Result<()> {
            Err(oracle_feature_missing())
        }

        fn logged_alters(
            &self,
            _at: &CdcAnchor<'_>,
            _table: crate::sql::TableName<'_>,
        ) -> Result<Vec<crate::source::catalog::ColumnAlter>> {
            Err(oracle_feature_missing())
        }

        fn refuse_a_removed_cdc_table(&self, _at: &CdcAnchor<'_>) -> Result<()> {
            Err(oracle_feature_missing())
        }

        fn cdc_cell_rules(&self) -> &'static CellRules {
            &CellRules::AS_READ
        }

        fn open_change_stream(
            &self,
            _source: SourceLink<'_>,
            _cfg: &CdcConfig,
            _peek: PeekBound,
        ) -> Result<Box<dyn ChangeStream>> {
            Err(oracle_feature_missing())
        }

        fn cdc_baseline_reads(
            &self,
            _source: SourceLink<'_>,
            _export: &str,
            _tables: &[String],
            _capture_instance: Option<&str>,
        ) -> Result<HashMap<String, String>> {
            Ok(HashMap::new())
        }

        fn cdc_slots(&self) -> Option<&'static dyn CdcSlots> {
            None
        }

        fn cdc_keyed_tables(&self, _config: &Config, _export: &ExportConfig) -> Vec<String> {
            Vec::new()
        }
        fn recorded_cdc_key_types(
            &self,
            _checkpoint: Option<&Path>,
            _keyed: &[String],
        ) -> Result<Box<dyn RecordedKeyTypes>> {
            Ok(Box::new(NoKeyTypes))
        }

        fn collection_incarnation(
            &self,
            _url: &str,
            _tls: Option<&TlsConfig>,
            _collection: &str,
        ) -> Result<Option<String>> {
            Ok(None)
        }

        fn open_export_probe<'a>(
            &self,
            _source: ProbedSource<'a>,
        ) -> Result<Box<dyn ExportProbe + 'a>> {
            Err(oracle_feature_missing())
        }

        fn refuse_uncapturable_cdc_tables(
            &self,
            _source: SourceLink<'_>,
            _tables: &[String],
        ) -> Result<()> {
            Err(oracle_feature_missing())
        }

        fn readable_columns(
            &self,
            _source: SourceLink<'_>,
            _tables: &[String],
        ) -> Result<HashMap<String, ReadableColumns>> {
            Ok(HashMap::new())
        }

        fn capture_instance_relation(
            &self,
            _source: SourceLink<'_>,
            _capture_instance: &str,
        ) -> Option<std::result::Result<String, UnresolvedCapture>> {
            None
        }
    }
}

#[cfg(test)]
mod without_oracle_tests {
    use crate::engines::without_oracle::OracleFeatureMissing;
    use crate::source::engine_interface::{EngineInterface as _, SourceLink};

    const URL: &str = "oracle://u@127.0.0.1:1/app";

    /// A build without the `oracle` feature reads no CDC baseline, slot, keyed table or incarnation of an Oracle source.
    #[test]
    fn the_pipeline_answers_of_an_oracle_less_build_are_empty() {
        let config = crate::config::Config::from_yaml(
            "source: { type: oracle, url: \"oracle://u@127.0.0.1:1/app\" }\nexports:\n  - name: e\n    table: t\n    format: parquet\n    destination: { type: local, path: ./out }\n",
        )
        .expect("config");
        let export = &config.exports[0];
        let tables = vec!["t".to_string()];
        let baseline = OracleFeatureMissing
            .cdc_baseline_reads(
                crate::source::engine_interface::SourceLink::alone(URL, None),
                "e",
                &tables,
                None,
            )
            .expect("baseline");
        assert!(baseline.is_empty(), "{baseline:?}");
        assert!(OracleFeatureMissing.cdc_slots().is_none());
        assert!(
            OracleFeatureMissing
                .cdc_keyed_tables(&config, export)
                .is_empty()
        );
        let recorded = OracleFeatureMissing.recorded_cdc_key_types(None, &tables);
        let anew = recorded.expect("key types").as_recorded_anew(URL, None);
        let anew = anew.expect("nothing to ask");
        assert_eq!(anew.typed_read("t", "SELECT * FROM t"), None);
        anew.refuse_mixed_on_source(URL, None)
            .expect("nothing to refuse");
        assert_eq!(
            OracleFeatureMissing
                .collection_incarnation(URL, None, "t")
                .expect("incarnation"),
            None
        );
    }

    /// A build without the `oracle` feature reads no grants and resolves no capture instance of an Oracle source.
    #[test]
    fn the_load_probe_answers_of_an_oracle_less_build_are_empty() {
        let readable = OracleFeatureMissing
            .readable_columns(SourceLink::alone(URL, None), &["t".to_string()])
            .expect("readable columns");
        assert!(readable.is_empty(), "{readable:?}");
        assert!(
            OracleFeatureMissing
                .capture_instance_relation(SourceLink::alone(URL, None), "ci")
                .is_none()
        );
    }

    /// A build without the `oracle` feature refuses `check` and `plan` of an Oracle source by the missing feature.
    #[test]
    fn the_preflight_of_an_oracle_source_names_the_missing_feature() {
        let source = crate::source::preflight::ProbedSource {
            link: SourceLink::alone(URL, None),
            mongo: None,
            grants: false,
        };
        let probe = OracleFeatureMissing.open_export_probe(source).err();
        let vetted = OracleFeatureMissing
            .refuse_uncapturable_cdc_tables(source.link, &[])
            .err();
        for refusal in [probe, vetted] {
            let refusal = refusal.expect("a build without oracle refuses");
            crate::error::assert_coded(&refusal, "RIVET_CONFIG_SOURCE_FEATURE_MISSING", 1);
        }
    }

    /// A build without the `oracle` feature refuses to look for a lost position or a removed table of an Oracle stream.
    #[test]
    fn a_stored_position_of_an_oracle_source_names_the_missing_feature() {
        let at = crate::source::engine_interface::CdcAnchor {
            source: crate::source::engine_interface::SourceLink::alone(URL, None),
            slot: "s",
            publication: None,
            tables: &[],
            capture_instance: None,
            checkpoint: None,
            position: None,
            prior: crate::source::cdc::PriorRun::default(),
            keys_owed: &[],
            anew: false,
            export_args: None,
        };
        let lost = OracleFeatureMissing.refuse_a_lost_cdc_position(&at);
        let removed = OracleFeatureMissing.refuse_a_removed_cdc_table(&at);
        for refusal in [lost, removed] {
            let refusal = refusal.expect_err("a build without oracle refuses");
            crate::error::assert_coded(&refusal, "RIVET_CONFIG_SOURCE_FEATURE_MISSING", 1);
        }
    }

    /// A build without the `oracle` feature answers type questions as Oracle and reads no override.
    #[test]
    fn the_types_of_an_oracle_source_without_the_feature_read_nothing() {
        use crate::types::override_table::Kind;
        let types = OracleFeatureMissing.types();
        assert_eq!(format!("{:?}", types.engine_name()), "Oracle");
        assert!(!types.reads("NUMBER", Kind::Dec, Kind::Text));
        assert!(!types.reads_unmapped("NUMBER"));
        assert!(!types.stream_refuses_unread_text(&crate::types::RivetType::Uuid));
        assert!(types.unordered_text_cursor().is_none());
        assert!(types.keeps_values("NUMBER", "NUMBER"));
        assert!(!types.keeps_values("NUMBER", "DATE"));
    }
}

#[cfg(test)]
mod doctor_answers_tests {
    use crate::config::{Config, ExportConfig, SourceType};
    use crate::engines::without_oracle;
    use crate::source::preflight::EngineDoctor;
    use std::path::Path;

    fn config(engine: &str, url: &str) -> Config {
        Config::from_yaml(&format!(
            "source: {{ type: {engine}, url: \"{url}\" }}\nexports:\n  - name: e\n    table: t\n    \
             mode: cdc\n    format: parquet\n    cdc: {{ capture_instance: dbo_t, checkpoint: ./e.ckpt }}\n    \
             destination: {{ type: local, path: ./out }}\n"
        ))
        .expect("config")
    }

    /// The answer of one engine to an unreachable server's auth probe and CDC health checks, with the checks it pushed first.
    fn refusals(engine: &dyn EngineDoctor, name: &str, url: &str) -> (String, String, Vec<String>) {
        let config = config(name, url);
        let exports: Vec<&ExportConfig> = config.exports.iter().collect();
        let auth = engine
            .check_source_auth(url, None, None)
            .expect_err("an unreachable source refuses auth");
        let mut checks = Vec::new();
        let health = engine
            .cdc_health_checks(&config, url, &exports, Path::new("."), &mut checks)
            .expect_err("an unreachable source refuses the health checks");
        let pushed = checks.into_iter().map(|c| c.name).collect();
        (format!("{auth:#}"), format!("{health:#}"), pushed)
    }

    /// Each engine's doctor answers come from that engine's own driver, and only SQL Server and Oracle carry an advisory.
    #[test]
    fn each_engine_answers_the_doctor_with_its_own_driver() {
        let built = SourceType::ALL
            .into_iter()
            .filter(|s| cfg!(feature = "oracle") || *s != SourceType::Oracle);
        for source_type in built {
            let engine = crate::engines::doctor_of(source_type);
            let (name, url, auth_says, health_says) = match source_type {
                SourceType::Postgres => (
                    "postgres",
                    "postgresql://u:p@127.0.0.1:1/app",
                    "error connecting to server",
                    "error connecting to server",
                ),
                SourceType::Mysql => (
                    "mysql",
                    "mysql://u:p@127.0.0.1:1/app",
                    "127.0.0.1:1",
                    "127.0.0.1:1",
                ),
                SourceType::Mssql => (
                    "mssql",
                    "sqlserver://u:p@127.0.0.1:1/app",
                    "driver: mssql",
                    "driver: mssql",
                ),
                SourceType::Oracle => (
                    "oracle",
                    "oracle://u:p@127.0.0.1:1/app",
                    "driver: oracle",
                    "driver: oracle",
                ),
                SourceType::Mongo => (
                    "mongo",
                    "mongodb://127.0.0.1:1/app?serverSelectionTimeoutMS=500",
                    "Server selection timeout",
                    "Server selection timeout",
                ),
            };
            let (auth, health, pushed) = refusals(engine, name, url);
            assert!(auth.contains(auth_says), "{name}: {auth}");
            assert!(health.contains(health_says), "{name}: {health}");
            let before: &[&str] = match source_type {
                SourceType::Oracle => &["CDC checkpoint (export 'e')"],
                SourceType::Postgres
                | SourceType::Mysql
                | SourceType::Mssql
                | SourceType::Mongo => &[],
            };
            assert_eq!(pushed, before, "{name}");

            let note = engine.harm_permission_note();
            let expected = match source_type {
                SourceType::Mssql => Some("VIEW SERVER STATE"),
                SourceType::Oracle => Some("V$SYSSTAT"),
                SourceType::Mongo => Some("serverStatus"),
                SourceType::Postgres | SourceType::Mysql => None,
            };
            assert_eq!(note.is_some(), expected.is_some(), "{name}");
            if let (Some(note), Some(word)) = (note, expected) {
                assert!(note.text.contains(word), "{}", note.text);
                assert_eq!((note.sample)(url, None), None, "{name}: never asked");
            }
        }
    }

    /// A build without the `oracle` feature refuses the doctor of an Oracle source and has no advisory.
    #[test]
    fn the_doctor_answers_of_an_oracle_less_build_name_the_missing_feature() {
        let engine = without_oracle::OracleFeatureMissing;
        assert!(engine.harm_permission_note().is_none());
        let url = "oracle://u@127.0.0.1:1/app";
        let auth = engine.check_source_auth(url, None, None).err();
        let health = engine
            .cdc_health_checks(
                &config("oracle", url),
                url,
                &[],
                Path::new("."),
                &mut Vec::new(),
            )
            .err();
        for refusal in [auth, health] {
            let refusal = refusal.expect("a build without oracle refuses");
            crate::error::assert_coded(&refusal, "RIVET_CONFIG_SOURCE_FEATURE_MISSING", 1);
        }
    }
}

#[cfg(test)]
#[cfg(feature = "oracle")]
mod override_table_tests;

#[cfg(test)]
mod cdc_cell_rules_tests;

#[cfg(test)]
mod column_grants_dispatch_tests {
    use crate::config::SourceType;
    use std::collections::HashMap;

    fn refusal(engine: SourceType, url: &str) -> String {
        let tables = vec!["orders".to_string()];
        let err = crate::engines::of(engine)
            .resolve_column_grants(
                crate::source::engine_interface::SourceLink::alone(url, None),
                &tables,
                &HashMap::new(),
                None,
            )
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
        let say = |e| crate::engines::of(e).columns_from_grants_boundary();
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
        let mongo = crate::engines::of(SourceType::Mongo).columns_from_grants_boundary();
        let mysql = crate::engines::of(SourceType::Mysql).columns_from_grants_boundary();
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
        use rivet_source_pg::facade::connect::postgres::wire_recorder::{Answer, answering_server};
        let (url, queries) = answering_server(Answer::Error("42501"));
        let mut client =
            rivet_source_pg::facade::connect::postgres::connect_client(&url, None).unwrap();
        let err = client.query("SELECT 1", &[]).expect_err("refused");
        drop(client);
        drop(queries);
        anyhow::Error::uncoded_of(&crate::config::dial::postgres::POSTGRES, err)
    }

    /// Under `columns_from: grants` the typed denial of every server is coded, whatever the source engine: a state backend on PostgreSQL can raise one beside a MySQL source.
    #[test]
    fn the_denial_judges_are_every_engine_so_a_denial_from_any_server_is_coded() {
        let mysql = anyhow::Error::uncoded(::mysql::Error::MySqlError(::mysql::MySqlError {
            state: "42000".into(),
            message: "SELECT command denied".into(),
            code: 1143,
        }));
        for (server, err) in [("postgres", pg_denied()), ("mysql", mysql)] {
            let coded = crate::source::column_grants::code_a_revoked_column(
                err,
                "e",
                Some(crate::engines::all()),
                false,
            );
            assert_eq!(
                crate::error::error_code(&coded),
                Some("RIVET_SOURCE_COLUMNS_UNREADABLE"),
                "{server}"
            );
        }
        assert_eq!(crate::engines::all().len(), SourceType::ALL.len());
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
            hidden: false,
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
            let answers = crate::engines::of(engine).init();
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
            (crate::engines::of(SourceType::Mongo).init().schema_scope)(
                "mongodb+srv://u:p@h",
                None
            )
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
        (crate::engines::of(engine).init().scan)(&request, &mut Vec::new())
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

#[cfg(test)]
mod pipeline_answer_tests {
    use crate::config::SourceType;

    /// A source of `engine` whose server cannot be reached.
    fn dead_url(engine: SourceType) -> &'static str {
        match engine {
            SourceType::Postgres => "postgresql://u:p@127.0.0.1:1/app",
            SourceType::Mysql => "mysql://u:p@127.0.0.1:1/app",
            SourceType::Mssql => "sqlserver://u:p@127.0.0.1:1/app",
            SourceType::Oracle => "oracle://u:p@127.0.0.1:1/app",
            SourceType::Mongo => "mongodb://u:p@127.0.0.1:1/app?serverSelectionTimeoutMS=300",
        }
    }

    /// A `mode: cdc` config of `engine` at its unreachable server, in `dir`, keyed by `_id` where the engine loads a change stream.
    fn keyed_cdc(dir: &std::path::Path, engine: SourceType) -> crate::config::Config {
        let load = "load: { target: clickhouse, url: \"http://127.0.0.1:1\", database: d, \
                    user: u, password_env: P, pk: [_id] }\n";
        let path = dir.join("rivet.yaml");
        let config = |load: &str| {
            let yaml = format!(
                "source:\n  type: {}\n  url: \"{}\"\n{load}\
                 exports:\n  - name: o\n    table: orders\n    mode: cdc\n    format: parquet\n    \
                 cdc:\n      checkpoint: ./o.ckpt\n    destination: {{ type: gcs, bucket: b, prefix: \"p/\" }}\n",
                engine.key_name(),
                dead_url(engine)
            );
            std::fs::write(&path, yaml).unwrap();
            crate::config::Config::load(&path.display().to_string())
        };
        config(load).or_else(|_| config("")).unwrap()
    }

    /// Whether `engine` keeps a resume slot and records collection incarnations: only the server can answer for those that do.
    fn asks_the_server(engine: SourceType) -> (bool, bool) {
        match engine {
            SourceType::Postgres => (true, false),
            SourceType::Mongo => (false, true),
            SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => (false, false),
        }
    }

    /// An engine without slots or incarnations answers without dialing; one that has them asks its server and fails on a dead one.
    #[test]
    fn each_engine_answers_the_pipeline_questions_it_owns() {
        let tables = vec!["orders".to_string()];
        for engine in SourceType::ALL {
            let (slots, collections) = asks_the_server(engine);
            let e = crate::engines::of(engine);
            let url = dead_url(engine);
            assert_eq!(e.cdc_slots().is_some(), slots, "{engine:?}");
            if let Some(kept) = e.cdc_slots() {
                let at = crate::source::engine_interface::CdcAnchor {
                    source: crate::source::engine_interface::SourceLink::alone(url, None),
                    slot: "s",
                    publication: None,
                    tables: &tables,
                    capture_instance: None,
                    checkpoint: None,
                    position: None,
                    prior: Default::default(),
                    keys_owed: &[],
                    anew: false,
                    export_args: None,
                };
                assert!(kept.exists(url, "s", None).is_err());
                assert!(kept.over_a_replaced_table(url, "s", None).is_err());
                assert!(kept.move_to_new_plugin(&at).is_err());
                assert!(kept.drop_slot(url, "s", None).is_err());
            }
            let incarnation = e.collection_incarnation(url, None, "orders");
            assert_eq!(incarnation.is_err(), collections, "{engine:?}");
            if !collections {
                assert_eq!(incarnation.unwrap(), None, "{engine:?}");
            }
            let known = e.recorded_cdc_key_types(None, &tables).unwrap();
            assert_eq!(
                known.refuse_mixed_on_source(url, None).is_err(),
                collections,
                "{engine:?}"
            );
            let recorded = e.recorded_cdc_key_types(None, &tables).unwrap();
            assert_eq!(recorded.typed_read("orders", "SELECT * FROM orders"), None);
            let checkpoint = serde_json::json!({"at": 7, "idt": {"orders": [0]}});
            let row_position =
                recorded.row_position(&crate::source::cdc::Position::new(checkpoint.clone()));
            let bare = serde_json::json!({"at": 7}).to_string();
            let whole = checkpoint.to_string();
            let want = if collections { bare } else { whole };
            assert_eq!(row_position, want, "{engine:?}");
            let anew = recorded.as_recorded_anew(url, None);
            assert_eq!(anew.is_err(), collections, "{engine:?}");
            let dir = tempfile::tempdir().unwrap();
            let config = keyed_cdc(dir.path(), engine);
            let keyed = e.cdc_keyed_tables(&config, &config.exports[0]);
            assert_eq!(!keyed.is_empty(), collections, "{engine:?}");
        }
    }

    /// Every engine keeps the values of a column whose type stands and not of a number made a date, and none has an alter to read before a stream saved its place.
    #[test]
    fn each_engine_answers_what_an_alter_did() {
        let tables = vec!["orders".to_string()];
        for engine in SourceType::ALL {
            let e = crate::engines::of(engine);
            assert!(e.types().keeps_values("int", "int"), "{engine:?}");
            assert!(!e.types().keeps_values("int", "date"), "{engine:?}");
            let widened = match engine {
                SourceType::Mysql => ("int", "bigint"),
                SourceType::Oracle if cfg!(feature = "oracle") => ("DATE", "TIMESTAMP(0)"),
                SourceType::Postgres
                | SourceType::Mssql
                | SourceType::Mongo
                | SourceType::Oracle => ("int", "int"),
            };
            assert!(
                e.types().keeps_values(widened.0, widened.1),
                "{engine:?}: {widened:?}"
            );
            let at = crate::source::engine_interface::CdcAnchor {
                source: crate::source::engine_interface::SourceLink::alone(dead_url(engine), None),
                slot: "s",
                publication: None,
                tables: &tables,
                capture_instance: None,
                checkpoint: None,
                position: None,
                prior: Default::default(),
                keys_owed: &[],
                anew: false,
                export_args: None,
            };
            let table = crate::sql::TableName::written("orders");
            let alters = e.logged_alters(&at, table);
            assert!(alters.is_ok_and(|a| a.is_empty()), "{engine:?}");
            let dir = tempfile::tempdir().unwrap();
            let saved = dir.path().join("o.ckpt");
            std::fs::write(&saved, r#"{"file":"binlog.000001","pos":4}"#).unwrap();
            let at = crate::source::engine_interface::CdcAnchor {
                checkpoint: Some(&saved),
                ..at
            };
            let reads_the_log = match engine {
                SourceType::Mysql => true,
                SourceType::Oracle => cfg!(feature = "oracle"),
                SourceType::Postgres | SourceType::Mssql | SourceType::Mongo => false,
            };
            let alters = e.logged_alters(&at, table);
            assert_eq!(alters.is_err(), reads_the_log, "{engine:?}");
        }
    }

    /// The prerequisites and the anchor of a stream are asked of the server, so every engine fails on a dead one.
    #[test]
    fn each_engine_asks_its_server_before_a_stream_starts() {
        let tables = vec!["orders".to_string()];
        for engine in SourceType::ALL {
            let e = crate::engines::of(engine);
            let source = crate::source::engine_interface::SourceLink::alone(dead_url(engine), None);
            let refused = e.refuse_unmet_cdc_prerequisites(
                source,
                &tables,
                crate::source::cdc::DrainMode::from_until_current(true),
                Some("dbo_orders"),
                false,
            );
            assert!(refused.is_err(), "{engine:?}");
            let dir = tempfile::tempdir().unwrap();
            let checkpoint = dir.path().join("o.ckpt");
            let anchored = e.ensure_cdc_anchor(&crate::source::engine_interface::CdcAnchor {
                source,
                slot: "s",
                publication: None,
                tables: &tables,
                capture_instance: Some("dbo_orders"),
                checkpoint: Some(&checkpoint),
                position: None,
                prior: Default::default(),
                keys_owed: &[],
                anew: false,
                export_args: None,
            });
            assert!(anchored.is_err(), "{engine:?}");
        }
    }

    /// Only a MySQL source and a SQL Server source that names its capture instance read a baseline relation of their own; the others read the table's name.
    #[test]
    fn each_engine_reads_its_baseline_relations() {
        let tables = vec!["orders".to_string()];
        for engine in SourceType::ALL {
            let e = crate::engines::of(engine);
            let url = dead_url(engine);
            let plain = e.cdc_baseline_reads(
                crate::source::engine_interface::SourceLink::alone(url, None),
                "o",
                &tables,
                None,
            );
            let named = e.cdc_baseline_reads(
                crate::source::engine_interface::SourceLink::alone(url, None),
                "o",
                &tables,
                Some("dbo_orders"),
            );
            let (plain_dials, named_dials) = match engine {
                SourceType::Mysql => (true, true),
                SourceType::Mssql => (false, true),
                SourceType::Postgres | SourceType::Oracle | SourceType::Mongo => (false, false),
            };
            assert_eq!(plain.is_err(), plain_dials, "{engine:?}");
            assert_eq!(named.is_err(), named_dials, "{engine:?}");
            for reads in [plain, named].into_iter().flatten() {
                assert!(reads.is_empty(), "{engine:?}");
            }
        }
    }
}

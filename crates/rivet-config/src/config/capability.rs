//! The engine capability seam: each capability is one total `match` over `SourceType`, read by config check, init, plan, run and load.

use crate::config::cdc::{CdcExportConfig, CdcResource, DEFAULT_MYSQL_SERVER_ID, DEFAULT_PG_SLOT};
use crate::config::load_target::LoadTargetKind;
use crate::config::{ExportMode, MongoConfig};
use crate::engine::SourceType;
use crate::error::{Code, ConnectHints, codes};
use crate::runner::{BatchRunner, UnitPhase};
use rivet_core::facade::change_order;
use rivet_core::facade::sql::dialect::quote_for_source;

/// Hands the one list of standalone capabilities, each a variant of `Capability`, to the macro named by `$cb`.
macro_rules! standalone_capabilities {
    ($cb:ident) => {
        $cb! {
            RangeSplit,
            PartitionBy,
            ContinuousCdc,
            CdcResumeWithoutCheckpoint,
            BaselineWithoutCheckpoint,
            CdcPublication,
            CdcMultiTable,
        }
    };
}

/// Declares `Capability`: each export mode, a CDC load into each warehouse, then the standalone capabilities.
macro_rules! capabilities {
    ($($variant:ident),+ $(,)?) => {
        /// What an engine can be asked to do; a variant added without an answer below fails to compile.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum Capability {
            Mode(ExportMode),
            CdcLoad(LoadTargetKind),
            $($variant),+
        }
    };
}

standalone_capabilities!(capabilities);

/// Declares `Capability::STANDALONE`, the standalone capabilities in declaration order.
macro_rules! standalone_list {
    ($($variant:ident),+ $(,)?) => {
        impl Capability {
            const STANDALONE: [Capability; [$(stringify!($variant)),+].len()] = [$(Capability::$variant),+];
        }
    };
}

standalone_capabilities!(standalone_list);

/// An engine's stop for one capability: its code and the engine-specific reason, without the export it is raised on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: Code,
    pub why: String,
}

/// What ties stored progress to the table it was read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProgressIdentity {
    /// The table's name: the URL names the database it is read from.
    Name,
    /// The table's name and the schema the server finds it in, which the login decides for a name written without one.
    Schema,
    /// The incarnation the server lists for the name: a table dropped and made again is another one.
    Incarnation,
}

/// How an engine's connection URL is spelled: the scheme rivet writes, the other schemes it reads, the port a URL that names none means, and whether its `options` can set a `search_path`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UrlForm {
    pub(crate) scheme: &'static str,
    pub(crate) aliases: &'static [&'static str],
    pub(crate) default_port: u16,
    pub(crate) sets_search_path: bool,
}

/// The remedy a keyset key refusal ends with on a source where no timestamp is finer than a microsecond.
const KEYSET_KEY_REMEDY: &str = "Key the keyset on an integer, text, uuid, date or timestamp column, \
     range-chunk an integer `chunk_column:`, or use `mode: full`.";

/// The remedy a SQL Server keyset key refusal ends with, where an override delivers a finer timestamp in nanoseconds.
const MSSQL_KEYSET_KEY_REMEDY: &str = "Key the keyset on an integer, text, uuid, date or timestamp column \
     (a timestamp finer than a microsecond needs the `timestamp_ns` / `timestamp_tz_ns` \
     column override), range-chunk an integer `chunk_column:`, or use `mode: full`.";

/// The remedy an Oracle keyset key refusal ends with, where no `columns:` override lifts the catalog's refusal.
const ORACLE_KEYSET_KEY_REMEDY: &str = "Key the keyset on an integer, text, uuid, date or timestamp column \
     (a TIMESTAMP finer than a microsecond, a NUMBER with a scale and a FLOAT stay refused \
     whatever `columns:` delivers them as: key on a TIMESTAMP(6), a whole-number NUMBER or a text \
     column), range-chunk an integer `chunk_column:`, or use `mode: full`.";

/// The key types a keyset key refusal lists where the cursor reads the common ones.
const KEYSET_KEY_TYPES: &str = "integer / float / string / timestamp / date / uuid";

/// How a SQL source delivers a row committed under a key or cursor a run has already passed.
const SQL_LATE_KEY_REMEDY: &str = "Use `mode: cdc` when no row may be missed, or `mode: incremental` \
     with `settle: { column: <the row's insert time>, after: <longer than your longest write \
     transaction> }`";

/// How MongoDB delivers a document written under an `_id` a run has already passed.
const MONGO_LATE_KEY_REMEDY: &str = "Use `mode: cdc` (it needs a replica set) when no document may \
     be missed, or remove `resume` to read the whole collection every run";

/// What keyset paging on an engine asks of a key, and the words its refusal uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeysetRules {
    /// Why a key the catalog declares wider than delivered is refused whatever `columns:` delivers it as, `None` where the delivery decides.
    pub catalog_fact_refusals: Option<CatalogFactRefusals>,
    /// Whether a number delivered as exact decimal text sorts as the stored value.
    pub exact_number_text_keys: bool,
    /// Whether a decimal with no fractional digits keys a seek.
    pub whole_decimal_keys: bool,
    /// Why a binary float cannot key a seek, `None` where it can.
    pub binary_float_refusal: Option<&'static str>,
    /// Why a timestamp with a time zone cannot key a seek, `None` where it can.
    pub zoned_timestamp_refusal: Option<&'static str>,
    /// The native types the server sorts by another relation than it compares a bound value by, whatever `columns:` delivers them as.
    pub unordered_keys: &'static [UnorderedKey],
    /// Whether JSON keys a seek in the server's own order.
    pub json_keys: bool,
    /// Why a `uuid` override on the key cannot seek, `None` where it can.
    pub uuid_override_refusal: Option<&'static str>,
    /// Whether chunked mode pages by a unique key when the table has no single-integer primary key.
    pub pages_unique_key_without_int_pk: bool,
    /// How to read a row that appears below the stored key after a run, as the warning of a continued read ends.
    pub late_key_remedy: &'static str,
    /// The key types the cursor reads, as the refusal lists them.
    pub types: &'static str,
    /// The remedy the key refusal ends with.
    pub remedy: &'static str,
}

/// Native types a seek loses or repeats rows over, because the server's order of the column is not its comparison of the column with the cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnorderedKey {
    /// The types, as a mapping names them without a length.
    pub natives: &'static [&'static str],
    /// The reads the two relations differ in.
    pub form: KeyForm,
    /// Why, as the refusal continues the column's name.
    pub cause: &'static str,
    /// The way on for an incremental export, which has no other key to page by.
    pub cursor_remedy: &'static str,
}

/// A way a seek reads its key column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyForm {
    /// Every read of the column.
    Any,
    /// The column itself, not an expression over it: `COALESCE` turns it into text the server sorts and compares alike.
    Bare,
    /// A column `columns:` declares text.
    DeclaredText,
}

/// The MySQL types a seek is refused over.
const MYSQL_UNORDERED_KEYS: &[UnorderedKey] = &[
    UnorderedKey {
        natives: &["enum", "set"],
        form: KeyForm::Bare,
        cause: "is an ENUM or SET, which sorts by member position, not by the label the cursor binds",
        cursor_remedy: "read a NOT NULL one as text through `query:` (`COALESCE(<column>, '') AS <name>`) and make that the `cursor_column:`",
    },
    UnorderedKey {
        natives: &["bit"],
        form: KeyForm::Any,
        cause: "is a BIT, whose bytes the server compares with the digits of the cursor",
        cursor_remedy: "read it as a number through `query:` (`CAST(<column> AS UNSIGNED) AS <name>`) and make that the `cursor_column:`",
    },
    UnorderedKey {
        natives: &["float"],
        form: KeyForm::DeclaredText,
        cause: "is a FLOAT declared text, whose printed digits are not the stored value",
        cursor_remedy: "remove it from `columns:`",
    },
    UnorderedKey {
        natives: &["json"],
        form: KeyForm::Any,
        cause: "is JSON, which sorts by the value it holds, not by the text the cursor binds",
        cursor_remedy: "read a number every row has in it through `query:` (`COALESCE(CAST(<column>->>'$.<key>' AS SIGNED), 0) AS <name>`) and make that the `cursor_column:`",
    },
];

/// The SQL Server types a seek is refused over.
const MSSQL_UNORDERED_KEYS: &[UnorderedKey] = &[
    UnorderedKey {
        natives: &["ssvariant"],
        form: KeyForm::Any,
        cause: "is a SQL_VARIANT, which sorts by the type of each value first, not by the text the cursor holds",
        cursor_remedy: "read a NOT NULL one as the type its values have through `query:` (`CAST(<column> AS BIGINT) AS <name>` for whole numbers, `CAST(<column> AS DATETIME2(6)) AS <name>` for dates) and make that the `cursor_column:`",
    },
    UnorderedKey {
        natives: &["udt"],
        form: KeyForm::Any,
        cause: "is a CLR type such as HIERARCHYID, which the server does not compare with the bytes the cursor holds",
        cursor_remedy: "use another column as the `cursor_column:`",
    },
];

/// The causes a key is refused by the catalog's own fact, whatever `columns:` delivers it as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogFactRefusals {
    /// The cause for a timestamp finer than a microsecond.
    pub finer_timestamp: &'static str,
    /// The cause for a number with a scale or a float.
    pub inexact_number: &'static str,
}

/// How an engine reads a configured table name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableNames {
    /// `schema.table`, where a bare name matches any schema.
    Qualified,
    /// The whole text is the name; a dot is part of it.
    Literal,
}

/// What an engine answers for one capability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Supported,
    Refused(Refusal),
}

impl Refusal {
    fn new(code: Code, why: impl Into<String>) -> Self {
        Self {
            code,
            why: why.into(),
        }
    }

    /// The same refusal with `lead` before its reason.
    pub(crate) fn prefixed(self, lead: &str) -> Self {
        Self {
            code: self.code,
            why: format!("{lead}{}", self.why),
        }
    }

    /// The coded stop carrying the reason as written.
    pub fn raise(&self) -> anyhow::Error {
        crate::error::coded(self.code, self.why.clone())
    }

    /// The coded stop on export `name`, the reason after `export '<name>': `.
    pub fn raise_in_export(&self, name: &str) -> anyhow::Error {
        crate::error::coded(self.code, format!("export '{name}': {}", self.why))
    }
}

impl Answer {
    /// The refusal, or `None` when the engine supports the capability.
    pub(crate) fn refusal(self) -> Option<Refusal> {
        match self {
            Self::Supported => None,
            Self::Refused(r) => Some(r),
        }
    }
}

impl Capability {
    /// The capability's spelling in the docs matrices' `needs:` key and in the cell ledger.
    pub(crate) fn id(self) -> String {
        match self {
            Capability::Mode(mode) => format!("mode_{}", mode.as_str()),
            Capability::RangeSplit => "range_split".into(),
            Capability::PartitionBy => "partition_by".into(),
            Capability::CdcLoad(target) => format!("cdc_load_{}", target.label()),
            Capability::ContinuousCdc => "continuous_cdc".into(),
            Capability::CdcResumeWithoutCheckpoint => "cdc_resume_without_checkpoint".into(),
            Capability::BaselineWithoutCheckpoint => "baseline_without_checkpoint".into(),
            Capability::CdcPublication => "cdc_publication".into(),
            Capability::CdcMultiTable => "cdc_multi_table".into(),
        }
    }

    /// Every capability once: each export mode, a CDC load into each warehouse, then each standalone one.
    pub(crate) fn every() -> Vec<Capability> {
        ExportMode::ALL
            .into_iter()
            .map(Capability::Mode)
            .chain(LoadTargetKind::ALL.map(Capability::CdcLoad))
            .chain(Self::STANDALONE)
            .collect()
    }
}

/// How `engine`'s connection URL is spelled.
pub(crate) fn url_form(engine: SourceType) -> UrlForm {
    match engine {
        SourceType::Postgres => UrlForm {
            scheme: "postgresql",
            aliases: &["postgres"],
            default_port: 5432,
            sets_search_path: true,
        },
        SourceType::Mysql => UrlForm {
            scheme: "mysql",
            aliases: &[],
            default_port: 3306,
            sets_search_path: false,
        },
        SourceType::Mssql => UrlForm {
            scheme: "sqlserver",
            aliases: &["mssql"],
            default_port: 1433,
            sets_search_path: false,
        },
        SourceType::Oracle => UrlForm {
            scheme: "oracle",
            aliases: &[],
            default_port: 1521,
            sets_search_path: false,
        },
        SourceType::Mongo => UrlForm {
            scheme: "mongodb",
            aliases: &["mongodb+srv"],
            default_port: 27017,
            sets_search_path: false,
        },
    }
}

/// The TLS hint of an engine that encrypts only when asked.
const SQL_TLS_HINT: &str = "set `tls.ca_file: /path/to/ca-bundle.pem` if your DB uses a private CA, or `tls.mode: require` to encrypt without verifying the certificate; if the server has no TLS at all, `tls.mode: disable` (trusted networks only)";

/// The server-side resources a CDC export of `engine` with this `cdc:` block holds alone, defaults filled in.
pub(crate) fn cdc_resources(engine: SourceType, cdc: Option<&CdcExportConfig>) -> Vec<CdcResource> {
    match engine {
        SourceType::Postgres => {
            let slot = cdc
                .and_then(|c| c.slot.clone())
                .unwrap_or_else(|| DEFAULT_PG_SLOT.to_string());
            let publication = cdc
                .and_then(|c| c.publication.clone())
                .unwrap_or_else(|| slot.clone());
            vec![
                CdcResource::Slot(slot),
                CdcResource::Publication(publication),
            ]
        }
        SourceType::Mysql => vec![CdcResource::ServerId(
            cdc.and_then(|c| c.server_id)
                .unwrap_or(DEFAULT_MYSQL_SERVER_ID),
        )],
        SourceType::Mssql | SourceType::Oracle | SourceType::Mongo => Vec::new(),
    }
}

/// How `engine` reads a configured table name.
pub fn table_names(engine: SourceType) -> TableNames {
    match engine {
        SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
            TableNames::Qualified
        }
        SourceType::Mongo => TableNames::Literal,
    }
}

/// Whether an older rivet sized the batches of `engine` by `max_batch_memory_mb`, and did not only check them against it.
pub(crate) fn older_limit_sized_batches(engine: SourceType) -> bool {
    match engine {
        SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => false,
        SourceType::Mongo => true,
    }
}

/// The answers an engine gives to each capability.
pub trait EngineCapabilities {
    /// This engine's answer for `capability`.
    fn answer(self, capability: Capability) -> Answer;

    /// This engine's refusal of `capability`, or `None` when it supports it.
    fn refusal(self, capability: Capability) -> Option<Refusal>;

    /// The refusal for a `mode:` spelling read from text: a spelling no mode has is refused by a non-SQL engine, left to later checks on a SQL one.
    fn mode_label_refusal(self, label: &str) -> Option<Refusal>;

    /// A mode asked for as `got`: `mode` is the known mode, `None` for a spelling no mode has.
    fn mode_answer(self, got: &str, mode: Option<ExportMode>) -> Answer;

    /// Whether an export can be range-split into `WHERE key > lo AND key <= hi` sub-exports.
    fn range_split(self) -> Answer;

    /// Whether an export can be split by the values of `partition_by:`.
    fn partition_by(self) -> Answer;

    /// What keyset paging asks of a key on this engine.
    fn keyset_rules(self) -> KeysetRules;

    /// The `source.mongo:` options this engine honours, `None` where the block is ignored.
    fn honoured_mongo_options(self, block: Option<&MongoConfig>) -> Option<&MongoConfig>;

    /// Why a delivered export cannot be recounted at the source, or `None` when it can.
    fn recount_gap(self) -> Option<&'static str>;

    /// What ties an export's stored progress to the table it was read from.
    fn progress_identity(self) -> ProgressIdentity;

    /// Whether `rivet load` takes this engine's change stream into `target`.
    fn cdc_load(self, target: LoadTargetKind) -> Answer;

    /// Whether the CDC stream may run until stopped (`until_current: false`).
    fn continuous_cdc(self) -> Answer;

    /// Whether a `mode: cdc` export may omit `cdc.checkpoint:` (the engine keeps a resume anchor of its own).
    fn cdc_resume_without_checkpoint(self) -> Answer;

    /// Whether a CDC baseline (`cdc.initial` / `cdc.backfill`) may omit `cdc.checkpoint:`.
    fn baseline_without_checkpoint(self) -> Answer;

    /// Whether the server retains the change log for a reader, in a slot that also holds its resume position.
    fn pins_log_for_reader(self) -> bool;

    /// Whether the server describes the columns of a statement wrapped in a cursor window as it describes those of the statement itself.
    fn window_keeps_column_types(self) -> bool;

    /// Whether an earlier release loaded this engine's times at another unit than this one delivers.
    fn changed_time_units(self) -> bool;

    /// Whether an earlier release loaded the arrays of the native type `native` as text, where this one delivers a list.
    fn once_loaded_as_text(self, native: &str) -> bool;

    /// What `until_current: false` means on this engine, said in the continuous-model warning.
    fn continuous_shape(self) -> String;

    /// Whether `cdc.publication` means anything on this engine.
    fn cdc_publication(self) -> Answer;

    /// Whether one `mode: cdc` export may list several `tables:`.
    fn cdc_multi_table(self) -> Answer;

    /// Whether an UPDATE that carries no previous partition value may pass as an ordinary update.
    fn partition_move_without_old_value(self) -> Answer;

    /// How this engine's change positions order.
    fn change_order(self) -> &'static change_order::Row;

    /// The statement that renames `file` to `latin` on the source, or the alias for a query export; `cdc_recovery` closes the text of an engine whose capture must be re-enabled.
    fn rename_column_remedy(
        self,
        table: Option<&str>,
        file: &str,
        latin: &str,
        cdc_recovery: &str,
    ) -> String;

    /// What to tell the operator when a connect to this engine fails.
    fn connect_hints(self) -> ConnectHints;

    /// The engine a URL's scheme names (case-insensitive), or `None` for a scheme rivet does not read.
    fn from_url_scheme(url: &str) -> Option<Self>
    where
        Self: Sized;
}

impl EngineCapabilities for SourceType {
    fn answer(self, capability: Capability) -> Answer {
        match capability {
            Capability::Mode(mode) => self.mode_answer(mode.as_str(), Some(mode)),
            Capability::RangeSplit => self.range_split(),
            Capability::PartitionBy => self.partition_by(),
            Capability::CdcLoad(target) => self.cdc_load(target),
            Capability::ContinuousCdc => self.continuous_cdc(),
            Capability::CdcResumeWithoutCheckpoint => self.cdc_resume_without_checkpoint(),
            Capability::BaselineWithoutCheckpoint => self.baseline_without_checkpoint(),
            Capability::CdcPublication => self.cdc_publication(),
            Capability::CdcMultiTable => self.cdc_multi_table(),
        }
    }

    fn refusal(self, capability: Capability) -> Option<Refusal> {
        self.answer(capability).refusal()
    }

    fn mode_label_refusal(self, label: &str) -> Option<Refusal> {
        match ExportMode::from_label(label) {
            Some(mode) => self.refusal(Capability::Mode(mode)),
            None => self.mode_answer(label, None).refusal(),
        }
    }

    fn mode_answer(self, got: &str, mode: Option<ExportMode>) -> Answer {
        let document_store_refuses = || {
            Answer::Refused(Refusal::new(
                codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                format!(
                    "source type '{self:?}' supports `mode: full` (batch) and `mode: cdc` (change \
                     streams) (got `mode: {got}`). MongoDB has no SQL, so chunked / incremental / \
                     keyset / time-window are not available; every document exports as `_id` + a \
                     `document` JSON column."
                ),
            ))
        };
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
                Answer::Supported
            }
            SourceType::Mongo => match mode {
                Some(ExportMode::Full | ExportMode::Cdc) => Answer::Supported,
                Some(ExportMode::Incremental | ExportMode::Chunked | ExportMode::TimeWindow)
                | None => document_store_refuses(),
            },
        }
    }

    fn range_split(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
                Answer::Supported
            }
            SourceType::Mongo => Answer::Refused(Refusal::new(
                codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                "this engine has no inline SQL range literal to split an export on",
            )),
        }
    }

    fn recount_gap(self) -> Option<&'static str> {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
                None
            }
            SourceType::Mongo => Some("a MongoDB source has no SQL to count with"),
        }
    }

    fn progress_identity(self) -> ProgressIdentity {
        match self {
            SourceType::Mysql => ProgressIdentity::Name,
            SourceType::Postgres | SourceType::Mssql | SourceType::Oracle => {
                ProgressIdentity::Schema
            }
            SourceType::Mongo => ProgressIdentity::Incarnation,
        }
    }

    fn partition_by(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
                Answer::Supported
            }
            SourceType::Mongo => Answer::Refused(Refusal::new(
                codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                format!(
                    "partition_by is not supported on a {self:?} source — it builds SQL \
                     min/max/NULL probes over the partition column. Drop `partition_by:`, \
                     take `{{partition}}` out of the destination, and export the collection whole."
                ),
            )),
        }
    }

    fn keyset_rules(self) -> KeysetRules {
        match self {
            SourceType::Postgres => KeysetRules {
                catalog_fact_refusals: None,
                exact_number_text_keys: false,
                whole_decimal_keys: false,
                binary_float_refusal: None,
                zoned_timestamp_refusal: None,
                unordered_keys: &[],
                json_keys: true,
                uuid_override_refusal: None,
                pages_unique_key_without_int_pk: false,
                late_key_remedy: SQL_LATE_KEY_REMEDY,
                types: KEYSET_KEY_TYPES,
                remedy: KEYSET_KEY_REMEDY,
            },
            SourceType::Mysql => KeysetRules {
                catalog_fact_refusals: None,
                exact_number_text_keys: false,
                whole_decimal_keys: false,
                binary_float_refusal: None,
                zoned_timestamp_refusal: None,
                unordered_keys: MYSQL_UNORDERED_KEYS,
                json_keys: false,
                uuid_override_refusal: Some(
                    "on MySQL the seek would bind the rendered hex text against the stored bytes \
                     (or a case-sensitive collation) and skip or repeat rows",
                ),
                pages_unique_key_without_int_pk: true,
                late_key_remedy: SQL_LATE_KEY_REMEDY,
                types: KEYSET_KEY_TYPES,
                remedy: KEYSET_KEY_REMEDY,
            },
            SourceType::Mssql => KeysetRules {
                catalog_fact_refusals: None,
                exact_number_text_keys: false,
                whole_decimal_keys: false,
                binary_float_refusal: None,
                zoned_timestamp_refusal: None,
                unordered_keys: MSSQL_UNORDERED_KEYS,
                json_keys: false,
                uuid_override_refusal: None,
                pages_unique_key_without_int_pk: false,
                late_key_remedy: SQL_LATE_KEY_REMEDY,
                types: KEYSET_KEY_TYPES,
                remedy: MSSQL_KEYSET_KEY_REMEDY,
            },
            SourceType::Oracle => KeysetRules {
                catalog_fact_refusals: Some(CatalogFactRefusals {
                    finer_timestamp: "is a TIMESTAMP with more than 6 fractional-second digits, which the cursor cannot advance past exactly whatever type `columns:` delivers it as",
                    inexact_number: "is a NUMBER with a scale or a FLOAT, which the cursor cannot advance past exactly whatever type `columns:` delivers it as",
                }),
                exact_number_text_keys: true,
                whole_decimal_keys: true,
                binary_float_refusal: Some(
                    "is a binary float, which is not a keyset key on Oracle",
                ),
                zoned_timestamp_refusal: Some(
                    "is a timestamp with a time zone, which is not a keyset key on Oracle",
                ),
                unordered_keys: &[],
                json_keys: false,
                uuid_override_refusal: None,
                pages_unique_key_without_int_pk: false,
                late_key_remedy: SQL_LATE_KEY_REMEDY,
                types: "on Oracle: integer NUMBER / VARCHAR2 / NVARCHAR2 / CHAR / NCHAR / DATE / \
                        TIMESTAMP(0..6) without time zone — not BINARY_FLOAT/BINARY_DOUBLE, a zoned \
                        TIMESTAMP or TIMESTAMP(7..9)",
                remedy: ORACLE_KEYSET_KEY_REMEDY,
            },
            SourceType::Mongo => KeysetRules {
                catalog_fact_refusals: None,
                exact_number_text_keys: false,
                whole_decimal_keys: false,
                binary_float_refusal: None,
                zoned_timestamp_refusal: None,
                unordered_keys: &[],
                json_keys: false,
                uuid_override_refusal: None,
                pages_unique_key_without_int_pk: false,
                late_key_remedy: MONGO_LATE_KEY_REMEDY,
                types: KEYSET_KEY_TYPES,
                remedy: KEYSET_KEY_REMEDY,
            },
        }
    }

    fn honoured_mongo_options(self, block: Option<&MongoConfig>) -> Option<&MongoConfig> {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
                None
            }
            SourceType::Mongo => block,
        }
    }

    fn cdc_load(self, target: LoadTargetKind) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Mongo => {
                Answer::Supported
            }
            SourceType::Oracle => match target {
                LoadTargetKind::Bigquery | LoadTargetKind::Clickhouse | LoadTargetKind::Iceberg => {
                    Answer::Supported
                }
                LoadTargetKind::Snowflake => Answer::Refused(Refusal::new(
                    codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
                    format!(
                        "loading an Oracle CDC stream into {} is not supported yet: the \
                             stream loads into ClickHouse, BigQuery and Iceberg only \
                             (ADR-0037); load its parts with your own tooling",
                        target.label()
                    ),
                )),
            },
        }
    }

    fn continuous_cdc(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Mongo => {
                Answer::Supported
            }
            SourceType::Oracle => Answer::Refused(Refusal::new(
                codes::CONFIG_CDC_CONTINUOUS_UNSUPPORTED,
                "Oracle CDC is always a bounded drain to the SCN current at open, so \
                 `until_current: false` (`rivet cdc --stream`) would still exit on catch-up — \
                 omit it (or set `until_current: true`) and run on a schedule",
            )),
        }
    }

    fn cdc_resume_without_checkpoint(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mssql => Answer::Supported,
            SourceType::Mysql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Refused(Refusal::new(
                    codes::CONFIG_MODE_SETTING_INVALID,
                    "this engine has no server-side resume anchor, so without the checkpoint file \
                     each run re-anchors at the current position and silently loses every change \
                     between runs.",
                ))
            }
        }
    }

    fn baseline_without_checkpoint(self) -> Answer {
        match self {
            SourceType::Postgres => Answer::Supported,
            SourceType::Mysql | SourceType::Mssql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Refused(Refusal::new(
                    codes::CONFIG_MODE_SETTING_INVALID,
                    "this engine has no server-side anchor, so the checkpoint file is the anchor: \
                     the baseline is only safe because the anchor precedes it, and without it \
                     each run re-anchors at the current log position and silently skips every \
                     change since the last one",
                ))
            }
        }
    }

    fn pins_log_for_reader(self) -> bool {
        match self {
            SourceType::Postgres => true,
            SourceType::Mysql | SourceType::Mssql | SourceType::Oracle | SourceType::Mongo => false,
        }
    }

    fn window_keeps_column_types(self) -> bool {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle => {
                true
            }
            SourceType::Mongo => false,
        }
    }

    fn changed_time_units(self) -> bool {
        match self {
            SourceType::Mssql => true,
            SourceType::Postgres | SourceType::Mysql | SourceType::Oracle | SourceType::Mongo => {
                false
            }
        }
    }

    fn once_loaded_as_text(self, native: &str) -> bool {
        match self {
            SourceType::Postgres => native == "_numeric",
            SourceType::Mysql | SourceType::Mssql | SourceType::Oracle | SourceType::Mongo => false,
        }
    }

    fn continuous_shape(self) -> String {
        match self {
            SourceType::Mysql | SourceType::Mongo => format!(
                "waits for changes and ends after {} seconds without a change of the captured \
                 tables; run it under a supervisor that restarts it, or use the scheduler \
                 model instead",
                crate::config::CDC_SILENT_STOP.as_secs()
            ),
            SourceType::Postgres | SourceType::Mssql | SourceType::Oracle => concat!(
                "removes the open-time ceiling but STILL EXITS ON CATCH-UP — on ",
                "this engine it is one unbounded pass, not a daemon; run it under ",
                "a supervisor that restarts it, or use the scheduler model instead",
            )
            .to_string(),
        }
    }

    fn cdc_publication(self) -> Answer {
        match self {
            SourceType::Postgres => Answer::Supported,
            SourceType::Mysql | SourceType::Mssql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Refused(Refusal::new(
                    codes::CONFIG_CDC_SHAPE_INVALID,
                    "`cdc.publication` names a PostgreSQL publication, and this source is not \
                     PostgreSQL — remove the key",
                ))
            }
        }
    }

    fn cdc_multi_table(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mysql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Supported
            }
            SourceType::Mssql => Answer::Refused(Refusal::new(
                codes::CONFIG_CDC_SHAPE_INVALID,
                "`tables:` is not yet supported for SQL Server — its capture instances are \
                 per-table; use one cdc export per table (capture_instance each)",
            )),
        }
    }

    fn partition_move_without_old_value(self) -> Answer {
        match self {
            SourceType::Postgres | SourceType::Mssql | SourceType::Oracle | SourceType::Mongo => {
                Answer::Supported
            }
            SourceType::Mysql => Answer::Refused(Refusal::new(
                codes::SOURCE_CDC_PREREQUISITE,
                "The server needs `binlog_row_image = FULL` \
                 (`SET PERSIST binlog_row_image = FULL;`).",
            )),
        }
    }

    fn change_order(self) -> &'static change_order::Row {
        match self {
            SourceType::Postgres => &change_order::POSTGRES,
            SourceType::Mysql => &change_order::MYSQL,
            SourceType::Mssql => &change_order::SQL_SERVER,
            SourceType::Oracle => &change_order::ORACLE,
            SourceType::Mongo => &change_order::MONGO,
        }
    }

    fn rename_column_remedy(
        self,
        table: Option<&str>,
        file: &str,
        latin: &str,
        cdc_recovery: &str,
    ) -> String {
        let quote = |id: &str| quote_for_source(self, id);
        let Some(table) = table else {
            return format!("alias it in the export's query: {} AS {latin}", quote(file));
        };
        let qualified = table.split('.').map(quote).collect::<Vec<_>>().join(".");
        match self {
            SourceType::Postgres | SourceType::Oracle => format!(
                "ALTER TABLE {qualified} RENAME COLUMN {} TO {};",
                quote(file),
                quote(latin)
            ),
            SourceType::Mysql => format!(
                "ALTER TABLE {qualified} RENAME COLUMN {f} TO {l}; (MySQL 8.0.3+; on 5.7: ALTER \
                 TABLE {qualified} CHANGE {f} {l} <its full column definition>;)",
                f = quote(file),
                l = quote(latin)
            ),
            SourceType::Mssql => format!(
                "EXEC sp_rename N'{}', N'{latin}', N'COLUMN'; (on a table enabled for \
                 change data capture: let `rivet run` drain the stream first — disabling the \
                 capture instance drops its change table — then rename and re-enable. {cdc_recovery})",
                format!("{qualified}.{}", quote(file)).replace('\'', "''")
            ),
            SourceType::Mongo => {
                format!(
                    "db.getCollection({}).updateMany({{}}, {{$rename: {{{}: \"{latin}\"}}}})",
                    serde_json::json!(table),
                    serde_json::json!(file)
                )
            }
        }
    }

    fn connect_hints(self) -> ConnectHints {
        match self {
            SourceType::Postgres => ConnectHints {
                tls: SQL_TLS_HINT,
                auth: "verify the user/password and that pg_hba.conf permits your client IP. The user also needs SELECT on the target tables and USAGE on the schema",
                database_word: "database",
                database: "PostgreSQL accepted the login and has no database of that name: check the last part of the connection URL",
            },
            SourceType::Mysql => ConnectHints {
                tls: SQL_TLS_HINT,
                auth: "verify the user/password and that the user has SELECT grants on the target tables. MySQL `GRANT SELECT ON db.* TO 'user'@'host'` plus `FLUSH PRIVILEGES`",
                database_word: "database",
                database: "the database does not exist or this user has no right to it (MySQL gives one error for both): check the last part of the connection URL and the user's grants",
            },
            SourceType::Mssql => ConnectHints {
                tls: "SQL Server forces TLS on the login handshake; set `tls.ca_file: /path/to/ca-bundle.pem` to trust a private CA, or `tls.accept_invalid_certs: true` for a self-signed dev cert",
                auth: "verify the SQL login/password and that the login maps to a database user with SELECT on the target tables (`GRANT SELECT ON dbo.tbl TO [user]`). Check you are pointed at the right database — contained-DB users and server logins are resolved differently",
                database_word: "database",
                database: "the database does not exist or this login has no user in it (SQL Server gives one error for both): check the last part of the connection URL and the login's mapping",
            },
            SourceType::Oracle => ConnectHints {
                tls: "Oracle over TLS uses `tcps`: check the listener's TCPS port and that its certificate chains to a public CA in the bundle compiled into the driver (not the system trust store; a private `tls.ca_file` is not supported yet)",
                auth: "verify the user/password (ORA-01017) and that the URL path is the SERVICE name (not a SID). The user needs CREATE SESSION and SELECT on the target tables; SELECT_CATALOG_ROLE (or SELECT on V$SYSSTAT and V$SYSTEM_EVENT) lets rivet read source-harm counters and governor pressure; row estimates come from ALL_TABLES and need no extra grant",
                database_word: "service",
                database: "the listener does not know the SERVICE of the URL (oracle://USER@HOST:PORT/SERVICE), and the login was never attempted: list the registered services with `lsnrctl services` on the server; the pluggable database of Oracle Free is FREEPDB1",
            },
            SourceType::Mongo => ConnectHints {
                tls: "if the MongoDB server has no TLS, set `tls.mode: disable` (trusted networks only); for a private CA set `tls.ca_file: /path/to/ca-bundle.pem`, or `tls.accept_invalid_certs: true` for a self-signed dev cert",
                auth: "verify the user/password and `authSource`. MongoDB scopes users to an auth database — add `?authSource=admin` (or the DB where the user was created) to the connection URL, and grant the user the `read` role on the target database",
                database_word: "database",
                database: "check the last part of the connection URL",
            },
        }
    }

    fn from_url_scheme(url: &str) -> Option<SourceType> {
        let (scheme, _) = url.split_once("://")?;
        let scheme = scheme.to_ascii_lowercase();
        SourceType::ALL.into_iter().find(|e| {
            let form = url_form(*e);
            form.scheme == scheme || form.aliases.contains(&scheme.as_str())
        })
    }
}

/// What a batch runner needs of the engine it runs on, and the phases a config mode takes it through.
pub trait RunnerCapabilities {
    /// The capability the runner's mode needs.
    fn needs(self) -> Capability;

    /// Whether the engine has this runner: the capability seam answers the runner's mode on it.
    fn runs_on(self, source: SourceType) -> bool;

    /// Whether a run of this runner in `mode` that writes a row reaches `phase`.
    fn reaches(self, phase: UnitPhase, mode: ExportMode) -> bool;
}

impl RunnerCapabilities for BatchRunner {
    fn needs(self) -> Capability {
        match self {
            BatchRunner::Single | BatchRunner::KeysetSequential | BatchRunner::KeysetParallel => {
                Capability::Mode(ExportMode::Full)
            }
            BatchRunner::ChunkedSequential
            | BatchRunner::ChunkedParallel
            | BatchRunner::ChunkedSequentialCheckpoint
            | BatchRunner::ChunkedParallelCheckpoint => Capability::Mode(ExportMode::Chunked),
        }
    }

    fn runs_on(self, source: SourceType) -> bool {
        source.refusal(self.needs()).is_none()
    }

    fn reaches(self, phase: UnitPhase, mode: ExportMode) -> bool {
        match phase {
            UnitPhase::SourceRead | UnitPhase::FileWrite | UnitPhase::ManifestUpdate => true,
            UnitPhase::CursorCommit => commits_cursor(self, mode),
        }
    }
}

/// Whether a successful run of `runner` in `mode` leaves a high-water the job commits as its cursor.
fn commits_cursor(runner: BatchRunner, mode: ExportMode) -> bool {
    match runner {
        BatchRunner::Single => match mode {
            ExportMode::Incremental => true,
            ExportMode::Full | ExportMode::Chunked | ExportMode::TimeWindow | ExportMode::Cdc => {
                false
            }
        },
        BatchRunner::KeysetSequential | BatchRunner::KeysetParallel => true,
        BatchRunner::ChunkedSequential
        | BatchRunner::ChunkedParallel
        | BatchRunner::ChunkedSequentialCheckpoint
        | BatchRunner::ChunkedParallelCheckpoint => false,
    }
}

#[cfg(test)]
mod tests {
    use crate::config::ExportMode;
    use crate::config::capability::{
        Answer, Capability, EngineCapabilities, KeysetRules, ProgressIdentity, RunnerCapabilities,
        TableNames, cdc_resources, table_names, url_form,
    };
    use crate::config::cdc::{CdcExportConfig, CdcResource};
    use crate::config::load_target::LoadTargetKind;
    use crate::engine::SourceType;
    use crate::error::codes;
    use crate::runner::BatchRunner;

    #[test]
    fn a_runner_runs_on_the_engines_that_have_its_loop() {
        for kind in [
            SourceType::Postgres,
            SourceType::Mysql,
            SourceType::Mssql,
            SourceType::Oracle,
        ] {
            for &runner in BatchRunner::ALL {
                assert!(runner.runs_on(kind), "{kind:?} {runner:?}");
            }
        }
        for &runner in BatchRunner::ALL {
            let on_mongo = matches!(
                runner,
                BatchRunner::Single | BatchRunner::KeysetSequential | BatchRunner::KeysetParallel
            );
            assert_eq!(runner.runs_on(SourceType::Mongo), on_mongo, "{runner:?}");
        }
    }

    /// The log redactor masks a password holding any URL delimiter under every scheme an engine's URL may carry.
    #[test]
    fn every_engine_scheme_hides_a_password_with_a_delimiter_in_it() {
        const SECRET: &str = "S3cr3tPw";
        for engine in SourceType::ALL {
            let form = url_form(engine);
            for scheme in std::iter::once(&form.scheme).chain(form.aliases) {
                for password in [
                    SECRET.to_string(),
                    format!("{SECRET}/x"),
                    format!("{SECRET}?x"),
                    format!("{SECRET}#x"),
                    format!("{SECRET}@x"),
                    format!("{SECRET}:x"),
                    format!("pre/{SECRET}"),
                    format!("a/b?c#{SECRET}"),
                    format!("Kp@{SECRET}/x"),
                    format!("Kp@{SECRET}?x"),
                    format!("Kp@{SECRET}#x"),
                    format!("a:b:{SECRET}"),
                ] {
                    for query in ["", "?opt=a@b"] {
                        let line = format!(
                            "connect to {scheme}://user:{password}@host:1/db{query} failed"
                        );
                        let out = crate::redact::redact_secrets(&line);
                        assert!(!out.contains(SECRET), "{line}\n{out}");
                        assert!(out.contains("REDACTED@"), "{line}\n{out}");
                    }
                }
            }
        }
    }

    /// Each capability's id is its `needs:` spelling in the docs matrices.
    #[test]
    fn each_capability_id_is_its_needs_spelling() {
        let ids: Vec<String> = Capability::every()
            .into_iter()
            .map(Capability::id)
            .collect();
        assert_eq!(
            ids,
            [
                "mode_full",
                "mode_incremental",
                "mode_chunked",
                "mode_time_window",
                "mode_cdc",
                "cdc_load_bigquery",
                "cdc_load_snowflake",
                "cdc_load_clickhouse",
                "cdc_load_iceberg",
                "range_split",
                "partition_by",
                "continuous_cdc",
                "cdc_resume_without_checkpoint",
                "baseline_without_checkpoint",
                "cdc_publication",
                "cdc_multi_table",
            ]
        );
    }

    /// A document store runs only `full` and `cdc`; every other engine runs every mode.
    #[test]
    fn a_document_store_supports_only_full_and_cdc() {
        for mode in ExportMode::ALL {
            let refused_by: Vec<SourceType> = SourceType::ALL
                .into_iter()
                .filter(|e| e.refusal(Capability::Mode(mode)).is_some())
                .collect();
            let want = match mode {
                ExportMode::Full | ExportMode::Cdc => vec![],
                ExportMode::Incremental | ExportMode::Chunked | ExportMode::TimeWindow => {
                    vec![SourceType::Mongo]
                }
            };
            assert_eq!(refused_by, want, "{mode:?}");
        }
    }

    /// The mode refusal names the engine, the modes it supports and the mode asked for.
    #[test]
    fn a_mode_refusal_names_what_the_engine_supports() {
        let chunked = SourceType::Mongo
            .refusal(Capability::Mode(ExportMode::Chunked))
            .expect("Mongo refuses chunked");
        assert_eq!(chunked.code, codes::CONFIG_SOURCE_MODE_UNSUPPORTED);
        assert_eq!(
            chunked.why,
            "source type 'Mongo' supports `mode: full` (batch) and `mode: cdc` (change streams) \
             (got `mode: chunked`). MongoDB has no SQL, so chunked / incremental / keyset / \
             time-window are not available; every document exports as `_id` + a `document` \
             JSON column."
        );
        assert_eq!(
            SourceType::Mongo.mode_label_refusal("chunked"),
            Some(chunked)
        );
        assert_eq!(SourceType::Mongo.mode_label_refusal("full"), None);
        assert!(
            SourceType::Mongo
                .mode_label_refusal("bogus")
                .is_some_and(|r| r.why.contains("(got `mode: bogus`)"))
        );
        assert_eq!(SourceType::Postgres.mode_label_refusal("bogus"), None);
    }

    /// Each standalone capability is refused by exactly the engines the product has always refused it on.
    #[test]
    fn each_standalone_capability_is_refused_by_exactly_its_engines() {
        use SourceType::{Mongo, Mssql, Mysql, Oracle};
        let refused_by = |c: Capability| {
            SourceType::ALL
                .into_iter()
                .filter(|e| e.refusal(c).is_some())
                .collect::<Vec<_>>()
        };
        assert_eq!(refused_by(Capability::RangeSplit), vec![Mongo]);
        assert_eq!(refused_by(Capability::PartitionBy), vec![Mongo]);
        for (target, engines) in [
            (LoadTargetKind::Bigquery, vec![]),
            (LoadTargetKind::Snowflake, vec![Oracle]),
            (LoadTargetKind::Clickhouse, vec![]),
            (LoadTargetKind::Iceberg, vec![]),
        ] {
            assert_eq!(refused_by(Capability::CdcLoad(target)), engines);
        }
        assert_eq!(refused_by(Capability::ContinuousCdc), vec![Oracle]);
        assert_eq!(
            refused_by(Capability::CdcResumeWithoutCheckpoint),
            vec![Mysql, Oracle, Mongo]
        );
        assert_eq!(
            refused_by(Capability::BaselineWithoutCheckpoint),
            vec![Mysql, Mssql, Oracle, Mongo]
        );
        assert_eq!(
            refused_by(Capability::CdcPublication),
            vec![Mysql, Mssql, Oracle, Mongo]
        );
        assert_eq!(refused_by(Capability::CdcMultiTable), vec![Mssql]);
        assert_eq!(
            SourceType::ALL
                .into_iter()
                .filter(|e| e.partition_move_without_old_value() != Answer::Supported)
                .collect::<Vec<_>>(),
            vec![Mysql]
        );
    }

    /// One server pins its log for a reader and one engine changed the unit of its times; every other engine answers no.
    #[test]
    fn one_engine_pins_its_log_and_one_changed_its_time_units() {
        let those = |ask: fn(SourceType) -> bool| -> Vec<SourceType> {
            SourceType::ALL.into_iter().filter(|e| ask(*e)).collect()
        };
        assert_eq!(
            those(SourceType::pins_log_for_reader),
            [SourceType::Postgres]
        );
        assert_eq!(those(SourceType::changed_time_units), [SourceType::Mssql]);
        assert_eq!(
            those(|s| s.once_loaded_as_text("_numeric")),
            [SourceType::Postgres]
        );
        assert!(!SourceType::Postgres.once_loaded_as_text("numeric"));
    }

    /// Only a document store reads a table name whole, ties progress to a collection's incarnation and has no SQL to recount with; where the login picks the schema, progress is tied to it.
    #[test]
    fn a_document_store_alone_reads_names_whole_binds_an_incarnation_and_is_not_recounted() {
        use ProgressIdentity::{Incarnation, Name, Schema};
        use TableNames::{Literal, Qualified};
        assert_eq!(
            SourceType::ALL.map(table_names),
            [Qualified, Qualified, Qualified, Qualified, Literal]
        );
        assert_eq!(
            SourceType::ALL.map(SourceType::progress_identity),
            [Schema, Name, Schema, Schema, Incarnation]
        );
        assert_eq!(
            SourceType::ALL.map(SourceType::recount_gap),
            [
                None,
                None,
                None,
                None,
                Some("a MongoDB source has no SQL to count with")
            ]
        );
    }

    /// Each engine names the CDC resources two exports cannot share, an omitted key as its default.
    #[test]
    fn each_engine_names_the_cdc_resources_an_export_holds_alone() {
        use CdcResource::{Publication, ServerId, Slot};
        let written = CdcExportConfig {
            slot: Some("s".into()),
            publication: Some("p".into()),
            server_id: Some(7),
            ..CdcExportConfig::default()
        };
        let slot_only = CdcExportConfig {
            slot: Some("s".into()),
            ..CdcExportConfig::default()
        };
        for (cdc, want) in [
            (
                None,
                vec![
                    Slot("rivet_slot".into()),
                    Publication("rivet_slot".into()),
                    ServerId(4271),
                ],
            ),
            (
                Some(&slot_only),
                vec![Slot("s".into()), Publication("s".into()), ServerId(4271)],
            ),
            (
                Some(&written),
                vec![Slot("s".into()), Publication("p".into()), ServerId(7)],
            ),
        ] {
            let held: Vec<CdcResource> = SourceType::ALL
                .into_iter()
                .flat_map(|e| cdc_resources(e, cdc))
                .collect();
            assert_eq!(held, want, "{cdc:?}");
        }
    }

    /// Every engine orders its own change log, under the name the CDC load's progress line prints.
    #[test]
    fn every_engine_orders_its_own_change_log() {
        let names: Vec<_> = SourceType::ALL
            .into_iter()
            .map(|e| (e, e.change_order().name))
            .collect();
        let want = [
            (SourceType::Postgres, "Postgres"),
            (SourceType::Mysql, "MySql"),
            (SourceType::Mssql, "SqlServer"),
            (SourceType::Mongo, "Mongo"),
            (SourceType::Oracle, "Oracle"),
        ];
        assert_eq!(names.len(), want.len());
        for pair in want {
            assert!(names.contains(&pair), "{pair:?} not in {names:?}");
        }
    }

    /// Each engine's rename reads in its own SQL, a dotted table is quoted per part and a quote inside a name is escaped.
    #[test]
    fn a_rename_remedy_is_the_statement_each_engine_runs() {
        let act = |e: SourceType, table| e.rename_column_remedy(table, "\u{441}]\"`'d", "cd", "GO");
        for (engine, want, alias) in [
            (
                SourceType::Postgres,
                "ALTER TABLE \"s\".\"o'\"\"r]` d\" RENAME COLUMN \"\u{441}]\"\"`'d\" TO \"cd\";",
                "\"\u{441}]\"\"`'d\"",
            ),
            (
                SourceType::Oracle,
                "ALTER TABLE \"s\".\"o'\"\"r]` d\" RENAME COLUMN \"\u{441}]\"\"`'d\" TO \"cd\";",
                "\"\u{441}]\"\"`'d\"",
            ),
            (
                SourceType::Mysql,
                "ALTER TABLE `s`.`o'\"r]`` d` RENAME COLUMN `\u{441}]\"``'d` TO `cd`; (MySQL \
                 8.0.3+; on 5.7: ALTER TABLE `s`.`o'\"r]`` d` CHANGE `\u{441}]\"``'d` `cd` <its \
                 full column definition>;)",
                "`\u{441}]\"``'d`",
            ),
            (
                SourceType::Mssql,
                "EXEC sp_rename N'[s].[o''\"r]]` d].[\u{441}]]\"`''d]', N'cd', N'COLUMN'; (on a \
                 table enabled for change data capture: let `rivet run` drain the stream first — \
                 disabling the capture instance drops its change table — then rename and \
                 re-enable. GO)",
                "[\u{441}]]\"`'d]",
            ),
            (
                SourceType::Mongo,
                "db.getCollection(\"s.o'\\\"r]` d\").updateMany({}, {$rename: \
                 {\"\u{441}]\\\"`'d\": \"cd\"}})",
                "\"\u{441}]\"\"`'d\"",
            ),
        ] {
            assert_eq!(act(engine, Some("s.o'\"r]` d")), want, "{engine:?}");
            assert_eq!(
                act(engine, None),
                format!("alias it in the export's query: {alias} AS cd"),
                "{engine:?}"
            );
        }
    }

    /// Each keyset fact and engine-only wording belongs to exactly the engines the product has always given it to.
    #[test]
    fn each_keyset_fact_holds_on_exactly_its_engines() {
        use SourceType::{Mssql, Mysql, Oracle, Postgres};
        let holding = |fact: fn(KeysetRules) -> bool| {
            SourceType::ALL
                .into_iter()
                .filter(|e| fact(e.keyset_rules()))
                .collect::<Vec<_>>()
        };
        assert_eq!(holding(|r| r.catalog_fact_refusals.is_some()), vec![Oracle]);
        assert_eq!(holding(|r| r.exact_number_text_keys), vec![Oracle]);
        assert_eq!(holding(|r| r.whole_decimal_keys), vec![Oracle]);
        assert_eq!(holding(|r| r.binary_float_refusal.is_some()), vec![Oracle]);
        assert_eq!(
            holding(|r| r.zoned_timestamp_refusal.is_some()),
            vec![Oracle]
        );
        assert_eq!(
            holding(|r| !r.unordered_keys.is_empty()),
            vec![Mysql, Mssql]
        );
        assert_eq!(holding(|r| r.json_keys), vec![Postgres]);
        assert_eq!(holding(|r| r.uuid_override_refusal.is_some()), vec![Mysql]);
        assert_eq!(holding(|r| r.pages_unique_key_without_int_pk), vec![Mysql]);
        assert_eq!(holding(|r| r.types.starts_with("on Oracle:")), vec![Oracle]);
        assert_eq!(holding(|r| r.remedy.contains("timestamp_ns")), vec![Mssql]);
        assert_eq!(holding(|r| r.remedy.contains("stay refused")), vec![Oracle]);
    }

    /// The registry lists every mode, every load target and every standalone capability once.
    #[test]
    fn every_capability_is_listed_once() {
        let all = Capability::every();
        assert_eq!(
            all.len(),
            ExportMode::ALL.len() + LoadTargetKind::ALL.len() + Capability::STANDALONE.len()
        );
        for (i, a) in all.iter().enumerate() {
            assert!(!all[i + 1..].contains(a), "{a:?} listed twice");
        }
    }

    /// Each engine's connect hints name what that engine alone needs; PostgreSQL and MySQL share the TLS one.
    #[test]
    fn each_engine_answers_a_failed_connect_with_its_own_hints() {
        let [pg, mysql, mssql, oracle, mongo] = SourceType::ALL.map(SourceType::connect_hints);
        for (hint, says) in [
            (
                pg.tls,
                "or `tls.mode: require` to encrypt without verifying",
            ),
            (mssql.tls, "SQL Server forces TLS on the login handshake"),
            (
                oracle.tls,
                "public CA in the bundle compiled into the driver (not the system trust store",
            ),
            (mongo.tls, "if the MongoDB server has no TLS"),
            (pg.auth, "pg_hba.conf"),
            (mysql.auth, "FLUSH PRIVILEGES"),
            (mssql.auth, "GRANT SELECT ON dbo.tbl"),
            (oracle.auth, "SELECT_CATALOG_ROLE"),
            (mongo.auth, "?authSource=admin"),
        ] {
            assert!(hint.contains(says), "{says}: {hint}");
        }
        assert_eq!(pg.tls, mysql.tls);
    }

    #[test]
    fn every_scheme_an_engine_spells_reads_back_as_that_engine() {
        for engine in SourceType::ALL {
            let form = url_form(engine);
            for scheme in std::iter::once(form.scheme).chain(form.aliases.iter().copied()) {
                for spelled in [scheme.to_string(), scheme.to_ascii_uppercase()] {
                    let url = format!("{spelled}://h/db");
                    assert_eq!(SourceType::from_url_scheme(&url), Some(engine), "{url}");
                    let read = crate::secret::Secret::new(url).with_lower_scheme();
                    assert_eq!(read.expose(), format!("{scheme}://h/db"));
                }
            }
        }
    }
}

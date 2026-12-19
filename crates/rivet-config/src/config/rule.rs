//! The refusal rules of config load: each is one variant its refusal carries, with the configs it refuses and lets load.

use crate::error::{Code, CodedError, coded, codes};
use std::cell::Cell;

crate::engine::enum_with_all! {
/// One refusal rule of config load; the refusal it raises carries the variant (docs/config-validation-matrix.yaml).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigRule {
    /// `chunk_column` outside `mode: chunked`.
    ChunkColumnOutsideChunked,
    /// A non-default `chunk_size` outside `mode: chunked`.
    NondefaultChunkSizeOutsideChunked,
    /// `chunk_size` and `chunk_size_memory_mb` together.
    ChunkSizeVsMemoryMbConflict,
    /// `partition_by` on a `time_window` or `cdc` export.
    PartitionByIncompatibleMode,
    /// `partition_by` with no `{partition}` token in the destination.
    PartitionByMissingToken,
    /// A `partition_by` column that is not a safe path segment.
    PartitionByUnsafeColumn,
    /// A CDC `tables:` entry that is not a safe path segment.
    CdcTablesUnsafeEntry,
    /// `partition_by` with a `load:` block.
    PartitionByTopLevelLoad,
    /// A `max_file_size` that is not a positive byte count.
    MaxFileSizeInvalid,
    /// A `load:` field of another warehouse than its `target`.
    CrossWarehouseLoadField,
    /// `mode: chunked` with no chunking strategy and no `table:`.
    ChunkedNeedsAStrategy,
    /// `keyset_incremental` outside `mode: chunked`.
    KeysetIncrementalOutsideChunked,
    /// `keyset_incremental` without `chunk_by_key`.
    KeysetIncrementalNeedsKey,
    /// `settle` outside `mode: incremental`.
    SettleOutsideIncremental,
    /// A `settle.after` that is not a positive duration with a unit.
    SettleAfterMalformed,
    /// `source.mongo.resume` without `source.mongo.page_size`.
    MongoResumeWithoutPageSize,
    /// A gzip `compression_level` above 9.
    GzipLevelAbove9,
    /// A `cdc:` block that is not the CDC block's shape, such as a mistyped key.
    CdcBlockMalformed,
    /// A MongoDB `cdc.backfill` recipe that reads another collection name.
    CdcBackfillMongoRecipeLiteralName,
    /// Two captured tables of one leaf name with a recipe that types columns.
    CdcBackfillSameLeafTypedRecipes,
    /// `load.tables:` naming a table the export does not capture.
    LoadTablesNamesCapturedTables,
    /// `layout: base_buffer` on a warehouse that does not compact.
    LayoutBaseBufferNeedsACompactingWarehouse,
    /// A Snowflake CDC stream whose default base has no baseline.
    SnowflakeCdcBaseNeedsABaseline,
    /// A Snowflake `load.connection` naming a `snow` CLI login.
    SnowflakeConnectionNamesACliLogin,
    /// A `chunk_size` past `i64::MAX`.
    ChunkSizePastI64,
    /// A CDC rollover of zero, in the config or on the flag.
    CdcRolloverZero,
    /// A Mongo `page_size` of zero.
    MongoPageSizeZero,
    /// A `quality.null_ratio_max` outside 0 to 1.
    QualityNullRatioOutsideUnitInterval,
}
}

/// The configs a rule refuses and the configs it lets load.
#[derive(Debug, Clone, Copy)]
pub struct RuleForms {
    pub wrong: &'static [&'static str],
    pub legit: &'static [&'static str],
}

/// What raises a refusal: a rule, or a code no rule names.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RaisedBy {
    Rule(ConfigRule),
    Code(Code),
}

impl RaisedBy {
    /// The refusal of `message`, carrying the rule when there is one.
    pub(crate) fn refuse(self, message: impl Into<String>) -> anyhow::Error {
        match self {
            RaisedBy::Rule(rule) => rule.refuse(message),
            RaisedBy::Code(code) => coded(code, message),
        }
    }
}

macro_rules! pg {
    () => {
        "source: { type: postgres, url: 'postgresql://localhost/test' }\nexports:\n"
    };
}
macro_rules! mysql {
    () => {
        "source: { type: mysql, url: 'mysql://localhost/test' }\nexports:\n"
    };
}
macro_rules! mongo {
    ($mongo:literal) => {
        concat!(
            "source: { type: mongo, url: 'mongodb://localhost/test', mongo: ",
            $mongo,
            " }\nexports:\n"
        )
    };
}
macro_rules! local_dest {
    () => {
        "destination: { type: local, path: ./out }"
    };
}
macro_rules! local {
    () => {
        concat!("format: parquet, ", local_dest!())
    };
}
macro_rules! gcs {
    () => {
        "format: parquet, destination: { type: gcs, bucket: b, prefix: t/ }"
    };
}
macro_rules! bigquery {
    () => {
        "target: bigquery, project: p, dataset: d"
    };
}
macro_rules! snowflake {
    () => {
        "target: snowflake, account: a, user: u, private_key_path: /k.p8, warehouse: w, database: d, schema: s, storage_integration: i"
    };
}
macro_rules! clickhouse {
    () => {
        "target: clickhouse, url: 'http://localhost:8123', database: d, user: u, password_env: CH_PW"
    };
}
macro_rules! settle {
    ($mode:literal, $settle:literal) => {
        concat!(
            mysql!(),
            "  - { name: t, query: 'SELECT * FROM events', ",
            $mode,
            ", settle: ",
            $settle,
            ", ",
            local!(),
            " }\n"
        )
    };
}
macro_rules! mongo_recipe {
    ($recipe:literal, $stream:literal) => {
        concat!(
            "source: { type: mongo, url: 'mongodb://localhost/app' }\nexports:\n",
            "  - { name: base, table: ",
            $recipe,
            ", mode: full, ",
            gcs!(),
            " }\n",
            "  - { name: stream, table: ",
            $stream,
            ", mode: cdc, cdc: { backfill: auto, checkpoint: ./c.ckpt }, ",
            gcs!(),
            " }\n"
        )
    };
}
macro_rules! same_leaf {
    ($columns:literal) => {
        concat!(
            pg!(),
            "  - { name: sales, table: sales.orders, mode: full, ", $columns, gcs!(), " }\n",
            "  - { name: archive, table: archive.orders, mode: full, ", gcs!(), " }\n",
            "  - { name: stream, tables: [sales.orders, archive.orders], mode: cdc, cdc: { backfill: auto }, ", gcs!(), " }\n"
        )
    };
}
macro_rules! multiplex {
    ($load:literal) => {
        concat!(
            mysql!(),
            "  - { name: cdc, tables: [orders, customers], mode: cdc, cdc: { checkpoint: ./c.ckpt }, ", gcs!(), ", load: ", $load, " }\n",
            "load: { ", bigquery!(), " }\n"
        )
    };
}
macro_rules! layout {
    ($target:ident, $section:literal, $export:literal) => {
        concat!(
            mysql!(),
            "  - { name: t, table: t, mode: incremental, cursor_column: updated_at, ",
            gcs!(),
            $export,
            " }\n",
            "load: { ",
            $target!(),
            $section,
            " }\n"
        )
    };
}
macro_rules! baseline {
    ($target:ident, $cdc:literal, $section:literal) => {
        concat!(
            pg!(),
            "  - { name: a_base, table: a, mode: full, ",
            gcs!(),
            " }\n",
            "  - { name: b_base, table: b, mode: full, ",
            gcs!(),
            " }\n",
            "  - { name: stream, tables: [a, b], mode: cdc, cdc: ",
            $cdc,
            ", ",
            gcs!(),
            " }\n",
            "load: { ",
            $target!(),
            $section,
            " }\n"
        )
    };
}
macro_rules! null_ratio {
    ($ratio:literal) => {
        concat!(
            pg!(),
            "  - { name: t, table: events, quality: { null_ratio_max: { id: ",
            $ratio,
            " } }, ",
            local!(),
            " }\n"
        )
    };
}

const CHUNK_KNOBS_LOAD: &[&str] = &[
    concat!(
        pg!(),
        "  - { name: t, mode: chunked, table: events, chunk_column: id, chunk_size: 5000, chunk_checkpoint: true, ",
        local!(),
        " }\n"
    ),
    concat!(
        pg!(),
        "  - { name: t, mode: full, table: events, ",
        local!(),
        " }\n"
    ),
];
const PARTITIONED_LOADS: &[&str] = &[concat!(
    pg!(),
    "  - { name: t, mode: full, table: events, partition_by: created_at, ",
    "format: parquet, destination: { type: local, path: ./out, prefix: 'events/{partition}/' } }\n"
)];
const KEYSET_LOADS: &[&str] = &[concat!(
    pg!(),
    "  - { name: t, mode: chunked, table: events, chunk_by_key: id, keyset_incremental: true, ",
    local!(),
    " }\n"
)];
const SETTLE_LOADS: &[&str] = &[
    settle!("mode: incremental, cursor_column: id", "{ after: 1h }"),
    settle!(
        "mode: incremental, cursor_column: id",
        "{ after: 90s, column: server_time }"
    ),
    settle!("mode: incremental, cursor_column: id", "{ after: 2d }"),
];

thread_local! {
    static NOTED: Cell<Option<ConfigRule>> = const { Cell::new(None) };
}

/// Return the refusal of `rule` with the message `format!` builds.
macro_rules! rule_bail {
    ($rule:expr, $($arg:tt)*) => {
        return ::core::result::Result::Err($rule.refuse(format!($($arg)*)))
    };
}
pub(crate) use rule_bail;

impl ConfigRule {
    /// The row id the matrix names this rule by.
    pub const fn id(self) -> &'static str {
        match self {
            Self::ChunkColumnOutsideChunked => "chunk_column_outside_chunked",
            Self::NondefaultChunkSizeOutsideChunked => "nondefault_chunk_size_outside_chunked",
            Self::ChunkSizeVsMemoryMbConflict => "chunk_size_vs_memory_mb_conflict",
            Self::PartitionByIncompatibleMode => "partition_by_incompatible_mode",
            Self::PartitionByMissingToken => "partition_by_missing_token",
            Self::PartitionByUnsafeColumn => "partition_by_unsafe_column",
            Self::CdcTablesUnsafeEntry => "cdc_tables_unsafe_entry",
            Self::PartitionByTopLevelLoad => "partition_by_top_level_load",
            Self::MaxFileSizeInvalid => "max_file_size_invalid",
            Self::CrossWarehouseLoadField => "cross_warehouse_load_field",
            Self::ChunkedNeedsAStrategy => "chunked_needs_a_strategy",
            Self::KeysetIncrementalOutsideChunked => "keyset_incremental_outside_chunked",
            Self::KeysetIncrementalNeedsKey => "keyset_incremental_needs_key",
            Self::SettleOutsideIncremental => "settle_outside_incremental",
            Self::SettleAfterMalformed => "settle_after_malformed",
            Self::MongoResumeWithoutPageSize => "mongo_resume_without_page_size",
            Self::GzipLevelAbove9 => "gzip_level_above_9",
            Self::CdcBlockMalformed => "cdc_block_malformed",
            Self::CdcBackfillMongoRecipeLiteralName => "cdc_backfill_mongo_recipe_literal_name",
            Self::CdcBackfillSameLeafTypedRecipes => "cdc_backfill_same_leaf_typed_recipes",
            Self::LoadTablesNamesCapturedTables => "load_tables_names_captured_tables",
            Self::LayoutBaseBufferNeedsACompactingWarehouse => {
                "layout_base_buffer_needs_a_compacting_warehouse"
            }
            Self::SnowflakeCdcBaseNeedsABaseline => "snowflake_cdc_base_needs_a_baseline",
            Self::SnowflakeConnectionNamesACliLogin => "snowflake_connection_names_a_cli_login",
            Self::ChunkSizePastI64 => "chunk_size_past_i64",
            Self::CdcRolloverZero => "cdc_rollover_zero",
            Self::MongoPageSizeZero => "mongo_page_size_zero",
            Self::QualityNullRatioOutsideUnitInterval => "quality_null_ratio_outside_unit_interval",
        }
    }

    /// The code the refusal of this rule carries.
    pub const fn code(self) -> Code {
        match self {
            Self::ChunkColumnOutsideChunked
            | Self::NondefaultChunkSizeOutsideChunked
            | Self::PartitionByIncompatibleMode
            | Self::PartitionByMissingToken
            | Self::PartitionByTopLevelLoad
            | Self::ChunkedNeedsAStrategy
            | Self::KeysetIncrementalOutsideChunked
            | Self::KeysetIncrementalNeedsKey
            | Self::SettleOutsideIncremental => codes::CONFIG_MODE_SETTING_INVALID,
            Self::ChunkSizeVsMemoryMbConflict
            | Self::MaxFileSizeInvalid
            | Self::SettleAfterMalformed
            | Self::GzipLevelAbove9
            | Self::ChunkSizePastI64
            | Self::MongoPageSizeZero
            | Self::QualityNullRatioOutsideUnitInterval => codes::CONFIG_VALUE_OUT_OF_RANGE,
            Self::PartitionByUnsafeColumn | Self::CdcTablesUnsafeEntry => codes::CONFIG_PATH_UNSAFE,
            Self::CrossWarehouseLoadField | Self::CdcBlockMalformed => codes::CONFIG_YAML_INVALID,
            Self::MongoResumeWithoutPageSize => codes::CONFIG_SOURCE_MODE_UNSUPPORTED,
            Self::CdcBackfillMongoRecipeLiteralName | Self::CdcBackfillSameLeafTypedRecipes => {
                codes::CONFIG_CDC_SHAPE_INVALID
            }
            Self::LoadTablesNamesCapturedTables
            | Self::LayoutBaseBufferNeedsACompactingWarehouse
            | Self::SnowflakeCdcBaseNeedsABaseline
            | Self::SnowflakeConnectionNamesACliLogin => codes::CONFIG_LOAD_BLOCK_INVALID,
            Self::CdcRolloverZero => codes::CONFIG_CDC_ROLLOVER_INVALID,
        }
    }

    /// The refusal of this rule: `message` under its code, carrying the variant.
    pub fn refuse(self, message: impl Into<String>) -> anyhow::Error {
        anyhow::Error::new(CodedError::new(self.code(), message).ruled(self))
    }

    /// Record this rule as the one a deserializer refuses by, for the parse [`ConfigRule::noted`] runs.
    pub(crate) fn note(self) {
        NOTED.set(Some(self));
    }

    /// `parse`'s result and the rule a deserializer noted while it ran.
    pub(crate) fn noted<T>(parse: impl FnOnce() -> T) -> (T, Option<Self>) {
        NOTED.set(None);
        let out = parse();
        (out, NOTED.take())
    }

    /// The configs this rule refuses and the configs it lets load.
    pub const fn forms(self) -> RuleForms {
        match self {
            Self::ChunkColumnOutsideChunked => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, table: events, chunk_column: id, ",
                    local!(),
                    " }\n"
                )],
                legit: CHUNK_KNOBS_LOAD,
            },
            Self::NondefaultChunkSizeOutsideChunked => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, mode: full, table: events, chunk_size: 5000, ",
                    local!(),
                    " }\n"
                )],
                legit: CHUNK_KNOBS_LOAD,
            },
            Self::ChunkSizeVsMemoryMbConflict => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, mode: chunked, table: events, chunk_column: id, chunk_size: 5000, chunk_size_memory_mb: 256, ",
                    local!(),
                    " }\n"
                )],
                legit: &[
                    concat!(
                        pg!(),
                        "  - { name: t, mode: chunked, table: events, chunk_column: id, chunk_size: 5000, ",
                        local!(),
                        " }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, mode: chunked, table: events, chunk_column: id, chunk_size_memory_mb: 256, ",
                        local!(),
                        " }\n"
                    ),
                ],
            },
            Self::PartitionByIncompatibleMode => RuleForms {
                wrong: &[
                    concat!(
                        pg!(),
                        "  - { name: t, mode: cdc, table: events, partition_by: created_at, cdc: { slot: s }, ",
                        "format: parquet, destination: { type: local, path: ./out, prefix: 'p/{partition}/' } }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, mode: time_window, time_column: created_at, days_window: 3, table: events, ",
                        "partition_by: created_at, format: parquet, destination: { type: local, path: ./out, prefix: 'p/{partition}/' } }\n"
                    ),
                ],
                legit: PARTITIONED_LOADS,
            },
            Self::PartitionByMissingToken => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, mode: full, table: events, partition_by: created_at, ",
                    local!(),
                    " }\n"
                )],
                legit: PARTITIONED_LOADS,
            },
            Self::PartitionByUnsafeColumn => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, mode: full, table: events, partition_by: '../x', ",
                    "format: parquet, destination: { type: local, path: ./out, prefix: 'p/{partition}/' } }\n"
                )],
                legit: PARTITIONED_LOADS,
            },
            Self::CdcTablesUnsafeEntry => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: leak, mode: cdc, tables: ['../../evil'], cdc: { slot: s }, ",
                    local!(),
                    " }\n"
                )],
                legit: &[concat!(
                    pg!(),
                    "  - { name: t, mode: cdc, tables: [orders, public.customers], cdc: { slot: s }, ",
                    local!(),
                    " }\n"
                )],
            },
            Self::PartitionByTopLevelLoad => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t1, query: 'SELECT 1 as id', format: parquet, partition_by: id, ",
                    "destination: { type: local, path: './out/{partition}/' } }\n",
                    "load: { target: bigquery, project: p, dataset: d }\n"
                )],
                legit: &[concat!(
                    pg!(),
                    "  - { name: t1, query: 'SELECT 1 as id', format: parquet, partition_by: id, ",
                    "destination: { type: local, path: './out/{partition}/' } }\n"
                )],
            },
            Self::MaxFileSizeInvalid => RuleForms {
                wrong: &[
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, max_file_size: '0', ",
                        local!(),
                        " }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, max_file_size: 0B, ",
                        local!(),
                        " }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, max_file_size: '-5MB', ",
                        local!(),
                        " }\n"
                    ),
                ],
                legit: &[
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, max_file_size: 1B, ",
                        local!(),
                        " }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, max_file_size: 64MB, ",
                        local!(),
                        " }\n"
                    ),
                ],
            },
            Self::CrossWarehouseLoadField => RuleForms {
                wrong: &[
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, ",
                        gcs!(),
                        " }\n",
                        "load: { ",
                        snowflake!(),
                        ", project: p }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, ",
                        gcs!(),
                        " }\n",
                        "load: { ",
                        bigquery!(),
                        ", allow_plaintext: true }\n"
                    ),
                ],
                legit: &[
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, ",
                        gcs!(),
                        " }\n",
                        "load: { ",
                        snowflake!(),
                        " }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, table: events, ",
                        gcs!(),
                        " }\n",
                        "load: { ",
                        bigquery!(),
                        " }\n"
                    ),
                ],
            },
            Self::ChunkedNeedsAStrategy => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: c, query: 'SELECT id FROM t', mode: chunked, format: csv, ",
                    local_dest!(),
                    " }\n"
                )],
                legit: &[
                    concat!(
                        pg!(),
                        "  - { name: c, query: 'SELECT id FROM t', mode: chunked, chunk_by_key: id, format: csv, ",
                        local_dest!(),
                        " }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: c, query: 'SELECT id FROM t', mode: chunked, chunk_column: id, format: csv, ",
                        local_dest!(),
                        " }\n"
                    ),
                ],
            },
            Self::KeysetIncrementalOutsideChunked => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, mode: full, table: events, keyset_incremental: true, ",
                    local!(),
                    " }\n"
                )],
                legit: KEYSET_LOADS,
            },
            Self::KeysetIncrementalNeedsKey => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, mode: chunked, table: events, chunk_column: id, keyset_incremental: true, ",
                    local!(),
                    " }\n"
                )],
                legit: KEYSET_LOADS,
            },
            Self::SettleOutsideIncremental => RuleForms {
                wrong: &[settle!("mode: full", "{ after: 1h }")],
                legit: SETTLE_LOADS,
            },
            Self::SettleAfterMalformed => RuleForms {
                wrong: &[
                    settle!("mode: incremental, cursor_column: id", "{ after: '3600' }"),
                    settle!("mode: incremental, cursor_column: id", "{ after: 0h }"),
                    settle!("mode: incremental, cursor_column: id", "{ after: 1x }"),
                    settle!("mode: incremental, cursor_column: id", "{ after: h }"),
                    settle!("mode: incremental, cursor_column: id", "{ after: '-1h' }"),
                    settle!("mode: incremental, cursor_column: id", "{ after: 1.5h }"),
                    settle!(
                        "mode: incremental, cursor_column: id",
                        "{ after: 99999999d }"
                    ),
                ],
                legit: SETTLE_LOADS,
            },
            Self::MongoResumeWithoutPageSize => RuleForms {
                wrong: &[concat!(
                    mongo!("{ resume: true }"),
                    "  - { name: t, mode: full, table: events, ",
                    local!(),
                    " }\n"
                )],
                legit: &[concat!(
                    mongo!("{ resume: true, page_size: 5000 }"),
                    "  - { name: t, mode: full, table: events, ",
                    local!(),
                    " }\n"
                )],
            },
            Self::GzipLevelAbove9 => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, table: events, compression: gzip, compression_level: 10, ",
                    local!(),
                    " }\n"
                )],
                legit: &[concat!(
                    pg!(),
                    "  - { name: t, table: events, compression: gzip, compression_level: 9, ",
                    local!(),
                    " }\n"
                )],
            },
            Self::CdcBlockMalformed => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, mode: cdc, table: events, cdc: { checkpont: /tmp/x, slot: s }, ",
                    local!(),
                    " }\n"
                )],
                legit: &[concat!(
                    pg!(),
                    "  - { name: t, mode: cdc, table: events, cdc: { checkpoint: /tmp/x, slot: s }, ",
                    local!(),
                    " }\n"
                )],
            },
            Self::CdcBackfillMongoRecipeLiteralName => RuleForms {
                wrong: &[mongo_recipe!("events", "public.events")],
                legit: &[mongo_recipe!("events", "events")],
            },
            Self::CdcBackfillSameLeafTypedRecipes => RuleForms {
                wrong: &[same_leaf!("columns: { amount: 'decimal(18,2)' }, ")],
                legit: &[same_leaf!("")],
            },
            Self::LoadTablesNamesCapturedTables => RuleForms {
                wrong: &[
                    multiplex!("{ tables: { payments: { partition: none } } }"),
                    multiplex!("{ tables: { customers: { tables: { orders: { pk: [id] } } } } }"),
                    concat!(
                        mysql!(),
                        "  - { name: t, table: t, mode: full, ",
                        gcs!(),
                        ", load: { tables: { t: { pk: [id] } } } }\n",
                        "load: { ",
                        bigquery!(),
                        " }\n"
                    ),
                ],
                legit: &[multiplex!("{ tables: { customers: { partition: none } } }")],
            },
            Self::LayoutBaseBufferNeedsACompactingWarehouse => RuleForms {
                wrong: &[
                    layout!(clickhouse, ", layout: base_buffer", ""),
                    layout!(clickhouse, "", ", load: { layout: base_buffer }"),
                ],
                legit: &[
                    layout!(bigquery, ", layout: base_buffer", ""),
                    layout!(snowflake, ", layout: base_buffer", ""),
                    layout!(snowflake, "", ", load: { layout: base_buffer }"),
                    layout!(clickhouse, "", ""),
                ],
            },
            Self::SnowflakeCdcBaseNeedsABaseline => RuleForms {
                wrong: &[
                    baseline!(snowflake, "{ slot: s }", ""),
                    baseline!(snowflake, "{ slot: s }", ", layout: base_buffer"),
                ],
                legit: &[
                    baseline!(snowflake, "{ slot: s, initial: snapshot }", ""),
                    baseline!(snowflake, "{ slot: s, backfill: auto }", ""),
                    baseline!(snowflake, "{ slot: s }", ", layout: log_view"),
                    baseline!(bigquery, "{ slot: s }", ""),
                    baseline!(clickhouse, "{ slot: s }", ""),
                ],
            },
            Self::SnowflakeConnectionNamesACliLogin => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, table: events, ",
                    gcs!(),
                    " }\n",
                    "load: { target: snowflake, connection: my_conn, warehouse: w, database: d, schema: s, storage_integration: i }\n"
                )],
                legit: &[concat!(
                    pg!(),
                    "  - { name: t, table: events, ",
                    gcs!(),
                    " }\n",
                    "load: { ",
                    snowflake!(),
                    ", role: LOADER }\n"
                )],
            },
            Self::ChunkSizePastI64 => RuleForms {
                wrong: &[
                    concat!(
                        pg!(),
                        "  - { name: t, mode: chunked, table: events, chunk_column: id, chunk_size: 9223372036854775808, ",
                        local!(),
                        " }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, mode: chunked, table: events, chunk_column: id, chunk_size: 18446744073709551615, ",
                        local!(),
                        " }\n"
                    ),
                ],
                legit: &[
                    concat!(
                        pg!(),
                        "  - { name: t, mode: chunked, table: events, chunk_column: id, chunk_size: 1, ",
                        local!(),
                        " }\n"
                    ),
                    concat!(
                        pg!(),
                        "  - { name: t, mode: chunked, table: events, chunk_column: id, chunk_size: 9223372036854775807, ",
                        local!(),
                        " }\n"
                    ),
                ],
            },
            Self::CdcRolloverZero => RuleForms {
                wrong: &[concat!(
                    pg!(),
                    "  - { name: t, mode: cdc, table: events, cdc: { slot: s, rollover: 0 }, ",
                    local!(),
                    " }\n"
                )],
                legit: &[concat!(
                    pg!(),
                    "  - { name: t, mode: cdc, table: events, cdc: { slot: s, rollover: 1 }, ",
                    local!(),
                    " }\n"
                )],
            },
            Self::MongoPageSizeZero => RuleForms {
                wrong: &[concat!(
                    mongo!("{ page_size: 0 }"),
                    "  - { name: t, mode: full, table: events, ",
                    local!(),
                    " }\n"
                )],
                legit: &[concat!(
                    mongo!("{ page_size: 1 }"),
                    "  - { name: t, mode: full, table: events, ",
                    local!(),
                    " }\n"
                )],
            },
            Self::QualityNullRatioOutsideUnitInterval => RuleForms {
                wrong: &[
                    null_ratio!("1.5"),
                    null_ratio!("-0.1"),
                    null_ratio!(".nan"),
                    null_ratio!(".inf"),
                ],
                legit: &[null_ratio!("0"), null_ratio!("0.5"), null_ratio!("1")],
            },
        }
    }
}

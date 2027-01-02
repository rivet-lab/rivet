//! When each refusal code is decided, and the cell that holds `check`, `doctor` and `plan` to the answer of `run` (ADR-0040 D6).

use crate::attr::Scenario;
use rivet::error::codes;

/// When a code is decided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Before the run, always: every refused plain `run` with it is compared with the pre-run commands.
    Before(Cell),
    /// Before the run in the cells of the row, by the run or a value elsewhere: compared in that row's tests only.
    Sometimes(Scenario),
    /// Where no pre-run command can answer for a plain `run`.
    Later(By),
    /// By an invariant with no operator cause.
    Internal,
}

/// Where a code decided before the run is provoked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cell {
    /// An offline probe of `refusal_names_true_cause`.
    Probe,
    /// A graded live row that holds the code.
    Row(Scenario),
}

/// What decides a refusal no pre-run command can answer for a plain `run`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum By {
    Value,
    Run,
    Flag,
    Command,
}

impl By {
    /// The words a cell states its reason in.
    pub const fn words(self) -> &'static str {
        match self {
            By::Value => "a value the read meets",
            By::Run => "the run itself or a service that stops answering it",
            By::Flag => "a flag of `run` the pre-run commands do not take",
            By::Command => "another command",
        }
    }
}

/// Every registered code and its phase.
pub const PHASES: &[(&str, Phase)] = &[
    ("RIVET_CONFIG_NO_EXPORTS", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CHUNK_COUNT_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CHUNK_BY_DAYS_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CHUNK_COLUMN_NOT_INTEGER", Phase::Before(Cell::Row(Scenario::ContractDecimalChunkColumnVerdictFollowsTheEstimate))),
    ("RIVET_CONFIG_DUPLICATE_EXPORT", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CDC_RESOURCE_CONFLICT", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CDC_ROLLOVER_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CDC_CONTINUOUS_UNSUPPORTED", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CSV_LOAD_UNSUPPORTED", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED", Phase::Later(By::Command)),
    ("RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_SOURCE_URL_SCHEME_MISMATCH", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_KEYSET_KEY_UUID_OVERRIDE", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_CONFIG_CURSOR_COLUMN_CASE", Phase::Before(Cell::Row(Scenario::ContractCursorColumnCaseCode))),
    ("RIVET_CONFIG_COLUMN_OVERRIDE_CASE", Phase::Before(Cell::Row(Scenario::ContractColumnOverrideCaseCode))),
    ("RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN", Phase::Before(Cell::Row(Scenario::ContractOverrideKeyCaseIsOneVerdict))),
    ("RIVET_CONFIG_FILE_UNREADABLE", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_YAML_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_SOURCE_CONNECTION_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_SECRET_UNSET", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_GCP_SECRET_UNREADABLE", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_CONFIG_EXPORT_SOURCE_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_MODE_SETTING_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_DESTINATION_AUTH_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_VALUE_OUT_OF_RANGE", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CDC_SHAPE_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_CSV_COMPRESSION_UNSUPPORTED", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_TLS_VERIFICATION_DOWNGRADE", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_LOAD_BLOCK_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_REMOTE_PLAINTEXT", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_PATH_UNSAFE", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_ROW_HASH_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_CONFIG_COLUMN_OVERRIDE_TABLE_UNKNOWN", Phase::Before(Cell::Probe)),
    ("RIVET_TYPE_UNSAFE_MAPPING", Phase::Before(Cell::Row(Scenario::ContractUnsafeMappingCode))),
    ("RIVET_SOURCE_STATEMENT_TIMEOUT", Phase::Later(By::Run)),
    ("RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND", Phase::Before(Cell::Row(Scenario::AnIncrementalCursorOnANanosecondTimestampIsRefused))),
    ("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT", Phase::Before(Cell::Row(Scenario::SabotageRefusalSourceCdcForeignCheckpoint))),
    ("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", Phase::Before(Cell::Row(Scenario::SabotageRefusalSourceCdcCheckpointShared))),
    ("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", Phase::Before(Cell::Row(Scenario::ContractCorruptCheckpointCode))),
    ("RIVET_SOURCE_CDC_LOG_GAP", Phase::Before(Cell::Row(Scenario::ContractLogGoneAfterAChangesRun))),
    ("RIVET_SOURCE_CDC_TRUNCATED", Phase::Sometimes(Scenario::ContractPreRunVerdictMatrix)),
    ("RIVET_SOURCE_CDC_UNDECODABLE", Phase::Later(By::Value)),
    ("RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED", Phase::Before(Cell::Row(Scenario::CdcAddedColumnTheServerFills))),
    ("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", Phase::Later(By::Value)),
    ("RIVET_SOURCE_CDC_PREREQUISITE", Phase::Sometimes(Scenario::ContractCheckDoctorRunRefuseAPartialCdcRowImage)),
    ("RIVET_SOURCE_CDC_ANCHOR_NOT_RELEASED", Phase::Later(By::Run)),
    ("RIVET_SOURCE_VALUE_UNREPRESENTABLE", Phase::Later(By::Value)),
    ("RIVET_SOURCE_PROBE_UNREADABLE", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_SOURCE_COLUMNS_CHANGED_UNDER_READ", Phase::Later(By::Run)),
    ("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", Phase::Sometimes(Scenario::JsonOverrideOverNeverJsonTextRefused)),
    ("RIVET_STATE_URL_SCHEME_UNSUPPORTED", Phase::Before(Cell::Probe)),
    ("RIVET_STATE_URL_LEAVES_STATE_BEHIND", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateUrlLeavesStateBehind))),
    ("RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED", Phase::Before(Cell::Row(Scenario::SabotageRefusalSourceSessionTimeZoneNotApplied))),
    ("RIVET_CLI_CHECK_REPORTED_ERRORS", Phase::Later(By::Command)),
    ("RIVET_STATE_URL_TLS_REQUIRED", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateUrlTlsRequired))),
    ("RIVET_STATE_NOT_WRITABLE", Phase::Sometimes(Scenario::ContractStreamPlaceIsOneVerdict)),
    ("RIVET_STATE_CURSOR_NOT_STORED", Phase::Later(By::Run)),
    ("RIVET_STATE_SCHEMA_NEWER", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateSchemaNewer))),
    ("RIVET_STATE_BACKUP_FAILED", Phase::Later(By::Run)),
    ("RIVET_STATE_CURSOR_OWNER_MISMATCH", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateCursorOwnerMismatch))),
    ("RIVET_STATE_CURSOR_INCOMPARABLE", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateCursorIncomparable))),
    ("RIVET_STATE_CURSOR_PAST_MANIFEST", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateCursorPastManifest))),
    ("RIVET_STATE_CURSOR_PAST_SOURCE", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateCursorPastSource))),
    ("RIVET_STATE_CURSOR_STREAM_MISMATCH", Phase::Sometimes(Scenario::SabotageRefusalStateCursorStreamMismatch)),
    ("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateCursorDestinationMismatch))),
    ("RIVET_STATE_CURSOR_SOURCE_RESPELLED", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateCursorSourceRespelled))),
    ("RIVET_STATE_EXPORT_RENAMED", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateExportRenamed))),
    ("RIVET_STATE_PROGRESS_LOST", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateProgressLost))),
    ("RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateInterruptedRunOwnerMismatch))),
    ("RIVET_STATE_CDC_TABLE_REJOINED", Phase::Before(Cell::Row(Scenario::CdcTablePutBackIsRefusedUntilRebaselined))),
    ("RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateChunkRunOwnerUnknown))),
    ("RIVET_STATE_CHUNK_RUN_SUPERSEDED", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateChunkRunSuperseded))),
    ("RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateKeysetSequentialAnchorUnfinished))),
    ("RIVET_STATE_RUN_IN_PROGRESS", Phase::Later(By::Run)),
    ("RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateUpgradeBesideLiveRun))),
    ("RIVET_STATE_LOCK_TIMEOUT", Phase::Later(By::Run)),
    ("RIVET_STATE_CHUNK_CHECKPOINT_GONE", Phase::Later(By::Run)),
    ("RIVET_STATE_CHUNK_PLAN_CHANGED", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateChunkPlanChanged))),
    ("RIVET_STATE_RUN_SHAPE_CHANGED", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateRunShapeChanged))),
    ("RIVET_STATE_CHUNK_WINDOWS_BROKEN", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateChunkWindowsBroken))),
    ("RIVET_STATE_LEASE_KEEPER_UNAVAILABLE", Phase::Later(By::Command)),
    ("RIVET_STATE_LEASE_LOST", Phase::Later(By::Command)),
    ("RIVET_STATE_RUN_LEASE_LOST", Phase::Later(By::Run)),
    ("RIVET_PLAN_SOURCE_UNREADABLE", Phase::Later(By::Run)),
    ("RIVET_SOURCE_COLLECTION_NOT_FOUND", Phase::Before(Cell::Row(Scenario::ContractDroppedSourceTableIsCoded))),
    ("RIVET_SOURCE_TABLE_NOT_FOUND", Phase::Before(Cell::Row(Scenario::ContractDroppedSourceTableIsCoded))),
    ("RIVET_DEST_CONTAINER_NOT_FOUND", Phase::Before(Cell::Row(Scenario::ContractRunMissingBucketS3))),
    ("RIVET_DEST_RELATIVE_PATH_MOVED", Phase::Before(Cell::Row(Scenario::SabotageRefusalDestRelativePathMoved))),
    ("RIVET_DEST_ALREADY_COMPLETE", Phase::Later(By::Flag)),
    ("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE", Phase::Later(By::Command)),
    ("RIVET_LOAD_COUNT_MISMATCH", Phase::Later(By::Command)),
    ("RIVET_LOAD_LEASE_LOST_DURING_WRITE", Phase::Later(By::Command)),
    ("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", Phase::Later(By::Command)),
    ("RIVET_LOAD_TARGET_NOT_RIVETS", Phase::Later(By::Command)),
    ("RIVET_LOAD_IDENTIFIER_UNSAFE", Phase::Later(By::Command)),
    ("RIVET_LOAD_KEY_COLUMN_INVALID", Phase::Before(Cell::Row(Scenario::ContractCdcUndeclaredLoadKeyCode))),
    ("RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT", Phase::Later(By::Command)),
    ("RIVET_LOAD_PRIMARY_KEY_MISSING", Phase::Later(By::Command)),
    ("RIVET_LOAD_RESERVED_COLUMN", Phase::Before(Cell::Row(Scenario::ContractStreamColumnsAreOneVerdict))),
    ("RIVET_LOAD_LOOKALIKE_COLUMN", Phase::Later(By::Command)),
    ("RIVET_LOAD_TARGET_COLLISION", Phase::Later(By::Command)),
    ("RIVET_LOAD_STAGING_PREFIX_INVALID", Phase::Later(By::Command)),
    ("RIVET_LOAD_DESTINATION_TYPE_UNSUPPORTED", Phase::Later(By::Command)),
    ("RIVET_LOAD_PARTITION_BUDGET_EXCEEDED", Phase::Later(By::Command)),
    ("RIVET_LOAD_FILE_LIMIT_EXCEEDED", Phase::Later(By::Command)),
    ("RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED", Phase::Later(By::Command)),
    ("RIVET_LOAD_TLS_CA_INVALID", Phase::Later(By::Command)),
    ("RIVET_LOAD_EMPTY_RUN_UNSUPPORTED", Phase::Later(By::Command)),
    ("RIVET_LOAD_RUN_NOT_LOADABLE", Phase::Later(By::Command)),
    ("RIVET_LOAD_STAGING_OBJECT_UNSAFE", Phase::Later(By::Command)),
    ("RIVET_LOAD_SOURCES_SHARED", Phase::Later(By::Command)),
    ("RIVET_LOAD_COLUMN_RESPELLED", Phase::Later(By::Command)),
    ("RIVET_LOAD_COLUMN_UNIT_CHANGED", Phase::Later(By::Command)),
    ("RIVET_LOAD_COLUMN_TYPE_CHANGED", Phase::Later(By::Command)),
    ("RIVET_LOAD_TARGET_OBJECT_CONFLICT", Phase::Later(By::Command)),
    ("RIVET_LOAD_COMPACT_BASE_MISSING", Phase::Later(By::Command)),
    ("RIVET_LOAD_CHANGELOG_PARTITION_CHANGED", Phase::Later(By::Command)),
    ("RIVET_LOAD_BUFFER_NOT_COMPACTED", Phase::Later(By::Command)),
    ("RIVET_LOAD_REBASELINE_OVER_CHANGES", Phase::Later(By::Command)),
    ("RIVET_LOAD_TARGET_MISSING", Phase::Later(By::Command)),
    ("RIVET_LOAD_CDC_POSITION_UNORDERABLE", Phase::Later(By::Command)),
    ("RIVET_LOAD_TABLE_BUSY", Phase::Later(By::Command)),
    ("RIVET_LOAD_MANIFEST_INCONSISTENT", Phase::Later(By::Command)),
    ("RIVET_LOAD_SOURCE_FILE_MISMATCH", Phase::Later(By::Command)),
    ("RIVET_LOAD_COPY_COUNT_MISMATCH", Phase::Later(By::Command)),
    ("RIVET_LOAD_LEDGER_UNREADABLE", Phase::Later(By::Command)),
    ("RIVET_LOAD_RUN_LANDED_DURING_LOAD", Phase::Later(By::Command)),
    ("RIVET_LOAD_WAREHOUSE_AUTH_FAILED", Phase::Later(By::Command)),
    ("RIVET_LOAD_WAREHOUSE_ACCESS_DENIED", Phase::Later(By::Command)),
    ("RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND", Phase::Later(By::Command)),
    ("RIVET_LOAD_WAREHOUSE_REJECTED", Phase::Later(By::Command)),
    ("RIVET_LOAD_WAREHOUSE_UNAVAILABLE", Phase::Later(By::Command)),
    ("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE", Phase::Internal),
    ("RIVET_INTERNAL_LOAD_INVARIANT", Phase::Internal),
    ("RIVET_VALIDATE_FAILED", Phase::Later(By::Run)),
    ("RIVET_VALIDATE_UNVERIFIED", Phase::Later(By::Run)),
    ("RIVET_INTERNAL_VALUE_CONVERTER", Phase::Internal),
    ("RIVET_INTERNAL_SPILL", Phase::Internal),
    ("RIVET_INTERNAL_TYPE_BUILDER", Phase::Internal),
    ("RIVET_LOAD_BLOCK_MISSING", Phase::Later(By::Command)),
    ("RIVET_LOAD_SPEC_SOURCE_UNRESOLVED", Phase::Later(By::Command)),
    ("RIVET_CLI_EXPORT_UNKNOWN", Phase::Later(By::Flag)),
    ("RIVET_CLI_TABLE_UNKNOWN", Phase::Later(By::Command)),
    ("RIVET_CLI_RUN_ID_EXPORT_MISMATCH", Phase::Later(By::Command)),
    ("RIVET_CLI_OPTION_UNSUPPORTED", Phase::Later(By::Flag)),
    ("RIVET_CLI_REPORT_INVALID", Phase::Later(By::Command)),
    ("RIVET_CLI_OUTPUT_UNWRITABLE", Phase::Later(By::Command)),
    ("RIVET_CLI_INPUT_UNREADABLE", Phase::Later(By::Command)),
    ("RIVET_CLI_EXECUTABLE_UNRESOLVED", Phase::Later(By::Run)),
    ("RIVET_CLI_TEST_FAULT_INJECTED", Phase::Later(By::Run)),
    ("RIVET_PLAN_NOTHING_TO_PLAN", Phase::Later(By::Command)),
    ("RIVET_PLAN_ARTIFACT_STALE", Phase::Later(By::Command)),
    ("RIVET_PLAN_ARTIFACT_NO_CREDENTIALS", Phase::Later(By::Command)),
    ("RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_PLAN_REJECTED", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_PLAN_CHUNK_KEY_SPARSE", Phase::Before(Cell::Row(Scenario::ContractReadTheTableCannotCarryIsOneVerdict))),
    ("RIVET_PLAN_CHUNK_KEY_NULL", Phase::Before(Cell::Row(Scenario::ContractReadTheTableCannotCarryIsOneVerdict))),
    ("RIVET_PLAN_CURSOR_NULLABLE", Phase::Before(Cell::Row(Scenario::SabotageRefusalPlanCursorNullable))),
    ("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", Phase::Before(Cell::Row(Scenario::SabotageRefusalPlanCursorTypeUnsupported))),
    ("RIVET_CONFIG_SETTLE_COLUMN_NOT_TEMPORAL", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_CONFIG_SPLIT_PREFIX_UNSTABLE", Phase::Later(By::Command)),
    ("RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE", Phase::Later(By::Flag)),
    ("RIVET_CONFIG_EXPORT_NAME_RESERVED", Phase::Later(By::Command)),
    ("RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH", Phase::Before(Cell::Row(Scenario::ContractCdcTableReplacedCode))),
    ("RIVET_SOURCE_VALUE_TOO_LARGE", Phase::Later(By::Value)),
    ("RIVET_SOURCE_KEYSET_KEY_COARSE", Phase::Later(By::Value)),
    ("RIVET_STATE_CHUNK_RUN_MISSING", Phase::Later(By::Command)),
    ("RIVET_STATE_CHUNK_RUN_UNFINISHED", Phase::Later(By::Flag)),
    ("RIVET_DEST_MANIFEST_MISSING", Phase::Later(By::Command)),
    ("RIVET_DEST_MANIFEST_NOT_WRITTEN", Phase::Later(By::Run)),
    ("RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN", Phase::Later(By::Run)),
    ("RIVET_DEST_OBJECT_NOT_FOUND", Phase::Later(By::Run)),
    ("RIVET_DEST_UPLOAD_CORRUPTED", Phase::Later(By::Run)),
    ("RIVET_DEST_PREFIX_UNLISTABLE", Phase::Later(By::Run)),
    ("RIVET_DEST_DEAD_RUN_PART_UNREMOVABLE", Phase::Later(By::Run)),
    ("RIVET_DEST_COMMITTED_PART_GONE", Phase::Later(By::Flag)),
    ("RIVET_DEST_CONTROL_ARTIFACT_INVALID", Phase::Later(By::Command)),
    ("RIVET_DEST_PART_ROWS_MISMATCH", Phase::Later(By::Run)),
    ("RIVET_RUN_UNITS_FAILED", Phase::Later(By::Run)),
    ("RIVET_RUN_COLUMN_REPLACED", Phase::Before(Cell::Row(Scenario::SabotageSourceColumnReplacedIncremental))),
    ("RIVET_RUN_RECONCILE_UNVERIFIED", Phase::Later(By::Run)),
    ("RIVET_RUN_QUALITY_UNVERIFIED", Phase::Later(By::Flag)),
    ("RIVET_INTERNAL_RUN_INVARIANT", Phase::Internal),
    ("RIVET_CONFIG_SOURCE_URL_INVALID", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_CONFIG_SOURCE_FEATURE_MISSING", Phase::Internal),
    ("RIVET_SOURCE_CDC_TABLE_UNRESOLVED", Phase::Before(Cell::Row(Scenario::CdcUnroutableConfiguredTableLoud))),
    ("RIVET_SOURCE_CDC_TABLE_UNSUPPORTED", Phase::Before(Cell::Row(Scenario::ContractCdcLobColumnCode))),
    ("RIVET_SOURCE_COLUMNS_UNREADABLE", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_SOURCE_CDC_GRANTS_CHANGED", Phase::Later(By::Run)),
    ("RIVET_SOURCE_CDC_TRANSACTION_TOO_LARGE", Phase::Later(By::Value)),
    ("RIVET_SOURCE_QUERY_COLUMN_UNREFERENCEABLE", Phase::Before(Cell::Row(Scenario::ContractUnaliasedRowidCode))),
    ("RIVET_SOURCE_RUNTIME_UNAVAILABLE", Phase::Later(By::Run)),
    ("RIVET_SOURCE_CONNECT_FAILED", Phase::Later(By::Run)),
    ("RIVET_SOURCE_QUERY_FAILED", Phase::Sometimes(Scenario::ContractPreRunVerdictMatrix)),
    ("RIVET_SOURCE_CDC_SPILL_UNLOCKABLE", Phase::Later(By::Run)),
    ("RIVET_SOURCE_CDC_SPILL_UNWRITABLE", Phase::Later(By::Run)),
    ("RIVET_INTERNAL_SOURCE_INVARIANT", Phase::Internal),
    ("RIVET_SOURCE_KEYSET_KEY_UNORDERED", Phase::Later(By::Value)),
    ("RIVET_SOURCE_ID_TYPES_MIXED", Phase::Later(By::Value)),
    ("RIVET_CLI_VALUE_INVALID", Phase::Later(By::Command)),
    ("RIVET_CLI_RUN_ID_UNKNOWN", Phase::Later(By::Command)),
    ("RIVET_CLI_PREFLIGHT_FAILED", Phase::Later(By::Command)),
    ("RIVET_CLI_PREFLIGHT_UNVERIFIED", Phase::Later(By::Command)),
    ("RIVET_CONFIG_TARGET_UNKNOWN", Phase::Later(By::Command)),
    ("RIVET_CONFIG_TLS_CA_INVALID", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED", Phase::Internal),
    ("RIVET_CONFIG_META_COLUMN_COLLISION", Phase::Before(Cell::Row(Scenario::ContractReadTheTableCannotCarryIsOneVerdict))),
    ("RIVET_CONFIG_CANON_TYPE_UNSUPPORTED", Phase::Internal),
    ("RIVET_CONFIG_QUALITY_COLUMN_UNKNOWN", Phase::Before(Cell::Row(Scenario::ContractRuleOnAMissingColumnIsOneVerdict))),
    ("RIVET_CONFIG_COLUMN_OVERRIDE_TYPE_INVALID", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_CONFIG_DESTINATION_SETTING_MISSING", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_DEST_CREDENTIALS_INVALID", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_DEST_PREFIX_MODE_MISMATCH", Phase::Before(Cell::Row(Scenario::CrossShapeManifestClobberRefusedABatchExportOverACdcPrefixIsRefusedBeforeAPlanAnchorOrCursorIsStoredOracle))),
    ("RIVET_DEST_PREFIX_FOREIGN_EXPORT", Phase::Later(By::Flag)),
    ("RIVET_DEST_IO_RUNTIME_UNAVAILABLE", Phase::Later(By::Run)),
    ("RIVET_DEST_TOKEN_ENDPOINT_UNAVAILABLE", Phase::Later(By::Run)),
    ("RIVET_INIT_CDC_NAME_TAKEN", Phase::Later(By::Command)),
    ("RIVET_INIT_CONFIG_EXISTS", Phase::Later(By::Command)),
    ("RIVET_INIT_TABLE_NOT_FOUND", Phase::Later(By::Command)),
    ("RIVET_INIT_TABLE_UNREADABLE", Phase::Later(By::Command)),
    ("RIVET_INIT_NO_TABLES", Phase::Later(By::Command)),
    ("RIVET_INIT_NOTHING_EXPORTABLE", Phase::Later(By::Command)),
    ("RIVET_LOAD_SPLIT_GENERATIONS_MIXED", Phase::Later(By::Command)),
    ("RIVET_LOAD_SPEC_MISSING", Phase::Later(By::Command)),
    ("RIVET_MCP_REQUEST_INVALID", Phase::Later(By::Command)),
    ("RIVET_PLAN_ARTIFACT_INVALID", Phase::Before(Cell::Probe)),
    ("RIVET_PLAN_CHUNK_KEY_UNUSABLE", Phase::Before(Cell::Row(Scenario::ContractKeylessTableVerdictFollowsTheEstimate))),
    ("RIVET_STATE_BACKEND_FAILED", Phase::Later(By::Run)),
    ("RIVET_STATE_FILE_CORRUPT", Phase::Before(Cell::Probe)),
    ("RIVET_STATE_COPY_SOURCE_EMPTY", Phase::Later(By::Command)),
    ("RIVET_STATE_ACCEPT_PARTITIONED", Phase::Later(By::Command)),
    ("RIVET_STATE_COPY_TARGET_MISSING", Phase::Later(By::Command)),
    ("RIVET_STATE_COPY_TARGET_NOT_EMPTY", Phase::Later(By::Command)),
    ("RIVET_STATE_COPY_COUNT_MISMATCH", Phase::Later(By::Command)),
    ("RIVET_STATE_COPY_BESIDE_LIVE_RUN", Phase::Later(By::Command)),
    ("RIVET_STATE_COPIED_AWAY", Phase::Before(Cell::Row(Scenario::SabotageRefusalStateCopiedAway))),
    ("RIVET_STATE_MIGRATION_LOCKED", Phase::Later(By::Run)),
    ("RIVET_INTERNAL_DEST_INVARIANT", Phase::Internal),
    ("RIVET_INTERNAL_STATE_INVARIANT", Phase::Internal),
    ("RIVET_CONFIG_SOURCE_TLS_REQUIRED", Phase::Before(Cell::Probe)),
    ("RIVET_SOURCE_CDC_CHECKPOINT_NOT_STORED", Phase::Sometimes(Scenario::ContractPreRunVerdictMatrix)),
    ("RIVET_SOURCE_CDC_LOG_SET_CHANGED", Phase::Later(By::Run)),
    ("RIVET_STATE_RECORD_UNREADABLE", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
    ("RIVET_LOAD_WAREHOUSE_WAIT_EXPIRED", Phase::Later(By::Command)),
    ("RIVET_DEST_REQUEST_FAILED", Phase::Later(By::Run)),
    ("RIVET_RUN_PART_NOT_WRITTEN", Phase::Later(By::Run)),
    ("RIVET_RUN_RECONCILE_MISMATCH", Phase::Later(By::Flag)),
    ("RIVET_RUN_QUALITY_FAILED", Phase::Later(By::Value)),
    ("RIVET_RUN_RETRY_WOULD_DUPLICATE", Phase::Later(By::Run)),
    ("RIVET_RUN_COLUMN_TYPE_CHANGED", Phase::Later(By::Run)),
    ("RIVET_RUN_SCHEMA_DRIFT", Phase::Before(Cell::Row(Scenario::ContractPreRunVerdictMatrix))),
];

/// Whether two ids are one.
pub const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// The phase of code `id`, if it is registered.
pub const fn phase_of(id: &str) -> Option<Phase> {
    let mut i = 0;
    while i < PHASES.len() {
        if same(PHASES[i].0, id) {
            return Some(PHASES[i].1);
        }
        i += 1;
    }
    None
}

const fn registered(id: &str) -> bool {
    let mut i = 0;
    while i < codes::ALL.len() {
        if same(codes::ALL[i].id, id) {
            return true;
        }
        i += 1;
    }
    false
}

const fn complete() -> bool {
    let mut i = 0;
    while i < codes::ALL.len() {
        if phase_of(codes::ALL[i].id).is_none() {
            return false;
        }
        i += 1;
    }
    let mut j = 0;
    while j < PHASES.len() {
        if !registered(PHASES[j].0) {
            return false;
        }
        j += 1;
    }
    true
}

const _: () = assert!(complete(), "every registered code needs exactly one phase");

/// Whether a live test grades `row` and the row names code `id`.
const fn provokes(row: Scenario, id: &str) -> bool {
    let decl = row.decl();
    let mut i = 0;
    while i < decl.codes.len() {
        if same(decl.codes[i].id, id) {
            return decl.open().is_none();
        }
        i += 1;
    }
    false
}

const fn each_early_refusal_has_its_cell() -> bool {
    let mut i = 0;
    while i < PHASES.len() {
        if let Phase::Before(Cell::Row(row)) | Phase::Sometimes(row) = PHASES[i].1
            && !provokes(row, PHASES[i].0)
        {
            return false;
        }
        i += 1;
    }
    true
}

const _: () = assert!(
    each_early_refusal_has_its_cell(),
    "a code decided before the run names a graded scenario row whose `codes:` hold it"
);

/// Whether `test` is a cell of `row`.
fn is_cell_of(row: Scenario, test: &str) -> bool {
    row.decl().cells().iter().any(|c| c.test == test)
}

/// Whether a plain `run` refused with `id` inside `test` (a test fn's bare name) is held to the pre-run commands; the matrix compares its own cells.
pub fn compared_in(id: &str, test: &str) -> bool {
    if is_cell_of(Scenario::ContractPreRunVerdictMatrix, test) {
        return false;
    }
    match phase_of(id) {
        Some(Phase::Before(_)) => true,
        Some(Phase::Sometimes(row)) => is_cell_of(row, test),
        Some(Phase::Later(_) | Phase::Internal) | None => false,
    }
}

//! The public surface of rivet-config: every item named outside the crate, by module path.

pub mod config {
    pub use crate::config::anchor::named_from;
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::config::sample_export;
    pub use crate::config::{
        CDC_SILENT_STOP, CdcExportConfig, CdcInitialMode, ChunkKey, ColumnsFrom, CompressionType,
        Config, ConfigRule, DEFAULT_MYSQL_SERVER_ID, DEFAULT_PG_SLOT, DestinationConfig,
        DestinationCredential, DestinationType, ExportConfig, ExportMode, FormatType,
        IncrementalCursorMode, MetaColumns, MongoConfig, MongoJsonMode, MongoReadConcern,
        NotificationsConfig, NotifyEvent, ParquetConfig, PartitionGranularity, PartitionSynth,
        QualityConfig, RowGroupStrategy, RowHash, SchemaDriftPolicy, SlackConfig, SourceConfig,
        SourceType, SplitSynth, TimeColumnType, TlsConfig, TlsMode, VerifyMode,
        any_declares_columns, backfill_recipe_for, batch_plan_skip_reason, canonical_source_key,
        cdc_captured_tables, cdc_slot, declared_exports, declared_types, effective_columns,
        export_name_for, generate_config_schema_pretty, key_cut_in_a_password, literal_parts,
        parallel_fans_out, refuse_backfill_type_conflict, resolve_backfill, resolve_document,
        resolve_vars, source_state_key, unset_vars,
    };
    pub mod capability {
        pub use crate::config::capability::{
            Answer, Capability, EngineCapabilities, KeyForm, KeysetRules, ProgressIdentity,
            RunnerCapabilities, TableNames, UnorderedKey, table_names,
        };
    }
    pub mod capability_cells {
        pub use crate::config::capability_cells::{
            CapabilityCell, CellRefusal, capability_cells, cell, runner_cells,
        };
    }
    pub mod credential_file {
        pub use crate::config::credential_file::google_key;
    }
    pub mod destination {
        pub use crate::config::destination::Placeholder;
        pub use crate::config::place::{continues_at, named_place};
    }
    pub mod dial {
        pub use crate::config::dial::{
            DialPosture, LOGIN_WAIT, REMOTE_TLS, TCP_WAIT, TlsRequiredError, driver_runtime,
            require_readable_ca, require_tls_or_loopback, require_url_has_host, source_answered,
            source_dial_failed,
        };
        pub mod silence {
            pub use crate::config::dial::silence::socket::{watch, watch_connections_to};
            pub use crate::config::dial::silence::stream::{Wait, Watched};
            pub use crate::config::dial::silence::{Server, address};
        }
        pub mod postgres {
            pub use crate::config::dial::pg_errors::{POSTGRES, Pg};
            pub use crate::config::dial::postgres::{
                connect_client, connect_client_noticing, connect_state, state_unanswered,
            };
        }
    }
    pub mod load {
        pub use crate::config::load::{
            Granularity, HOURLY_LIFETIME_DAYS, KeyColumns, LayoutChoice, LoadSection,
            MAX_TABLE_PARTITIONS, PartitionForm, PartitionSpec, effective_load,
        };
        pub use crate::config::load_target::{BaseSupport, LoadTarget, LoadTargetKind};
    }
    pub mod quantity {
        pub use crate::config::quantity::{DEFAULT_COUNT, Knob};
    }
    pub mod resolve {
        pub use crate::config::resolve::format_bytes;
    }
    pub mod rule {
        pub use crate::config::rule::RuleForms;
    }
    pub mod snowflake_account {
        pub use crate::config::snowflake_account::Account;
    }
    pub mod unit_name {
        pub use crate::config::unit_name::{
            NULL_BUCKET_LABEL, SNAPSHOT_LEG_INFIX, is_child_label, partition_label,
            snapshot_family, split_giant,
        };
    }
    pub mod url {
        pub use crate::config::url::{
            require_https_bigquery_endpoint, require_https_clickhouse_url, require_https_webhook,
            url_tls,
        };
        pub use crate::egress::host_is_loopback;
    }
}
pub mod enrich {
    pub use crate::enrich::{
        COL_EXPORTED_AT, COL_ROW_HASH, DELETE_FLAG_COLUMN, ROW_HASH_RENDER_ID, RowHashContract,
        enrich_batch, enrich_schema, row_hash_array, stream_hash_columns,
    };
}
pub mod journal {
    pub use crate::journal::{PlanSnapshot, RunEvent, RunJournal};
}
pub mod quality {
    pub use crate::quality::{QualityIssue, QualityTracker, Severity, failure_message};
}
pub mod tuning {
    pub use crate::tuning::{
        ADAPTIVE_SAMPLE_INTERVAL, BlindSignal, DecisionCause, Governor, PressureSource,
        SourceTuning, StatementLimits, TuningConfig, estimate_row_bytes, next_adaptive_batch_size,
        retry_backoff_ms,
    };
    pub mod memory {
        pub use crate::tuning::memory::{
            DEFAULT_BATCH_TARGET_MB, DEFAULT_MEM_BUDGET_MB, estimate_peak_rss_mb, per_worker_rss_mb,
        };
    }
}

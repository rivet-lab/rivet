//! The public surface of rivet-delivery: every item named outside the crate, by module path.

pub mod destination {
    pub use crate::destination::scratch::ScratchFile;
    pub use crate::destination::{
        Destination, DestinationCapabilities, ObjectMeta, WriteCommitProtocol, WriteOutcome,
        add_transient_retries, create_destination, create_destination_for_probe, dest_for_table,
        log_capabilities, transient_retries_summary, transient_retries_total, trim_probe_error,
    };
    pub mod fault {
        pub use crate::destination::fault::{StoreFault, fault_of, object_is_absent};
    }
    pub mod gcs {
        pub use crate::destination::gcs::{GcsStore, Seen};
        pub use crate::destination::store_writer::StoreWriter;
    }
    pub mod local {
        pub use crate::destination::local::LocalDestination;
    }
    pub mod placeholder {
        pub use crate::destination::placeholder::{
            PlaceholderContext, expand_destination, expand_destination_partition,
            resolve_destination,
        };
    }
    pub mod stdout {
        pub use crate::destination::stdout::StdoutDestination;
    }
}
pub mod format {
    pub use crate::format::{Format, FormatWriter, create_format, refuse_unwritable_columns};
    pub mod csv {
        pub use crate::format::csv::{CsvFormat, csv_data_rows, csv_serializable};
    }
    pub mod parquet {
        pub use crate::format::parquet::ParquetFormat;
    }
}
pub mod manifest {
    pub use crate::manifest::{
        ColumnChecksum, ColumnFill, ColumnRename, DOCTOR_PROBE_FILENAME, ExtractionMetadata,
        MANIFEST_FILENAME, MANIFEST_MAX_BYTES, MANIFEST_VERSION, ManifestDestination,
        ManifestInconsistency, ManifestPart, ManifestSource, ManifestStatus, PartStatus,
        QUARANTINE_PREFIX, ReadStart, RunManifest, SCHEMA_FINGERPRINT_UNAVAILABLE,
        SNAPSHOT_LEG_INFIX, SUCCESS_FILENAME, SplitWindow, destination_uri_for_manifest,
        file_token, guard_manifest_mode, identity_family, identity_source,
        is_run_unique_manifest_name, join_key, manifest_keys, parse_success_marker, part_id_after,
        run_unique_manifest_name, snapshot_family, snapshot_leg_name, success_marker_body,
    };
    pub mod presence {
        pub use crate::manifest::presence::{PartPresence, md5_digest_bytes};
    }
    pub mod census {
        pub use crate::manifest::census::{
            CensusRun, ManifestCensus, dedupe_by_run_id, ensure_single_generation, finished_after,
            is_copy_key,
        };
    }
}

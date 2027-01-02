//! The public surface of rivet-pipeline: every item named outside the crate, by module path.

pub mod pipeline {
    pub use crate::pipeline::*;
    pub mod planning {
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::pipeline::planning::test_support;
        pub use crate::pipeline::planning::{
            AdmittedExport, PlanFlags, PlannedExport, Probe, missing_relation_of, plan_and_admit,
            plan_run, plan_run_over, stream_verdicts,
        };
    }
    pub mod sessions {
        pub use crate::pipeline::sessions::RunSessions;
    }
    pub mod cdc {
        pub use crate::pipeline::cdc::{
            CaptureMeta, CaptureOutput, CdcCapture, Hold, run_capture, schema_resolver,
        };
    }
    pub mod cdc_admission {
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::pipeline::cdc_admission::pending_legs;
        pub use crate::pipeline::cdc_admission::{
            AdmittedStream, Asker, Stream, first_opens, refuse_a_first_open,
        };
    }
    pub mod cdc_job {
        pub use crate::pipeline::cdc_job::{
            cdc_rollover_memory_bytes, refuse_mixed_id_types, resolve_grants,
        };
    }
    pub mod ipc {
        pub use crate::pipeline::ipc::{
            clear_in_process_tx, install_in_process_tx, route_log_line,
        };
    }
    pub mod job {
        pub use crate::pipeline::job::harm::harm_snapshot;
        pub use crate::pipeline::job::run_export_job_inner;
    }
    pub mod repair_cmd {
        pub use crate::pipeline::repair_cmd::execute_repair;
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::pipeline::repair_cmd::test_support;
    }
    pub mod split {
        pub use crate::pipeline::split::probe_and_synthesize;
    }
    pub mod validate_cmd {
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::pipeline::validate_cmd::test_support;
        pub use crate::pipeline::validate_cmd::{ExportVerdict, grade_against_source};
    }
    pub mod validate_manifest {
        pub use crate::pipeline::validate_manifest::Failure;
    }
    pub mod parent_ui {
        pub use crate::pipeline::parent_ui::UiMessage;
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::pipeline::parent_ui::retry_counter_test_lock;
    }
    pub mod parallel_children {
        pub use crate::pipeline::parallel_children::FORWARDED_GLOBALS;
    }
}

pub mod notify {
    pub use crate::notify::*;
}

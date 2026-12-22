//! The public surface of rivet-source-mssql: every item named outside the crate, by module path.

pub mod mssql {
    pub use crate::mssql::{
        InstanceState, MssqlCdcProbe, MssqlEngine, MssqlProxyKind, MssqlSource,
        finer_than_microsecond_columns, sample_view_server_state, single_int_pk_sql,
    };
    pub mod cdc {
        pub use crate::mssql::cdc::{resume_from_checkpoint, source_object_of_capture_instance};
    }
}

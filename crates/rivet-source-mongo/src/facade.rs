//! The public surface of rivet-source-mongo: every item named outside the crate, by module path.

pub mod source {
    pub mod mongo {
        pub use crate::source::mongo::{
            MongoEngine, MongoSession, MongoSource, estimated_count, max_connections,
        };
        pub mod cdc {
            pub use crate::source::mongo::cdc::{
                MongoCdcCapability, decode_resume_token, probe_capability,
            };
        }
        pub mod id_types {
            pub use crate::source::mongo::id_types::{
                IdTypes, guard_keyed, id_span_on, keyed_tables, persisted,
            };
        }
    }
}

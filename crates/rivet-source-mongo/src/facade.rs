//! The public surface of rivet-source-mongo: every item named outside the crate, by module path.

pub mod source {
    pub mod mongo {
        pub use crate::source::mongo::{
            MongoEngine, MongoSession, estimated_count, max_connections,
        };
        pub mod cdc {
            pub use crate::source::mongo::cdc::decode_resume_token;
        }
        pub mod id_types {
            pub use crate::source::mongo::id_types::{keyed_tables, persisted};
        }
    }
}

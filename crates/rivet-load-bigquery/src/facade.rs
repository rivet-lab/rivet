//! The public surface of rivet-load-bigquery: every item named outside the crate, by module path.

pub mod bigquery {
    pub use crate::bigquery::{
        BigQuery, BigQueryLoader, build_bigquery_loader, refused_bigquery_dataset,
    };
}
pub mod bq_rest {
    pub use crate::bq_rest::{BigQueryApi, Dataset};
    #[cfg(any(test, feature = "testkit"))]
    pub mod stand {
        pub use crate::bq_rest::stand::{Seen, Stand, StandApi, json};
    }
}

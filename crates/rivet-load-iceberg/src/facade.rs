//! The public surface of rivet-load-iceberg: every item named outside the crate, by module path.

pub mod iceberg {
    pub use crate::iceberg::loader::IcebergLoader;
    pub use crate::iceberg::warehouse::Iceberg;
}

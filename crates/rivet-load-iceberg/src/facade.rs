//! The public surface of rivet-load-iceberg: every item named outside the crate, by module path.

pub mod iceberg {
    pub use crate::loader::IcebergLoader;
    pub use crate::warehouse::Iceberg;
}

//! The shared load code graded over each warehouse (ADR-0044: the cross-crate half of the former `load` tests).

mod cdc;
mod compact;
pub(crate) mod driver;
mod orchestrate;
mod plan;
mod target_range;

pub(crate) use driver::*;

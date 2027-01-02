//! Columns and parts the tests of the ClickHouse target share.

use crate::clickhouse::parts::Part;
use crate::types::target::{ExportTarget, TargetColumnSpec, TargetInput};
use crate::types::{RivetType, TypeFidelity};

/// The ClickHouse resolver's own spec for a column of `ty`.
pub(super) fn spec(name: &str, ty: RivetType) -> TargetColumnSpec {
    ExportTarget::ClickHouse.resolve_column(TargetInput {
        column_name: name,
        rivet_type: &ty,
        arrow_type: None,
        fidelity: TypeFidelity::Exact,
        declared_json: false,
    })
}

/// A list of `inner`.
pub(super) fn list(inner: RivetType) -> RivetType {
    RivetType::List {
        inner: Box::new(inner),
    }
}

/// A microsecond UTC timestamp.
pub(super) fn utc_micros() -> RivetType {
    RivetType::Timestamp {
        unit: crate::types::TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    }
}

/// A part of one row that holds `columns`.
pub(super) fn part(columns: &[&str]) -> Part {
    Part {
        rows: 1,
        columns: columns.iter().map(ToString::to_string).collect(),
        seen: Default::default(),
    }
}

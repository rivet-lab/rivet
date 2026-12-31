//! `metadata.json` of an Iceberg v3 table: what rivet sets, and what another writer put there, kept as it was.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::iceberg::schema::Schema;

/// The table property that says who made the table.
pub(crate) const WRITER: &str = "written-by";

/// The table's metadata file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct TableMetadata {
    pub(crate) format_version: i32,
    pub(crate) table_uuid: String,
    pub(crate) location: String,
    pub(crate) last_sequence_number: i64,
    pub(crate) last_updated_ms: i64,
    pub(crate) last_column_id: i32,
    pub(crate) schemas: Vec<Schema>,
    pub(crate) current_schema_id: i32,
    pub(crate) partition_specs: Vec<Value>,
    pub(crate) default_spec_id: i32,
    pub(crate) last_partition_id: i32,
    /// Above every row id the table has given out.
    #[serde(default)]
    pub(crate) next_row_id: i64,
    pub(crate) sort_orders: Vec<Value>,
    pub(crate) default_sort_order_id: i32,
    #[serde(default)]
    pub(crate) properties: BTreeMap<String, String>,
    #[serde(default)]
    pub(crate) current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub(crate) refs: BTreeMap<String, Value>,
    #[serde(default)]
    pub(crate) snapshots: Vec<Snapshot>,
    #[serde(default)]
    pub(crate) snapshot_log: Vec<Value>,
    #[serde(flatten)]
    pub(crate) rest: Map<String, Value>,
}

/// One state of the table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Snapshot {
    pub(crate) snapshot_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) parent_snapshot_id: Option<i64>,
    pub(crate) sequence_number: i64,
    pub(crate) timestamp_ms: i64,
    pub(crate) manifest_list: String,
    pub(crate) summary: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) schema_id: Option<i32>,
    /// The first row id the snapshot gave out.
    #[serde(default)]
    pub(crate) first_row_id: i64,
    /// How many row ids it gave out.
    #[serde(default)]
    pub(crate) added_rows: i64,
    #[serde(flatten)]
    pub(crate) rest: Map<String, Value>,
}

impl TableMetadata {
    /// Whether rivet made the table.
    pub(crate) fn is_rivets(&self) -> bool {
        self.properties.get(WRITER).is_some_and(|by| by == "rivet")
    }

    /// The snapshot readers see now.
    pub(crate) fn current_snapshot(&self) -> Option<&Snapshot> {
        self.snapshots
            .iter()
            .find(|s| Some(s.snapshot_id) == self.current_snapshot_id)
    }

    /// The schema readers see now.
    pub(crate) fn current_schema(&self) -> Option<&Schema> {
        self.schemas
            .iter()
            .find(|s| s.schema_id == self.current_schema_id)
    }
}

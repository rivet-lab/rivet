//! `metadata.json` of an Iceberg v3 table: what rivet sets, and what another writer put there, kept as it was.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::schema::Schema;

/// The table's metadata file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct TableMetadata {
    pub format_version: i32,
    pub table_uuid: String,
    pub location: String,
    pub last_sequence_number: i64,
    pub last_updated_ms: i64,
    pub last_column_id: i32,
    pub schemas: Vec<Schema>,
    pub current_schema_id: i32,
    pub partition_specs: Vec<Value>,
    pub default_spec_id: i32,
    pub last_partition_id: i32,
    /// Above every row id the table has given out.
    #[serde(default)]
    pub next_row_id: i64,
    pub sort_orders: Vec<Value>,
    pub default_sort_order_id: i32,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub refs: BTreeMap<String, Value>,
    #[serde(default)]
    pub snapshots: Vec<Snapshot>,
    #[serde(default)]
    pub snapshot_log: Vec<Value>,
    #[serde(flatten)]
    pub rest: Map<String, Value>,
}

/// One state of the table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Snapshot {
    pub snapshot_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    pub summary: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_id: Option<i32>,
    /// The first row id the snapshot gave out.
    #[serde(default)]
    pub first_row_id: i64,
    /// How many row ids it gave out.
    #[serde(default)]
    pub added_rows: i64,
    #[serde(flatten)]
    pub rest: Map<String, Value>,
}

impl TableMetadata {
    /// The snapshot readers see now.
    pub fn current_snapshot(&self) -> Option<&Snapshot> {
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

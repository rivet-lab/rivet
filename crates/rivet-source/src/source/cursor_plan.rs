//! Resolved incremental cursor semantics the source reads by.

use serde::{Deserialize, Serialize};

use crate::config::IncrementalCursorMode;

/// Resolved incremental cursor semantics (Epic D / ADR-0007).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncrementalCursorPlan {
    pub primary_column: String,
    pub fallback_column: Option<String>,
    pub mode: IncrementalCursorMode,
    /// Settle window; omitted from serialized plans when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle: Option<SettlePlan>,
}

/// Resolved settle window: rows export once older than `after_secs` by the source clock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlePlan {
    /// Settle column; `None` means the cursor itself.
    pub column: Option<String>,
    pub after_secs: u64,
}

impl IncrementalCursorPlan {
    /// Synthetic column name in the result set for [`IncrementalCursorMode::Coalesce`] (stripped before write).
    pub const RIVET_COALESCE_CURSOR_COL: &'static str = crate::sql::COALESCED_CURSOR;

    /// Column to read when advancing stored cursor after export (primary name, or synthetic coalesce column).
    pub fn column_for_storage_extract(&self) -> &str {
        match self.mode {
            IncrementalCursorMode::SingleColumn => self.primary_column.as_str(),
            IncrementalCursorMode::Coalesce => Self::RIVET_COALESCE_CURSOR_COL,
        }
    }

    /// Identity recorded next to the stored cursor value.
    pub fn cursor_identity(&self) -> String {
        match self.mode {
            IncrementalCursorMode::SingleColumn => self.primary_column.clone(),
            IncrementalCursorMode::Coalesce => format!(
                "coalesce({},{})",
                self.primary_column,
                self.fallback_column.as_deref().unwrap_or_default()
            ),
        }
    }

    /// Real columns the settle window compares; they must be date/timestamp.
    pub fn settle_columns(&self) -> Vec<String> {
        let Some(settle) = &self.settle else {
            return Vec::new();
        };
        match (&settle.column, self.mode) {
            (Some(c), _) => vec![c.clone()],
            (None, IncrementalCursorMode::SingleColumn) => vec![self.primary_column.clone()],
            (None, IncrementalCursorMode::Coalesce) => std::iter::once(self.primary_column.clone())
                .chain(self.fallback_column.clone())
                .collect(),
        }
    }
}

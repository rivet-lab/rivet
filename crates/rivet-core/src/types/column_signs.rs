//! What tells a column its server altered from one it only wrote down again beside it.

/// What a server's catalog holds of a column beside the stamp of its last write.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ColumnSigns {
    /// The type with its modifier and collation.
    pub typed: String,
    /// The stamp of the column's default, made anew when the column is altered; `None` for a column without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    /// Whether the catalog keeps a value for the rows older than the column, until the rows are written anew.
    #[serde(default)]
    pub fills: bool,
}

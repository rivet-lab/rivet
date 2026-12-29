//! What the scaffold decided while rendering.

/// What the scaffold decided while rendering, recorded where each line is emitted.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ScaffoldDecisions {
    /// A CDC export carries a first-run baseline (`initial: snapshot` / `backfill: auto`).
    pub has_baseline: bool,
    /// A top-level `load:` block was written.
    pub has_load: bool,
    /// The `load:` block gives the tables a base and a buffer (written, or the warehouse default).
    pub compacts: bool,
    /// A CDC export names no baseline (a table called `snapshot`).
    pub cdc_without_baseline: bool,
    /// An export runs in a delta mode (`cdc` / `incremental`).
    pub has_delta: bool,
    /// The `load:` block was left out because the loader refuses this CDC stream.
    pub load_refused: bool,
    /// A `columns:` line uses the default `decimal(38,18)`.
    pub decimal_review: bool,
    /// Tables left out of the config, in config order.
    pub skipped: Vec<String>,
    /// Each left-out table with its reason, one line each, in config order.
    pub skip_reasons: Vec<String>,
    /// Exports with no cursor / time column, in config order.
    pub needs_cursor: Vec<String>,
    /// Incremental exports whose cursor misses updates, in config order.
    pub insert_only: Vec<String>,
    /// Forced-chunked exports written as `full` for want of a key, in config order.
    pub no_chunk_key: Vec<String>,
}

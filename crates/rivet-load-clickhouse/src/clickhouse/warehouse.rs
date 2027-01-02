//! The answers ClickHouse gives shared load code: its SQL spelling, its limits and its partition rules.

use crate::load::cdc;
use crate::load::target::{TypeClash, Warehouse};
use crate::types::target::{ChType, TargetType};
use anyhow::Result;

/// The table a whole-table load of `table` fills and counts before it takes `table`'s place.
pub(super) fn swap_table(table: &str) -> String {
    format!("{table}__rivet_swap")
}

/// The `PARTITION BY` expression for a `partition:` column at a granularity (ADR-0035 CH8).
pub(crate) fn partition_expr(
    export: &str,
    spec: &crate::load::plan::PartitionSpec,
    column_type: &dyn Fn(&str) -> Result<TargetType>,
) -> Result<(crate::load::plan::PartitionKey, String)> {
    use crate::load::plan::{Granularity, PartitionForm, PartitionKey};
    if spec.expiration_days.is_some() || spec.require_filter {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: a ClickHouse load sets no partition expiry or partition filter — \
             drop `expiration_days` / `require_filter` from `partition` (a TTL is the table \
             owner's decision)"
        );
    }
    let (column, granularity) = match &spec.form {
        PartitionForm::Column {
            column,
            granularity,
        } => (column, *granularity),
        PartitionForm::Range { .. } => crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: `range` is BigQuery's integer-range partitioning; a ClickHouse \
             load partitions by a date or time `column` + `granularity`"
        ),
        PartitionForm::Ingestion(_) => crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: ClickHouse has no load-time partitions — partition by \
             `column: _rivet_exported_at` (the export stamp) instead"
        ),
    };
    let ty = column_type(column)?;
    let t = crate::load::plan::base_type(&ty);
    let TargetType::ClickHouse(ch @ (ChType::Date32 | ChType::DateTime64(..))) = &ty else {
        crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: cannot partition on `{column}` ({t}); a ClickHouse load partitions \
             a Date32 or DateTime64 column by time"
        );
    };
    let c = ClickHouse.quote_ident(column);
    let expr = match granularity {
        Granularity::Hour if !matches!(ch, ChType::DateTime64(..)) => crate::rivet_bail!(
            crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
            "export `{export}`: `{column}` is a {t}, which has no hours — partition it by day, \
             month or year"
        ),
        Granularity::Hour => format!("intDiv(toYYYYMMDDhhmmss({c}), 10000)"),
        Granularity::Day => format!("toYYYYMMDD({c})"),
        Granularity::Month => format!("toYYYYMM({c})"),
        Granularity::Year => format!("toYear({c})"),
    };
    Ok((
        PartitionKey::Time {
            column: Some(column.clone()),
            granularity,
        },
        expr,
    ))
}

/// A ClickHouse string literal.
pub(super) fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The ports ClickHouse and a proxy before it answer HTTP and HTTPS on, which name no other server.
const HTTP_PORTS: [u16; 4] = [80, 443, 8123, 8443];

/// The host of a ClickHouse URL, or of one written without its scheme, and its port when it is not a usual one.
fn server_of(address: &str) -> Option<String> {
    let address = address.trim();
    let url = match address.contains("://") {
        true => reqwest::Url::parse(address),
        false => reqwest::Url::parse(&format!("http://{address}")),
    }
    .ok()?;
    let host = url.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    Some(match url.port().filter(|port| !HTTP_PORTS.contains(port)) {
        Some(port) => format!("{host}:{port}"),
        None => host,
    })
}

/// The ClickHouse target.
#[derive(Debug)]
pub struct ClickHouse;

impl Warehouse for ClickHouse {
    fn label(&self) -> &'static str {
        "ClickHouse"
    }

    fn except_keyword(&self) -> &'static str {
        "EXCEPT"
    }

    fn quote_fqtn(&self, fqtn: &str) -> String {
        fqtn.split('.')
            .map(|p| format!("`{p}`"))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn quote_ident(&self, col: &str) -> String {
        format!("`{col}`")
    }

    fn position_order(&self, _engine: crate::config::SourceType) -> Vec<String> {
        vec!["__ver".into()]
    }

    fn parse_text(&self, text: &str, ty: &TargetType) -> Option<String> {
        match ty {
            TargetType::ClickHouse(ChType::Json | ChType::Array(_)) => None,
            TargetType::ClickHouse(t) => Some(format!(
                "accurateCastOrNull({text}, {})",
                literal(&t.to_string())
            )),
            TargetType::BigQuery(_)
            | TargetType::Snowflake(_)
            | TargetType::DuckDb(_)
            | TargetType::Iceberg(_)
            | TargetType::Unmapped => None,
        }
    }

    fn sorts_null_first_descending(&self) -> bool {
        false
    }

    fn meta_types(&self) -> (TargetType, TargetType) {
        (ChType::String.into(), ChType::Int64.into())
    }

    fn flag_type(&self) -> TargetType {
        ChType::Bool.into()
    }

    fn shape_unverified_note(&self, fqtn: &str) -> String {
        format!(
            "  note: `{fqtn}` — ClickHouse re-creates a whole-table load in the declared shape and \
             refuses a change log whose declared partition differs; `cluster_by` is not compared \
             with an existing change log"
        )
    }

    fn keeps_a_full_table_as_baseline(&self) -> bool {
        false
    }

    fn partition_expr(
        &self,
        export: &str,
        spec: &crate::config::load::PartitionSpec,
        column_type: &dyn Fn(&str) -> Result<TargetType>,
    ) -> Result<(crate::load::plan::PartitionKey, String)> {
        partition_expr(export, spec, column_type)
    }

    fn cluster_limit(&self) -> Option<usize> {
        None
    }

    fn unclusterable(&self, _t: &TargetType) -> Option<&'static str> {
        None
    }

    fn dedups_within_a_partition_only(&self) -> bool {
        true
    }

    fn caps_partitions_per_table(&self) -> bool {
        false
    }

    fn orchestrated_ranges(
        &self,
        _ty: &TargetType,
    ) -> &'static [(
        crate::types::target::TemporalKind,
        crate::types::target::ValueRange,
    )] {
        &[]
    }

    fn checked_list(&self, _: &TargetType) -> Option<crate::load::target::ListShape> {
        None
    }

    fn null_list_refusal(&self, _ty: &TargetType) -> Option<&'static str> {
        None
    }

    fn asks_with_the_destination_credential(&self) -> bool {
        false
    }

    fn table_identity(&self, table: &str) -> String {
        table.to_string()
    }

    fn type_clash(&self, _writes: &TargetType, _held: &TargetType) -> Option<TypeClash> {
        None
    }

    fn scratch_tables(&self, table: &str, _: crate::load::plan::LoadMode) -> Vec<String> {
        vec![swap_table(table)]
    }

    fn place(&self, names: &[&str]) -> String {
        format!("ClickHouse database `{}`", names.join("."))
    }

    fn keeps_beside_the_parts(&self, _key: &str, _dir: &str) -> bool {
        false
    }

    fn server_key(&self, address: &str) -> String {
        server_of(address).unwrap_or_default()
    }

    fn reads_from(&self, dest: crate::config::DestinationType) -> bool {
        matches!(
            dest,
            crate::config::DestinationType::Gcs
                | crate::config::DestinationType::S3
                | crate::config::DestinationType::Azure
        )
    }

    fn readable_destinations(&self) -> &'static str {
        "GCS only (Snowflake via storage integration, BigQuery via LOAD DATA; \
         ClickHouse also reads S3 and Azure). Stage the export to a gcs destination, \
         or drop the load block."
    }

    fn names_jobs(&self) -> bool {
        true
    }

    fn renames_lookalikes(&self) -> bool {
        false
    }

    fn budgets_partitions(&self) -> bool {
        false
    }

    fn fills_an_added_column(&self) -> bool {
        true
    }

    fn renames_a_column(&self) -> bool {
        true
    }

    fn stops_at_a_retype(&self, was: &str, now: &str) -> bool {
        let stamp = |label: &str| label.starts_with("Timestamp");
        was != now && !(stamp(was) && stamp(now))
    }

    fn keeps_column_types(&self, mode: crate::load::plan::LoadMode) -> bool {
        mode != crate::load::plan::LoadMode::Full
    }

    fn draft(
        &self,
        flag: &dyn Fn(&str) -> Option<crate::secret::Secret>,
    ) -> Option<crate::load::target::LoadDraft> {
        use crate::load::target::{DraftLine, LoadDraft};
        Some(LoadDraft {
            intro: &[
                "# The warehouse half of the cycle: `rivet load` fills ClickHouse. A CDC table is",
                "# a change log the engine collapses by key, read through the `<table>` view.",
                "# Review every value below — they are guesses, not decisions.",
            ],
            own: vec![
                DraftLine::Value("url", flag("--clickhouse-url")?, ""),
                DraftLine::Value("database", flag("--clickhouse-database")?, ""),
                DraftLine::Value(
                    "user",
                    flag("--clickhouse-user").unwrap_or_else(|| "default".into()),
                    "",
                ),
                DraftLine::Fixed("  password_env: CLICKHOUSE_PASSWORD"),
            ],
            partition: (
                crate::config::load::Granularity::Month,
                "ClickHouse advises month or coarser; one INSERT block may touch at most 100 partitions",
            ),
        })
    }
}

/// The ClickHouse current-state view: `FINAL` across partitions, pinned against a profile (ADR-0035 CH5, CH8).
pub fn clickhouse_final_view(view_fqtn: &str, changes_fqtn: &str) -> String {
    let wh = ClickHouse;
    format!(
        "CREATE OR REPLACE VIEW {view} AS\n\
         SELECT * EXCEPT (__op, __pos, __seq, __ver),\n\
         \x20      {deleted} AS {flag}\n\
         FROM {changes} FINAL\n\
         SETTINGS do_not_merge_across_partitions_select_final = 0",
        view = wh.quote_fqtn(view_fqtn),
        changes = wh.quote_fqtn(changes_fqtn),
        deleted = seeded!(
            "cdc-delete-flag-inverted",
            "ifNull(__op <> 'delete', true)",
            "ifNull(__op = 'delete', false)"
        ),
        flag = cdc::DELETE_FLAG_COLUMN,
    )
}

#[cfg(test)]
mod tests {
    use crate::clickhouse::warehouse::{ClickHouse, literal};
    use crate::load::target::Warehouse as _;
    use crate::types::target::ChType;

    /// A document is a `String` here, so no column holds it in another form.
    #[test]
    fn no_clickhouse_column_clashes_with_a_document() {
        let (json, text) = (ChType::Json.into(), ChType::String.into());
        assert_eq!(ClickHouse.type_clash(&json, &text), None);
        assert_eq!(ClickHouse.type_clash(&text, &json), None);
    }

    #[test]
    fn a_literal_cannot_break_out_of_its_quotes() {
        assert_eq!(literal("a'b\\c"), r"'a\'b\\c'");
    }
}

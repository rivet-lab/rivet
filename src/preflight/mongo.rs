//! MongoDB preflight diagnostics — the document-store analogue of [`super::postgres`]/[`super::mysql`]/[`super::mssql`].

use super::ExportDiagnostic;
use super::analysis::*;
use crate::config::{ExportConfig, TlsConfig};
use crate::error::Result;

/// Connect and build one [`ExportDiagnostic`] per export (multi-export `check`).
pub(super) fn check_mongo(
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
    mongo: Option<&crate::config::MongoConfig>,
    grants: bool,
) -> Result<Vec<ExportDiagnostic>> {
    super::collect_diagnostics(exports, |export| {
        diagnose_mongo(url, tls, export, mongo, grants)
    })
}

/// Diagnose a single export without printing — used by `rivet plan`.
pub(super) fn diagnose_export_mongo(
    url: &str,
    tls: Option<&TlsConfig>,
    export: &ExportConfig,
    mongo: Option<&crate::config::MongoConfig>,
    grants: bool,
) -> Result<ExportDiagnostic> {
    diagnose_mongo(url, tls, export, mongo, grants)
}

/// The collection a batch export reads; `None` for a CDC stream, which may capture a collection before its first write.
fn batch_collection(export: &ExportConfig) -> Option<&str> {
    export.table.as_deref().filter(|_| {
        export.mode != crate::config::ExportMode::Cdc
            && seeded!("plan-sealed-over-unreadable-source", false, true)
    })
}

/// The label of a row figure counted through the view, when the account cannot read the base's metadata.
const VIEW_COUNT_BASIS: &str = "count through the view";

/// The warning naming the scan a count through `view` costs and the grant that avoids it.
fn view_scan_warning(db: &str, base: &str, view: &str) -> String {
    format!(
        "`{db}.{base}` holds no `collStats` for this account, so its row count is a scan of view \
         `{view}`; grant the `collStats` action on `{db}.{base}` (count and size, not data) to \
         read it from the collection's metadata"
    )
}

/// How many documents a run of `export` reads, and the basis when it is not the catalog's.
fn rows_read(
    url: &str,
    tls: Option<&TlsConfig>,
    export: &ExportConfig,
    grants: bool,
) -> Result<(Option<i64>, Option<String>)> {
    let Some(table) = export.table.as_deref() else {
        return Ok((None, None));
    };
    let Some(collection) = batch_collection(export) else {
        return Ok((crate::source::mongo::estimated_count(url, tls, table), None));
    };
    let session = crate::source::mongo::MongoSession::connect(url, tls)?;
    session.require_collection(collection)?;
    if !seeded!(
        "mongo-check-estimate-reads-the-base-under-grants",
        false,
        grants
    ) {
        return Ok((
            crate::source::mongo::estimated_count(url, tls, collection),
            None,
        ));
    }
    let (view, _) =
        crate::source::mongo::column_grants::readable_columns_for_batch(&session, collection)?;
    if let Some(rows) = session.metadata_count(collection)? {
        return Ok((Some(rows), None));
    }
    log::warn!("{}", view_scan_warning(session.db(), collection, &view));
    Ok((
        crate::source::mongo::estimated_count(url, tls, &view),
        Some(VIEW_COUNT_BASIS.to_string()),
    ))
}

fn diagnose_mongo(
    url: &str,
    tls: Option<&TlsConfig>,
    export: &ExportConfig,
    mongo: Option<&crate::config::MongoConfig>,
    grants: bool,
) -> Result<ExportDiagnostic> {
    let (row_estimate, row_source) = rows_read(url, tls, export, grants)?;

    let keyset = mongo.is_some_and(|m| m.page_size.is_some());
    let uses_index = keyset;
    let strategy = if keyset {
        format!(
            "keyset(_id, page_size={})",
            mongo.and_then(|m| m.page_size).unwrap_or(0)
        )
    } else {
        derive_strategy(export)
    };
    let verdict = compute_verdict(row_estimate, uses_index, false, None, export.parallel);
    let recommended_profile = recommend_profile(row_estimate, uses_index, export);
    let recommended_parallel = recommend_parallelism(export, row_estimate, uses_index);
    let db_max_connections = crate::source::mongo::max_connections(url, tls);
    let warnings = collect_warnings(export, row_estimate, None, None, None, db_max_connections);

    Ok(ExportDiagnostic {
        row_source,
        export_name: export.name.clone(),
        strategy,
        mode: "full".to_string(),
        cursor_column: None,
        row_estimate,
        avg_row_bytes: None,
        cursor_min: None,
        cursor_max: None,
        scan_type: Some("collection scan (full)".to_string()),
        uses_index,
        verdict,
        recommended_profile,
        recommended_parallel,
        warnings,
        suggestion: None,
        chunk_min: None,
        chunk_max: None,
        db_max_connections,
    })
}

#[cfg(test)]
mod tests {
    use super::{VIEW_COUNT_BASIS, batch_collection, view_scan_warning};
    use crate::config::ExportMode;

    /// A batch export's collection must exist before it is diagnosed; a CDC stream's may not exist yet.
    #[test]
    fn only_a_batch_export_requires_its_collection() {
        let mut e = crate::config::sample_export("e");
        e.table = Some("orders".into());
        e.mode = ExportMode::Full;
        assert_eq!(batch_collection(&e), Some("orders"));
        e.mode = ExportMode::Cdc;
        assert_eq!(batch_collection(&e), None);
        e.mode = ExportMode::Full;
        e.table = None;
        assert_eq!(batch_collection(&e), None);
    }

    /// The label and the warning of a count through the view are pinned word for word.
    #[test]
    fn a_count_through_the_view_says_so_and_names_the_grant() {
        assert_eq!(VIEW_COUNT_BASIS, "count through the view");
        assert_eq!(
            view_scan_warning("app", "users", "users_v"),
            "`app.users` holds no `collStats` for this account, so its row count is a scan of \
             view `users_v`; grant the `collStats` action on `app.users` (count and size, not \
             data) to read it from the collection's metadata"
        );
    }
}

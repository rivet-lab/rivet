//! `rivet init` introspection for MongoDB.

use crate::error::codes;
use anyhow::OrCode as _;
use mongodb::bson::Document;

use crate::error::Result;
use crate::source::init::{self, TableInfo};
use crate::source::mongo::MongoSession;

/// Connect once (GATED — refuses remote plaintext) so one session serves the whole `list_tables` + per-collection `introspect` scan.
fn connect(url: &str, tls: Option<&crate::config::TlsConfig>) -> Result<MongoSession> {
    MongoSession::connect(url, tls)
}

/// List the user collections in the URL's database, skipping the internal `system.*` namespaces so the scaffold never emits an export for them.
fn list_tables(session: &MongoSession) -> Result<Vec<String>> {
    let db = session.client().database(session.db());
    let all = session
        .block_on(db.list_collection_names().into_future())
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let plain = session
        .block_on(
            db.list_collection_names()
                .filter(mongodb::bson::doc! { "type": "collection" })
                .into_future(),
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    let skipped: Vec<&String> = all
        .iter()
        .filter(|n| !n.starts_with("system.") && !plain.contains(n))
        .collect();
    if !skipped.is_empty() {
        eprintln!(
            "rivet: {} view(s)/time-series collection(s) left out — a scan of them cannot keep \
             its cursor open (noCursorTimeout); export their source collections instead: {}",
            skipped.len(),
            skipped
                .iter()
                .map(|n| n.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    Ok(plain
        .into_iter()
        .filter(|n| !n.starts_with("system."))
        .collect())
}

/// One collection → a [`TableInfo`] with a scan-free row estimate and no columns (schemaless).
fn introspect(session: &MongoSession, collection: &str) -> Result<TableInfo> {
    let count = session
        .block_on(async {
            session
                .client()
                .database(session.db())
                .collection::<Document>(collection)
                .estimated_document_count()
                .await
        })
        .unwrap_or(0);
    Ok(TableInfo {
        cdc_capture_instance: None,
        hidden: false,
        cdc_unmineable: None,
        density: None,
        schema: session.db().to_string(),
        table: collection.to_string(),
        row_estimate: i64::try_from(count).unwrap_or(0),
        total_bytes: None,
        columns: Vec::new(),
    })
}

/// Read one collection; a `--schema` is refused, since a collection has none.
fn introspect_table(req: &init::TableRequest<'_>) -> Result<TableInfo> {
    reject_schema(req.schema_flag)?;
    let conn = connect(req.url, req.tls)?;
    introspect(&conn, req.table)
}

/// Read every collection of the URL's database the filter keeps; a `--schema` is refused.
fn scan(req: &init::ScanRequest<'_>, _unreadable: &mut Vec<String>) -> Result<Vec<TableInfo>> {
    reject_schema(req.schema)?;
    let conn = connect(req.url, req.tls)?;
    let names = init::retain_filtered(init::catalog_order(list_tables(&conn)?), req.filter);
    let mut out = Vec::with_capacity(names.len());
    for n in names {
        out.push(introspect(&conn, &n)?);
    }
    Ok(out)
}

/// The scope a schema scan reports: the URL's database, `(default)` when it names none.
fn schema_scope(url: &str, _schema: Option<&str>) -> Result<String> {
    let db = url
        .split_once("://")
        .and_then(|(_, rest)| rest.split('/').nth(1))
        .map(|seg| seg.split('?').next().unwrap_or(seg))
        .filter(|s| !s.is_empty())
        .unwrap_or("(default)");
    Ok(format!("MongoDB database \"{db}\""))
}

/// The scope a single-table discovery reports.
fn table_scope(info: &TableInfo) -> String {
    format!("collection {}", info.table)
}

/// MongoDB has no schema namespace (collections live directly in a database), so an explicit `--schema` cannot be honoured.
fn reject_schema(schema_flag: Option<&str>) -> Result<()> {
    if schema_flag.map(str::trim).is_some_and(|s| !s.is_empty()) {
        crate::rivet_bail!(
            crate::error::codes::CLI_OPTION_UNSUPPORTED,
            "init: --schema is not supported for MongoDB — a collection has no schema \
             namespace. Put the database in the connection URL instead (mongodb://…/<db>)."
        );
    }
    Ok(())
}

/// What `rivet init` reads from and writes for MongoDB.
pub(super) fn answers() -> init::InitEngine {
    init::InitEngine {
        introspect_table,
        scan,
        schema_scope,
        table_scope,
        header_names_schema: true,
        relation_names_schema: false,
        path_names_schema: false,
        unquoted: init::Unquoted::AsWritten,
        cdc_baseline: init::CdcBaseline::Snapshot,
        cdc_stream: init::CdcStream::ChangeStream,
        full_reads_table: true,
        table_only: true,
        standby_drains_unbounded: false,
        wide_rows_one_worker: false,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn reject_mongo_schema_refuses_explicit_schema_but_allows_absent() {
        assert!(crate::source::mongo::init::reject_schema(Some("mydb")).is_err());
        assert!(crate::source::mongo::init::reject_schema(Some("  ")).is_ok());
        assert!(crate::source::mongo::init::reject_schema(None).is_ok());
        let err = crate::source::mongo::init::reject_schema(Some("mydb"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("not supported for MongoDB"), "got: {err}");
    }
}

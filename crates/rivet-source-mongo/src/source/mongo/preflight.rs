//! MongoDB preflight probe for `rivet check` / `rivet plan`.

use crate::config::ExportConfig;
use crate::error::Result;
use crate::source::mongo;
use crate::source::preflight::{ExportProbe, ProbeFacts, ProbedSource, Reading};

/// MongoDB's preflight probe: each export is read over connections of its own.
struct MongoProbe<'a>(ProbedSource<'a>);

/// The probe of `source`, which connects at the first export.
pub(super) fn open(source: ProbedSource<'_>) -> Box<dyn ExportProbe + '_> {
    Box::new(MongoProbe(source))
}

/// The collection a batch export reads; `None` for a CDC stream, which may capture a collection before its first write.
fn batch_collection(export: &ExportConfig) -> Option<&str> {
    export.table.as_deref().filter(|_| {
        export.mode != crate::config::ExportMode::Cdc
            && seeded!("plan-sealed-over-unreadable-source", false, true)
    })
}

impl ExportProbe for MongoProbe<'_> {
    fn facts(&mut self, export: &ExportConfig) -> Result<ProbeFacts> {
        let ProbedSource {
            url, tls, mongo, ..
        } = self.0;
        if let Some(collection) = batch_collection(export) {
            mongo::MongoSession::connect(url, tls)?.require_collection(collection)?;
        }
        let row_estimate = export
            .table
            .as_deref()
            .and_then(|coll| mongo::estimated_count(url, tls, coll));
        let page_size = mongo.and_then(|m| m.page_size);
        Ok(ProbeFacts {
            reading: Reading::WholeCollection { page_size },
            auto_pk: None,
            row_estimate,
            avg_row_bytes: None,
            range_min: None,
            range_max: None,
            scan_type: Some("collection scan (full)".to_string()),
            plan_uses_index: page_size.is_some(),
            catalog_index: None,
            db_max_connections: mongo::max_connections(url, tls),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::config::ExportMode;
    use crate::source::mongo::preflight::batch_collection;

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
}

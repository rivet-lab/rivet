//! MongoDB preflight probe for `rivet check` / `rivet plan`.

use crate::config::ExportConfig;
use crate::error::Result;
use crate::source::Source;
use crate::source::mongo::{MongoSession, MongoSource};
use crate::source::preflight::{ExportProbe, ProbeFacts, ProbedSource, Reading};

/// MongoDB's preflight probe: every export is asked about over one session.
struct MongoProbe<'a> {
    source: ProbedSource<'a>,
    src: Option<MongoSource>,
}

impl MongoProbe<'_> {
    /// The session of this probe, opened by the first question.
    fn session(&mut self) -> Result<&MongoSession> {
        if seeded!("mongo-check-session-per-export", true, false) {
            self.src = None;
        }
        let link = self.source.link;
        let src = match self.src.take().or_else(|| link.kept_as()) {
            Some(src) => src,
            None => MongoSource::connect(link.url, link.tls, self.source.mongo)?,
        };
        Ok(&self.src.insert(src).session)
    }
}

/// The probe of `source`, which connects at the first export.
pub(super) fn open(source: ProbedSource<'_>) -> Box<dyn ExportProbe + '_> {
    Box::new(MongoProbe { source, src: None })
}

/// The collection a batch export reads; `None` for a CDC stream, whose collections its admission asks for.
fn batch_collection(export: &ExportConfig) -> Option<&str> {
    export.table.as_deref().filter(|_| {
        export.mode != crate::config::ExportMode::Cdc
            && seeded!("plan-sealed-over-unreadable-source", false, true)
    })
}

/// Whether a batch export reads a `query:`, whose collection the read itself asks for.
fn reads_a_query(export: &ExportConfig) -> bool {
    export.mode != crate::config::ExportMode::Cdc
        && export.table.is_none()
        && !seeded!("mongo-check-passes-an-unopened-query", true, false)
}

impl ExportProbe for MongoProbe<'_> {
    fn facts(&mut self, export: &ExportConfig) -> Result<ProbeFacts> {
        let page_size = self.source.mongo.and_then(|m| m.page_size);
        let session = match batch_collection(export) {
            Some(collection) => {
                let session = self.session()?;
                session.require_collection(collection)?;
                Some(session)
            }
            None if reads_a_query(export) => Some(self.session()?),
            None => self.session().ok(),
        };
        let row_estimate = session.and_then(|s| s.estimated_count(export.table.as_deref()?));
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
            db_max_connections: session.and_then(MongoSession::available_connections),
        })
    }

    fn into_source(self: Box<Self>) -> Option<Box<dyn Source>> {
        self.src.map(|src| -> Box<dyn Source> { Box::new(src) })
    }
}

#[cfg(test)]
mod tests {
    use crate::config::ExportMode;
    use crate::source::mongo::preflight::{batch_collection, reads_a_query};

    /// The probe asks for a batch export's collection only; a CDC stream's is asked for by its admission.
    #[test]
    fn only_a_batch_export_requires_its_collection() {
        let mut e = crate::config::sample_export("e");
        e.table = Some("orders".into());
        e.mode = ExportMode::Full;
        assert_eq!(batch_collection(&e), Some("orders"));
        assert!(!reads_a_query(&e));
        e.mode = ExportMode::Cdc;
        assert_eq!(batch_collection(&e), None);
        e.mode = ExportMode::Full;
        e.table = None;
        assert_eq!(batch_collection(&e), None);
        assert!(reads_a_query(&e), "its source is opened all the same");
        e.mode = ExportMode::Cdc;
        assert!(!reads_a_query(&e));
    }
}

use crate::error::Result;
use crate::error::codes;
use crate::journal::RunJournal;
use crate::scalar::to_i64;
use anyhow::OrCode as _;

use crate::state::StateStore;

/// The journals of the runs.
pub struct Journals<'a> {
    pub(super) store: &'a StateStore,
}

impl Journals<'_> {
    /// Persist a completed `RunJournal` to the state DB.
    pub fn store_journal(&self, journal: &RunJournal) -> Result<()> {
        let json = serde_json::to_string(journal).or_code(&codes::INTERNAL_STATE_INVARIANT)?;
        let now = chrono::Utc::now().to_rfc3339();
        self.store.db.execute(
            "INSERT INTO run_journal (run_id, export_name, finished_at, journal_json)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (run_id) DO UPDATE SET
                 export_name  = excluded.export_name,
                 finished_at  = excluded.finished_at,
                 journal_json = excluded.journal_json",
            &[
                journal.run_id.as_str().into(),
                journal.export_name.as_str().into(),
                now.into(),
                json.into(),
            ],
        )?;
        Ok(())
    }

    /// Load a journal by `run_id`.
    pub fn load_journal(&self, run_id: &str) -> Result<Option<RunJournal>> {
        let json = self.store.db.query_opt(
            "SELECT journal_json FROM run_journal WHERE run_id = ?1",
            &[run_id.into()],
            |r| r.text(0),
        )?;
        Ok(match json {
            Some(s) => Some(serde_json::from_str(&s).or_code(&codes::STATE_RECORD_UNREADABLE)?),
            None => None,
        })
    }

    /// Return the most recent `limit` journal entries for an export, newest first.
    pub fn recent_journals(&self, export_name: &str, limit: usize) -> Result<Vec<RunJournal>> {
        let jsons = self.store.db.query(
            "SELECT journal_json FROM run_journal
             WHERE export_name = ?1
             ORDER BY finished_at DESC
             LIMIT ?2",
            &[export_name.into(), to_i64(limit).into()],
            |r| r.text(0),
        )?;
        jsons
            .iter()
            .map(|j| serde_json::from_str::<RunJournal>(j).or_code(&codes::STATE_RECORD_UNREADABLE))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use crate::journal::{RunEvent, RunJournal};
    use crate::state::StateStore;

    fn make_journal(run_id: &str, export: &str) -> RunJournal {
        let mut j = RunJournal::new(run_id, export);
        j.record(RunEvent::FileWritten {
            file_name: "part0.parquet".into(),
            rows: 1_000,
            bytes: 65_536,
            part_index: 0,
        });
        j.record(RunEvent::RunCompleted {
            status: "success".into(),
            error_message: None,
            duration_ms: 420,
        });
        j
    }

    #[test]
    fn store_and_load_roundtrip() {
        let store = StateStore::open_in_memory().unwrap();
        let j = make_journal("run_abc_001", "orders");
        store.journals().store_journal(&j).unwrap();

        let loaded = store
            .journals()
            .load_journal("run_abc_001")
            .unwrap()
            .unwrap();
        assert_eq!(loaded.run_id, "run_abc_001");
        assert_eq!(loaded.export_name, "orders");
        assert_eq!(loaded.entries.len(), 2);
        assert!(matches!(
            loaded.entries[0].event,
            RunEvent::FileWritten { rows: 1_000, .. }
        ));
        assert!(matches!(
            loaded.entries[1].event,
            RunEvent::RunCompleted { ref status, .. } if status == "success"
        ));
    }

    #[test]
    fn load_missing_returns_none() {
        let store = StateStore::open_in_memory().unwrap();
        assert!(
            store
                .journals()
                .load_journal("nonexistent")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn store_is_idempotent_on_same_run_id() {
        let store = StateStore::open_in_memory().unwrap();
        let j = make_journal("run_idem", "payments");
        store.journals().store_journal(&j).unwrap();
        store.journals().store_journal(&j).unwrap();

        let loaded = store.journals().load_journal("run_idem").unwrap().unwrap();
        assert_eq!(loaded.entries.len(), 2);
    }

    #[test]
    fn recent_journals_returns_newest_first() {
        let store = StateStore::open_in_memory().unwrap();
        for i in 1..=3_u32 {
            std::thread::sleep(std::time::Duration::from_millis(2));
            store
                .journals()
                .store_journal(&make_journal(&format!("run_{i:03}"), "events"))
                .unwrap();
        }

        let recent = store.journals().recent_journals("events", 2).unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].run_id, "run_003");
        assert_eq!(recent[1].run_id, "run_002");
    }
}

use crate::error::Result;

use super::StateStore;

/// What `rewind_cursor` changed: the cursor the export held and the interrupted run it abandoned, with that run's resume owner.
#[derive(Debug, PartialEq, Eq)]
pub struct Rewound {
    pub was: Option<String>,
    pub resume: Option<(String, Option<String>)>,
}

/// The `run_status` value of a delivering run whose parts are gone and whose cursor range was read again.
pub const REWOUND: &str = "rewound";

impl StateStore {
    /// Move the cursor of `export` on `source` to `to`, abandon an interrupted run's resume anchor (its next run would continue from its own pages, not the cursor) and mark `run_id` rewound, in one transaction; `None` when the export holds no row for that source.
    pub fn rewind_cursor(
        &self,
        export: &str,
        source: &str,
        run_id: &str,
        to: Option<&str>,
    ) -> Result<Option<Rewound>> {
        self.transaction(|| {
            self.claim_legacy_row(export, source)?;
            let held = self.query_opt(
                "SELECT last_cursor_value, resume_run_id, resume_owner FROM export_state \
                 WHERE export_name = ?1 AND prefix = ?2",
                &[export.into(), source.into()],
                |r| (r.opt_text(0), r.opt_text(1), r.opt_text(2)),
            )?;
            let Some((was, resume_run, owner)) = held else {
                return Ok(None);
            };
            self.execute(
                "UPDATE export_state SET last_cursor_value = ?3, resume_run_id = NULL, \
                 resume_owner = NULL WHERE export_name = ?1 AND prefix = ?2",
                &[export.into(), source.into(), to.into()],
            )?;
            self.execute(
                "UPDATE run_status SET status = ?2 WHERE run_id = ?1 AND status = 'success'",
                &[run_id.into(), REWOUND.into()],
            )?;
            Ok(Some(Rewound {
                was,
                resume: resume_run.map(|run| (run, owner)),
            }))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store_with_a_delivery(cursor: &str) -> StateStore {
        let s = StateStore::open_in_memory().unwrap();
        s.execute(
            "INSERT INTO export_state (export_name, prefix, last_cursor_value, cursor_column, stream) \
             VALUES ('orders', 'pg', ?1, 'id', 'orders')",
            &[cursor.into()],
        )
        .unwrap();
        s.begin_run("r1", "orders", "file:///out", "2026-12-05T00:00:00Z")
            .unwrap();
        s.finish_run("r1", "success", "2026-12-05T00:00:01Z")
            .unwrap();
        s
    }

    fn held(s: &StateStore) -> (Option<String>, String, String) {
        let cursor = s
            .query_opt(
                "SELECT last_cursor_value, cursor_column, stream FROM export_state \
                 WHERE export_name = 'orders'",
                &[],
                |r| (r.opt_text(0), r.text(1), r.text(2)),
            )
            .unwrap()
            .unwrap();
        (cursor.0, cursor.1, cursor.2)
    }

    /// The cursor moves, the run is marked, and the identity columns stay.
    #[test]
    fn a_rewind_moves_only_the_cursor_and_marks_the_run() {
        let s = store_with_a_delivery("45");
        let done = s.rewind_cursor("orders", "pg", "r1", Some("40")).unwrap();
        assert_eq!(
            done,
            Some(Rewound {
                was: Some("45".into()),
                resume: None,
            })
        );
        assert_eq!(held(&s), (Some("40".into()), "id".into(), "orders".into()));
        assert_eq!(s.run_status_of("r1").unwrap().as_deref(), Some(REWOUND));
        assert_eq!(
            s.newest_delivering_run("orders", "file:///out").unwrap(),
            None
        );
    }

    /// A low bound of `None` stores no cursor: the next run starts over.
    #[test]
    fn a_rewind_to_no_bound_clears_the_cursor() {
        let s = store_with_a_delivery("45");
        s.rewind_cursor("orders", "pg", "r1", None).unwrap();
        assert_eq!(held(&s).0, None);
    }

    /// Another source's row, and an export with no row, are not touched.
    #[test]
    fn a_rewind_of_another_source_changes_nothing() {
        let s = store_with_a_delivery("45");
        assert_eq!(
            s.rewind_cursor("orders", "other", "r1", Some("1")).unwrap(),
            None
        );
        assert_eq!(held(&s).0.as_deref(), Some("45"));
        assert_eq!(s.run_status_of("r1").unwrap().as_deref(), Some("success"));
    }

    /// An interrupted run's resume anchor is abandoned with the move, and reported for the undo.
    #[test]
    fn a_rewind_abandons_an_interrupted_runs_anchor() {
        let s = store_with_a_delivery("45");
        s.execute(
            "UPDATE export_state SET resume_run_id = 'r2', resume_owner = 'keyset' WHERE export_name = 'orders'",
            &[],
        )
        .unwrap();
        let done = s
            .rewind_cursor("orders", "pg", "r1", Some("40"))
            .unwrap()
            .unwrap();
        assert_eq!(done.resume, Some(("r2".into(), Some("keyset".into()))));
        assert_eq!(s.get_resume_run_id("orders", "pg").unwrap(), None);
    }
}

use crate::error::Result;
use crate::sql::Sighting;
use crate::state::cursor;
use anyhow::OrCode as _;

use crate::state::run_status_store::{RunScope, RunTable};
use crate::state::{ProgressKey, StateStore};

/// Whether `table` is none of the `captured` tables (a bare name may be the qualified one).
pub fn joins_capture(captured: &[String], table: &str) -> bool {
    captured.iter().all(|c| cursor::streams_differ(c, table))
}

/// What the catalog told of a table as its row holds it: the number alone where its log is not read.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
enum Kept {
    Number(String),
    Seen(Sighting),
}

impl Kept {
    /// `seen` as the row holds it.
    fn of(seen: &Sighting) -> Self {
        match &seen.log {
            Some(_) => Self::Seen(seen.clone()),
            None => Self::Number(seen.number.clone()),
        }
    }

    /// What the catalog told.
    fn seen(self) -> Sighting {
        match self {
            Self::Number(number) => Sighting { number, log: None },
            Self::Seen(seen) => seen,
        }
    }
}

/// The text a row holds of what the catalog told of each table.
fn kept_text(seen: &std::collections::BTreeMap<String, Sighting>) -> Result<String> {
    let kept: std::collections::BTreeMap<&String, Kept> = seen
        .iter()
        .map(|(table, seen)| (table, Kept::of(seen)))
        .collect();
    serde_json::to_string(&kept).or_code(&crate::error::codes::INTERNAL_STATE_INVARIANT)
}

/// What the store knows of the baselines of a change stream.
pub struct BaselineLog<'a> {
    pub(super) store: &'a StateStore,
}

impl BaselineLog<'_> {
    /// Record that `cdc.initial: snapshot`'s backfill for `(export_name, table_name)` completed, on run `run_id`.
    pub fn mark_snapshot_done(
        &self,
        export_name: &str,
        table_name: &str,
        prefix: &str,
        run_id: &str,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        self.store.db.execute(
            "INSERT INTO cdc_snapshot (export_name, table_name, prefix, run_id, completed_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (export_name, table_name, prefix) DO UPDATE SET
                 run_id       = excluded.run_id,
                 completed_at = excluded.completed_at",
            &[
                export_name.into(),
                table_name.into(),
                prefix.into(),
                run_id.into(),
                now.into(),
            ],
        )?;
        Ok(())
    }

    /// Whether `(export_name, table_name)`'s baseline under `prefix` has completed per the state DB.
    pub fn snapshot_done(&self, export_name: &str, table_name: &str, prefix: &str) -> Result<bool> {
        Ok(self
            .store
            .db
            .query_opt(
                "SELECT COUNT(*) FROM cdc_snapshot
                 WHERE export_name = ?1 AND table_name = ?2 AND (prefix = ?3 OR prefix = '')",
                &[export_name.into(), table_name.into(), prefix.into()],
                |r| r.i64(0),
            )?
            .unwrap_or(0)
            > 0)
    }

    /// Give a baseline recorded before destinations were to `prefix`, where `(export_name, table_name)` streams now, so that it answers for no other one.
    pub fn claim_unplaced(&self, export_name: &str, table_name: &str, prefix: &str) -> Result<()> {
        let key = [export_name.into(), table_name.into(), prefix.into()];
        self.store.db.transaction(|| {
            self.store.db.execute(
                "UPDATE cdc_snapshot SET prefix = ?3 \
                 WHERE export_name = ?1 AND table_name = ?2 AND prefix = '' \
                 AND NOT EXISTS (SELECT 1 FROM cdc_snapshot \
                                 WHERE export_name = ?1 AND table_name = ?2 AND prefix = ?3)",
                &key,
            )?;
            self.store.db.execute(
                "DELETE FROM cdc_snapshot \
                 WHERE export_name = ?1 AND table_name = ?2 AND prefix = '' AND ?3 <> ''",
                &key,
            )
        })?;
        Ok(())
    }

    /// The run that recorded `(export_name, table_name)`'s baseline under `prefix`.
    pub fn snapshot_run_id(
        &self,
        export_name: &str,
        table_name: &str,
        prefix: &str,
    ) -> Result<Option<String>> {
        Ok(self
            .store
            .db
            .query_opt(
                "SELECT run_id FROM cdc_snapshot
                 WHERE export_name = ?1 AND table_name = ?2 AND prefix = ?3",
                &[export_name.into(), table_name.into(), prefix.into()],
                |r| r.opt_text(0),
            )?
            .flatten())
    }

    /// The tables the CDC stream of `key` captured into `destination` on its last run.
    pub fn captured_tables(
        &self,
        key: &ProgressKey,
        destination: &str,
    ) -> Result<Option<Vec<String>>> {
        let row = self.store.db.query_opt(
            "SELECT stream, destination FROM export_state WHERE export_name = ?1 AND prefix = ?2",
            &[key.export_name.as_str().into(), key.source.as_str().into()],
            |r| (r.opt_text(0), r.opt_text(1)),
        )?;
        Ok(match row {
            Some((Some(stream), Some(dest))) if dest == destination => {
                serde_json::from_str(&stream).ok()
            }
            _ => None,
        })
    }

    /// What the catalog told of each table the CDC stream of `key` read into `destination`, empty when nothing is recorded of them; `None` when the capture itself is not recorded.
    pub fn captured_numbers(
        &self,
        key: &ProgressKey,
        destination: &str,
    ) -> Result<Option<std::collections::BTreeMap<String, Sighting>>> {
        let row = self.store.db.query_opt(
            "SELECT population FROM export_state \
             WHERE export_name = ?1 AND prefix = ?2 AND destination = ?3",
            &[
                key.export_name.as_str().into(),
                key.source.as_str().into(),
                destination.into(),
            ],
            |r| r.opt_text(0),
        )?;
        Ok(row.map(|held| {
            let kept: Option<std::collections::BTreeMap<String, Kept>> =
                held.and_then(|t| serde_json::from_str(&t).ok());
            let seen = kept.unwrap_or_default().into_iter();
            seen.map(|(table, kept)| (table, kept.seen())).collect()
        }))
    }

    /// Record `numbers` as the tables the stream of `key` reads into `destination`; a stream whose capture is not recorded keeps none.
    pub fn record_captured_numbers(
        &self,
        key: &ProgressKey,
        destination: &str,
        numbers: &std::collections::BTreeMap<String, Sighting>,
    ) -> Result<()> {
        self.store.db.execute(
            "UPDATE export_state SET population = ?4 \
             WHERE export_name = ?1 AND prefix = ?2 AND destination = ?3 AND stream = ?5",
            &[
                key.export_name.as_str().into(),
                key.source.as_str().into(),
                destination.into(),
                kept_text(numbers)?.into(),
                key.stream.as_str().into(),
            ],
        )?;
        Ok(())
    }

    /// Whether the state DB holds a delivery of the CDC export of `scope`: a snapshot or a part its source's runs logged.
    pub fn cdc_delivery_recorded(&self, scope: RunScope<'_>) -> Result<bool> {
        let (snapshots, mut params) =
            self.store
                .runs()
                .drop_other_sources(RunTable::CdcSnapshots, scope, 2)?;
        let (files, others) =
            self.store
                .runs()
                .drop_other_sources(RunTable::Files, scope, 2 + params.len())?;
        params.insert(0, scope.export.into());
        params.extend(others);
        Ok(self
            .store
            .db
            .query_opt(
                &format!(
                    "SELECT (SELECT COUNT(*) FROM cdc_snapshot WHERE export_name = ?1{snapshots}) \
                          + (SELECT COUNT(*) FROM file_log WHERE export_name = ?1{files})"
                ),
                &params,
                |r| r.i64(0),
            )?
            .unwrap_or(0)
            > 0)
    }

    /// Forget the tables recorded for `key` into `destination`, leaving any other progress on the row, and a row a batch run wrote.
    pub fn forget_captured_tables(&self, key: &ProgressKey, destination: &str) -> Result<()> {
        self.store.db.execute(
            "UPDATE export_state SET stream = NULL, destination = NULL, population = NULL \
             WHERE export_name = ?1 AND prefix = ?2 AND destination = ?3 AND stream = ?4",
            &[
                key.export_name.as_str().into(),
                key.source.as_str().into(),
                destination.into(),
                key.stream.as_str().into(),
            ],
        )?;
        self.store.db.execute(
            "DELETE FROM export_state WHERE export_name = ?1 AND prefix = ?2 \
             AND stream IS NULL AND destination IS NULL AND last_cursor_value IS NULL \
             AND last_run_at IS NULL AND resume_run_id IS NULL AND cursor_column IS NULL \
             AND resume_owner IS NULL AND source_schema IS NULL AND population IS NULL",
            &[key.export_name.as_str().into(), key.source.as_str().into()],
        )?;
        Ok(())
    }

    /// Record the tables of `key` as what its CDC stream captures into `destination` from this run on.
    pub fn record_captured_tables(&self, key: &ProgressKey, destination: &str) -> Result<()> {
        self.record_capture(key, destination, &std::collections::BTreeMap::new())
    }

    /// [`Self::record_captured_tables`] with what the catalog told of them, in one statement; nothing told leaves what is recorded.
    pub fn record_capture(
        &self,
        key: &ProgressKey,
        destination: &str,
        seen: &std::collections::BTreeMap<String, Sighting>,
    ) -> Result<()> {
        let told = (!seen.is_empty()).then(|| kept_text(seen)).transpose()?;
        self.store.db.execute(
            "INSERT INTO export_state (export_name, prefix, stream, destination, population)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(export_name, prefix) DO UPDATE SET
                stream = excluded.stream,
                destination = excluded.destination,
                population = COALESCE(excluded.population, export_state.population)",
            &[
                key.export_name.as_str().into(),
                key.source.as_str().into(),
                key.stream.as_str().into(),
                destination.into(),
                told.into(),
            ],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::Sighting;
    use crate::state::cdc_snapshot_store::joins_capture;
    use crate::state::run_status_store::RunScope;
    use crate::state::{ProgressKey, StateStore};

    const P: &str = "b/cdc/customers/snapshot";

    #[test]
    fn snapshot_done_is_false_until_marked_then_true() {
        let s = StateStore::open_in_memory().unwrap();
        assert!(
            !s.baselines()
                .snapshot_done("customers", "customers", P)
                .unwrap()
        );
        s.baselines()
            .mark_snapshot_done("customers", "customers", P, "run_1")
            .unwrap();
        assert!(
            s.baselines()
                .snapshot_done("customers", "customers", P)
                .unwrap()
        );
        assert!(
            !s.baselines()
                .snapshot_done("customers", "orders", P)
                .unwrap()
        );
    }

    #[test]
    fn mark_snapshot_done_is_idempotent() {
        let s = StateStore::open_in_memory().unwrap();
        s.baselines()
            .mark_snapshot_done("e", "t", P, "run_1")
            .unwrap();
        s.baselines()
            .mark_snapshot_done("e", "t", P, "run_2")
            .unwrap();
        assert!(s.baselines().snapshot_done("e", "t", P).unwrap());
    }

    /// Two configs on one state DB, both exporting `users` into different destinations.
    #[test]
    fn a_same_named_export_on_another_prefix_has_its_own_baseline() {
        let s = StateStore::open_in_memory().unwrap();
        s.baselines()
            .mark_snapshot_done("users", "users", "b/pa/users/snapshot", "a1")
            .unwrap();
        assert!(
            !s.baselines()
                .snapshot_done("users", "users", "b/pb/users/snapshot")
                .unwrap()
        );
        s.baselines()
            .mark_snapshot_done("users", "users", "b/pb/users/snapshot", "b1")
            .unwrap();
        assert!(
            s.baselines()
                .snapshot_done("users", "users", "b/pa/users/snapshot")
                .unwrap()
        );
        assert!(
            s.baselines()
                .snapshot_done("users", "users", "b/pb/users/snapshot")
                .unwrap()
        );
    }

    /// A baseline of no folder goes to the folder that claims it, keeps that folder's own record, and touches no other table.
    #[test]
    fn an_unplaced_baseline_goes_to_the_folder_that_claims_it() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        for s in &stores {
            let e = format!("unplaced_{}", std::process::id());
            let b = s.baselines();
            let run_of = |folder: &str| b.snapshot_run_id(&e, "t", folder).unwrap();
            b.mark_snapshot_done(&e, "t", "", "old").unwrap();
            b.mark_snapshot_done(&e, "u", "", "old_u").unwrap();
            b.claim_unplaced(&e, "t", "").unwrap();
            assert_eq!(run_of("").as_deref(), Some("old"));
            b.claim_unplaced(&e, "t", "one").unwrap();
            assert_eq!(run_of("one").as_deref(), Some("old"));
            assert!(!b.snapshot_done(&e, "t", "two").unwrap());
            assert!(b.snapshot_done(&e, "u", "two").unwrap());
            b.mark_snapshot_done(&e, "t", "", "older").unwrap();
            b.claim_unplaced(&e, "t", "one").unwrap();
            assert_eq!(run_of("one").as_deref(), Some("old"));
            assert!(!b.snapshot_done(&e, "t", "two").unwrap());
        }
    }

    fn names(t: &[&str]) -> Vec<String> {
        t.iter().map(|t| t.to_string()).collect()
    }

    /// The captured set is what the last run recorded, for its own source and destination only.
    #[test]
    fn a_stream_remembers_the_tables_of_its_last_run_per_source_and_destination() {
        let s = StateStore::open_in_memory().unwrap();
        let key = |tables: &[&str]| ProgressKey::cdc("e", "pg://h/db", &names(tables));
        assert_eq!(
            s.baselines()
                .captured_tables(&key(&["a"]), "b/out")
                .unwrap(),
            None
        );
        s.baselines()
            .record_captured_tables(&key(&["b", "a,x"]), "b/out")
            .unwrap();
        assert_eq!(
            s.baselines()
                .captured_tables(&key(&["a"]), "b/out")
                .unwrap(),
            Some(names(&["a,x", "b"]))
        );
        assert_eq!(
            s.baselines()
                .captured_tables(&key(&["a"]), "b/other")
                .unwrap(),
            None
        );
        let elsewhere = ProgressKey::cdc("e", "pg://h/other", &names(&["a"]));
        assert_eq!(
            s.baselines().captured_tables(&elsewhere, "b/out").unwrap(),
            None
        );
        s.baselines()
            .record_captured_tables(&key(&["b"]), "b/out")
            .unwrap();
        assert_eq!(
            s.baselines()
                .captured_tables(&key(&["a"]), "b/out")
                .unwrap(),
            Some(names(&["b"]))
        );
    }

    /// A row a batch run of the same name wrote holds a relation, not a table set: nothing is known.
    #[test]
    fn a_stream_recorded_by_a_batch_run_is_not_a_captured_set() {
        let s = StateStore::open_in_memory().unwrap();
        let key = ProgressKey::cdc("e", "pg://h/db", &names(&["a"]));
        s.baselines().record_captured_tables(&key, "b/out").unwrap();
        s.db.execute("UPDATE export_state SET stream = 'public.a'", &[])
            .unwrap();
        assert_eq!(s.baselines().captured_tables(&key, "b/out").unwrap(), None);
    }

    /// Forgetting a stream's tables removes a bare row, keeps the progress another run wrote on the row, and leaves a batch run's relation alone.
    #[test]
    fn forgetting_the_captured_tables_removes_only_what_the_record_wrote() {
        let s = StateStore::open_in_memory().unwrap();
        let key = ProgressKey::cdc("e", "pg://h/db", &names(&["a"]));
        let rows = |s: &StateStore| {
            s.db.query_opt("SELECT COUNT(*) FROM export_state", &[], |r| r.i64(0))
                .unwrap()
                .unwrap()
        };
        s.baselines().record_captured_tables(&key, "b/out").unwrap();
        s.baselines().forget_captured_tables(&key, "b/out").unwrap();
        assert_eq!(
            (
                rows(&s),
                s.baselines().captured_tables(&key, "b/out").unwrap()
            ),
            (0, None)
        );

        s.baselines().record_captured_tables(&key, "b/out").unwrap();
        s.db.execute("UPDATE export_state SET last_cursor_value = '7'", &[])
            .unwrap();
        s.baselines().forget_captured_tables(&key, "b/out").unwrap();
        assert_eq!(
            (
                rows(&s),
                s.baselines().captured_tables(&key, "b/out").unwrap()
            ),
            (1, None)
        );

        let batch = StateStore::open_in_memory().unwrap();
        batch
            .baselines()
            .record_captured_tables(&key, "b/out")
            .unwrap();
        batch
            .db
            .execute("UPDATE export_state SET stream = 'public.a'", &[])
            .unwrap();
        batch
            .baselines()
            .forget_captured_tables(&key, "b/out")
            .unwrap();
        assert_eq!(rows(&batch), 1);

        let other = StateStore::open_in_memory().unwrap();
        other
            .baselines()
            .record_captured_tables(&key, "b/out")
            .unwrap();
        other
            .baselines()
            .forget_captured_tables(&key, "b/elsewhere")
            .unwrap();
        assert_eq!(
            other.baselines().captured_tables(&key, "b/out").unwrap(),
            Some(names(&["a"]))
        );
    }

    /// The numbers of the captured tables stay with the stream that recorded its capture, for its own tables and destination, and go when the capture is forgotten.
    #[test]
    fn a_stream_remembers_the_numbers_of_its_tables_until_the_capture_is_forgotten() {
        let s = StateStore::open_in_memory().unwrap();
        let key = |tables: &[&str]| ProgressKey::cdc("e", "pg://h/db", &names(tables));
        let seen = |number: &str, log: Option<&str>| Sighting {
            number: number.into(),
            log: log.map(str::to_string),
        };
        let one = std::collections::BTreeMap::from([
            ("a".to_string(), seen("16401", None)),
            ("b".to_string(), seen("2027-01-01T00:00:00Z", Some("b.1:4"))),
        ]);
        let none = std::collections::BTreeMap::new();
        let held = |out: &str| s.baselines().captured_numbers(&key(&["a"]), out).unwrap();
        let read = |out: &str| held(out).unwrap_or_default();
        s.baselines()
            .record_captured_numbers(&key(&["a"]), "b/out", &one)
            .unwrap();
        assert_eq!(held("b/out"), None, "no capture is recorded yet");
        s.baselines()
            .record_captured_tables(&key(&["a"]), "b/out")
            .unwrap();
        s.baselines()
            .record_captured_numbers(&key(&["a", "z"]), "b/out", &one)
            .unwrap();
        assert_eq!(
            held("b/out"),
            Some(none.clone()),
            "another table set is another stream"
        );
        s.baselines()
            .record_captured_numbers(&key(&["a"]), "b/out", &one)
            .unwrap();
        assert_eq!((read("b/out"), read("b/other")), (one, none.clone()));
        let two = std::collections::BTreeMap::from([("a".to_string(), seen("7", None))]);
        for (told, held) in [(&two, &two), (&none, &two)] {
            s.baselines()
                .record_capture(&key(&["a"]), "b/out", told)
                .unwrap();
            assert_eq!(&read("b/out"), held, "nothing told leaves what is recorded");
        }
        s.baselines()
            .forget_captured_tables(&key(&["a"]), "b/out")
            .unwrap();
        s.baselines()
            .record_captured_tables(&key(&["a"]), "b/out")
            .unwrap();
        assert_eq!(read("b/out"), none);
    }

    /// A finished baseline or a durable part of the export is a delivery; a captured set alone is not.
    #[test]
    fn a_baseline_or_a_durable_part_is_a_recorded_delivery() {
        let s = StateStore::open_in_memory().unwrap();
        assert!(
            !s.baselines()
                .cdc_delivery_recorded(RunScope::new("e", "pg://a/db"))
                .unwrap()
        );
        s.baselines()
            .record_captured_tables(&ProgressKey::cdc("e", "pg://h/db", &names(&["a"])), "b/out")
            .unwrap();
        assert!(
            !s.baselines()
                .cdc_delivery_recorded(RunScope::new("e", "pg://a/db"))
                .unwrap()
        );
        s.baselines()
            .mark_snapshot_done("e", "a", "b/out/snapshot", "r1")
            .unwrap();
        assert!(
            s.baselines()
                .cdc_delivery_recorded(RunScope::new("e", "pg://a/db"))
                .unwrap()
        );
        assert!(
            !s.baselines()
                .cdc_delivery_recorded(RunScope::new("other", "pg://a/db"))
                .unwrap()
        );
        let t = StateStore::open_in_memory().unwrap();
        t.parts()
            .record_file(crate::state::FilePart {
                run_id: "r1",
                export_name: "e",
                file_name: "cdc-0",
                rows: 1,
                bytes: 1,
                format: "parquet",
                compression: None,
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        assert!(
            t.baselines()
                .cdc_delivery_recorded(RunScope::new("e", "pg://a/db"))
                .unwrap()
        );
        assert!(
            !t.baselines()
                .cdc_delivery_recorded(RunScope::new("other", "pg://a/db"))
                .unwrap()
        );
    }

    #[test]
    fn a_table_joins_a_capture_that_names_it_in_no_spelling() {
        let captured = names(&["public.a", "b"]);
        assert!(!joins_capture(&captured, "a"));
        assert!(!joins_capture(&captured, "public.b"));
        assert!(!joins_capture(&captured, "b"));
        assert!(joins_capture(&captured, "c"));
        assert!(joins_capture(&captured, "xa"));
        assert!(joins_capture(&[], "a"));
    }

    /// A row recorded before v29 has no prefix: it stays "done" wherever asked, so an upgrade never re-baselines a stream that already has one.
    #[test]
    fn a_legacy_row_without_a_prefix_counts_for_every_prefix() {
        let s = StateStore::open_in_memory().unwrap();
        s.baselines()
            .mark_snapshot_done("orders", "orders", "", "old")
            .unwrap();
        assert!(
            s.baselines()
                .snapshot_done("orders", "orders", "b/anything/snapshot")
                .unwrap()
        );
    }
}

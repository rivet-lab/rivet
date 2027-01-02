//! The byte-shaping identity of a run (`run_shape`): what a run was opened with, checked before it is continued.

use std::collections::BTreeMap;

use crate::error::Result;

use crate::state::StateStore;
use crate::state::cursor::Progress;

/// What the shape field of a table's number in the source's catalog is named with, before the table.
const SOURCE_TABLE: &str = "source table ";

/// The shape field a run is opened with by a rivet whose page seeks compare in the key's own type.
const KEY_TYPED_SEEK: &str = "key-typed seek";

/// The shape field that holds the number the source's catalog gives `table`.
pub fn source_table_field(table: &str) -> String {
    format!("{SOURCE_TABLE}{table}")
}

/// The table whose number the shape field `name` holds, if it holds one.
pub(super) fn table_of_field(name: &str) -> Option<&str> {
    name.strip_prefix(SOURCE_TABLE)
}

/// The field that holds what the units of an unfinished run read; no plan has a setting of this name, so it is never compared.
const READ_COLUMNS: &str = "read_columns";

/// What shapes the bytes a run writes, one digest per field by the config key that sets it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunShape(BTreeMap<String, String>);

impl RunShape {
    /// A shape of the given digests; an empty shape names nothing and is never compared.
    pub fn new(fields: BTreeMap<String, String>) -> Self {
        Self(fields)
    }

    /// Whether the shape names no field.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The fields recorded in both shapes whose digests differ; a field only one side records is not compared.
    pub fn changed_from(&self, stored: &RunShape) -> Vec<&str> {
        self.0
            .iter()
            .filter(|(name, digest)| stored.0.get(*name).is_some_and(|was| was != *digest))
            .map(|(name, _)| name.as_str())
            .collect()
    }

    /// The names of the recorded fields.
    #[cfg(any(test, feature = "testkit"))]
    pub fn names(&self) -> std::collections::BTreeSet<String> {
        self.0.keys().cloned().collect()
    }

    /// The shape as recorded for a run this rivet opens: how it seeks and that it keeps the columns it reads are marked, and never compared.
    pub(super) fn opened(&self) -> RunShape {
        let mut fields = self.0.clone();
        if !fields.is_empty() {
            fields.insert(KEY_TYPED_SEEK.into(), "1".into());
            fields.insert(READ_COLUMNS.into(), String::new());
        }
        Self(fields)
    }

    fn to_json(&self) -> String {
        let digests = self.0.iter();
        serde_json::Value::from_iter(digests.map(|(name, digest)| (name.as_str(), digest.as_str())))
            .to_string()
    }

    fn from_json(json: &str) -> Option<Self> {
        serde_json::from_str(json).ok().map(Self)
    }
}

impl Progress<'_> {
    /// Record `shape` for `run_id` unless the run already has one: a resume keeps the shape the run was opened with.
    pub(super) fn record_run_shape(&self, run_id: &str, shape: &RunShape) -> Result<()> {
        if shape.is_empty() {
            return Ok(());
        }
        self.store.db.execute(
            "INSERT INTO run_shape (run_id, shape_json, recorded_at) VALUES (?1, ?2, ?3) \
             ON CONFLICT(run_id) DO NOTHING",
            &[
                run_id.into(),
                shape.to_json().into(),
                chrono::Utc::now().to_rfc3339().into(),
            ],
        )?;
        Ok(())
    }

    /// The shape `run_id` was opened with; `None` for a run opened before shapes were recorded.
    pub(super) fn stored_run_shape(&self, run_id: &str) -> Result<Option<RunShape>> {
        Ok(self
            .store
            .db
            .query_opt(
                "SELECT shape_json FROM run_shape WHERE run_id = ?1",
                &[run_id.into()],
                |r| r.text(0),
            )?
            .and_then(|json| RunShape::from_json(&json)))
    }

    /// Whether `run_id` was opened by a rivet whose page seeks compare in the key's own type.
    pub fn seeks_in_the_key_type(&self, run_id: &str) -> Result<bool> {
        let shape = self.stored_run_shape(run_id)?;
        Ok(shape.is_some_and(|s| s.0.contains_key(KEY_TYPED_SEEK)))
    }

    /// Forget the shape of `run_id`, as its run is abandoned or leaves nothing to resume.
    pub fn forget_run_shape(&self, run_id: &str) -> Result<()> {
        self.store
            .db
            .execute("DELETE FROM run_shape WHERE run_id = ?1", &[run_id.into()])?;
        Ok(())
    }

    /// The fields of `now` that differ from what `run_id` was opened with.
    pub(crate) fn run_shape_changes(
        &self,
        export_name: &str,
        run_id: &str,
        now: &RunShape,
    ) -> Result<Vec<String>> {
        if now.is_empty() {
            return Ok(Vec::new());
        }
        match self.stored_run_shape(run_id)? {
            Some(was) => Ok(now
                .changed_from(&was)
                .into_iter()
                .map(String::from)
                .collect()),
            None => {
                log::warn!(target: "rivet::state::run_shape",
                    "export '{export_name}': run {run_id} predates shape tracking — its settings \
                     are recorded as the ones in the config now, and a later edit of them is refused"
                );
                self.record_run_shape(run_id, now)?;
                Ok(Vec::new())
            }
        }
    }
}

/// What the units of one unfinished run read, kept beside its shape for a process that continues it: asked of the state once, then known.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadColumns {
    run_id: String,
    shape: Option<RunShape>,
    /// The columns [`Self::keep`] kept, empty before the first; `None` for a run an older version opened.
    pub kept: Option<String>,
}

impl ReadColumns {
    /// Those of the run `run_id`.
    pub fn of_run(store: &StateStore, run_id: &str) -> Result<Self> {
        let shape = store.progress().stored_run_shape(run_id)?;
        let kept = |RunShape(fields): &RunShape| fields.get(READ_COLUMNS).cloned();
        Ok(Self {
            run_id: run_id.to_string(),
            kept: shape.as_ref().and_then(kept),
            shape,
        })
    }

    /// Keep `columns`; a run without a shape is never continued and keeps none.
    pub fn keep(&mut self, store: &StateStore, columns: &str) -> Result<()> {
        let Some(RunShape(fields)) = &mut self.shape else {
            return Ok(());
        };
        self.kept = Some(columns.to_string());
        fields.insert(READ_COLUMNS.to_string(), columns.to_string());
        let shape = RunShape(fields.clone()).to_json();
        store.db.execute(
            "UPDATE run_shape SET shape_json = ?2 WHERE run_id = ?1",
            &[self.run_id.as_str().into(), shape.into()],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::run_shape::{ReadColumns, RunShape};

    fn shape(fields: &[(&str, &str)]) -> RunShape {
        RunShape::new(
            fields
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    /// The columns a run read are kept beside its shape, are no change of it, and go with it.
    #[test]
    fn a_run_opened_here_is_told_from_one_of_an_older_rivet() {
        let s = StateStore::open_in_memory().expect("in-memory state");
        let (progress, now) = (s.progress(), shape(&[("compression", "zstd")]));
        progress.record_run_shape("here", &now.opened()).unwrap();
        progress.record_run_shape("older", &now).unwrap();
        let of_run = |run| ReadColumns::of_run(&s, run).unwrap();
        assert_eq!(of_run("here").kept.as_deref(), Some(""));
        assert_eq!(of_run("older").kept.as_deref(), None);
        let changes = progress.run_shape_changes("e", "here", &now).unwrap();
        assert!(changes.is_empty(), "{changes:?}");
        assert!(RunShape::default().opened().is_empty());
    }

    #[test]
    fn the_columns_a_run_read_are_kept_with_its_shape() {
        let s = StateStore::open_in_memory().expect("in-memory state");
        let progress = s.progress();
        let of_run = || ReadColumns::of_run(&s, "r1").unwrap();
        of_run().keep(&s, "[1]").unwrap();
        assert_eq!(of_run().kept.as_deref(), None);
        let opened = shape(&[("compression", "zstd")]);
        progress.record_run_shape("r1", &opened).unwrap();
        for kept in ["[1]", "[1,2]"] {
            let mut told = of_run();
            told.keep(&s, kept).unwrap();
            assert_eq!((told.kept.as_deref(), &told), (Some(kept), &of_run()));
        }
        let changes = progress.run_shape_changes("e", "r1", &opened).unwrap();
        assert!(changes.is_empty(), "{changes:?}");
        progress.forget_run_shape("r1").unwrap();
        assert_eq!(of_run().kept.as_deref(), None);
    }

    #[test]
    fn an_empty_shape_is_never_recorded_so_the_run_still_adopts_its_first_real_shape() {
        let s = StateStore::open_in_memory().expect("in-memory state");
        s.progress()
            .record_run_shape("r1", &RunShape::default())
            .unwrap();
        assert_eq!(s.progress().stored_run_shape("r1").unwrap(), None);
        let (a, b) = (
            shape(&[("compression", "a")]),
            shape(&[("compression", "b")]),
        );
        assert_eq!(
            s.progress()
                .run_shape_changes("e", "r1", &RunShape::default())
                .unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            s.progress().run_shape_changes("e", "r1", &a).unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            s.progress().run_shape_changes("e", "r1", &b).unwrap(),
            vec!["compression"]
        );
    }

    /// A run opened here is marked with how it seeks; one adopted from before shapes were recorded is not, and neither is refused over it.
    #[test]
    fn only_a_run_opened_here_is_marked_as_seeking_in_the_key_type() {
        let s = StateStore::open_in_memory().expect("in-memory state");
        let (p, now) = (s.progress(), shape(&[("compression", "a")]));
        p.record_run_shape("here", &now.opened()).unwrap();
        for run in ["here", "older"] {
            let changes = p.run_shape_changes("e", run, &now).unwrap();
            assert!(changes.is_empty(), "{run}: {changes:?}");
            assert_eq!(p.seeks_in_the_key_type(run).unwrap(), run == "here");
        }
        assert!(RunShape::default().opened().is_empty());
    }

    #[test]
    fn a_field_only_one_side_records_is_not_compared() {
        let stored = shape(&[("compression", "a"), ("format", "p")]);
        let now = shape(&[("compression", "b"), ("columns", "x")]);
        assert_eq!(now.changed_from(&stored), vec!["compression"]);
        assert!(stored.changed_from(&stored).is_empty());
    }

    #[test]
    fn an_empty_shape_changes_nothing() {
        let stored = shape(&[("compression", "a")]);
        assert_eq!(
            RunShape::default().changed_from(&stored),
            Vec::<&str>::new()
        );
        assert_eq!(
            stored.changed_from(&RunShape::default()),
            Vec::<&str>::new()
        );
        assert_eq!(
            stored.changed_from(&shape(&[("compression", "b")])),
            vec!["compression"]
        );
    }

    #[test]
    fn a_recorded_shape_is_kept_by_the_next_record_and_compared_by_the_next_check() {
        let s = StateStore::open_in_memory().expect("in-memory state");
        let (a, b) = (
            shape(&[("compression", "a")]),
            shape(&[("compression", "b")]),
        );
        assert!(
            s.progress()
                .run_shape_changes("e", "r1", &a)
                .unwrap()
                .is_empty()
        );
        s.progress().record_run_shape("r1", &b).unwrap();
        assert_eq!(
            s.progress().stored_run_shape("r1").unwrap(),
            Some(a.clone())
        );
        assert_eq!(
            s.progress().run_shape_changes("e", "r1", &b).unwrap(),
            vec!["compression"]
        );
        assert!(
            s.progress()
                .run_shape_changes("e", "r1", &a)
                .unwrap()
                .is_empty()
        );
        s.progress().forget_run_shape("r1").unwrap();
        assert_eq!(s.progress().stored_run_shape("r1").unwrap(), None);
    }

    #[test]
    fn a_run_with_no_recorded_shape_adopts_the_first_one_it_meets() {
        let s = StateStore::open_in_memory().expect("in-memory state");
        let (a, b) = (shape(&[("columns", "a")]), shape(&[("columns", "b")]));
        assert!(
            s.progress()
                .run_shape_changes("e", "legacy", &a)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            s.progress().run_shape_changes("e", "legacy", &b).unwrap(),
            vec!["columns"]
        );
    }
}

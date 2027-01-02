use crate::error::Result;
use crate::error::codes;
use anyhow::OrCode as _;

use crate::state::StateStore;

/// One column in a schema snapshot.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SchemaColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
    /// The one value the source holds in every row older than this column, as the stream reads its cell; `None` when those rows are NULL or no stream read them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill: Option<serde_json::Value>,
    /// What the source's catalog held of the column when it was recorded; `None` where it keeps nothing that outlives a rename, and in a snapshot of an older rivet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark: Option<CatalogMark>,
}

/// A column in the source's catalog, whatever its name.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CatalogMark {
    /// The number the catalog gives the column for as long as it lives.
    pub number: i64,
    /// Changes whenever the definition of the column is altered.
    pub definition: String,
    /// Changes whenever the rows of the table are written anew.
    pub rows: String,
    /// What tells an altered column from its neighbours; `None` where `definition` alone does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signs: Option<crate::types::ColumnSigns>,
}

impl CatalogMark {
    /// The mark of a column known by its `number` alone.
    pub fn numbered(number: i64) -> Self {
        Self {
            number,
            definition: String::new(),
            rows: String::new(),
            signs: None,
        }
    }
}

/// Compute the canonical schema fingerprint for a set of columns.
pub fn schema_fingerprint(columns: &[SchemaColumn]) -> String {
    use xxhash_rust::xxh3::Xxh3;

    let mut sorted: Vec<&SchemaColumn> = columns.iter().collect();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));

    let mut h = Xxh3::new();
    for c in &sorted {
        h.update(c.name.as_bytes());
        h.update(b"\t");
        h.update(c.data_type.as_bytes());
        h.update(b"\n");
    }
    format!("xxh3:{:016x}", h.digest())
}

/// Convert the dest-facing Arrow schema into the `Vec<SchemaColumn>` the trust contract uses.
pub fn arrow_schema_to_columns(schema: &arrow::datatypes::Schema) -> Vec<SchemaColumn> {
    schema
        .fields()
        .iter()
        .map(|f| SchemaColumn {
            name: f.name().clone(),
            data_type: format!("{:?}", f.data_type()),
            fill: None,
            mark: None,
        })
        .collect()
}

/// Diff between two schema snapshots.
#[derive(Debug)]
pub struct SchemaChange {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub type_changed: Vec<(String, String, String)>,
}

impl SchemaChange {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.type_changed.is_empty()
    }
}

/// Baselines a run observed but has not stored: they reach `export_schema` only when the run ends clean.
#[derive(Debug, Clone, Default)]
pub struct PendingBaselines {
    held: std::collections::BTreeMap<String, Vec<SchemaColumn>>,
    /// The stored baselines whose types an older rivet named otherwise, under today's names.
    relabelled: std::collections::BTreeMap<String, Vec<SchemaColumn>>,
    /// What the state holds for the keys [`Self::learn`] and [`Self::recall`] asked for.
    known: std::collections::BTreeMap<String, Option<Vec<SchemaColumn>>>,
    /// The source and destination whose baselines these are; empty when the keys name them already.
    place: String,
}

impl PendingBaselines {
    /// The baselines of what reads `source` and delivers to `destination`, apart from those of another config's export of one name.
    pub fn of(source: &str, destination: &str) -> Self {
        Self {
            held: Default::default(),
            relabelled: Default::default(),
            known: Default::default(),
            place: seeded!(
                "schema-baseline-shared-by-name",
                String::new(),
                format!("#at {source} {destination}")
            ),
        }
    }

    /// The key `export_schema` and `export_shape` hold the baseline of `key` under.
    pub fn stored_key(&self, key: &str) -> String {
        format!("{key}{}", self.place)
    }

    /// The baseline stored for `key`, else the one a release up to 0.35 stored under the name alone.
    fn stored(&self, state: &StateStore, key: &str) -> Result<Option<Vec<SchemaColumn>>> {
        if let Some(known) = self.known.get(key) {
            return Ok(known.clone());
        }
        match state.schemas().get_stored_schema(&self.stored_key(key))? {
            Some(columns) => Ok(Some(columns)),
            None => state.schemas().get_stored_schema(key),
        }
    }

    /// Read the stored baselines of two keys in one question to the state, which is not asked for them again.
    pub fn learn(&mut self, state: &StateStore, keys: [&str; 2]) -> Result<()> {
        let [a, b] = keys.map(|key| self.stored_key(key));
        let [stored_a, stored_b, plain_a, plain_b] =
            (state.schemas()).get_stored_schemas([&a, &b, keys[0], keys[1]])?;
        self.known.insert(keys[0].into(), stored_a.or(plain_a));
        self.known.insert(keys[1].into(), stored_b.or(plain_b));
        Ok(())
    }

    /// Store `columns` as the baseline of `key` at once.
    pub fn store(&mut self, state: &StateStore, key: &str, columns: &[SchemaColumn]) -> Result<()> {
        state
            .schemas()
            .store_schema(&self.stored_key(key), columns)?;
        self.known.insert(key.into(), Some(columns.to_vec()));
        Ok(())
    }

    /// Store `columns` as the baseline of `key` when there is none yet.
    pub fn store_if_absent(
        &mut self,
        state: &StateStore,
        key: &str,
        columns: &[SchemaColumn],
    ) -> Result<()> {
        match self.stored(state, key)? {
            Some(_) => Ok(()),
            None => self.store(state, key, columns),
        }
    }

    /// The baseline a check judges against: this run's pending one, else the stored one.
    pub fn effective(&self, state: &StateStore, key: &str) -> Result<Option<Vec<SchemaColumn>>> {
        match self.held.get(key) {
            Some(cols) => Ok(Some(cols.clone())),
            None => self.stored(state, key),
        }
    }

    /// [`Self::effective`], which does not ask the state for `key` again.
    pub fn recall(&mut self, state: &StateStore, key: &str) -> Result<Option<Vec<SchemaColumn>>> {
        let found = self.effective(state, key)?;
        if !self.held.contains_key(key) {
            self.known.insert(key.to_string(), found.clone());
        }
        Ok(found)
    }

    /// The baseline in force, `None` when there is none or it cannot be read.
    pub fn in_force(&self, state: &StateStore, key: &str) -> Option<Vec<SchemaColumn>> {
        self.effective(state, key).ok().flatten()
    }

    /// Hold `columns` as the baseline of `key` until `commit`.
    pub fn set(&mut self, key: &str, columns: Vec<SchemaColumn>) {
        self.held.insert(key.to_string(), columns);
    }

    /// Hold `columns`, the stored baseline of `key` under the type names of this rivet: nothing the run found.
    pub fn relabel(&mut self, key: &str, columns: Vec<SchemaColumn>) {
        self.relabelled.insert(key.to_string(), columns.clone());
        self.set(key, columns);
    }

    /// Hold nothing the run found of `key`: the stored baseline stays, under the type names of this rivet.
    pub fn forget(&mut self, key: &str) {
        match self.relabelled.remove(key) {
            Some(columns) => self.set(key, columns),
            None => {
                self.held.remove(key);
            }
        }
    }

    /// Store every held baseline that is not the stored one already, a failure logged and not raised, then forget them.
    pub fn commit(&mut self, state: &StateStore) {
        for (key, columns) in std::mem::take(&mut self.held) {
            if matches!(self.known.get(&key), Some(Some(stored)) if *stored == columns) {
                continue;
            }
            if let Err(e) = self.store(state, &key, &columns) {
                log::warn!(target: "rivet::state::schema", "export '{key}': schema store update failed: {e:#}");
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }
}

/// The schema and the value shape an export had last, in `export_schema`.
pub struct Schemas<'a> {
    pub(super) store: &'a StateStore,
}

impl Schemas<'_> {
    pub fn get_stored_schema(&self, export_name: &str) -> Result<Option<Vec<SchemaColumn>>> {
        let mut json = self.store.db.query_kept(
            &["export_schema"],
            "SELECT columns_json FROM export_schema WHERE export_name = ?1",
            &[export_name.into()],
            |r| r.text(0),
        )?;
        Ok(match json.pop() {
            Some(s) => Some(serde_json::from_str(&s).or_code(&codes::STATE_RECORD_UNREADABLE)?),
            None => None,
        })
    }

    /// The stored schemas of four names, asked for at once.
    fn get_stored_schemas(&self, names: [&str; 4]) -> Result<[Option<Vec<SchemaColumn>>; 4]> {
        let rows = self.store.db.query(
            "SELECT export_name, columns_json FROM export_schema
             WHERE export_name IN (?1, ?2, ?3, ?4)",
            &names.map(Into::into),
            |r| (r.text(0), r.text(1)),
        )?;
        let mut found = std::collections::BTreeMap::new();
        for (name, json) in rows {
            let columns: Vec<SchemaColumn> =
                serde_json::from_str(&json).or_code(&codes::STATE_RECORD_UNREADABLE)?;
            found.insert(name, columns);
        }
        Ok(names.map(|name| found.get(name).cloned()))
    }

    pub fn store_schema(&self, export_name: &str, columns: &[SchemaColumn]) -> Result<()> {
        let json = serde_json::to_string(columns).or_code(&codes::INTERNAL_STATE_INVARIANT)?;
        let now = chrono::Utc::now().to_rfc3339();
        self.store.db.execute(
            "INSERT INTO export_schema (export_name, columns_json, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(export_name) DO UPDATE SET
                columns_json = excluded.columns_json,
                updated_at = excluded.updated_at",
            &[export_name.into(), json.into(), now.into()],
        )?;
        Ok(())
    }

    /// Forget the stored schema of `export_name`.
    pub fn forget_schema(&self, export_name: &str) -> Result<()> {
        self.store.db.execute(
            "DELETE FROM export_schema WHERE export_name = ?1",
            &[export_name.into()],
        )?;
        Ok(())
    }

    /// Detect structural drift versus the stored snapshot.
    pub fn detect_schema_change(
        &self,
        export_name: &str,
        current: &[SchemaColumn],
    ) -> Result<Option<SchemaChange>> {
        let Some(stored) = self.get_stored_schema(export_name)? else {
            self.store_schema(export_name, current)?;
            return Ok(None);
        };

        Ok(schema_change_between(&stored, current))
    }
}

/// The structural difference between a stored baseline and the columns a run observed, `None` when they match.
pub fn schema_change_between(
    stored: &[SchemaColumn],
    current: &[SchemaColumn],
) -> Option<SchemaChange> {
    let stored_map: std::collections::HashMap<&str, &str> = stored
        .iter()
        .map(|c| (c.name.as_str(), c.data_type.as_str()))
        .collect();
    let current_map: std::collections::HashMap<&str, &str> = current
        .iter()
        .map(|c| (c.name.as_str(), c.data_type.as_str()))
        .collect();

    let added: Vec<String> = current
        .iter()
        .filter(|c| !stored_map.contains_key(c.name.as_str()))
        .map(|c| format!("{} ({})", c.name, c.data_type))
        .collect();

    let removed: Vec<String> = stored
        .iter()
        .filter(|c| !current_map.contains_key(c.name.as_str()))
        .map(|c| c.name.clone())
        .collect();

    let type_changed: Vec<(String, String, String)> = current
        .iter()
        .filter_map(|c| {
            stored_map.get(c.name.as_str()).and_then(|old_type| {
                if *old_type == c.data_type.as_str() {
                    None
                } else {
                    Some((c.name.clone(), old_type.to_string(), c.data_type.clone()))
                }
            })
        })
        .collect();

    let change = SchemaChange {
        added,
        removed,
        type_changed,
    };
    (!change.is_empty()).then_some(change)
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::schema::{PendingBaselines, SchemaColumn, schema_fingerprint};

    fn store() -> StateStore {
        StateStore::open_in_memory().expect("in-memory store")
    }

    #[test]
    fn the_baseline_in_force_is_the_held_one_else_the_stored_one() {
        let st = store();
        let col = |ty: &str| {
            vec![SchemaColumn {
                name: "id".into(),
                data_type: ty.into(),
                fill: None,
                mark: None,
            }]
        };
        let mut pending = PendingBaselines::default();
        assert_eq!(pending.in_force(&st, "k"), None, "nothing held or stored");
        st.schemas().store_schema("k", &col("Int64")).unwrap();
        assert_eq!(pending.in_force(&st, "k"), Some(col("Int64")));
        pending.set("k", col("Utf8"));
        assert_eq!(pending.in_force(&st, "k"), Some(col("Utf8")));
        assert_eq!(pending.in_force(&st, "other"), None);
    }

    /// A held baseline equal to the learned one sends no write, and another one is stored.
    #[test]
    fn a_baseline_that_did_not_change_is_not_written_again() {
        let st = store();
        let col = |ty: &str| {
            vec![SchemaColumn {
                name: "id".into(),
                data_type: ty.into(),
                fill: None,
                mark: None,
            }]
        };
        st.schemas().store_schema("k", &col("Int64")).unwrap();
        let mut pending = PendingBaselines::default();
        pending.learn(&st, ["k", "none"]).unwrap();
        st.schemas().forget_schema("k").unwrap();
        for (held, stored) in [("Int64", None), ("Utf8", Some(col("Utf8")))] {
            pending.set("k", col(held));
            pending.commit(&st);
            let found = st.schemas().get_stored_schema("k").unwrap();
            assert_eq!(found, stored, "{held}");
        }
    }

    #[test]
    fn first_schema_stored_no_change() {
        let s = store();
        let cols = vec![
            SchemaColumn {
                name: "id".into(),
                data_type: "Int64".into(),
                fill: None,
                mark: None,
            },
            SchemaColumn {
                name: "name".into(),
                data_type: "Utf8".into(),
                fill: None,
                mark: None,
            },
        ];
        let change = s.schemas().detect_schema_change("orders", &cols).unwrap();
        assert!(change.is_none(), "first run should detect no change");
        assert!(s.schemas().get_stored_schema("orders").unwrap().is_some());
    }

    #[test]
    fn same_schema_no_change() {
        let s = store();
        let cols = vec![SchemaColumn {
            name: "id".into(),
            data_type: "Int64".into(),
            fill: None,
            mark: None,
        }];
        s.schemas().detect_schema_change("t", &cols).unwrap();
        let change = s.schemas().detect_schema_change("t", &cols).unwrap();
        assert!(change.is_none());
    }

    #[test]
    fn store_if_absent_preserves_the_drift_baseline() {
        let s = store();
        let v1 = vec![SchemaColumn {
            name: "id".into(),
            data_type: "Int64".into(),
            fill: None,
            mark: None,
        }];
        let v2 = vec![
            SchemaColumn {
                name: "id".into(),
                data_type: "Int64".into(),
                fill: None,
                mark: None,
            },
            SchemaColumn {
                name: "added".into(),
                data_type: "Utf8".into(),
                fill: None,
                mark: None,
            },
        ];
        let mut own = PendingBaselines::default();
        own.store_if_absent(&s, "t", &v1).unwrap();
        own.store_if_absent(&s, "t", &v2).unwrap();
        assert_eq!(s.schemas().get_stored_schema("t").unwrap(), Some(v1));
        let change = s.schemas().detect_schema_change("t", &v2).unwrap();
        assert!(
            change.is_some(),
            "an added column must be detected — a store-at-open must not clobber the baseline",
        );
    }

    /// The state is asked for a baseline once, what was stored at the open and what was held included, and again only after a commit.
    #[test]
    fn a_baseline_is_read_from_the_state_once() {
        let s = store();
        let of = |ty: &str| {
            vec![SchemaColumn {
                name: "id".into(),
                data_type: ty.into(),
                fill: None,
                mark: None,
            }]
        };
        let mut own = PendingBaselines::default();
        let sent = StateStore::sent_by(|| {
            assert_eq!(own.recall(&s, "t").unwrap(), None);
            own.store_if_absent(&s, "t", &of("Int64")).unwrap();
            own.store_if_absent(&s, "t", &of("Utf8")).unwrap();
            assert_eq!(own.recall(&s, "t").unwrap(), Some(of("Int64")));
            assert_eq!(own.in_force(&s, "t"), Some(of("Int64")));
            own.set("t", of("Utf8"));
            assert_eq!(own.recall(&s, "t").unwrap(), Some(of("Utf8")));
        });
        let asked = |sent: &[String]| sent.iter().filter(|q| q.starts_with("SELECT")).count();
        assert_eq!(
            asked(&sent),
            1,
            "its own place is the name alone here: {sent:?}"
        );
        own.commit(&s);
        assert_eq!(own.recall(&s, "t").unwrap(), Some(of("Utf8")));
    }

    /// Two configs with an export of one name hold a baseline each; one stored under the name alone is where both start.
    #[test]
    fn a_baseline_is_of_its_source_and_destination() {
        let s = store();
        let of = |name: &str| {
            vec![SchemaColumn {
                name: name.into(),
                data_type: "Int64".into(),
                fill: None,
                mark: None,
            }]
        };
        let place = |source: &str, to: &str| PendingBaselines::of(source, to);
        s.schemas().store_schema("e", &of("old")).unwrap();
        let mut a = place("a", "gs://b/a");
        assert_eq!(a.effective(&s, "e").unwrap(), Some(of("old")));
        a.store_if_absent(&s, "e", &of("opened")).unwrap();
        assert_eq!(a.effective(&s, "e").unwrap(), Some(of("old")));
        a.set("e", of("x"));
        a.commit(&s);
        for of_a in [&a, &place("a", "gs://b/a")] {
            assert_eq!(of_a.effective(&s, "e").unwrap(), Some(of("x")));
        }
        for (source, to) in [("b", "gs://b/a"), ("a", "gs://b/b")] {
            let other = place(source, to).effective(&s, "e").unwrap();
            assert_eq!(other, Some(of("old")), "{source} {to}");
        }
    }

    /// Two baselines read at once are those each is read as alone, the state is not asked for them again, and what the run stores is known too.
    #[test]
    fn learned_baselines_are_not_asked_for_again() {
        let s = store();
        let of = |name: &str| {
            vec![SchemaColumn {
                name: name.into(),
                data_type: "Int64".into(),
                fill: None,
                mark: None,
            }]
        };
        let mut a = PendingBaselines::of("a", "gs://b/a");
        let own = a.stored_key("both");
        for (key, name) in [("plain", "p"), ("both", "b"), (own.as_str(), "own")] {
            s.schemas().store_schema(key, &of(name)).unwrap();
        }
        for (keys, want) in [
            (["plain", "both"], [Some(of("p")), Some(of("own"))]),
            (["both", "none"], [Some(of("own")), None]),
        ] {
            let mut learned = PendingBaselines::of("a", "gs://b/a");
            let alone = keys.map(|key| learned.effective(&s, key).unwrap());
            assert_eq!(alone, want);
            learned.learn(&s, keys).unwrap();
            assert_eq!(keys.map(|key| learned.effective(&s, key).unwrap()), want);
        }
        a.learn(&s, ["both", "plain"]).unwrap();
        s.schemas().store_schema(&own, &of("other")).unwrap();
        assert_eq!(a.effective(&s, "both").unwrap(), Some(of("own")));
        a.store(&s, "both", &of("now")).unwrap();
        assert_eq!(a.effective(&s, "both").unwrap(), Some(of("now")));
        assert_eq!(
            s.schemas().get_stored_schema(&own).unwrap(),
            Some(of("now"))
        );
    }

    #[test]
    fn added_column_detected() {
        let s = store();
        let v1 = vec![SchemaColumn {
            name: "id".into(),
            data_type: "Int64".into(),
            fill: None,
            mark: None,
        }];
        s.schemas().detect_schema_change("t", &v1).unwrap();

        let v2 = vec![
            SchemaColumn {
                name: "id".into(),
                data_type: "Int64".into(),
                fill: None,
                mark: None,
            },
            SchemaColumn {
                name: "email".into(),
                data_type: "Utf8".into(),
                fill: None,
                mark: None,
            },
        ];
        let change = s.schemas().detect_schema_change("t", &v2).unwrap().unwrap();
        assert_eq!(change.added.len(), 1);
        assert!(change.added[0].contains("email"));
    }

    #[test]
    fn removed_column_detected() {
        let s = store();
        let v1 = vec![
            SchemaColumn {
                name: "id".into(),
                data_type: "Int64".into(),
                fill: None,
                mark: None,
            },
            SchemaColumn {
                name: "old_field".into(),
                data_type: "Utf8".into(),
                fill: None,
                mark: None,
            },
        ];
        s.schemas().detect_schema_change("t", &v1).unwrap();

        let v2 = vec![SchemaColumn {
            name: "id".into(),
            data_type: "Int64".into(),
            fill: None,
            mark: None,
        }];
        let change = s.schemas().detect_schema_change("t", &v2).unwrap().unwrap();
        assert_eq!(change.removed, vec!["old_field"]);
    }

    #[test]
    fn type_change_detected() {
        let s = store();
        let v1 = vec![SchemaColumn {
            name: "price".into(),
            data_type: "Float64".into(),
            fill: None,
            mark: None,
        }];
        s.schemas().detect_schema_change("t", &v1).unwrap();

        let v2 = vec![SchemaColumn {
            name: "price".into(),
            data_type: "Utf8".into(),
            fill: None,
            mark: None,
        }];
        let change = s.schemas().detect_schema_change("t", &v2).unwrap().unwrap();
        assert_eq!(change.type_changed.len(), 1);
        assert_eq!(
            change.type_changed[0],
            ("price".into(), "Float64".into(), "Utf8".into())
        );
    }

    #[test]
    fn fail_policy_does_not_store_new_schema() {
        let s = store();
        let v1 = vec![SchemaColumn {
            name: "id".into(),
            data_type: "Int64".into(),
            fill: None,
            mark: None,
        }];
        s.schemas().detect_schema_change("t", &v1).unwrap();

        let v2 = vec![
            SchemaColumn {
                name: "id".into(),
                data_type: "Int64".into(),
                fill: None,
                mark: None,
            },
            SchemaColumn {
                name: "new_col".into(),
                data_type: "Utf8".into(),
                fill: None,
                mark: None,
            },
        ];
        let change = s.schemas().detect_schema_change("t", &v2).unwrap().unwrap();
        assert_eq!(change.added.len(), 1);

        let stored = s.schemas().get_stored_schema("t").unwrap().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].name, "id");

        let change2 = s.schemas().detect_schema_change("t", &v2).unwrap().unwrap();
        assert_eq!(
            change2.added.len(),
            1,
            "fail policy must re-detect on next run"
        );
    }

    #[test]
    fn warn_policy_stores_new_schema_after_change() {
        let s = store();
        let v1 = vec![SchemaColumn {
            name: "id".into(),
            data_type: "Int64".into(),
            fill: None,
            mark: None,
        }];
        s.schemas().detect_schema_change("t", &v1).unwrap();

        let v2 = vec![
            SchemaColumn {
                name: "id".into(),
                data_type: "Int64".into(),
                fill: None,
                mark: None,
            },
            SchemaColumn {
                name: "extra".into(),
                data_type: "Utf8".into(),
                fill: None,
                mark: None,
            },
        ];
        let change = s.schemas().detect_schema_change("t", &v2).unwrap().unwrap();
        assert_eq!(change.added.len(), 1);

        s.schemas().store_schema("t", &v2).unwrap();

        let no_change = s.schemas().detect_schema_change("t", &v2).unwrap();
        assert!(
            no_change.is_none(),
            "after store, same schema must produce no change"
        );
    }

    fn col(name: &str, ty: &str) -> SchemaColumn {
        SchemaColumn {
            name: name.into(),
            data_type: ty.into(),
            fill: None,
            mark: None,
        }
    }

    #[test]
    fn fingerprint_format_is_xxh3_prefix_plus_16_hex() {
        let fp = schema_fingerprint(&[col("id", "Int64")]);
        assert!(fp.starts_with("xxh3:"), "fp = {fp}");
        let hex = &fp["xxh3:".len()..];
        assert_eq!(hex.len(), 16, "fp = {fp}");
        assert!(
            hex.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
            "fp = {fp}"
        );
    }

    #[test]
    fn fingerprint_is_order_independent() {
        let a = vec![col("id", "Int64"), col("name", "Utf8")];
        let b = vec![col("name", "Utf8"), col("id", "Int64")];
        assert_eq!(schema_fingerprint(&a), schema_fingerprint(&b));
    }

    #[test]
    fn fingerprint_changes_on_rename() {
        let a = vec![col("id", "Int64")];
        let b = vec![col("user_id", "Int64")];
        assert_ne!(schema_fingerprint(&a), schema_fingerprint(&b));
    }

    #[test]
    fn fingerprint_changes_on_retype() {
        let a = vec![col("price", "Int64")];
        let b = vec![col("price", "Float64")];
        assert_ne!(schema_fingerprint(&a), schema_fingerprint(&b));
    }

    #[test]
    fn fingerprint_changes_on_column_add_or_remove() {
        let a = vec![col("id", "Int64")];
        let b = vec![col("id", "Int64"), col("email", "Utf8")];
        assert_ne!(schema_fingerprint(&a), schema_fingerprint(&b));
    }

    #[test]
    fn fingerprint_is_stable_across_invocations() {
        let cols = vec![col("a", "Int64"), col("b", "Utf8"), col("c", "Float64")];
        let fp1 = schema_fingerprint(&cols);
        let fp2 = schema_fingerprint(&cols);
        let fp3 = schema_fingerprint(&cols);
        assert_eq!(fp1, fp2);
        assert_eq!(fp2, fp3);
    }

    #[test]
    fn fingerprint_distinguishes_split_columns() {
        let a = vec![col("ab", "Int64"), col("c", "Utf8")];
        let b = vec![col("a", "Int64"), col("bc", "Utf8")];
        assert_ne!(schema_fingerprint(&a), schema_fingerprint(&b));
    }

    #[test]
    fn fingerprint_empty_input_is_well_defined() {
        let fp = schema_fingerprint(&[]);
        assert!(fp.starts_with("xxh3:"));
    }
}

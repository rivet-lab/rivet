use std::collections::HashMap;

use super::load_journal_store::RUNS_ASKED_TOGETHER;
use super::row::StateParam;
use crate::error::codes;
use anyhow::{Context, OrCode as _};
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::types::{RivetType, TypeFidelity, TypeMapping, rivet_type_to_arrow};

use crate::state::{StateStore, TargetTable};

/// One column of a recorded load spec: the type the extractor resolved and wrote.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LoadSpecColumn {
    pub name: String,
    pub source_type: String,
    pub rivet_type: RivetType,
    pub fidelity: TypeFidelity,
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub finer_than_microsecond: bool,
    /// Whether the run that recorded the column had it in the key its load folds rows by.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_read_key: bool,
}

impl LoadSpecColumn {
    /// The recorded form of a resolved mapping; a text-delivered column records the text type.
    pub fn from_mapping(m: &TypeMapping) -> Self {
        let rivet_type = match m.delivery {
            crate::types::Delivery::Text(_) => RivetType::String,
            crate::types::Delivery::Native => m.rivet_type.clone(),
        };
        Self {
            name: m.column_name.clone(),
            source_type: m.source_native_type.clone(),
            rivet_type,
            fidelity: m.fidelity,
            nullable: m.nullable,
            warnings: m.warnings.clone(),
            finer_than_microsecond: false,
            in_read_key: false,
        }
    }

    /// This column, marked as part of the key a change stream read its table by when `key` names it.
    pub fn marked_read_by(mut self, key: &[String]) -> Self {
        self.in_read_key = key.iter().any(|k| k.eq_ignore_ascii_case(&self.name));
        self
    }

    /// This column, marked as one the source declares finer than a microsecond when `finer` names it.
    pub fn marked_finer(mut self, finer: &[String]) -> Self {
        self.finer_than_microsecond = finer.contains(&self.name);
        self
    }

    /// Whether the column is text rivet spells for a source type that is not text, such as an interval.
    fn is_spelled_by_rivet(&self) -> bool {
        matches!(self.rivet_type, RivetType::String | RivetType::Text)
            && self.fidelity == TypeFidelity::LogicalString
    }

    /// Whether the text of this column and of `now` is spelled by one rule.
    fn is_spelled_as(&self, now: &LoadSpecColumn) -> bool {
        self.source_type == now.source_type
            || !(self.is_spelled_by_rivet() || now.is_spelled_by_rivet())
    }

    /// Whether every value a file holds of this column is the same value read as `now`.
    pub fn reads_equal_as(&self, now: &LoadSpecColumn) -> bool {
        self.rivet_type.reads_equal_as(&now.rivet_type) && self.is_spelled_as(now)
    }

    /// Whether both are timestamps of one source type, which are read by one clock however `columns:` declares them.
    fn is_read_by_the_clock_of(&self, now: &LoadSpecColumn) -> bool {
        let stamp = |c: &Self| matches!(c.rivet_type, RivetType::Timestamp { .. });
        self.source_type == now.source_type && stamp(self) && stamp(now)
    }

    /// Whether a loaded value of this column stands beside one of `now` as the same kind of value.
    pub fn is_kind_of(&self, now: &LoadSpecColumn) -> bool {
        self.is_read_by_the_clock_of(now)
            || (self.rivet_type.is_kind_of(&now.rivet_type) && self.is_spelled_as(now))
    }

    /// The mapping this column stands for, its Arrow type re-derived from the Rivet type.
    pub fn to_mapping(&self) -> TypeMapping {
        TypeMapping {
            column_name: self.name.clone(),
            source_native_type: self.source_type.clone(),
            rivet_type: self.rivet_type.clone(),
            arrow_type: rivet_type_to_arrow(&self.rivet_type),
            fidelity: self.fidelity,
            nullable: self.nullable,
            warnings: self.warnings.clone(),
            delivery: crate::types::Delivery::Native,
            refusal: None,
            once_probed_as: None,
            number: None,
        }
    }
}

/// The columns marked as the key the rows were read by; `None` where a full run or an older rivet recorded them.
fn read_key_of(columns: Vec<LoadSpecColumn>) -> Option<Vec<String>> {
    let key: Vec<String> = columns
        .into_iter()
        .filter(|c| c.in_read_key)
        .map(|c| c.name)
        .collect();
    (!key.is_empty()).then_some(key)
}

/// What the load needs about one unit of an export, as recorded in the state DB.
#[derive(Debug, Clone, PartialEq)]
pub struct LoadSpec {
    pub export_name: String,
    pub unit: Option<String>,
    pub columns: Vec<LoadSpecColumn>,
    pub primary_key: Option<Vec<String>>,
    pub run_id: Option<String>,
    pub origin: String,
    pub captured_at: String,
}

impl LoadSpec {
    /// The key the run told the rows of a change stream apart by, where it recorded one.
    pub fn read_key(&self) -> Option<Vec<String>> {
        read_key_of(self.columns.clone())
    }
}

impl LoadSpec {
    /// The recorded columns the source declares finer than a microsecond.
    pub fn finer_than_microsecond_columns(&self) -> Vec<String> {
        self.columns
            .iter()
            .filter(|c| c.finer_than_microsecond)
            .map(|c| c.name.clone())
            .collect()
    }
}

/// The key `rivet init` recorded for `?1`, `?2` before sources were, where no source but `?7` recorded a spec.
const UNSCOPED_INIT_KEY: &str = "SELECT u.primary_key_json FROM export_load_spec u
     WHERE u.export_name = ?1 AND u.unit = ?2 AND u.source = '' AND ?7 <> ''
       AND u.key_origin = 'init' AND u.primary_key_json IS NOT NULL AND NOT EXISTS
           (SELECT 1 FROM export_load_spec o
            WHERE o.export_name = ?1 AND o.unit = ?2 AND o.source NOT IN (?7, ''))";

/// What a run recorded for its load.
pub struct LoadSpecs<'a> {
    pub(super) store: &'a StateStore,
}

/// The recorded columns `json` holds.
fn columns_of_json(export_name: &str, json: &str) -> Result<Vec<LoadSpecColumn>> {
    serde_json::from_str(json)
        .or_code(&codes::STATE_RECORD_UNREADABLE)
        .with_context(|| format!("export '{export_name}': unreadable loaded columns"))
}

/// What the runs loaded into one table recorded.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LoadedBy {
    /// What the newest loads recorded, back to the last one that carried a row: each different set once, that of the newest load first.
    pub recent: Vec<LoadSpec>,
    /// The sets only older loads recorded, in no order.
    pub older: Vec<LoadSpec>,
    /// The key the rows last loaded were read or folded by, of the runs that recorded their columns; an export without rows brought none.
    pub read_key: Option<Vec<String>>,
    /// The columns the newest run of the last load that carried a row recorded.
    pub carried: Option<Vec<LoadSpecColumn>>,
}

impl LoadedBy {
    /// Every set of columns, those of the newest loads first.
    pub fn sets(&self) -> impl Iterator<Item = &LoadSpec> {
        self.recent.iter().chain(&self.older)
    }

    /// The set last loaded of those recorded with a primary key.
    pub fn last_keyed(&self) -> Option<&LoadSpec> {
        self.sets().find(|spec| spec.primary_key.is_some())
    }
}

/// The newest load into the table `?1` on `?2` that carried a row, by its time; empty when there was none.
const LAST_CARRIED: &str = "COALESCE((SELECT finished_at FROM load_run
     WHERE target_table = ?1 AND target_server IN (?2, '') AND status = 'success'
       AND mode <> 'compact' AND rows_loaded > 0
     ORDER BY finished_at DESC LIMIT 1), '')";

/// One set of columns loads of a table recorded, with the times of the newest load that did, that did with rows, and whose newest run did.
struct SetRow {
    columns_json: Option<String>,
    primary_key_json: Option<String>,
    newest: Option<String>,
    with_rows: Option<String>,
    carried: Option<String>,
    whole: bool,
}

/// What `rows` tell of the runs loaded into a table; `None` when older loads have to be asked.
fn told_by(
    (export_name, unit): (&str, Option<&str>),
    rows: Vec<SetRow>,
) -> Result<Option<LoadedBy>> {
    let mut loaded = LoadedBy::default();
    let whole = rows.iter().all(|row| row.whole);
    let (mut with_rows, mut carried) = (None, None);
    for row in rows {
        let spec = match &row.columns_json {
            Some(json) => Some(LoadSpec {
                run_id: None,
                ..spec_of_run(
                    (export_name, unit, "loaded"),
                    (
                        json,
                        row.primary_key_json,
                        row.newest.clone().unwrap_or_default(),
                    ),
                )?
            }),
            None => None,
        };
        if row.with_rows > with_rows {
            with_rows = row.with_rows;
            loaded.read_key = spec.as_ref().and_then(|s| read_key_of(s.columns.clone()));
        }
        if row.carried > carried {
            carried = row.carried;
            loaded.carried = spec.as_ref().map(|s| s.columns.clone());
        }
        match row.newest {
            Some(_) => loaded.recent.extend(spec),
            None => loaded.older.extend(spec),
        }
    }
    let is_keyed = |spec: &&LoadSpec| spec.primary_key.is_some();
    let last_key_told = loaded.recent.iter().any(|s| is_keyed(&s))
        || loaded.older.iter().filter(is_keyed).count() < 2;
    let rows_told = with_rows.is_some() || loaded.sets().next().is_none();
    let told = whole || (rows_told && carried.is_some() && last_key_told);
    Ok(told.then_some(loaded))
}

/// The spec the `run` of one unit recorded, from its stored columns, key and time.
fn spec_of_run(
    (export_name, unit, run): (&str, Option<&str>, &str),
    (columns_json, primary_key_json, captured_at): (&str, Option<String>, String),
) -> Result<LoadSpec> {
    let unreadable =
        |what: &str| format!("export '{export_name}' run '{run}': unreadable load spec {what}");
    Ok(LoadSpec {
        export_name: export_name.to_string(),
        unit: unit.map(str::to_string),
        columns: serde_json::from_str(columns_json)
            .or_code(&codes::STATE_RECORD_UNREADABLE)
            .with_context(|| unreadable("columns"))?,
        primary_key: primary_key_json
            .map(|p| serde_json::from_str(&p))
            .transpose()
            .or_code(&codes::STATE_RECORD_UNREADABLE)
            .with_context(|| unreadable("primary key"))?,
        run_id: Some(run.to_string()),
        origin: "run".to_string(),
        captured_at,
    })
}

impl LoadSpecs<'_> {
    /// Upsert the columns and primary key a successful run captured for one unit.
    pub fn record_load_spec(
        &self,
        export_name: &str,
        unit: Option<&str>,
        source: &str,
        columns: &[LoadSpecColumn],
        primary_key: Option<&[String]>,
        run_id: &str,
    ) -> Result<()> {
        let columns_json =
            serde_json::to_string(columns).or_code(&codes::INTERNAL_STATE_INVARIANT)?;
        let primary_key_json = primary_key
            .map(serde_json::to_string)
            .transpose()
            .or_code(&codes::INTERNAL_STATE_INVARIANT)?;
        let now = chrono::Utc::now().to_rfc3339();
        self.store.db.transaction(|| {
            let unscoped = self.store.db.query_opt(
                &format!(
                    "INSERT INTO export_load_spec
                     (export_name, unit, columns_json, primary_key_json, key_origin,
                      run_id, origin, captured_at, source)
                 VALUES (?1, ?2, ?3, COALESCE(?4, ({UNSCOPED_INIT_KEY})),
                         CASE WHEN ?4 IS NOT NULL THEN 'run'
                              WHEN EXISTS ({UNSCOPED_INIT_KEY}) THEN 'init' END,
                         ?5, 'run', ?6, ?7)
                 ON CONFLICT (export_name, unit, source) DO UPDATE SET
                     columns_json     = excluded.columns_json,
                     primary_key_json = CASE
                         WHEN excluded.key_origin = 'run' THEN excluded.primary_key_json
                         WHEN export_load_spec.key_origin = 'init' THEN export_load_spec.primary_key_json
                         WHEN export_load_spec.primary_key_json IS NULL THEN excluded.primary_key_json
                         ELSE NULL END,
                     key_origin       = CASE
                         WHEN excluded.key_origin = 'run' THEN 'run'
                         WHEN export_load_spec.key_origin = 'init' THEN 'init'
                         WHEN export_load_spec.primary_key_json IS NULL THEN excluded.key_origin
                         ELSE NULL END,
                     run_id           = excluded.run_id,
                     origin           = excluded.origin,
                     captured_at      = excluded.captured_at
                 RETURNING (SELECT COUNT(*) FROM export_load_spec u
                            WHERE u.export_name = ?1 AND u.unit = ?2 AND u.source = '' AND ?7 <> '')"
                ),
                &[
                    export_name.into(),
                    unit.unwrap_or("").into(),
                    columns_json.clone().into(),
                    primary_key_json.clone().into(),
                    run_id.into(),
                    now.clone().into(),
                    source.into(),
                ],
                |r| r.i64(0),
            )?;
            let there_is_one = unscoped.is_some_and(|n| n > 0)
                || seeded!("adoption-asked-of-the-state-every-run", true, false);
            if there_is_one && seeded!("unscoped-spec-is-lent", false, true) {
                self.drop_unscoped(export_name, unit, source)?;
            }
            let spec_match = "export_name = ?1 AND unit = ?2 AND columns_json = ?3
                     AND COALESCE(primary_key_json, '') = COALESCE(?4, '')";
            self.store.db.execute(
                &format!(
                    "INSERT INTO load_spec_version
                         (export_name, unit, columns_json, primary_key_json, captured_at)
                     SELECT ?1, ?2, ?3, ?4, ?5
                     WHERE NOT EXISTS (SELECT 1 FROM load_spec_version WHERE {spec_match})"
                ),
                &[
                    export_name.into(),
                    unit.unwrap_or("").into(),
                    columns_json.clone().into(),
                    primary_key_json.clone().into(),
                    now.clone().into(),
                ],
            )?;
            self.store.db.execute(
                &format!(
                    "INSERT INTO export_load_spec_run (export_name, unit, run_id, spec_id, captured_at)
                     VALUES (?1, ?2, ?6, (SELECT MAX(spec_id) FROM load_spec_version WHERE {spec_match}), ?5)
                     ON CONFLICT (export_name, unit, run_id) DO UPDATE SET
                         spec_id     = excluded.spec_id,
                         captured_at = excluded.captured_at"
                ),
                &[
                    export_name.into(),
                    unit.unwrap_or("").into(),
                    columns_json.into(),
                    primary_key_json.into(),
                    now.into(),
                    run_id.into(),
                ],
            )?;
            Ok(())
        })
    }

    /// Drop the spec recorded before sources were, which the record of `source` has taken in, unless another source recorded one of its own.
    fn drop_unscoped(&self, export_name: &str, unit: Option<&str>, source: &str) -> Result<()> {
        self.store.db.execute(
            "DELETE FROM export_load_spec \
             WHERE export_name = ?1 AND unit = ?2 AND source = '' AND NOT EXISTS \
             (SELECT 1 FROM export_load_spec o \
              WHERE o.export_name = ?1 AND o.unit = ?2 AND o.source NOT IN (?3, ''))",
            &[export_name.into(), unit.unwrap_or("").into(), source.into()],
        )?;
        Ok(())
    }

    /// The spec `run_id` recorded for one unit — `None` for a run that predates the per-run table or recorded nothing.
    pub fn load_spec_of_run(
        &self,
        export_name: &str,
        unit: Option<&str>,
        run_id: &str,
    ) -> Result<Option<LoadSpec>> {
        Ok(self
            .load_specs_of_runs(export_name, unit, &[run_id])?
            .remove(run_id))
    }

    /// What each of `run_ids` recorded for one unit, by run; a run that recorded nothing is absent.
    pub fn load_specs_of_runs(
        &self,
        export_name: &str,
        unit: Option<&str>,
        run_ids: &[&str],
    ) -> Result<HashMap<String, LoadSpec>> {
        let mut specs = HashMap::new();
        for some in run_ids.chunks(RUNS_ASKED_TOGETHER) {
            let places: Vec<String> = (3..).take(some.len()).map(|n| format!("?{n}")).collect();
            let mut params = vec![export_name.into(), unit.unwrap_or("").into()];
            params.extend(some.iter().map(|id| StateParam::from(*id)));
            let rows = self.store.db.query(
                &format!(
                    "SELECT r.run_id, v.columns_json, v.primary_key_json, r.captured_at
                     FROM export_load_spec_run r JOIN load_spec_version v ON v.spec_id = r.spec_id
                     WHERE r.export_name = ?1 AND r.unit = ?2 AND r.run_id IN ({})",
                    places.join(", ")
                ),
                &params,
                |r| (r.text(0), r.text(1), r.opt_text(2), r.text(3)),
            )?;
            for (run, columns_json, primary_key_json, captured_at) in rows {
                let spec = spec_of_run(
                    (export_name, unit, &run),
                    (&columns_json, primary_key_json, captured_at),
                )?;
                specs.insert(run, spec);
            }
        }
        Ok(specs)
    }

    /// Record that the rows of the run of `spec` are folded by its columns `key` from now on, whatever key they were read by.
    pub fn record_folded_by(&self, spec: &LoadSpec, run_id: &str, key: &[String]) -> Result<()> {
        let mut columns = spec.columns.clone();
        for column in &mut columns {
            column.in_read_key = key.contains(&column.name);
        }
        let columns = serde_json::to_string(&columns).or_code(&codes::INTERNAL_STATE_INVARIANT)?;
        let was = "FROM export_load_spec_run r JOIN load_spec_version v ON v.spec_id = r.spec_id
                     WHERE r.export_name = ?1 AND r.unit = ?2 AND r.run_id = ?3";
        let unit = spec.unit.as_deref().unwrap_or("");
        self.store.db.transaction(|| {
            self.store.db.execute(
                &format!(
                    "INSERT INTO load_spec_version
                         (export_name, unit, columns_json, primary_key_json, captured_at)
                     SELECT ?1, ?2, ?4, v.primary_key_json, v.captured_at {was}"
                ),
                &[
                    spec.export_name.as_str().into(),
                    unit.into(),
                    run_id.into(),
                    columns.as_str().into(),
                ],
            )?;
            self.store.db.execute(
                "UPDATE export_load_spec_run SET spec_id = (SELECT MAX(spec_id)
                     FROM load_spec_version WHERE export_name = ?1 AND unit = ?2)
                 WHERE export_name = ?1 AND unit = ?2 AND run_id = ?3",
                &[spec.export_name.as_str().into(), unit.into(), run_id.into()],
            )?;
            Ok(())
        })
    }

    /// [`Self::load_spec_of_run`], with the ONE key that may legitimately come from outside the run.
    pub fn load_spec_of_run_with_init_key(
        &self,
        export_name: &str,
        unit: Option<&str>,
        source: &str,
        run_id: &str,
    ) -> Result<Option<LoadSpec>> {
        let Some(mut spec) = self.load_spec_of_run(export_name, unit, run_id)? else {
            return Ok(None);
        };
        if spec.primary_key.is_none() {
            spec.primary_key = self.init_key(export_name, unit, source)?;
        }
        Ok(Some(spec))
    }

    /// What the runs of this unit loaded into `target` recorded, read from the newest loads where they tell it all.
    pub fn loaded_by(
        &self,
        export_name: &str,
        unit: Option<&str>,
        target: &TargetTable,
    ) -> Result<LoadedBy> {
        let since = seeded!("load-reads-its-whole-history", "''", LAST_CARRIED);
        match self.loaded_since(since, (export_name, unit, target))? {
            Some(loaded) => Ok(loaded),
            None => self.ever_loaded_by(export_name, unit, target),
        }
    }

    /// [`Self::loaded_by`] with every set in the order of its newest load, which reads the whole history.
    pub fn ever_loaded_by(
        &self,
        export_name: &str,
        unit: Option<&str>,
        target: &TargetTable,
    ) -> Result<LoadedBy> {
        let all = self.loaded_since("''", (export_name, unit, target))?;
        Ok(all.unwrap_or_default())
    }

    /// What the loads not older than `since` recorded, and the sets only older ones did; `None` when those loads do not tell the newest rows, or which older key is the last.
    fn loaded_since(
        &self,
        since: &str,
        (export_name, unit, target): (&str, Option<&str>, &TargetTable),
    ) -> Result<Option<LoadedBy>> {
        let rows = self.store.db.query(
            &format!(
                "WITH since AS (SELECT {since} AS at),
                 runs AS (
                     SELECT l.loaded_at, r.spec_id, r.captured_at,
                         CASE WHEN w.rows_loaded > 0 THEN ROW_NUMBER() OVER (
                             PARTITION BY l.load_id
                             ORDER BY CASE WHEN r.spec_id IS NULL THEN 1 ELSE 0 END,
                                 r.captured_at DESC
                         ) END AS nth,
                         CASE WHEN r.spec_id IS NULL OR EXISTS (
                             SELECT 1 FROM export_metrics m
                             WHERE m.run_id = l.source_run_id AND m.status = 'success'
                               AND m.mode <> 'cdc' AND m.total_rows = 0
                         ) THEN 0 ELSE 1 END AS has_rows
                     FROM loaded_source_run l
                     LEFT JOIN load_run w ON w.load_id = l.load_id
                     LEFT JOIN export_load_spec_run r
                         ON r.run_id = l.source_run_id AND r.export_name = ?3 AND r.unit = ?4
                     WHERE l.target_table = ?1 AND l.target_server IN (?2, '')
                       AND l.loaded_at >= (SELECT at FROM since)
                 ),
                 sets AS (
                     SELECT spec_id, MAX(loaded_at || ' ' || COALESCE(captured_at, '')) AS newest,
                         MAX(CASE WHEN has_rows = 1 THEN loaded_at || ' ' || captured_at END)
                             AS with_rows,
                         MAX(CASE WHEN nth = 1 THEN loaded_at END) AS carried
                     FROM runs GROUP BY spec_id
                     UNION ALL
                     SELECT v.spec_id, NULL, NULL, NULL FROM load_spec_version v
                     WHERE (SELECT at FROM since) <> '' AND v.export_name = ?3 AND v.unit = ?4
                       AND v.spec_id NOT IN (SELECT spec_id FROM runs WHERE spec_id IS NOT NULL)
                       AND EXISTS (
                           SELECT 1 FROM export_load_spec_run r CROSS JOIN loaded_source_run l
                           WHERE r.export_name = ?3 AND r.unit = ?4 AND r.spec_id = v.spec_id
                             AND l.target_table = ?1 AND l.target_server IN (?2, '')
                             AND l.source_run_id = r.run_id
                       )
                 )
                 SELECT v.columns_json, v.primary_key_json, s.newest, s.with_rows, s.carried,
                     since.at
                 FROM since LEFT JOIN sets s ON 1 = 1
                 LEFT JOIN load_spec_version v ON v.spec_id = s.spec_id
                 ORDER BY COALESCE(s.newest, '') DESC"
            ),
            &[
                target.table.as_str().into(),
                target.server.as_str().into(),
                export_name.into(),
                unit.unwrap_or("").into(),
            ],
            |r| SetRow {
                columns_json: r.opt_text(0),
                primary_key_json: r.opt_text(1),
                newest: r.opt_text(2),
                with_rows: r.opt_text(3),
                carried: r.opt_text(4),
                whole: r.text(5).is_empty(),
            },
        )?;
        told_by((export_name, unit), rows)
    }

    /// The columns of each load of this unit into `target` that carried a row, the newest first, back to the last one its base took: the newest a `rivet compact` merged, or the first. Each is that of the load's newest run, each different set stands once, and `None` is for a load that recorded none.
    pub fn columns_since_the_base(
        &self,
        export_name: &str,
        unit: Option<&str>,
        target: &TargetTable,
    ) -> Result<Vec<Option<Vec<LoadSpecColumn>>>> {
        let sets = self.store.db.query(
            "WITH merged AS (
                 SELECT finished_at AS at FROM load_run
                 WHERE target_table = ?1 AND target_server IN (?2, '') AND status = 'success'
                   AND mode <> 'compact' AND rows_loaded > 0 AND finished_at <= (
                       SELECT MAX(finished_at) FROM load_run
                       WHERE target_table = ?1 AND target_server IN (?2, '')
                         AND mode = 'compact' AND status = 'success' AND rows_loaded > 0
                   )
                 ORDER BY finished_at DESC LIMIT 1
             ),
             runs AS (
                 SELECT l.loaded_at, r.spec_id, ROW_NUMBER() OVER (
                     PARTITION BY l.load_id
                     ORDER BY CASE WHEN r.spec_id IS NULL THEN 1 ELSE 0 END, r.captured_at DESC
                 ) AS nth
                 FROM loaded_source_run l
                 JOIN load_run w ON w.load_id = l.load_id AND w.rows_loaded > 0
                 LEFT JOIN export_load_spec_run r
                     ON r.run_id = l.source_run_id AND r.export_name = ?3 AND r.unit = ?4
                 WHERE l.target_table = ?1 AND l.target_server IN (?2, '')
                   AND l.loaded_at >= COALESCE((SELECT at FROM merged), '')
             )
             SELECT v.columns_json FROM runs
             LEFT JOIN load_spec_version v ON v.spec_id = runs.spec_id
             WHERE runs.nth = 1
             GROUP BY v.spec_id, v.columns_json
             ORDER BY MAX(runs.loaded_at) DESC",
            &[
                target.table.as_str().into(),
                target.server.as_str().into(),
                export_name.into(),
                unit.unwrap_or("").into(),
            ],
            |r| r.opt_text(0),
        )?;
        let parsed = |json: Option<String>| json.map(|j| columns_of_json(export_name, &j));
        sets.into_iter().map(|s| parsed(s).transpose()).collect()
    }

    /// The key `rivet init` recorded for `export_name` reading `source`.
    fn init_key(
        &self,
        export_name: &str,
        unit: Option<&str>,
        source: &str,
    ) -> Result<Option<Vec<String>>> {
        let init_key = self.store.db.query_opt(
            "SELECT primary_key_json FROM export_load_spec
             WHERE export_name = ?1 AND unit = ?2 AND key_origin = 'init' AND source IN (?3, '')
             ORDER BY CASE WHEN source = ?3 THEN 0 ELSE 1 END LIMIT 1",
            &[export_name.into(), unit.unwrap_or("").into(), source.into()],
            |r| r.opt_text(0),
        )?;
        init_key
            .flatten()
            .map(|json| {
                serde_json::from_str(&json)
                    .or_code(&codes::STATE_RECORD_UNREADABLE)
                    .with_context(|| {
                        format!("export '{export_name}': unreadable init-recorded primary key")
                    })
            })
            .transpose()
    }

    /// Record the source primary key `rivet init` read for an export it scaffolded, leaving any columns a run recorded in place.
    pub fn record_primary_key(
        &self,
        export_name: &str,
        unit: Option<&str>,
        source: &str,
        primary_key: &[String],
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        self.store.db.execute(
            "INSERT INTO export_load_spec
                 (export_name, unit, columns_json, primary_key_json, key_origin,
                  run_id, origin, captured_at, source)
             VALUES (?1, ?2, NULL, ?3, 'init', NULL, 'init', ?4, ?5)
             ON CONFLICT (export_name, unit, source) DO UPDATE SET
                 primary_key_json = excluded.primary_key_json,
                 key_origin       = 'init'",
            &[
                export_name.into(),
                unit.unwrap_or("").into(),
                serde_json::to_string(primary_key)
                    .or_code(&codes::INTERNAL_STATE_INVARIANT)?
                    .into(),
                now.into(),
                seeded!(
                    "load-spec-last-writer-of-one-name",
                    source.get(..0).unwrap_or(source),
                    source
                )
                .into(),
            ],
        )?;
        Ok(())
    }

    /// The source a load reads `export_name`'s spec under.
    pub fn spec_source(
        &self,
        configured: Option<String>,
        export_name: &str,
        unit: Option<&str>,
    ) -> Result<String> {
        if let Some(source) = seeded!(
            "load-spec-read-under-an-unresolved-source",
            configured.or(Some(String::new())),
            configured
        ) {
            return Ok(source);
        }
        let mut sources = self.store.db.query(
            "SELECT DISTINCT source FROM export_load_spec \
             WHERE export_name = ?1 AND unit = ?2 AND source <> '' ORDER BY source",
            &[export_name.into(), unit.unwrap_or("").into()],
            |r| r.text(0),
        )?;
        match sources.len() {
            0 => Ok(String::new()),
            1 => Ok(sources.remove(0)),
            n => crate::rivet_bail!(
                crate::error::codes::LOAD_SPEC_SOURCE_UNRESOLVED,
                "export '{export_name}'{}: {n} sources recorded a load spec on this state, and \
                 this config's source does not resolve here, so the load cannot tell which spec \
                 is this config's. Set the source's variable (`url_env:` / `password_env:`) for \
                 `rivet load` too; the load reads it to pick its spec and never connects",
                unit.map(|t| format!(" table '{t}'")).unwrap_or_default()
            ),
        }
    }

    /// The recorded spec for one unit of `export_name`, or `None` when nothing recorded one.
    pub fn load_spec(
        &self,
        export_name: &str,
        unit: Option<&str>,
        source: &str,
    ) -> Result<Option<LoadSpec>> {
        let row = self.store.db.query_opt(
            "SELECT columns_json, primary_key_json, run_id, origin, captured_at
             FROM export_load_spec WHERE export_name = ?1 AND unit = ?2 AND source IN (?3, '')
             ORDER BY CASE WHEN source = ?3 THEN 0 ELSE 1 END LIMIT 1",
            &[export_name.into(), unit.unwrap_or("").into(), source.into()],
            |r| {
                (
                    r.opt_text(0),
                    r.opt_text(1),
                    r.opt_text(2),
                    r.text(3),
                    r.text(4),
                )
            },
        )?;
        let Some((columns_json, primary_key_json, run_id, origin, captured_at)) = row else {
            return Ok(None);
        };
        let columns = match columns_json {
            Some(c) => serde_json::from_str(&c)
                .or_code(&codes::STATE_RECORD_UNREADABLE)
                .with_context(|| format!("export '{export_name}': unreadable load spec columns"))?,
            None => Vec::new(),
        };
        let primary_key: Option<Vec<String>> = primary_key_json
            .map(|p| serde_json::from_str(&p))
            .transpose()
            .or_code(&codes::STATE_RECORD_UNREADABLE)
            .with_context(|| format!("export '{export_name}': unreadable load spec primary key"))?;
        let primary_key = match primary_key {
            Some(k) => Some(k),
            None => self.init_key(export_name, unit, source)?,
        };
        Ok(Some(LoadSpec {
            export_name: export_name.to_string(),
            unit: unit.map(str::to_string),
            columns,
            primary_key,
            run_id,
            origin,
            captured_at,
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::state::StateStore;
    use crate::state::load_spec_store::{LoadSpec, LoadSpecColumn};
    use crate::types::{RivetType, TimeUnit, TypeFidelity, TypeMapping};

    fn col(name: &str, rivet_type: RivetType) -> LoadSpecColumn {
        LoadSpecColumn {
            finer_than_microsecond: false,
            in_read_key: false,
            name: name.into(),
            source_type: "native".into(),
            rivet_type,
            fidelity: TypeFidelity::Exact,
            nullable: true,
            warnings: Vec::new(),
        }
    }

    /// The source a load reads a spec under: the configured one, else the only one recorded (or the legacy row), and a coded usage stop when two configs of the name recorded one.
    #[test]
    fn the_spec_source_is_the_configured_one_else_the_only_one_recorded() {
        let s = StateStore::open_in_memory().unwrap();
        let cols = [col("id", RivetType::Int64)];
        let pick = |configured: Option<&str>| {
            s.load_specs()
                .spec_source(configured.map(str::to_string), "t", None)
        };
        assert_eq!(pick(None).unwrap(), "", "nothing recorded: the legacy row");
        s.load_specs()
            .record_load_spec("t", None, "", &cols, None, "r0")
            .unwrap();
        assert_eq!(pick(None).unwrap(), "", "only the legacy row");
        s.load_specs()
            .record_load_spec("t", None, "pg://a", &cols, None, "r1")
            .unwrap();
        assert_eq!(pick(None).unwrap(), "pg://a");
        assert_eq!(
            pick(Some("pg://z")).unwrap(),
            "pg://z",
            "a resolved source is used as is"
        );
        s.load_specs()
            .record_load_spec("t", None, "pg://b", &cols, None, "r2")
            .unwrap();
        let err = pick(None).unwrap_err();
        assert_eq!(
            (
                crate::error::error_code(&err),
                crate::error::classify_exit(&err)
            ),
            (Some("RIVET_LOAD_SPEC_SOURCE_UNRESOLVED"), 1),
            "{err:#}"
        );
        assert_eq!(pick(Some("pg://b")).unwrap(), "pg://b");
    }

    #[test]
    fn a_spec_whose_per_run_row_fails_records_nothing() {
        let s = StateStore::open_in_memory().unwrap();
        s.exec_for_test(
            "CREATE TRIGGER fail_run_row BEFORE INSERT ON export_load_spec_run \
             BEGIN SELECT RAISE(ABORT, 'injected'); END;",
        );
        s.load_specs()
            .record_load_spec(
                "orders",
                None,
                "",
                &[col("id", RivetType::Int64)],
                None,
                "run_1",
            )
            .unwrap_err();
        assert!(
            s.load_specs()
                .load_spec("orders", None, "")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_recorded_spec_reads_back_with_every_type_intact() {
        let s = StateStore::open_in_memory().unwrap();
        let columns = vec![
            col("id", RivetType::Int64),
            col(
                "amount",
                RivetType::Decimal {
                    precision: 38,
                    scale: 9,
                },
            ),
            col(
                "at",
                RivetType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                },
            ),
            col(
                "tags",
                RivetType::List {
                    inner: Box::new(RivetType::Decimal {
                        precision: 10,
                        scale: 2,
                    }),
                },
            ),
        ];
        let pk = vec!["tenant".to_string(), "id".to_string()];
        s.load_specs()
            .record_load_spec("orders", None, "", &columns, Some(&pk), "run_1")
            .unwrap();

        let spec = s
            .load_specs()
            .load_spec("orders", None, "")
            .unwrap()
            .unwrap();
        assert_eq!(spec.columns, columns);
        assert_eq!(spec.primary_key, Some(pk));
        assert_eq!(spec.run_id.as_deref(), Some("run_1"));
        assert_eq!(spec.origin, "run");
    }

    /// The last loaded key is of the newest load of this table, unit and server, and of its newest run.
    #[test]
    fn the_last_loaded_key_is_of_the_newest_loaded_run_that_recorded_one() {
        let s = StateStore::open_in_memory().unwrap();
        let cols = vec![col("id", RivetType::Int64)];
        let spec = |export: &str, unit: Option<&str>, run: &str, key: Option<&str>, at: &str| {
            let key = key.map(|k| vec![k.to_string()]);
            s.load_specs()
                .record_load_spec(export, unit, "", &cols, key.as_deref(), run)
                .unwrap();
            s.db.execute(
                "UPDATE export_load_spec_run SET captured_at = ?1 WHERE run_id = ?2",
                &[at.into(), run.into()],
            )
            .unwrap();
        };
        let loaded = |table: &str, server: &str, run: &str, at: &str| {
            s.db.execute(
                "INSERT INTO loaded_source_run (target_table, target_server, source_run_id, load_id, loaded_at)
                 VALUES (?1, ?2, ?3, 'L', ?4)",
                &[table.into(), server.into(), run.into(), at.into()],
            )
            .unwrap();
        };
        let last = |unit| {
            let target = crate::state::TargetTable {
                table: "db.t".into(),
                server: "one".into(),
            };
            let loaded = s.load_specs().loaded_by("t", unit, &target).unwrap();
            let spec = loaded.last_keyed().cloned();
            spec.and_then(|s| s.primary_key).map(|k| k.join(","))
        };
        spec("t", None, "waiting", Some("z"), "9");
        assert_eq!(last(None), None, "nothing loaded");
        spec("t", None, "old", Some("a"), "1");
        loaded("db.t", "", "old", "5");
        assert_eq!(
            last(None).as_deref(),
            Some("a"),
            "loaded before servers were told apart"
        );
        spec("t", None, "mid", Some("b"), "3");
        spec("t", None, "new", Some("c"), "4");
        loaded("db.t", "one", "new", "6");
        loaded("db.t", "one", "mid", "6");
        assert_eq!(
            last(None).as_deref(),
            Some("c"),
            "the newest run of the newest load"
        );
        spec("t", None, "keyless", None, "5");
        loaded("db.t", "one", "keyless", "7");
        spec("other", None, "o", Some("x"), "6");
        loaded("db.t", "one", "o", "8");
        spec("t", None, "elsewhere", Some("y"), "7");
        loaded("db.t", "two", "elsewhere", "9");
        loaded("db.u", "one", "elsewhere", "9");
        assert_eq!(last(None).as_deref(), Some("c"));
        assert_eq!(last(Some("public.t")), None, "another unit");
        spec("t", Some("public.t"), "u", Some("d"), "1");
        loaded("db.t", "one", "u", "1");
        assert_eq!(last(Some("public.t")).as_deref(), Some("d"));
    }

    /// The loaded columns are of this table, export, unit and server, those of the newest run of the newest load first, on both state databases.
    #[test]
    fn the_loaded_columns_come_newest_load_first() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        for s in &stores {
            let id = std::process::id();
            let (mine, other) = (format!("typed_{id}"), format!("typed_other_{id}"));
            let spec = |export: &str, unit: Option<&str>, run: &str, of: RivetType, at: &str| {
                let run = format!("{run}_{id}");
                s.load_specs()
                    .record_load_spec(export, unit, "", &[col("v", of)], None, &run)
                    .unwrap();
                s.db.execute(
                    "UPDATE export_load_spec_run SET captured_at = ?1 WHERE run_id = ?2",
                    &[at.into(), run.into()],
                )
                .unwrap();
            };
            let (here, there) = (format!("db.t_{id}"), format!("db.u_{id}"));
            let loaded = |table: &str, server: &str, run: &str, at: &str| {
                let run = format!("{run}_{id}");
                s.db.execute(
                    "INSERT INTO loaded_source_run (target_table, target_server, source_run_id, load_id, loaded_at)
                     VALUES (?1, ?2, ?3, 'L', ?4)",
                    &[table.into(), server.into(), run.into(), at.into()],
                )
                .unwrap();
            };
            let last = |unit| {
                let target = crate::state::TargetTable {
                    table: here.clone(),
                    server: "one".into(),
                };
                let columns = s.load_specs().loaded_by(&mine, unit, &target);
                let of = |c: Vec<LoadSpecColumn>| c[0].rivet_type.clone();
                columns
                    .unwrap()
                    .recent
                    .into_iter()
                    .map(|s| of(s.columns))
                    .collect::<Vec<_>>()
            };
            spec(&mine, None, "waiting", RivetType::Uuid, "9");
            assert_eq!(last(None), [], "nothing loaded");
            spec(&mine, None, "old", RivetType::Date, "1");
            loaded(&here, "", "old", "5");
            assert_eq!(
                last(None),
                [RivetType::Date],
                "before servers were told apart"
            );
            spec(&mine, None, "mid", RivetType::Int32, "3");
            spec(&mine, None, "new", RivetType::Int64, "4");
            loaded(&here, "one", "new", "6");
            loaded(&here, "one", "mid", "6");
            loaded(&here, "one", "unrecorded", "7");
            spec(&other, None, "o", RivetType::Bool, "6");
            loaded(&here, "one", "o", "8");
            spec(&mine, None, "elsewhere", RivetType::Json, "7");
            loaded(&here, "two", "elsewhere", "9");
            loaded(&there, "one", "elsewhere", "9");
            assert_eq!(
                last(None),
                [RivetType::Int64, RivetType::Int32, RivetType::Date],
                "the newest run of the newest load first"
            );
            assert_eq!(last(Some("public.t")), [], "another unit");
            spec(&mine, Some("public.t"), "u", RivetType::Text, "1");
            loaded(&here, "one", "u", "1");
            assert_eq!(last(Some("public.t")), [RivetType::Text]);
            let again = format!("old_{id}");
            s.db.execute(
                "UPDATE loaded_source_run SET loaded_at = '9' WHERE source_run_id = ?1",
                &[again.into()],
            )
            .unwrap();
            let order = [RivetType::Date, RivetType::Int64, RivetType::Int32];
            assert_eq!(last(None), order, "a set loaded again is the newest");
        }
    }

    /// The newest loads tell what the whole history does: 60 histories of up to 12 loads, each of up to 3 runs with or without rows, a record and a key, on both state databases.
    #[test]
    fn the_newest_loads_tell_what_the_whole_history_does() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        let mut settled = 0;
        for (s, history) in stores.iter().flat_map(|s| (0..60_u64).map(move |h| (s, h))) {
            let name = format!("told_{history}_{}", std::process::id());
            let mut dice = history.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut throw = |sides: u64| {
                dice ^= dice << 13;
                dice ^= dice >> 7;
                dice ^= dice << 17;
                dice % sides
            };
            let target = crate::state::TargetTable::new("one", format!("db.{name}"));
            for load in 0..throw(12) {
                let mut runs = Vec::new();
                for nth in 0..=throw(3) {
                    let run = format!("{name}_{load:02}_{nth}");
                    let rows = throw(3);
                    s.db.execute(
                        "INSERT INTO export_metrics (export_name, run_id, run_at, duration_ms, total_rows, status, mode)
                         VALUES (?1, ?2, '1', 1, ?3, 'success', ?4)",
                        &[
                            name.as_str().into(),
                            run.as_str().into(),
                            i64::from(rows > 0).into(),
                            ["incremental", "cdc"][usize::from(throw(5) == 0)].into(),
                        ],
                    )
                    .unwrap();
                    let column = ["a", "b", "c", "d"][usize::try_from(throw(4)).unwrap()];
                    let key = [column.to_string()];
                    let columns = [match throw(2) {
                        0 => col(column, RivetType::Text),
                        _ => col(column, RivetType::Text).marked_read_by(&key),
                    }];
                    let recorded = (throw(3) == 0).then_some(&key[..]);
                    if throw(5) > 0 {
                        s.load_specs()
                            .record_load_spec(&name, None, "", &columns, recorded, &run)
                            .unwrap();
                    }
                    runs.push(run);
                }
                let kind = throw(6);
                let record = crate::state::LoadRecord {
                    load_id: format!("L{name}_{load:02}"),
                    export_name: name.clone(),
                    target: crate::state::TargetTable {
                        server: ["one", ""][usize::from(throw(6) == 0)].into(),
                        ..target.clone()
                    },
                    warehouse: "w".into(),
                    mode: ["cdc", "compact"][usize::from(kind == 0)].into(),
                    source_run_ids: if kind == 0 { Vec::new() } else { runs },
                    rows_loaded: i64::from(throw(3) == 0),
                    status: ["success", "failed"][usize::from(kind == 1)].into(),
                    finished_at: format!("{load:02}"),
                    source_ident: String::new(),
                };
                s.loads().store_load(&record).unwrap();
            }
            let specs = s.load_specs();
            let near = specs.loaded_by(&name, None, &target).unwrap();
            let all = specs.ever_loaded_by(&name, None, &target).unwrap();
            settled += usize::from(!near.older.is_empty());
            let key = |l: &crate::state::LoadedBy| {
                l.last_keyed()
                    .map(|k| (k.columns.clone(), k.primary_key.clone()))
            };
            assert_eq!(near.read_key, all.read_key, "{history}");
            assert_eq!(near.carried, all.carried, "{history}");
            assert_eq!(key(&near), key(&all), "{history}");
            assert!(all.recent.starts_with(&near.recent), "{history}");
            let columns = |l: &crate::state::LoadedBy| {
                let mut sets: Vec<String> = l.sets().map(|s| format!("{:?}", s.columns)).collect();
                sets.sort();
                sets
            };
            assert_eq!(columns(&near), columns(&all), "{history}");
            let since = specs.columns_since_the_base(&name, None, &target).unwrap();
            assert_eq!(all.carried, since.into_iter().next().flatten(), "{history}");
        }
        assert!(
            settled > stores.len() * 10,
            "older loads left unread: {settled}"
        );
    }

    /// The loads back to the one the base last took are those since the newest a compaction merged, each by its newest run, on both state databases; a load of no row is none, and one of a run that recorded nothing says so.
    #[test]
    fn the_columns_since_the_base_go_back_to_the_last_merged_load() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        for s in &stores {
            let id = std::process::id();
            let (mine, table) = (format!("based_{id}"), format!("db.based_{id}"));
            let store =
                |step: &str, server: &str, mode: &str, runs: &[&str], rows: i64, status: &str| {
                    let record = crate::state::LoadRecord {
                        load_id: format!("L{step}_{server}_{id}"),
                        export_name: mine.clone(),
                        target: crate::state::TargetTable {
                            table: table.clone(),
                            server: server.into(),
                        },
                        warehouse: "w".into(),
                        mode: mode.into(),
                        source_run_ids: runs.iter().map(|r| format!("{r}_{id}")).collect(),
                        rows_loaded: rows,
                        status: status.into(),
                        finished_at: step.into(),
                        source_ident: String::new(),
                    };
                    s.loads().store_load(&record).unwrap();
                };
            let spec = |run: &str, column: &str, at: &str| {
                let run = format!("{run}_{id}");
                s.load_specs()
                    .record_load_spec(&mine, None, "", &[col(column, RivetType::Text)], None, &run)
                    .unwrap();
                s.db.execute(
                    "UPDATE export_load_spec_run SET captured_at = ?1 WHERE run_id = ?2",
                    &[at.into(), run.into()],
                )
                .unwrap();
            };
            let since = || {
                let target = crate::state::TargetTable {
                    table: table.clone(),
                    server: "one".into(),
                };
                let loads = s.load_specs().columns_since_the_base(&mine, None, &target);
                let of = |c: Option<Vec<LoadSpecColumn>>| c.map(|c| c[0].name.clone());
                let names: Vec<_> = loads.unwrap().into_iter().map(of).collect();
                names
                    .iter()
                    .map(|n| n.clone().unwrap_or("?".into()))
                    .collect::<Vec<_>>()
            };
            assert!(since().is_empty(), "nothing loaded");
            spec("a", "a", "1");
            spec("b", "b", "2");
            spec("none", "none", "3");
            spec("other", "other", "3");
            store("1", "one", "cdc", &["a"], 3, "success");
            store("2", "one", "cdc", &["b", "a2", "silent"], 3, "success");
            store("3", "one", "cdc", &["none"], 0, "success");
            store("3", "two", "cdc", &["other"], 3, "success");
            assert_eq!(since(), ["b", "a"], "every load that carried a row");
            store("4", "one", "compact", &[], 0, "success");
            store("5", "one", "compact", &[], 3, "failed");
            assert_eq!(since(), ["b", "a"], "a compaction that merged nothing");
            store("6", "one", "compact", &[], 3, "success");
            assert_eq!(since(), ["b"], "the load it merged last");
            store("7", "one", "cdc", &["silent7"], 3, "success");
            assert_eq!(since(), ["?", "b"], "a load that recorded no columns");
            spec("late", "late", "8");
            spec("later", "later", "9");
            store("8", "one", "cdc", &["later", "late"], 3, "success");
            assert_eq!(since(), ["later", "?", "b"], "the newest run of a load");
        }
    }

    /// A column as a run records it: its source type, its type, and whether the text is rivet's spelling of it.
    fn read_from(
        source_type: &str,
        rivet_type: RivetType,
        fidelity: TypeFidelity,
    ) -> LoadSpecColumn {
        LoadSpecColumn {
            source_type: source_type.into(),
            fidelity,
            ..col("v", rivet_type)
        }
    }

    /// Text rivet spells for an interval is not the text a column of text holds, and is the same as what it spelled before.
    #[test]
    fn text_spelled_by_rivet_equals_only_text_of_its_own_source_type() {
        use TypeFidelity::{Exact, LogicalString};
        let interval = read_from("interval", RivetType::String, LogicalString);
        let time = read_from("time", RivetType::Text, LogicalString);
        let text = read_from("text", RivetType::Text, Exact);
        let varchar = read_from("varchar", RivetType::String, Exact);
        let number = read_from("int4", RivetType::Int32, LogicalString);
        for (was, now, want) in [
            (&interval, &interval, true),
            (&interval, &text, false),
            (&text, &interval, false),
            (&interval, &time, false),
            (&text, &varchar, true),
            (&number, &text, true),
        ] {
            let told = format!("{} as {}", was.source_type, now.source_type);
            assert_eq!(was.reads_equal_as(now), want, "{told}");
        }
        assert!(interval.is_kind_of(&interval) && text.is_kind_of(&varchar));
        assert!(!interval.is_kind_of(&text) && !text.is_kind_of(&time));
    }

    /// A loaded timestamp stands beside one `columns:` declares zoned where the source type stayed, and not where the source column itself became zoned; files of the two are never read as one.
    #[test]
    fn timestamps_of_one_source_type_are_of_one_kind_once_loaded() {
        use TypeFidelity::Exact;
        let stamp = |zone: Option<&str>| RivetType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: zone.map(Into::into),
        };
        let naive = read_from("timestamp", stamp(None), Exact);
        let declared = read_from("timestamp", stamp(Some("UTC")), Exact);
        let zoned = read_from("timestamptz", stamp(Some("UTC")), Exact);
        let text = read_from("timestamp", RivetType::Text, Exact);
        assert!(naive.is_kind_of(&declared) && declared.is_kind_of(&naive));
        assert!(!naive.is_kind_of(&zoned) && !zoned.is_kind_of(&naive));
        assert!(!naive.is_kind_of(&text) && !text.is_kind_of(&naive));
        assert!(!naive.reads_equal_as(&declared) && declared.reads_equal_as(&zoned));
    }

    /// Two runs of one export name — in practice two CONFIGS sharing a state DB, each with an export called `users` over a different source.
    #[test]
    fn runs_with_an_unchanged_spec_share_one_stored_version() {
        let s = StateStore::open_in_memory().unwrap();
        let cols = vec![col("id", RivetType::Int64)];
        let key = ["id".to_string()];
        let versions = || {
            s.db.query_opt("SELECT COUNT(*) FROM load_spec_version", &[], |r| r.i64(0))
                .unwrap()
                .unwrap()
        };
        for run in ["r1", "r2", "r3"] {
            s.load_specs()
                .record_load_spec("t", None, "", &cols, Some(&key), run)
                .unwrap();
        }
        assert_eq!(versions(), 1, "an unchanged spec is stored once");
        s.load_specs()
            .record_load_spec("t", None, "", &cols, None, "r4")
            .unwrap();
        assert_eq!(versions(), 2, "a keyless spec is a new version");
        s.load_specs()
            .record_load_spec("t", None, "", &cols, Some(&key), "r5")
            .unwrap();
        assert_eq!(versions(), 2, "a returning spec reuses its version");
        let r4 = s
            .load_specs()
            .load_spec_of_run("t", None, "r4")
            .unwrap()
            .unwrap();
        assert_eq!((r4.columns, r4.primary_key), (cols.clone(), None));
        let r1 = s
            .load_specs()
            .load_spec_of_run("t", None, "r1")
            .unwrap()
            .unwrap();
        assert_eq!(r1.primary_key, Some(key.to_vec()));
    }

    #[test]
    fn each_run_keeps_its_own_spec_while_the_by_name_row_follows_the_last_writer() {
        let s = StateStore::open_in_memory().unwrap();
        let mine = vec![col("id", RivetType::Int64), col("v", RivetType::Int64)];
        let theirs = vec![col("_id", RivetType::Int32)];
        s.load_specs()
            .record_load_spec(
                "users",
                None,
                "",
                &mine,
                Some(&["id".to_string()]),
                "run_mine",
            )
            .unwrap();
        s.load_specs()
            .record_load_spec(
                "users",
                None,
                "",
                &theirs,
                Some(&["_id".to_string()]),
                "run_theirs",
            )
            .unwrap();

        let by_name = s
            .load_specs()
            .load_spec("users", None, "")
            .unwrap()
            .unwrap();
        assert_eq!(by_name.run_id.as_deref(), Some("run_theirs"), "last writer");

        let own = s
            .load_specs()
            .load_spec_of_run("users", None, "run_mine")
            .unwrap()
            .unwrap();
        assert_eq!(own.columns, mine);
        assert_eq!(own.primary_key, Some(vec!["id".to_string()]));
        let other = s
            .load_specs()
            .load_spec_of_run("users", None, "run_theirs")
            .unwrap()
            .unwrap();
        assert_eq!(other.columns, theirs);
        assert!(
            s.load_specs()
                .load_spec_of_run("users", None, "run_never")
                .unwrap()
                .is_none(),
            "a run that recorded nothing pins nothing"
        );
        s.load_specs()
            .record_load_spec("users", None, "", &mine, None, "run_mine")
            .unwrap();
        assert_eq!(
            s.load_specs()
                .load_spec_of_run("users", None, "run_mine")
                .unwrap()
                .unwrap()
                .primary_key,
            None
        );
        assert_eq!(
            s.load_specs()
                .load_spec_of_run("users", None, "run_theirs")
                .unwrap()
                .unwrap()
                .primary_key,
            Some(vec!["_id".to_string()])
        );
    }

    /// A `query:` export records NO key at run time.
    #[test]
    fn the_run_spec_borrows_an_init_recorded_key_but_never_another_runs() {
        let s = StateStore::open_in_memory().unwrap();
        let cols = vec![col("id", RivetType::Int64), col("v", RivetType::Int64)];
        s.load_specs()
            .record_primary_key("q", None, "", &["id".to_string()])
            .unwrap();
        s.load_specs()
            .record_load_spec("q", None, "", &cols, None, "run_1")
            .unwrap();
        assert_eq!(
            s.load_specs()
                .load_spec_of_run("q", None, "run_1")
                .unwrap()
                .unwrap()
                .primary_key,
            None,
            "the run itself recorded none"
        );
        let pinned = s
            .load_specs()
            .load_spec_of_run_with_init_key("q", None, "", "run_1")
            .unwrap()
            .unwrap();
        assert_eq!(
            pinned.primary_key,
            Some(vec!["id".to_string()]),
            "the init key applies"
        );
        assert_eq!(pinned.columns, cols, "the run's columns stay the run's");

        s.load_specs()
            .record_load_spec(
                "t",
                None,
                "",
                &cols,
                Some(&["_id".to_string()]),
                "other_run",
            )
            .unwrap();
        s.load_specs()
            .record_load_spec("t", None, "", &cols, None, "mine")
            .unwrap();
        assert_eq!(
            s.load_specs()
                .load_spec_of_run_with_init_key("t", None, "", "mine")
                .unwrap()
                .unwrap()
                .primary_key,
            None,
            "a run-recorded by-name key is the last-writer race, never borrowed"
        );
        s.load_specs()
            .record_load_spec("u", None, "", &cols, None, "mine")
            .unwrap();
        s.load_specs()
            .record_load_spec("u", None, "", &cols, Some(&["_id".to_string()]), "theirs")
            .unwrap();
        assert_eq!(
            s.load_specs()
                .load_spec_of_run_with_init_key("u", None, "", "mine")
                .unwrap()
                .unwrap()
                .primary_key,
            None,
            "a key another RUN wrote by name AFTER mine is never borrowed"
        );
    }

    /// `pk: auto` reads the recorded key, so a key a RUN captured from `table: orders` must not outlive the export's move to a `query:` that records none.
    #[test]
    fn a_capture_without_a_key_clears_the_key_a_run_recorded_before_it() {
        let s = StateStore::open_in_memory().unwrap();
        let pk = vec!["id".to_string()];
        s.load_specs()
            .record_load_spec(
                "q",
                None,
                "",
                &[col("id", RivetType::Int64)],
                Some(&pk),
                "run_1",
            )
            .unwrap();
        s.load_specs()
            .record_load_spec(
                "q",
                None,
                "",
                &[col("id", RivetType::Int64), col("v", RivetType::String)],
                None,
                "run_2",
            )
            .unwrap();

        let spec = s.load_specs().load_spec("q", None, "").unwrap().unwrap();
        assert_eq!(
            spec.primary_key, None,
            "the key belonged to a relation no longer read"
        );
        assert_eq!(spec.columns.len(), 2);
        assert_eq!(spec.run_id.as_deref(), Some("run_2"));
    }

    #[test]
    fn a_key_init_recorded_survives_the_run_that_records_the_columns() {
        let s = StateStore::open_in_memory().unwrap();
        let pk = vec!["b".to_string(), "a".to_string()];
        s.load_specs()
            .record_primary_key("q", None, "", &pk)
            .unwrap();
        let init_only = s.load_specs().load_spec("q", None, "").unwrap().unwrap();
        assert!(init_only.columns.is_empty());
        assert_eq!(init_only.origin, "init");

        s.load_specs()
            .record_load_spec("q", None, "", &[col("a", RivetType::Int32)], None, "run_1")
            .unwrap();
        let spec = s.load_specs().load_spec("q", None, "").unwrap().unwrap();
        assert_eq!(spec.primary_key, Some(pk.clone()));
        assert_eq!(spec.columns.len(), 1);
        s.load_specs()
            .record_load_spec("q", None, "", &[col("a", RivetType::Int32)], None, "run_2")
            .unwrap();
        assert_eq!(
            s.load_specs()
                .load_spec("q", None, "")
                .unwrap()
                .unwrap()
                .primary_key,
            Some(pk.clone()),
            "init's key outlives every keyless capture"
        );

        s.load_specs()
            .record_primary_key("q", None, "", &pk)
            .unwrap();
        assert_eq!(
            s.load_specs()
                .load_spec("q", None, "")
                .unwrap()
                .unwrap()
                .columns
                .len(),
            1
        );

        let seen = vec!["a".to_string()];
        s.load_specs()
            .record_load_spec(
                "q",
                None,
                "",
                &[col("a", RivetType::Int32)],
                Some(&seen),
                "run_3",
            )
            .unwrap();
        assert_eq!(
            s.load_specs()
                .load_spec("q", None, "")
                .unwrap()
                .unwrap()
                .primary_key,
            Some(seen)
        );
        s.load_specs()
            .record_load_spec("q", None, "", &[col("a", RivetType::Int32)], None, "run_4")
            .unwrap();
        assert_eq!(
            s.load_specs()
                .load_spec("q", None, "")
                .unwrap()
                .unwrap()
                .primary_key,
            None
        );
    }

    #[test]
    fn units_of_one_export_are_recorded_apart() {
        let s = StateStore::open_in_memory().unwrap();
        s.load_specs()
            .record_load_spec(
                "cdc",
                Some("a"),
                "",
                &[col("x", RivetType::Int32)],
                None,
                "r",
            )
            .unwrap();
        s.load_specs()
            .record_load_spec(
                "cdc",
                Some("b"),
                "",
                &[col("y", RivetType::Bool)],
                None,
                "r",
            )
            .unwrap();

        assert_eq!(
            s.load_specs()
                .load_spec("cdc", Some("a"), "")
                .unwrap()
                .unwrap()
                .columns[0]
                .name,
            "x"
        );
        assert_eq!(
            s.load_specs()
                .load_spec("cdc", Some("b"), "")
                .unwrap()
                .unwrap()
                .columns[0]
                .name,
            "y"
        );
        assert!(s.load_specs().load_spec("cdc", None, "").unwrap().is_none());
        assert!(
            s.load_specs()
                .load_spec("other", Some("a"), "")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn to_mapping_rederives_the_arrow_type_from_the_rivet_type() {
        let m = col("id", RivetType::Int64).to_mapping();
        assert_eq!(m.arrow_type, Some(arrow::datatypes::DataType::Int64));
        assert_eq!(
            LoadSpecColumn::from_mapping(&m),
            col("id", RivetType::Int64)
        );
    }
    #[test]
    fn a_server_text_column_is_recorded_as_text() {
        let mapping = TypeMapping {
            column_name: "c".into(),
            source_native_type: "money".into(),
            rivet_type: RivetType::Unsupported {
                native_type: "money".into(),
                reason: "no Arrow mapping".into(),
            },
            arrow_type: Some(arrow::datatypes::DataType::Utf8),
            fidelity: TypeFidelity::LogicalString,
            nullable: true,
            warnings: Vec::new(),
            delivery: crate::types::Delivery::Text(crate::types::TextForm::ServerText),
            refusal: None,
            once_probed_as: None,
            number: None,
        };
        assert_eq!(
            LoadSpecColumn::from_mapping(&mapping).rivet_type,
            RivetType::String
        );
    }
    /// One export name read from two sources keeps a spec and a key each.
    #[test]
    fn two_sources_of_one_export_name_keep_a_spec_each() {
        let s = StateStore::open_in_memory().unwrap();
        let cols = vec![col("id", RivetType::Int64)];
        s.load_specs()
            .record_load_spec(
                "orders",
                None,
                "mysql://h:3306/a",
                &cols,
                Some(&["code".to_string()]),
                "r_a",
            )
            .unwrap();
        s.load_specs()
            .record_load_spec(
                "orders",
                None,
                "postgres://h:5432/b",
                &cols,
                Some(&["no".to_string()]),
                "r_b",
            )
            .unwrap();
        let key = |src: &str| {
            s.load_specs()
                .load_spec("orders", None, src)
                .unwrap()
                .and_then(|l| l.primary_key)
        };
        assert_eq!(key("mysql://h:3306/a"), Some(vec!["code".to_string()]));
        assert_eq!(key("postgres://h:5432/b"), Some(vec!["no".to_string()]));
        assert_eq!(key("mssql://h:1433/c"), None);
        s.load_specs()
            .record_primary_key("orders", None, "", &["legacy_id".to_string()])
            .unwrap();
        assert_eq!(key("mssql://h:1433/c"), Some(vec!["legacy_id".to_string()]));
        s.load_specs()
            .record_primary_key("orders", None, "mssql://h:1433/c", &["c_id".to_string()])
            .unwrap();
        assert_eq!(key("mssql://h:1433/c"), Some(vec!["c_id".to_string()]));
        assert_eq!(key("mysql://h:3306/a"), Some(vec!["code".to_string()]));
    }

    /// A run with nothing recorded before sources were sends the state its three records in one unit of work, and nothing to adopt with.
    #[test]
    fn a_run_asks_for_no_adoption_where_every_spec_has_a_source() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        for s in &stores {
            let name = format!("adopted_{}", std::process::id());
            let run = |source: &str| {
                let cols = [col("id", RivetType::Int64)];
                let sent = StateStore::sent_by(|| {
                    s.load_specs()
                        .record_load_spec(&name, None, source, &cols, None, &name)
                        .unwrap();
                });
                sent.len()
            };
            assert_eq!([run("a"), run("a"), run("b")], [5, 5, 5]);
            s.load_specs()
                .record_primary_key(&name, None, "", &["id".to_string()])
                .unwrap();
            assert_eq!(run("a"), 6);
        }
    }

    /// The key recorded for no source is taken where the source has none, and never in place of one a run has read.
    #[test]
    fn a_key_of_no_source_fills_only_an_absent_one() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        for (i, s) in stores.iter().enumerate() {
            for (n, before, now, want) in [
                (0, None, None, None),
                (1, None, Some("now"), Some("now")),
                (2, Some(None), None, Some("init")),
                (3, Some(None), Some("now"), Some("now")),
                (4, Some(Some("was")), None, None),
                (5, Some(Some("was")), Some("now"), Some("now")),
            ] {
                let name = format!("filled_{}_{i}_{n}", std::process::id());
                let specs = s.load_specs();
                let run = |key: Option<&str>| {
                    let key = key.map(|k| vec![k.to_string()]);
                    let cols = [col("id", RivetType::Int64)];
                    specs
                        .record_load_spec(&name, None, "a", &cols, key.as_deref(), &name)
                        .unwrap();
                };
                if let Some(before) = before {
                    run(before);
                    specs
                        .record_primary_key(&name, None, "", &["init".to_string()])
                        .unwrap();
                }
                run(now);
                let held = |source: &str| {
                    let row = s.db.query_opt(
                        "SELECT primary_key_json, key_origin FROM export_load_spec \
                         WHERE export_name = ?1 AND source = ?2",
                        &[name.as_str().into(), source.into()],
                        |r| (r.opt_text(0), r.opt_text(1)),
                    );
                    row.unwrap()
                };
                let origin = want.map(|w| if w == "init" { "init" } else { "run" });
                let want = want.map(|w| format!("[\"{w}\"]"));
                assert_eq!(held("a"), Some((want, origin.map(str::to_string))), "{n}");
                assert_eq!(held(""), None, "{n}");
            }
        }
    }

    /// The key `rivet init` recorded for no source goes to the only source that runs, and is lent to no other one after that.
    #[test]
    fn a_key_of_no_source_goes_to_the_only_source_that_runs() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        for s in &stores {
            for ran_before in ["", "a", "ab"] {
                let name = format!("unscoped_{}_{ran_before}", std::process::id());
                let run = |source: &str| {
                    let cols = [col("id", RivetType::Int64)];
                    s.load_specs()
                        .record_load_spec(&name, None, source, &cols, None, &name)
                        .unwrap()
                };
                let borrowed = |source: &str| {
                    let spec = s
                        .load_specs()
                        .load_spec_of_run_with_init_key(&name, None, source, &name);
                    spec.unwrap().unwrap().primary_key.is_some()
                };
                ran_before.matches(char::is_alphabetic).for_each(run);
                s.load_specs()
                    .record_primary_key(&name, None, "", &["id".to_string()])
                    .unwrap();
                run("a");
                run("b");
                let of_two = ran_before == "ab";
                assert_eq!(
                    (borrowed("a"), borrowed("b")),
                    (true, of_two),
                    "{ran_before:?}"
                );
            }
        }
    }

    /// Two `rivet init` runs of one export name on two sources keep a key each.
    #[test]
    fn two_inits_of_one_export_name_keep_a_key_each() {
        let s = StateStore::open_in_memory().unwrap();
        s.load_specs()
            .record_primary_key("q", None, "mysql://h:3306/a", &["a_id".to_string()])
            .unwrap();
        s.load_specs()
            .record_primary_key("q", None, "mssql://h:1433/b", &["b_id".to_string()])
            .unwrap();
        let cols = vec![col("x", RivetType::Int64)];
        for (src, run) in [("mysql://h:3306/a", "ra"), ("mssql://h:1433/b", "rb")] {
            s.load_specs()
                .record_load_spec("q", None, src, &cols, None, run)
                .unwrap();
        }
        let key = |src: &str, run: &str| {
            let by_name = s
                .load_specs()
                .load_spec("q", None, src)
                .unwrap()
                .and_then(|l| l.primary_key);
            let of_run = s
                .load_specs()
                .load_spec_of_run_with_init_key("q", None, src, run)
                .unwrap()
                .and_then(|l| l.primary_key);
            (by_name, of_run)
        };
        let a = Some(vec!["a_id".to_string()]);
        let b = Some(vec!["b_id".to_string()]);
        assert_eq!(key("mysql://h:3306/a", "ra"), (a.clone(), a));
        assert_eq!(key("mssql://h:1433/b", "rb"), (b.clone(), b));
    }
    /// The columns a spec lists as finer than a microsecond are exactly the flagged ones, in column order.
    #[test]
    fn a_spec_lists_only_the_columns_flagged_finer_than_a_microsecond() {
        let flagged = |name: &str, finer: bool| LoadSpecColumn {
            finer_than_microsecond: finer,
            ..col(name, RivetType::Int64)
        };
        let spec = LoadSpec {
            export_name: "e".into(),
            unit: None,
            columns: vec![flagged("a", true), flagged("b", false), flagged("c", true)],
            primary_key: None,
            run_id: None,
            origin: String::new(),
            captured_at: String::new(),
        };
        assert_eq!(
            spec.finer_than_microsecond_columns(),
            vec!["a".to_string(), "c".to_string()]
        );
        let none = LoadSpec {
            columns: vec![flagged("a", false)],
            ..spec
        };
        assert_eq!(none.finer_than_microsecond_columns(), Vec::<String>::new());
    }

    /// The key a run read its rows by comes back from its columns, per unit, of the newest loaded run, and is absent where none was marked.
    #[test]
    fn the_key_a_run_was_read_by_is_kept_with_its_columns() {
        let mut stores = vec![StateStore::open_in_memory().unwrap()];
        stores.extend(StateStore::postgres_for_test());
        for s in &stores {
            let name = format!("read_key_{}", std::process::id());
            let target = crate::state::TargetTable::new("srv", format!("db.{name}"));
            let load = |run: &str, unit: &str, key: &[&str], second: u32| {
                let key: Vec<String> = key.iter().map(ToString::to_string).collect();
                let cols = ["id", "Code"].map(|c| col(c, RivetType::Int64).marked_read_by(&key));
                let run = format!("{name}-{run}");
                s.load_specs()
                    .record_load_spec(&name, Some(unit), "", &cols, None, &run)
                    .unwrap();
                s.loads()
                    .store_load(&crate::state::LoadRecord {
                        source_ident: String::new(),
                        load_id: format!("L-{run}"),
                        export_name: name.clone(),
                        target: target.clone(),
                        warehouse: "bigquery".into(),
                        mode: "cdc".into(),
                        source_run_ids: vec![run.clone()],
                        rows_loaded: 1,
                        status: "success".into(),
                        finished_at: format!("2026-01-01T00:00:0{second}Z"),
                    })
                    .unwrap();
                let spec = s.load_specs().load_spec_of_run(&name, Some(unit), &run);
                spec.unwrap().unwrap().read_key()
            };
            let last = |unit: &str| {
                let specs = s.load_specs();
                specs
                    .loaded_by(&name, Some(unit), &target)
                    .unwrap()
                    .read_key
            };
            let names =
                |key: &[&str]| Some(key.iter().map(ToString::to_string).collect::<Vec<_>>());
            assert_eq!(last("a"), None, "nothing loaded");
            assert_eq!(load("r1", "a", &["id"], 1), names(&["id"]));
            assert_eq!(load("r2", "a", &["code", "ID"], 2), names(&["id", "Code"]));
            assert_eq!(load("r3", "b", &[], 3), None);
            assert_eq!(last("a"), names(&["id", "Code"]));
            assert_eq!(last("b"), None, "recorded without a key");
            let run = format!("{name}-r2");
            let specs = s.load_specs();
            let spec = || {
                specs
                    .load_spec_of_run(&name, Some("a"), &run)
                    .unwrap()
                    .unwrap()
            };
            specs
                .record_folded_by(&spec(), &run, &["id".into()])
                .unwrap();
            assert_eq!(last("a"), names(&["id"]), "the load folded by another key");
            assert_eq!(spec().columns.len(), 2, "the columns stay");
            let first = format!("{name}-r1");
            let first = specs.load_spec_of_run(&name, Some("a"), &first).unwrap();
            assert_eq!(first.unwrap().read_key(), names(&["id"]));
            assert_eq!(load("r4", "a", &["Code"], 4), names(&["Code"]));
            assert_eq!(last("a"), names(&["Code"]));
            for (rows, mode, want) in [
                (0, "cdc", "Code"),
                (1, "incremental", "Code"),
                (0, "incremental", "id"),
            ] {
                let metric = crate::state::MetricRow {
                    export_name: name.clone(),
                    run_id: format!("{name}-r4"),
                    total_rows: rows,
                    status: "success".into(),
                    mode: Some(mode.into()),
                    ..Default::default()
                };
                s.metrics().record_metric_full(&metric).unwrap();
                assert_eq!(last("a"), names(&[want]), "{mode} {rows}");
            }
            let plain = serde_json::to_string(&col("id", RivetType::Int64)).unwrap();
            assert!(!plain.contains("in_read_key"), "{plain}");
        }
    }
}

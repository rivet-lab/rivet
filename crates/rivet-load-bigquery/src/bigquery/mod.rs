//! The BigQuery `TargetLoader`: a free `LOAD DATA` with the native types declared inline, over the REST API, each job labelled for cost.

use crate::bq_rest::{BigQueryApi, Refusal};
use crate::config::capability::EngineCapabilities as _;
use crate::load::TargetLoader;
use crate::load::plan::{Clustering, Granularity, PartitionForm, PartitionKey, TablePartition};
use crate::load::renamed::{HeldColumn, RenameControl};
use crate::load::target::{TypeClash, Warehouse as _};
use crate::scalar::to_usize;
use crate::types::target::{BqType, FileColumn, TargetColumnSpec, TargetType};
use anyhow::{Context as _, Result};
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

#[cfg(test)]
mod cdc_tests;
pub(crate) mod compaction;
mod ddl;
mod row_policies;
mod shape;
#[cfg(test)]
mod tests;

use ddl::{
    build_adoption_sql, build_alter_add_columns_sql, build_clone_sql, build_column_overlap_sql,
    build_create_changes_sql, build_drop_sql, build_empty_table_sql, build_file_schema,
    build_kept_file_schema, build_leftovers_sql, build_load_data_sql, build_rebuild_copy_sql,
    build_rebuild_swap_sql, build_rename_columns_sql, build_schema, empty_run_note, leftover_names,
    sql_string,
};
use row_policies::{any_policy, build_hold_sql};
use shape::{
    TableProps, TableShape, changelog_options_sql, changelog_partition, check_cluster_columns,
    classify_drift, clustering_patch, creation_options, keeps_own_clustering, options_drift,
    parse_columns, parse_held_types, parse_table_props, parse_table_shape, rebuild_policy_refusal,
    shape_conflict, staging_options, table_clustering, table_props_options, unwanted_expiry,
};

/// Maximum clustering columns BigQuery allows.
pub(crate) const MAX_CLUSTER_COLUMNS: usize = 4;

/// Loads Rivet Parquet into a BigQuery dataset over the REST API.
#[derive(Debug, Clone)]
pub struct BigQueryLoader {
    pub project: String,
    pub dataset: String,
    /// The resolved `load.partition` of the table the load writes.
    pub partition: Option<TablePartition>,
    /// Up to 4 clustering columns, and whether the config wrote them.
    pub clustering: Clustering,
    /// Load-run correlation id, emitted as the automatic `rivet_run:<id>` job label so every job of one `rivet load` invocation shares a run key.
    pub run_id: Option<String>,
    /// The destination the Parquet is staged under.
    pub destination: Option<crate::config::DestinationConfig>,
    /// The CDC layout: under `BaseAndBuffer`, `<table>__changes` is a per-cycle buffer.
    pub layout: crate::load::plan::CdcLayout,
    /// The REST client, built on first use and shared by every clone.
    pub api: Arc<OnceLock<BigQueryApi>>,
    /// Columns loaded under their Parquet name and renamed after, as (file name, warehouse name).
    renames: Vec<crate::load::plan::Rename>,
    /// Where the client records every job it finishes.
    journal: crate::load::result::JobJournal,
}

impl BigQueryLoader {
    pub fn new(project: impl Into<String>, dataset: impl Into<String>) -> Self {
        Self {
            project: project.into(),
            dataset: dataset.into(),
            partition: None,
            clustering: Clustering::Auto(Vec::new()),
            run_id: None,
            layout: crate::load::plan::CdcLayout::LogAndView,
            destination: None,
            api: Arc::new(OnceLock::new()),
            renames: Vec::new(),
            journal: Default::default(),
        }
    }

    /// Record every job this loader runs in `journal`.
    pub fn journaled(mut self, journal: crate::load::result::JobJournal) -> Self {
        self.journal = journal;
        self
    }

    /// Partition the table the load creates.
    pub fn partition(mut self, partition: TablePartition) -> Self {
        self.partition = Some(partition);
        self
    }

    /// The `PARTITION BY` expression, when the load partitions.
    fn partition_expr(&self) -> Option<&str> {
        self.partition.as_ref().map(|p| p.expr.as_str())
    }

    /// Set the load-run correlation id, emitted as the `rivet_run` job label.
    pub fn staged_under(mut self, dest: crate::config::DestinationConfig) -> Self {
        self.destination = Some(dest);
        self
    }

    /// Load these columns under their Parquet name and rename them to the warehouse name.
    pub fn renamed(mut self, renames: Vec<crate::load::plan::Rename>) -> Self {
        self.renames = renames;
        self
    }

    /// The columns the files of `specs` hold under another name, as (file name, warehouse name).
    fn file_renames(&self, specs: &[TargetColumnSpec]) -> Result<Vec<crate::load::plan::Rename>> {
        let mut renames = self.renames.clone();
        for spec in specs {
            let column = &spec.column_name;
            match &spec.read_from {
                None => {}
                Some(FileColumn::Named(held)) => {
                    renames.retain(|(_, name)| name != column);
                    if !held.eq_ignore_ascii_case(column) {
                        renames.push((held.clone(), column.clone()));
                    }
                }
                Some(FileColumn::Absent) => {
                    return Err(crate::load::renamed::name_taken_over(column));
                }
            }
        }
        Ok(renames)
    }

    /// Append `batches` to `changes` one job at a time, `renames` from the names in the files.
    fn append_renamed(
        &self,
        changes: &str,
        specs: &[TargetColumnSpec],
        renames: &[crate::load::plan::Rename],
        batches: &[Vec<String>],
        partition: Option<&TablePartition>,
    ) -> Result<()> {
        let staging = append_staging(changes);
        let staging_fqtn = self.fqtn(&staging);
        let schema = build_file_schema(specs, renames);
        let partition_expr = partition.map(|p| p.expr.as_str());
        let drop = format!("DROP TABLE IF EXISTS `{staging_fqtn}`;");
        for batch in batches {
            self.run_sql(&drop, "load", changes)?;
            let load = build_load_data_sql(
                &staging_fqtn,
                true,
                &schema,
                partition_expr,
                self.cluster_by(),
                None,
                batch,
            );
            self.run_sql(&load, "load", changes)?;
            if let Some(rename) = build_rename_columns_sql(&staging_fqtn, renames) {
                self.run_sql(&rename, "load", changes)?;
            }
            self.api()?.copy_append(
                &self.dataset,
                &staging,
                changes,
                &self.labels("load", changes),
            )?;
        }
        self.run_sql(&drop, "load", changes)
    }

    /// The CDC layout the load writes (see the field).
    pub fn layout(mut self, layout: crate::load::plan::CdcLayout) -> Self {
        self.layout = layout;
        self
    }

    /// The load jobs `uris` need under the TARGET's partition.
    fn batches(
        &self,
        uris: &[String],
        partition: Option<&TablePartition>,
    ) -> Result<Vec<Vec<String>>> {
        let keyed = partition.filter(|p| p.key.column().is_some());
        match self.destination.as_ref().zip(keyed) {
            Some((dest, partition)) => {
                let store = crate::load::open_store(dest)?;
                crate::load::partition_budget::plan_load_batches(&store, uris, partition)
            }
            None => Ok(vec![uris.to_vec()]),
        }
    }

    pub fn run_id(mut self, id: impl Into<String>) -> Self {
        self.run_id = Some(id.into());
        self
    }

    /// Cluster the table the load creates on `columns`, as a written clustering.
    #[cfg(test)]
    pub fn clustered_on(mut self, columns: Vec<String>) -> Self {
        self.clustering = Clustering::Written(columns);
        self
    }

    /// The clustering columns.
    pub fn cluster_by(&self) -> &[String] {
        self.clustering.columns()
    }

    /// The REST client, built once per loader (and shared with its clones).
    fn api(&self) -> Result<&BigQueryApi> {
        if let Some(api) = self.api.get() {
            return Ok(api);
        }
        let credential = match &self.destination {
            Some(dest) => crate::config::DestinationCredential::choose(dest, "destination")?,
            None => crate::config::DestinationCredential::Ambient,
        };
        let built = BigQueryApi::for_dataset(&self.project, &self.dataset, &credential)?
            .journaled(self.journal.clone());
        Ok(self.api.get_or_init(|| built))
    }

    /// The automatic + user labels for a job, keyed for `configuration.labels`.
    fn labels(&self, op: &str, table: &str) -> BTreeMap<String, String> {
        build_labels(op, table, self.run_id.as_deref())
    }

    /// Run a SQL statement (free `LOAD DATA` load job or a billed CTAS/query), tagged with `rivet_op:<op>` + `rivet_table:<table>` for cost attribution.
    fn run_sql(&self, sql: &str, op: &str, table: &str) -> Result<()> {
        self.api()?
            .run_query(sql, &self.labels(op, table))
            .map_err(augment_partition_limit)
            .map(|_job_id| ())
    }

    /// Rows in `table`: table metadata for a table, a `COUNT(*)` for a view.
    fn count_rows(&self, table: &str) -> Result<u64> {
        let api = self.api()?;
        match api.table_num_rows(&self.dataset, table)? {
            Some(rows) => Ok(rows),
            None => api.run_query_scalar(
                &format!("SELECT COUNT(*) AS n FROM `{}`", self.fqtn(table)),
                &self.labels("load", table),
            ),
        }
    }

    /// Refuse a clustering list BigQuery would reject or that is not a plain identifier.
    fn check_cluster_by(&self) -> Result<()> {
        check_cluster_columns(self.cluster_by())
    }

    /// The partitioning, clustering and partition options of `table` from `tables.get`, or `None` when it is no base table.
    fn existing_shape(&self, table: &str) -> Result<Option<TableShape>> {
        Ok(self
            .api()?
            .table_metadata(&self.dataset, table)?
            .as_ref()
            .map(parse_table_shape))
    }
}

/// The report of a compaction that merged `rows` change rows in `jobs` statements.
fn compacted(
    base: String,
    (rows, jobs): (u64, usize),
    had_buffer: bool,
) -> crate::load::CompactReport {
    crate::load::CompactReport {
        base,
        changes_rows: rows,
        merge_jobs: jobs,
        had_buffer,
    }
}

/// The compaction probe's one row, a missing cell read as empty.
fn probe_answer(row: &[Option<String>]) -> compaction::CompactProbe {
    let cell = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
    compaction::CompactProbe {
        rows: cell(0).parse().unwrap_or(0),
        lo: cell(1),
        hi: cell(2),
        nulls: cell(3).parse().unwrap_or(0),
        in_lo: cell(4),
        in_hi: cell(5),
    }
}

impl TargetLoader for BigQueryLoader {
    fn changes_has_prior_changes(&self, table: &str) -> Result<bool> {
        let fqtn = self.fqtn(&format!("{table}__changes"));
        let filter = seeded!(
            "rebaseline-over-a-first-baseline",
            " WHERE __op IS NOT NULL",
            ""
        );
        let sql = format!("SELECT COUNT(*) AS n FROM (SELECT 1 FROM `{fqtn}`{filter} LIMIT 1)");
        match self
            .api()?
            .run_query_scalar(&sql, &self.labels("load", table))
        {
            Ok(n) => Ok(n > 0),
            Err(e) if refusal_of(&e) == Some(Refusal::NotFound) => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn fqtn(&self, table: &str) -> String {
        format!("{}.{}.{}", self.project, self.dataset, table)
    }

    fn server(&self) -> String {
        BigQuery.server_key(&self.project)
    }

    fn object_kind(&self, table: &str) -> Result<crate::load::ObjectKind> {
        self.api()?.object_kind(&self.dataset, table)
    }

    fn column_overlap(&self, table: &str, names: &[&str]) -> Result<(u64, u64)> {
        let (total, matched) = build_column_overlap_sql(&self.project, &self.dataset, table, names);
        let (api, labels) = (self.api()?, self.labels("load", table));
        Ok((
            api.run_query_scalar(&total, &labels)?,
            api.run_query_scalar(&matched, &labels)?,
        ))
    }

    fn held_types(&self, names: &[String]) -> Result<Vec<crate::load::HeldType>> {
        let mut held = Vec::new();
        for name in names {
            let meta = self.api()?.table_metadata(&self.dataset, name)?;
            held.extend(meta.iter().flat_map(|m| parse_held_types(name, m)));
        }
        Ok(held)
    }

    fn column_names(&self, table: &str) -> Result<Vec<String>> {
        let held = self.held_columns(table)?;
        Ok(held.into_iter().map(|c| c.name).collect())
    }

    fn same_column(&self, a: &str, b: &str) -> bool {
        a.eq_ignore_ascii_case(b)
    }

    fn row_count(&self, table: &str) -> Result<u64> {
        self.count_rows(table)
    }

    fn check_adoption(
        &self,
        _table: &str,
        _specs: &[TargetColumnSpec],
        _uris: &[String],
        _pk: &[String],
    ) -> Result<()> {
        self.check_cluster_by()
    }

    fn adopt_as_changelog(&self, table: &str) -> Result<()> {
        let src = self.fqtn(table);
        let changes = self.fqtn(&format!("{table}__changes"));
        let shape = self.existing_shape(table)?.unwrap_or_default();
        for sql in build_adoption_sql(&src, table, &changes, &shape) {
            self.run_sql(&sql, "load", table)?;
        }
        if shape.require_partition_filter {
            eprintln!(
                "  note: `{changes}` does not require a partition filter, unlike `{src}` did — \
                 the current-state view reads all of it"
            );
        }
        if shape.expires_load_dates() {
            eprintln!(
                "  note: `{changes}` keeps its load-date partitions without expiry — expiring them \
                 would drop rows that never changed from the current-state view"
            );
        }
        if keeps_own_clustering(&shape, self.cluster_by(), self.clustering.is_written()) {
            eprintln!(
                "  note: `{changes}` keeps the clustering `{src}` had ({}); a written `cluster_by` \
                 would re-cluster it",
                shape.cluster.join(", ")
            );
        }
        Ok(())
    }

    fn shape(&self) -> Option<&dyn crate::load::ShapeControl> {
        Some(self)
    }

    fn merges(&self) -> Option<&dyn crate::load::merge::MergeControl> {
        None
    }

    fn renames(&self) -> Option<&dyn RenameControl> {
        Some(self)
    }

    fn materialize(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        expected_rows: Option<u64>,
    ) -> Result<u64> {
        self.check_cluster_by()?;
        let target = self.fqtn(table);
        let meta = self.api()?.table_metadata(&self.dataset, table)?;
        let existing = meta.as_ref().map(parse_table_shape);
        let before = meta.as_ref().map(parse_table_props);
        let kept = before.clone().unwrap_or_default();
        let renames = self.file_renames(specs)?;
        let schema = build_kept_file_schema(specs, &renames, &kept);
        let cluster = table_clustering(&self.clustering, existing.as_ref());
        check_cluster_columns(cluster)?;
        if uris.is_empty() {
            eprintln!("{}", empty_run_note(&target, existing.is_some()));
            let options = creation_options(existing.is_none(), self.partition.as_ref());
            let sql = build_empty_table_sql(
                &target,
                existing.is_some(),
                &build_schema(specs),
                self.partition_expr(),
                cluster,
                options.as_deref(),
            );
            self.run_sql(&sql, "load", table)?;
            return self.count_rows(table);
        }
        let held = any_policy(&self.row_policies(table, existing.as_ref())?);
        let batches = self.batches(uris, self.partition.as_ref())?;
        let staging = full_load_staging(table);
        let staging_fqtn = self.fqtn(&staging);
        eprintln!(
            "  {target}: {} files in {} load jobs (≤ {} partitions each) via `{staging_fqtn}`",
            uris.len(),
            batches.len(),
            crate::load::partition_budget::MAX_PARTITIONS_PER_JOB
        );
        let drop_staging = build_drop_sql(&staging_fqtn);
        self.run_sql(&drop_staging, "load", table)?;
        let fresh = staging_options(self.partition.as_ref(), &kept);
        if held {
            let created = build_empty_table_sql(
                &staging_fqtn,
                false,
                &schema,
                self.partition_expr(),
                cluster,
                fresh.as_deref(),
            );
            self.run_sql(&created, "load", table)?;
            self.run_sql(&build_hold_sql(&staging_fqtn), "load", table)?;
        }
        for (i, batch) in batches.iter().enumerate() {
            let sql = match (held, i) {
                (false, 0) => build_load_data_sql(
                    &staging_fqtn,
                    true,
                    &schema,
                    self.partition_expr(),
                    cluster,
                    fresh.as_deref(),
                    batch,
                ),
                (true | false, _) => {
                    build_load_data_sql(&staging_fqtn, false, &schema, None, &[], None, batch)
                }
            };
            self.run_sql(&sql, "load", table)?;
        }
        if let Some(rename) = build_rename_columns_sql(&staging_fqtn, &renames) {
            self.run_sql(&rename, "load", table)?;
        }
        let staged = self.count_rows(&staging)?;
        crate::load::check_staged_rows(&target, staged, expected_rows, || {
            if let Err(e) = self.run_sql(&drop_staging, "load", table) {
                log::warn!(target: "rivet::load::bigquery", "could not drop the staging table `{staging_fqtn}`: {e:#}; the next load of the table replaces it");
            }
        })?;
        let policies = self.row_policies(table, existing.as_ref())?;
        self.replace_by_clone(table, &staging_fqtn, (&policies, held), kept.expiration_ms)?;
        let rows = self.count_rows(table)?;
        let meta = self.api()?.table_metadata(&self.dataset, table)?;
        let cloned = meta.as_ref().map(parse_table_shape);
        let given = meta.as_ref().map(parse_table_props).unwrap_or_default();
        let alters = [
            unwanted_expiry(&target, before.as_ref(), &given),
            options_drift(&target, cloned.as_ref(), self.partition.as_ref()),
        ];
        for alter in alters.iter().flatten() {
            self.run_sql(alter, "load", table)?;
        }
        Ok(rows)
    }

    fn append_changelog(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        uris: &[String],
        _pk: &[String],
        over_held: Option<i64>,
    ) -> Result<u64> {
        self.check_cluster_by()?;
        let renames = crate::load::before_write(self.file_renames(specs))?;
        let mut full = crate::load::cdc::meta_column_specs(&crate::bigquery::BigQuery);
        full.extend(
            specs
                .iter()
                .filter(|s| !is_meta_column(&s.column_name))
                .cloned(),
        );
        let schema = build_schema(&full);

        let changes = format!("{table}__changes");
        let changes_fqtn = self.fqtn(&changes);

        if let Some(mark) = over_held {
            let rank_below =
                crate::load::cdc::rank_held_below_sql(&format!("`{changes_fqtn}`"), mark);
            self.run_sql(&rank_below, "load", &changes)?;
        }

        let log_partition_decl = if self.layout.log_is_disposable() {
            None
        } else {
            self.partition.as_ref()
        };
        let existed = self
            .api()?
            .table_metadata(&self.dataset, &changes)?
            .is_some();
        let create = build_create_changes_sql(
            &changes_fqtn,
            &schema,
            log_partition_decl,
            self.cluster_by(),
        );
        self.run_sql(&create, "load", &changes)?;

        let alter = if existed {
            build_alter_add_columns_sql(&changes_fqtn, &full)
        } else {
            None
        };
        if let Some(alter) = alter {
            self.run_sql(&alter, "load", &changes)?;
        }
        let log_partition = self.partition.as_ref().map(changelog_partition);
        let settle = if self.layout.log_is_disposable() {
            None
        } else {
            options_drift(
                &changes_fqtn,
                self.existing_shape(&changes)?.as_ref(),
                log_partition.as_ref(),
            )
        };
        if let Some(alter) = settle {
            self.run_sql(&alter, "load", &changes)?;
            eprintln!("  note: `{changes_fqtn}` partition options changed: {alter}");
        }

        let before = self.count_rows(&changes)?;
        if uris.is_empty() {
            return Ok(0);
        }
        let batches = self.batches(uris, log_partition_decl)?;
        if let [_, _, ..] = batches.as_slice() {
            eprintln!(
                "  {changes_fqtn}: {} files in {} append jobs (≤ {} partitions each)",
                uris.len(),
                batches.len(),
                crate::load::partition_budget::MAX_PARTITIONS_PER_JOB
            );
        }
        if renames.is_empty() {
            for batch in &batches {
                let load =
                    build_load_data_sql(&changes_fqtn, false, &schema, None, &[], None, batch);
                self.run_sql(&load, "load", &changes)?;
            }
        } else {
            self.append_renamed(&changes, &full, &renames, &batches, log_partition_decl)?;
        }
        let after = self.count_rows(&changes)?;
        crate::load::rows_added(&changes, before, after)
    }

    fn flag_absent_from_buffer(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        pk: &[String],
    ) -> Result<u64> {
        self.append_changelog(table, specs, &[], pk, None)?;
        let changes = format!("{table}__changes");
        let columns: Vec<&str> = specs
            .iter()
            .map(|s| s.column_name.as_str())
            .filter(|c| !is_meta_column(c))
            .collect();
        let keys: Vec<&str> = pk.iter().map(String::as_str).collect();
        let sql = crate::load::cdc::absent_as_deleted_sql(
            &crate::bigquery::BigQuery,
            &self.fqtn(table),
            &self.fqtn(&changes),
            &columns,
            &keys,
        );
        let before = self.count_rows(&changes)?;
        self.run_sql(&sql, "load", &changes)?;
        crate::load::rows_added(&changes, before, self.count_rows(&changes)?)
    }

    fn warehouse(&self) -> &'static dyn crate::load::target::Warehouse {
        &crate::bigquery::BigQuery
    }

    fn compact(
        &self,
        table: &str,
        specs: &[TargetColumnSpec],
        pk: &[String],
        order: crate::load::cdc::CompactOrder,
    ) -> Result<crate::load::CompactReport> {
        use compaction::{
            CompactArm, compact_arm, compact_probe_sql, compact_script_sql, plan_compact_merges,
        };
        let base = self.fqtn(table);
        let changes = format!("{table}__changes");
        let changes_fqtn = self.fqtn(&changes);
        let api = crate::load::before_write(self.api())?;

        let key = self.partition.as_ref().map(|p| &p.key);
        let arm = compact_arm(key);

        let merging = merging_table(table);
        let merging_fqtn = self.fqtn(&merging);
        let leftover =
            crate::load::before_write(api.table_metadata(&self.dataset, &merging))?.is_some();
        let buffer = crate::load::before_write(api.table_metadata(&self.dataset, &changes))?;
        if nothing_to_compact(buffer.is_some(), leftover) {
            return Ok(compacted(base, (0, 0), false));
        }
        if let Some(alter) = build_alter_add_columns_sql(&base, specs) {
            self.run_sql(&alter, "merge", table)?;
        }
        let mut recovered = (0u64, 0usize);
        if leftover {
            eprintln!(
                "  note: `{merging_fqtn}` is left over from a compaction that did not complete \
                 (its job died, or its MERGE failed — see that compact's error) — merging it \
                 before this run's buffer"
            );
            let script = compact_script_sql(
                &base,
                &merging_fqtn,
                None,
                specs,
                pk,
                order.clone(),
                arm.recovery_day_column(),
            );
            let row = api.run_query_first_row(&script, &self.labels("merge", table))?;
            recovered = compact_summary(&row)?;
        }

        let Some(buffer) = buffer else {
            return Ok(compacted(base, (0, 0), false).with_recovered(recovered.0, recovered.1));
        };
        if buffer.get("numRows").and_then(serde_json::Value::as_str) == Some("0") {
            self.run_sql(&format!("DROP TABLE `{changes_fqtn}`;"), "merge", table)?;
            return Ok(compacted(base, (0, 0), true).with_recovered(recovered.0, recovered.1));
        }
        crate::test_hook::maybe_panic_at("compact_before_merge");
        if let CompactArm::Scripted { day_column } = arm {
            let script = compact_script_sql(
                &base,
                &merging_fqtn,
                Some(compaction::CompactRename {
                    from_fqtn: &changes_fqtn,
                    to_bare: &merging,
                }),
                specs,
                pk,
                order,
                day_column,
            );
            let row = api.run_query_first_row(&script, &self.labels("merge", table))?;
            let merged = compact_summary(&row)?;
            crate::test_hook::maybe_panic_at("compact_after_merge");
            return Ok(compacted(base, merged, true).with_recovered(recovered.0, recovered.1));
        }
        let part_col = key.and_then(PartitionKey::column);
        let time_type = matches!(key, Some(PartitionKey::Time { .. })).then(|| {
            part_col.map_or(BqType::Timestamp.into(), |c| {
                compaction::column_type_of(specs, c)
            })
        });
        let probe = compact_probe_sql(
            &changes_fqtn,
            &base,
            pk,
            part_col,
            time_type.as_ref(),
            compaction::trusts_buffer_days(&order),
        );
        let row = self
            .api()?
            .run_query_first_row(&probe, &self.labels("merge", table))?;
        let probe = probe_answer(&row);
        let merges = plan_compact_merges(&base, &changes_fqtn, specs, pk, order, key, &probe)?;
        for sql in &merges {
            self.run_sql(sql, "merge", table)?;
        }
        crate::test_hook::maybe_panic_at("compact_after_merge");
        self.run_sql(&format!("DROP TABLE `{changes_fqtn}`;"), "merge", table)?;
        Ok(compacted(base, (probe.rows, merges.len()), true)
            .with_recovered(recovered.0, recovered.1))
    }

    fn create_view(&self, table: &str, view_sql: &str) -> Result<()> {
        self.run_sql(view_sql, "load", table)?;
        Ok(())
    }

    fn create_current_view(
        &self,
        table: &str,
        pk: &[&str],
        order: &crate::load::cdc::CompactOrder,
    ) -> Result<()> {
        crate::load::create_current_view(self, table, pk, order)
    }
}

impl BigQueryLoader {
    /// How `object` differs from the declared partition/clustering, or `None`.
    fn drift_of(&self, object: &str) -> Result<Option<crate::load::ChangelogDrift>> {
        let declared_cluster = self.clustering.is_written().then_some(self.cluster_by());
        Ok(self.existing_shape(object)?.and_then(|shape| {
            classify_drift(
                &shape,
                self.partition.as_ref().map(|p| &p.key),
                declared_cluster,
            )
        }))
    }
}

impl RenameControl for BigQueryLoader {
    fn tables_with_rows(&self, table: &str) -> Vec<String> {
        vec![
            format!("{table}__changes"),
            merging_table(table),
            table.to_string(),
        ]
    }

    fn held_columns(&self, table: &str) -> Result<Vec<HeldColumn>> {
        let meta = self.api()?.table_metadata(&self.dataset, table)?;
        Ok(meta.as_ref().map(parse_columns).unwrap_or_default())
    }

    fn rename_column(&self, table: &str, from: &str, to: &str) -> Result<()> {
        let step = [(from.to_string(), to.to_string())];
        match build_rename_columns_sql(&self.fqtn(table), &step) {
            Some(rename) => self.run_sql(&rename, "load", table),
            None => Ok(()),
        }
    }
}

impl crate::load::ShapeControl for BigQueryLoader {
    fn table_shape_conflict(&self, table: &str) -> Result<Option<String>> {
        let want = self.partition.as_ref().map(|p| &p.key);
        let written = self.clustering.is_written().then_some(self.cluster_by());
        Ok(self
            .existing_shape(table)?
            .and_then(|shape| shape_conflict(&shape, want, written)))
    }

    fn changelog_drift(&self, table: &str) -> Result<Option<crate::load::ChangelogDrift>> {
        self.drift_of(&format!("{table}__changes"))
    }

    fn adoption_drift(&self, table: &str) -> Result<Option<crate::load::ChangelogDrift>> {
        self.drift_of(table)
    }

    fn recluster_changelog(&self, table: &str) -> Result<()> {
        let changes = format!("{table}__changes");
        self.api()?.patch_table(
            &self.dataset,
            &changes,
            &clustering_patch(self.cluster_by()),
        )?;
        Ok(())
    }

    fn rebuild_changelog(&self, table: &str) -> Result<()> {
        let changes = format!("{table}__changes");
        let rebuild = format!("{changes}__rebuild");
        let old = format!("{changes}__old");
        let api = self.api()?;
        let meta = api
            .table_metadata(&self.dataset, &changes)?
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::LOAD_WAREHOUSE_OBJECT_NOT_FOUND,
                    format!("`{}` is not a table", self.fqtn(&changes)),
                )
            })?;
        let props = parse_table_props(&meta);
        let row_policies = match api.row_policies().count(&self.dataset, &changes) {
            Ok(n) => n,
            Err(e) => {
                eprintln!(
                    "  warning: could not list the row access policies of `{}` ({e:#}) — a \
                     rebuilt log carries none; check by hand",
                    self.fqtn(&changes)
                );
                0
            }
        };
        if let Some(why) = rebuild_policy_refusal(&self.fqtn(&changes), &props, row_policies) {
            return Err(crate::load::refused(
                crate::error::codes::LOAD_CHANGELOG_PARTITION_CHANGED,
                why,
            ));
        }
        let before = self.count_rows(&changes)?;
        let copy = build_rebuild_copy_sql(
            &self.fqtn(&rebuild),
            &self.fqtn(&changes),
            self.partition.as_ref(),
            self.cluster_by(),
            &props,
        );
        self.run_sql(&copy, "load", table)?;
        let after = self.count_rows(&rebuild)?;
        if after != before {
            crate::rivet_bail!(
                crate::error::codes::LOAD_COPY_COUNT_MISMATCH,
                "`{}` holds {after} rows but `{}` holds {before} — the copy is left for \
                 inspection, nothing was swapped",
                self.fqtn(&rebuild),
                self.fqtn(&changes)
            );
        }
        for sql in build_rebuild_swap_sql(
            &self.fqtn(&changes),
            &self.fqtn(&rebuild),
            &self.fqtn(&old),
            &changes,
            &old,
        ) {
            self.run_sql(&sql, "load", table)?;
        }
        Ok(())
    }

    fn rebuild_leftovers(&self, table: &str) -> Result<Vec<String>> {
        if self.layout.log_is_disposable() {
            return Ok(Vec::new());
        }
        let changes = format!("{table}__changes");
        let names = [format!("{changes}__rebuild"), format!("{changes}__old")];
        let sql = build_leftovers_sql(&self.project, &self.dataset, &names);
        let code = self
            .api()?
            .run_query_scalar(&sql, &self.labels("load", table))?;
        Ok(leftover_names(code, &names)
            .iter()
            .map(|n| self.fqtn(n))
            .collect())
    }
}

/// The `PARTITION BY` expression for a `partition:` form, from the column's BigQuery type (ADR-0034 D3).
pub(crate) fn partition_expr(
    export: &str,
    form: &PartitionForm,
    column_type: &dyn Fn(&str) -> Result<TargetType>,
) -> Result<(PartitionKey, String)> {
    Ok(match form {
        PartitionForm::Column {
            column,
            granularity,
        } => {
            let t = column_type(column)?;
            let g = granularity.as_sql();
            let expr = match (&t, granularity) {
                (TargetType::BigQuery(BqType::Timestamp), _) => {
                    format!("TIMESTAMP_TRUNC(`{column}`, {g})")
                }
                (TargetType::BigQuery(BqType::DateTime), _) => {
                    format!("DATETIME_TRUNC(`{column}`, {g})")
                }
                (TargetType::BigQuery(BqType::Date), Granularity::Day) => format!("`{column}`"),
                (TargetType::BigQuery(BqType::Date), Granularity::Hour) => crate::rivet_bail!(
                    crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
                    "export `{export}`: `{column}` is a DATE, which has no hours — partition it \
                     by day, month or year"
                ),
                (TargetType::BigQuery(BqType::Date), _) => {
                    format!("DATE_TRUNC(`{column}`, {g})")
                }
                _ => crate::rivet_bail!(
                    crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
                    "export `{export}`: cannot partition on `{column}` ({}); BigQuery partitions \
                     a DATE, DATETIME or TIMESTAMP column by time, or an INT64 column with `range`",
                    crate::load::plan::base_type(&t)
                ),
            };
            (
                PartitionKey::Time {
                    column: Some(column.clone()),
                    granularity: *granularity,
                },
                expr,
            )
        }
        PartitionForm::Range {
            column,
            start,
            end,
            interval,
        } => {
            let t = column_type(column)?;
            if t != TargetType::BigQuery(BqType::Int64) {
                crate::rivet_bail!(
                    crate::error::codes::CONFIG_LOAD_PARTITION_UNSUPPORTED,
                    "export `{export}`: `range` partitions an INT64 column, and `{column}` is {}",
                    crate::load::plan::base_type(&t)
                );
            }
            (
                PartitionKey::Range {
                    column: column.clone(),
                    start: *start,
                    end: *end,
                    interval: *interval,
                },
                format!("RANGE_BUCKET(`{column}`, GENERATE_ARRAY({start}, {end}, {interval}))"),
            )
        }
        PartitionForm::Ingestion(g) => {
            let expr = match g {
                Granularity::Day => "_PARTITIONDATE".to_string(),
                Granularity::Hour | Granularity::Month | Granularity::Year => {
                    format!("TIMESTAMP_TRUNC(_PARTITIONTIME, {})", g.as_sql())
                }
            };
            (
                PartitionKey::Time {
                    column: None,
                    granularity: *g,
                },
                expr,
            )
        }
    })
}

/// Whether BigQuery can cluster a column of this native type.
pub(crate) fn clusterable(target_type: &TargetType) -> bool {
    matches!(
        target_type,
        TargetType::BigQuery(
            BqType::BigNumeric
                | BqType::Bool
                | BqType::Date
                | BqType::DateTime
                | BqType::Int64
                | BqType::Numeric
                | BqType::String
                | BqType::Timestamp
        )
    )
}

/// Whether a compaction has nothing to merge: no live buffer and no leftover of a merge that died.
fn nothing_to_compact(buffer: bool, leftover: bool) -> bool {
    !buffer && !leftover
}

/// The `(changes_rows, merge_jobs)` row the compaction script ends with.
fn compact_summary(row: &[Option<String>]) -> Result<(u64, usize)> {
    let cell = |i: usize, what: &str| -> Result<u64> {
        row.get(i)
            .cloned()
            .flatten()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                    format!(
                        "compaction ran (buffer dropped) but its summary row had no readable \
                     {what}: {row:?}"
                    ),
                )
            })
    };
    Ok((cell(0, "changes_rows")?, to_usize(cell(1, "merge_jobs")?)))
}

fn is_meta_column(name: &str) -> bool {
    crate::load::cdc::is_meta_column(name)
}

/// The job's label SET: the automatic `managed_by:rivet` / `rivet_op:<op>` / `rivet_table:<table>` labels, plus `rivet_run:<id>` when a run id is set.
fn build_labels(op: &str, table: &str, run_id: Option<&str>) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::from([
        ("managed_by".to_string(), "rivet".to_string()),
        ("rivet_op".to_string(), sanitize_label(op)),
        ("rivet_table".to_string(), sanitize_label(table)),
    ]);
    if let Some(id) = run_id {
        labels.insert("rivet_run".to_string(), sanitize_label(id));
    }
    labels
}

/// Coerce a string into BigQuery's label charset.
fn sanitize_label(s: &str) -> String {
    let mapped: String = s
        .chars()
        .map(|c| {
            let c = c.to_ascii_lowercase();
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if mapped.is_empty() {
        return "unnamed".to_string();
    }
    if mapped == s && mapped.len() <= MAX_LABEL_LEN {
        return mapped;
    }
    let digest = format!(
        "{:08x}",
        xxhash_rust::xxh3::xxh3_64(s.as_bytes()) & 0xffff_ffff
    );
    let mut out: String = mapped
        .chars()
        .take(MAX_LABEL_LEN - 1 - digest.len())
        .collect();
    out.push('-');
    out.push_str(&digest);
    out
}

/// BigQuery's cap on a label value.
const MAX_LABEL_LEN: usize = 63;

/// What BigQuery refused the statement `e` stopped for.
fn refusal_of(e: &anyhow::Error) -> Option<Refusal> {
    crate::error::rule_of::<Refusal>(e)
}

/// Turn BigQuery's partition-quota failure into an actionable error.
pub(crate) fn augment_partition_limit(e: anyhow::Error) -> anyhow::Error {
    if refusal_of(&e) == Some(Refusal::PartitionLimit) {
        return e.context(
            "BigQuery caps a single load/query job at 4,000 modified partitions — split the \
             Parquet URIs into batches whose partition span is <= 4,000 (e.g. load by date range)",
        );
    }
    e
}

/// The BigQuery target.
#[derive(Debug)]
pub struct BigQuery;

impl crate::load::target::Warehouse for BigQuery {
    fn label(&self) -> &'static str {
        "BigQuery"
    }

    fn except_keyword(&self) -> &'static str {
        "EXCEPT"
    }

    fn quote_fqtn(&self, fqtn: &str) -> String {
        format!("`{fqtn}`")
    }

    fn quote_ident(&self, col: &str) -> String {
        format!("`{col}`")
    }

    fn position_order(&self, engine: crate::config::SourceType) -> Vec<String> {
        engine
            .change_order()
            .sql(rivet_core::facade::change_order::Dialect::BigQuery)
    }

    fn parse_text(&self, text: &str, ty: &TargetType) -> Option<String> {
        match ty {
            TargetType::BigQuery(BqType::Json | BqType::Array(_) | BqType::PlainArray(_)) => None,
            TargetType::BigQuery(t) => Some(format!("SAFE_CAST({text} AS {t})")),
            TargetType::Snowflake(_)
            | TargetType::ClickHouse(_)
            | TargetType::DuckDb(_)
            | TargetType::Iceberg(_)
            | TargetType::Unmapped => None,
        }
    }

    fn sorts_null_first_descending(&self) -> bool {
        false
    }

    fn meta_types(&self) -> (TargetType, TargetType) {
        (BqType::String.into(), BqType::Int64.into())
    }

    fn flag_type(&self) -> TargetType {
        BqType::Bool.into()
    }

    fn shape_unverified_note(&self, fqtn: &str) -> String {
        crate::load::target::no_shape_control_note(self, fqtn)
    }

    fn keeps_a_full_table_as_baseline(&self) -> bool {
        true
    }

    fn partition_expr(
        &self,
        export: &str,
        spec: &crate::config::load::PartitionSpec,
        column_type: &dyn Fn(&str) -> Result<TargetType>,
    ) -> Result<(PartitionKey, String)> {
        partition_expr(export, &spec.form, column_type)
    }

    fn cluster_limit(&self) -> Option<usize> {
        Some(MAX_CLUSTER_COLUMNS)
    }

    fn unclusterable(&self, t: &TargetType) -> Option<&'static str> {
        (!clusterable(t)).then_some(
            "INT64, NUMERIC, BIGNUMERIC, STRING, BOOL, DATE, DATETIME, TIMESTAMP, GEOGRAPHY and RANGE",
        )
    }

    fn dedups_within_a_partition_only(&self) -> bool {
        false
    }

    fn caps_partitions_per_table(&self) -> bool {
        true
    }

    fn orchestrated_ranges(
        &self,
        ty: &TargetType,
    ) -> &'static [(
        crate::types::target::TemporalKind,
        crate::types::target::ValueRange,
    )] {
        match ty {
            TargetType::BigQuery(t) if t.is_temporal() => {
                &crate::types::target::BIGQUERY_TEMPORAL_RANGES
            }
            TargetType::BigQuery(_)
            | TargetType::Snowflake(_)
            | TargetType::ClickHouse(_)
            | TargetType::DuckDb(_)
            | TargetType::Iceberg(_)
            | TargetType::Unmapped => &[],
        }
    }

    fn checked_list(&self, t: &TargetType) -> Option<crate::load::target::ListShape> {
        use crate::load::target::ListShape;
        match t {
            TargetType::BigQuery(BqType::Array(_)) => Some(ListShape {
                element: rivet_core::facade::types::LIST_ELEMENT,
                holds_null: true,
            }),
            TargetType::BigQuery(BqType::PlainArray(_)) => Some(ListShape {
                element: rivet_core::facade::types::PLAIN_LIST_ELEMENT,
                holds_null: false,
            }),
            TargetType::BigQuery(
                BqType::Bool
                | BqType::Int64
                | BqType::Float64
                | BqType::Numeric
                | BqType::BigNumeric
                | BqType::Date
                | BqType::Time
                | BqType::DateTime
                | BqType::Timestamp
                | BqType::String
                | BqType::Bytes
                | BqType::Json,
            )
            | TargetType::Snowflake(_)
            | TargetType::ClickHouse(_)
            | TargetType::DuckDb(_)
            | TargetType::Iceberg(_)
            | TargetType::Unmapped => None,
        }
    }

    fn null_list_refusal(&self, ty: &TargetType) -> Option<&'static str> {
        matches!(
            ty,
            TargetType::BigQuery(BqType::Array(_) | BqType::PlainArray(_))
        )
        .then_some(
            "a BigQuery REPEATED field cannot be NULL: it would load as [], the same value as an \
             empty list",
        )
    }

    fn asks_with_the_destination_credential(&self) -> bool {
        true
    }

    fn table_identity(&self, table: &str) -> String {
        table.to_string()
    }

    fn type_clash(&self, writes: &TargetType, held: &TargetType) -> Option<TypeClash> {
        let (TargetType::BigQuery(writes), TargetType::BigQuery(held)) = (writes, held) else {
            return None;
        };
        match (writes, held) {
            (BqType::String, BqType::Json) => Some(TypeClash::TextIntoJson),
            (BqType::Json, BqType::String) => Some(TypeClash::JsonIntoText),
            (BqType::PlainArray(_), BqType::Array(_)) => Some(TypeClash::PlainIntoNested),
            (BqType::Array(_), BqType::PlainArray(_)) => Some(TypeClash::NestedIntoPlain),
            (BqType::Array(writes), BqType::Array(held))
            | (BqType::PlainArray(writes), BqType::PlainArray(held)) => {
                match (&**writes, &**held) {
                    (BqType::String, BqType::Json) => Some(TypeClash::TextsIntoJsonList),
                    (BqType::Json, BqType::String) => Some(TypeClash::JsonIntoText),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn scratch_tables(&self, table: &str, mode: crate::load::plan::LoadMode) -> Vec<String> {
        let mut names = vec![full_load_staging(table)];
        if !matches!(mode, crate::load::plan::LoadMode::Full) {
            names.push(append_staging(&format!("{table}__changes")));
            names.push(merging_table(table));
        }
        names
    }

    fn place(&self, names: &[&str]) -> String {
        format!("BigQuery dataset `{}`", names.join(":"))
    }

    fn keeps_beside_the_parts(&self, _key: &str, _dir: &str) -> bool {
        false
    }

    fn server_key(&self, _address: &str) -> String {
        String::new()
    }

    fn reads_from(&self, dest: crate::config::DestinationType) -> bool {
        dest == crate::config::DestinationType::Gcs
    }

    fn readable_destinations(&self) -> &'static str {
        "GCS only (Snowflake via storage integration, BigQuery via LOAD DATA; \
         ClickHouse also reads S3 and Azure). Stage the export to a gcs destination, \
         or drop the load block."
    }

    fn names_jobs(&self) -> bool {
        true
    }

    fn renames_lookalikes(&self) -> bool {
        true
    }

    fn budgets_partitions(&self) -> bool {
        true
    }

    fn fills_an_added_column(&self) -> bool {
        false
    }

    fn renames_a_column(&self) -> bool {
        true
    }

    fn stops_at_a_retype(&self, _was: &str, _now: &str) -> bool {
        false
    }

    fn keeps_column_types(&self, _mode: crate::load::plan::LoadMode) -> bool {
        true
    }

    fn draft(
        &self,
        flag: &dyn Fn(&str) -> Option<crate::secret::Secret>,
    ) -> Option<crate::load::target::LoadDraft> {
        use crate::load::target::{DraftLine, LoadDraft};
        Some(LoadDraft {
            intro: &[
                "# The warehouse half of the cycle: `rivet load` fills it, `rivet compact` merges.",
                "# Review every value below — they are guesses from the catalog, not decisions.",
            ],
            own: vec![
                DraftLine::Value("project", flag("--bigquery-project")?, ""),
                DraftLine::Value("dataset", flag("--bigquery-dataset")?, ""),
            ],
            partition: (
                crate::config::load::Granularity::Day,
                "day holds ~4,000 partitions (11 years); use month for a longer history",
            ),
        })
    }
}

/// The table a whole-table load of `table` fills and counts before it takes `table`'s place.
fn full_load_staging(table: &str) -> String {
    format!("{table}__rivet_staging")
}

/// The table a renamed append to the change log `changes` goes through.
fn append_staging(changes: &str) -> String {
    format!("{changes}__staging")
}

/// The table a compaction of `table` moves its change log to while it merges.
fn merging_table(table: &str) -> String {
    format!("{table}__changes__merging")
}

/// Wire a [`BigQueryLoader`] from a resolved plan's fields — `partition` and `cluster_by` applied ONLY when set.
pub fn build_bigquery_loader(
    project: &str,
    dataset: &str,
    partition: Option<&TablePartition>,
    clustering: &Clustering,
    run_id: &str,
) -> BigQueryLoader {
    let mut l = BigQueryLoader::new(project, dataset).run_id(run_id);
    if let Some(part) = partition {
        l = l.partition(part.clone());
    }
    if !clustering.columns().is_empty() || clustering.is_written() {
        l.clustering = clustering.clone();
    }
    l
}

/// The refusal of a `dataset` the project does not hold, or holds and refuses the credential.
pub fn refused_bigquery_dataset(
    found: crate::bq_rest::Dataset,
    project: &str,
    dataset: &str,
) -> Option<crate::load::Missing> {
    match found {
        crate::bq_rest::Dataset::Found(_) => None,
        crate::bq_rest::Dataset::Missing => Some(crate::load::Missing {
            code: crate::error::codes::LOAD_WAREHOUSE_REJECTED,
            text: format!(
                "BigQuery dataset `{project}:{dataset}` does not exist, so `rivet load` would \
                 fail its first job with `Not found: Dataset`; rivet does not create datasets. \
                 Create it in the location of the staging bucket (`bq mk -d {project}:{dataset}`), \
                 then re-run `rivet check`"
            ),
        }),
        crate::bq_rest::Dataset::Denied(_) => Some(crate::load::Missing {
            code: crate::load::warehouse_http_code(403),
            text: format!(
                "BigQuery dataset `{project}:{dataset}` refuses this credential (`datasets.get` \
                 answered `accessDenied`), so `rivet load` would be refused on its first request \
                 with `Access Denied`; the dataset is not missing and `bq mk` is not the remedy. Grant the \
                 credential's principal `roles/bigquery.dataEditor` on the dataset (it holds \
                 `bigquery.datasets.get` and `bigquery.tables.create`) and `roles/bigquery.jobUser` \
                 on the project, then re-run `rivet check`"
            ),
        }),
    }
}

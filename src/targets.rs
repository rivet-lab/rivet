//! The target choice: the one place a `load:` block's target names its warehouse, its loader and the check's question (ADR-0044 Rule 7).

use std::sync::Arc;

use anyhow::Result;

use crate::config::load::{LoadTarget, LoadTargetKind};

use crate::load::target::{Targets, Warehouse};

/// The target choice `rivet-load` receives as a value (Rule 7).
#[derive(Debug)]
pub(crate) struct Assembly;

/// The one target choice, shared by every load a command runs.
pub(crate) fn targets() -> Arc<dyn Targets> {
    Arc::new(Assembly)
}

impl Targets for Assembly {
    fn warehouse_of(&self, target: &LoadTarget) -> &'static dyn Warehouse {
        warehouse_of(target.kind())
    }

    fn build_loader(
        &self,
        plan: &crate::load::plan::LoadPlan,
        run_id: &str,
        journal: &crate::load::result::JobJournal,
    ) -> Box<dyn crate::load::TargetLoader> {
        build_loader(plan, run_id, journal)
    }

    fn ask_warehouse(
        &self,
        target: &LoadTarget,
        credential: &crate::config::DestinationCredential,
    ) -> Result<Option<crate::load::Missing>> {
        ask_warehouse(target, credential)
    }
}

/// The warehouses the pipeline receives as a value (Rule 7).
pub const WAREHOUSES: crate::load::target::Warehouses =
    crate::load::target::Warehouses { of: warehouse_of };

/// Both assemblies, as the pipeline takes them.
pub const ASSEMBLY: crate::pipeline::Assembly = crate::pipeline::Assembly {
    engines: crate::engines::ENGINES,
    warehouses: WAREHOUSES,
};

/// The warehouse of `kind`.
fn warehouse_of(kind: LoadTargetKind) -> &'static dyn Warehouse {
    match kind {
        LoadTargetKind::Bigquery => &crate::bigquery::BigQuery,
        LoadTargetKind::Snowflake => &crate::snowflake::Snowflake,
        LoadTargetKind::Clickhouse => &crate::clickhouse::ClickHouse,
        LoadTargetKind::Iceberg => &crate::iceberg::Iceberg,
    }
}

/// The load planner's verdict on the shape a config gives its load, over the columns the source delivers now.
pub(crate) fn admit_load_shape(
    config: &crate::config::Config,
    load: &crate::config::load::LoadSection,
    reports: Vec<rivet_load::facade::type_report::ExportTypeReport>,
    keys: &crate::plan::load_settings::RecordedKeys,
) -> Result<()> {
    crate::load::plan::admit_load_shape(config, load, reports, keys, &targets())
}

/// The one place a resolved plan's [`LoadTarget`] maps to a concrete [`TargetLoader`](crate::load::TargetLoader) adapter.
pub(crate) fn build_loader(
    plan: &crate::load::plan::LoadPlan,
    run_id: &str,
    journal: &crate::load::result::JobJournal,
) -> Box<dyn crate::load::TargetLoader> {
    let load = &plan.load;
    match &load.target {
        LoadTarget::Bigquery { project, dataset } => Box::new(
            crate::bigquery::build_bigquery_loader(
                project,
                dataset,
                plan.partition.as_ref(),
                &plan.clustering,
                run_id,
            )
            .staged_under(plan.destination.clone())
            .layout(plan.layout)
            .renamed(plan.renames.clone())
            .journaled(journal.clone()),
        ),
        LoadTarget::Snowflake {
            account,
            user,
            private_key_path,
            role,
            warehouse,
            database,
            schema,
            storage_integration,
        } => {
            let mut l = crate::snowflake::snowflake_login(
                &|var| var.var().ok(),
                account,
                user,
                private_key_path,
                role.as_deref(),
            );
            l.warehouse.clone_from(warehouse);
            l.database.clone_from(database);
            l.schema.clone_from(schema);
            l.storage_integration.clone_from(storage_integration);
            l.cluster_by = plan.clustering.columns().to_vec();
            l.partition_expr = plan.partition.as_ref().map(|p| p.expr.clone());
            l.run_id = Some(run_id.to_string());
            l.layout = plan.layout;
            l.gcs_url = plan.gcs_prefix.replacen("gs://", "gcs://", 1);
            Box::new(l)
        }
        LoadTarget::Clickhouse {
            url,
            database,
            user,
            password_env,
            named_collection,
            ca_file,
            allow_plaintext,
        } => Box::new(
            crate::clickhouse::clickhouse_loader(
                url,
                database,
                user,
                password_env,
                ca_file,
                *allow_plaintext,
                plan.destination.clone(),
            )
            .named_collection(named_collection.clone())
            .cluster_by(plan.clustering.columns().to_vec())
            .partition_by(plan.partition.as_ref().map(|p| p.expr.clone()))
            .cdc(plan.mode == crate::load::plan::LoadMode::Cdc)
            .journaled(journal.clone()),
        ),
        LoadTarget::Iceberg => {
            let layout = plan.partition.as_ref();
            let layout = layout.and_then(|p| {
                rivet_load::facade::partition_layout::PartitionLayout::parse(&p.expr, None).ok()
            });
            let loader = crate::iceberg::IcebergLoader::new(
                &plan.table,
                &plan.gcs_prefix,
                plan.destination.clone(),
            );
            Box::new(loader.partitioned(layout))
        }
    }
}

/// The question `rivet check` puts to the warehouse `target` names, with the login the load uses.
fn ask_warehouse(
    target: &LoadTarget,
    credential: &crate::config::DestinationCredential,
) -> Result<Option<crate::load::Missing>> {
    match target {
        LoadTarget::Bigquery { project, dataset } => {
            let api = crate::bq_rest::BigQueryApi::for_dataset(project, dataset, credential)?;
            let found: crate::bq_rest::Dataset = api.dataset_state(dataset)?;
            Ok(crate::bigquery::refused_bigquery_dataset(
                found, project, dataset,
            ))
        }
        LoadTarget::Clickhouse {
            url,
            database,
            user,
            password_env,
            named_collection: _,
            ca_file,
            allow_plaintext,
        } => {
            let loader: crate::clickhouse::ClickhouseLoader = crate::clickhouse::clickhouse_loader(
                url,
                database,
                user,
                password_env,
                ca_file,
                *allow_plaintext,
                Default::default(),
            );
            let state: crate::clickhouse::DatabaseState = loader.database_state()?;
            Ok(crate::clickhouse::refused_clickhouse_database(
                state, database, user,
            ))
        }
        LoadTarget::Snowflake {
            account,
            user,
            private_key_path,
            role,
            database,
            schema,
            ..
        } => {
            let login = crate::snowflake::snowflake_login(
                &|var| var.var().ok(),
                account,
                user,
                private_key_path,
                role.as_deref(),
            );
            Ok(crate::snowflake::missing_snowflake_place(
                login.place(database, schema)?,
                database,
                schema,
            ))
        }
        LoadTarget::Iceberg => Ok(None),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::config::load::{LoadTarget, LoadTargetKind};

    /// The warehouse the `rivet init` flags name, with its draft.
    pub(crate) fn drafted(
        flags: &[(&str, &str)],
    ) -> Option<(LoadTargetKind, crate::load::target::LoadDraft)> {
        let given = |name: &str| {
            let at = flags.iter().find(|(flag, _)| *flag == name)?;
            Some(at.1.into())
        };
        crate::targets::WAREHOUSES.draft(&given)
    }

    /// The flags of a whole Snowflake target, without a role.
    pub(crate) const SNOWFLAKE_FLAGS: [(&str, &str); 7] = [
        ("--snowflake-account", "a"),
        ("--snowflake-user", "u"),
        ("--snowflake-private-key-path", "/k.p8"),
        ("--snowflake-warehouse", "w"),
        ("--snowflake-database", "d"),
        ("--snowflake-schema", "s"),
        ("--snowflake-storage-integration", "i"),
    ];

    /// One target of every kind, its connection fields blank.
    pub(crate) fn every_target() -> Vec<LoadTarget> {
        LoadTargetKind::ALL
            .into_iter()
            .map(|kind| match kind {
                LoadTargetKind::Bigquery => LoadTarget::Bigquery {
                    project: String::new(),
                    dataset: String::new(),
                },
                LoadTargetKind::Snowflake => LoadTarget::Snowflake {
                    account: String::new(),
                    user: String::new(),
                    private_key_path: String::new(),
                    role: None,
                    warehouse: String::new(),
                    database: String::new(),
                    schema: String::new(),
                    storage_integration: String::new(),
                },
                LoadTargetKind::Clickhouse => LoadTarget::Clickhouse {
                    url: crate::secret::Secret::new(String::new()),
                    database: String::new(),
                    user: String::new(),
                    password_env: String::new(),
                    named_collection: None,
                    ca_file: None,
                    allow_plaintext: false,
                },
                LoadTargetKind::Iceberg => LoadTarget::Iceberg,
            })
            .collect()
    }
}

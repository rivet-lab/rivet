//! The target choice: the one place a `load:` block's target names its warehouse, its loader and the check's question (ADR-0044 Rule 7).

use anyhow::Result;

use crate::config::load::LoadTarget;

use super::target::Warehouse;

/// The warehouse `target` names.
pub(crate) fn warehouse_of(target: &LoadTarget) -> &'static dyn Warehouse {
    match target {
        LoadTarget::Bigquery { .. } => &super::bigquery::BigQuery,
        LoadTarget::Snowflake { .. } => &super::snowflake::Snowflake,
        LoadTarget::Clickhouse { .. } => &super::clickhouse::ClickHouse,
    }
}

/// The one place a resolved plan's [`LoadTarget`] maps to a concrete [`TargetLoader`](super::TargetLoader) adapter.
pub fn build_loader(
    plan: &super::plan::LoadPlan,
    run_id: &str,
    journal: &super::result::JobJournal,
) -> Box<dyn super::TargetLoader> {
    let load = &plan.load;
    match &load.target {
        LoadTarget::Bigquery { project, dataset } => Box::new(
            super::bigquery::build_bigquery_loader(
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
            let mut l = super::snowflake::snowflake_login(
                &|var| crate::host_env::var(var).ok(),
                account,
                user,
                private_key_path,
                role.as_deref(),
            );
            l.warehouse = warehouse.clone();
            l.database = database.clone();
            l.schema = schema.clone();
            l.storage_integration = storage_integration.clone();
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
            super::clickhouse::clickhouse_loader(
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
            .cdc(plan.mode == super::plan::LoadMode::Cdc)
            .journaled(journal.clone()),
        ),
    }
}

/// The question `rivet check` puts to the warehouse `target` names, with the login the load uses.
pub(super) fn ask_warehouse(
    target: &LoadTarget,
    credential: &crate::config::DestinationCredential,
) -> Result<Option<super::Missing>> {
    match target {
        LoadTarget::Bigquery { project, dataset } => {
            let api = super::bq_rest::BigQueryApi::for_dataset(project, dataset, credential)?;
            Ok(super::bigquery::refused_bigquery_dataset(
                api.dataset_state(dataset)?,
                project,
                dataset,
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
            let loader = super::clickhouse::clickhouse_loader(
                url,
                database,
                user,
                password_env,
                ca_file,
                *allow_plaintext,
                Default::default(),
            );
            Ok(super::clickhouse::refused_clickhouse_database(
                loader.database_state()?,
                database,
                user,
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
            let login = super::snowflake::snowflake_login(
                &|var| crate::host_env::var(var).ok(),
                account,
                user,
                private_key_path,
                role.as_deref(),
            );
            Ok(super::snowflake::missing_snowflake_place(
                login.place(database, schema)?,
                database,
                schema,
            ))
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::config::load::{LoadTarget, LoadTargetKind};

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
            })
            .collect()
    }
}
